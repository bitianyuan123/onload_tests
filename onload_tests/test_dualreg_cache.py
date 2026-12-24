import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from mmap import PAGESIZE
from unittest.mock import patch

from hisparse_onload import DrainError, PageTransfer, RowLayout
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.ops import _quarantined
from hisparse_onload.testing import NativeKVFixture, load_test_sdk


class OwnerWrite:
    def __init__(self, owner):
        self.owner = owner
        self.registrations = self.closes = 0
        self.fills = []
        self.entered, self.resume = threading.Event(), threading.Event()
        self.resume.set()
        self.error = None

    def register_host_cache(self, slab):
        self.slab = memoryview(slab.numpy() if hasattr(slab, "numpy") else slab)
        self.registrations += 1
        return self

    def fill(self, key, size, digest, offset):
        self.fills.append((key, offset, size))
        self.entered.set()
        if not self.resume.wait(3):
            raise AssertionError("test timed out")
        if self.error is not None:
            raise self.error
        self.slab[offset:offset + size] = self.owner.get([key])[0]
        return size

    def stats(self):
        return {}

    def close(self):
        self.closes += 1
        self.slab.release()


class RegisteredCacheTests(unittest.TestCase):
    def setUp(self):
        self.owner = NativeKVFixture()
        self.provider = OwnerWrite(self.owner)
        self.store = load_test_sdk().HiSparseStore(self.owner, 32, profile=True, host_cache_provider=self.provider)
        self.cache = HostPageCache(12, pin_memory=False, register_with=self.store)
        self.transfer = PageTransfer(self.store, host_cache=self.cache, admission_hits=2, profile=True)
        self.layout = RowLayout.linear(2, 2)

    def gather(self, ref, target, transfer=None):
        (transfer or self.transfer).gather(ref, target, self.layout, self.layout, [(1, 0)])

    def test_second_observation_writes_once_into_exact_slot_then_hits(self):
        self.addCleanup(self.cache.close)
        req = self.store.private_request()
        t = self.transfer.for_store(req.store)
        a, b = req.put("a", b"abcD"), req.put("b", b"12xy")
        dst = bytearray(b"____")
        for ref in (a, b):
            self.gather(ref, dst, t)
        with patch.object(self.owner, "get_read_only_buffers", side_effect=AssertionError("unexpected SDK GET")):
            for ref, expected in ((a, b"cD__"), (b, b"xy__"), (a, b"cD__"), (b, b"xy__")):
                self.gather(ref, dst, t)
                self.assertEqual(dst, expected)
        self.assertEqual(self.provider.fills, [(a.key, 0, 4), (b.key, 4, 4)])
        self.assertEqual(self.cache.stats()["registered_fill_bytes"], 8)
        self.assertEqual(self.cache.stats()["cpu_copy_bytes"], 0)
        self.assertEqual(self.transfer.stats()["host_cache_hit_pages"], 2)
        self.assertEqual(self.transfer.stats()["read_host_cache_pages"], 4)
        self.assertEqual(self.store.window_used, 0)
        t.discard_host_cache()
        req.close()
        self.cache.close()
        self.assertEqual((self.provider.registrations, self.provider.closes), (1, 1))

    def test_async_fill_join_and_close_with_live_consumer(self):
        ref = self.store.put("hot", b"abcd")
        self.provider.resume.clear()
        self.assertEqual(self.transfer.prefetch([ref]), 1)
        self.assertTrue(self.provider.entered.wait(2))
        with ThreadPoolExecutor(1) as pool:
            waiting = pool.submit(self.cache.acquire_pending, self.store, ref)
            self.provider.resume.set()
            lease = waiting.result(timeout=3)
        with self.assertRaisesRegex(BufferError, "active consumers"):
            self.cache.close()
        self.assertEqual(self.provider.closes, 0)
        self.assertEqual(bytes(lease.view), b"abcd")
        lease.release()
        self.cache.close()
        self.assertEqual(self.provider.closes, 1)
        self.assertEqual(self.cache.stats()["allocated_bytes"], 0)

    @unittest.skipUnless(hasattr(load_test_sdk(), "PageSlice"), "requires the extent SDK")
    def test_external_whole_object_fill_bypasses_slices(self):
        self.addCleanup(self.cache.close)
        store = load_test_sdk().HiSparseStore(self.owner, 32, extent_pages=2, host_cache_provider=self.provider)
        req = store.private_request()
        self.addCleanup(req.close)
        transfer = self.transfer.for_store(req.store)
        _, ref = req.put_extent("batch", [b"abcd", b"WXYZ"])
        target = bytearray(4)
        for _ in range(2):
            self.gather(ref, target, transfer)
            self.assertEqual(target[:2], b"YZ")
        self.assertEqual(self.provider.fills, [])
        self.assertGreater(self.cache.stats()["slice_fill_bypasses"], 0)

    def test_bad_content_is_never_published(self):
        self.addCleanup(self.cache.close)
        ref = self.store.put("a", b"abcd")
        self.owner.objects[ref.key] = b"bad!"
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.cache.fill_for_read(self.store, ref)
        self.assertIsNone(self.cache.try_acquire(self.store, ref))
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.cache.stats()["used_bytes"], 0)

    def test_oversized_candidate_bypasses_without_copy_to_slab(self):
        self.addCleanup(self.cache.close)
        ref = self.store.put("oversize", bytes(range(16)))
        target = bytearray(4)
        for _ in range(2):
            self.gather(ref, target)
        self.assertEqual(target[:2], b"\x02\x03")
        self.assertEqual(self.store.profile_snapshot()["materialized_bytes"], 32)
        self.assertEqual(self.transfer.stats()["host_cache_demand_fill_bypasses"], 1)
        self.assertEqual(self.cache.stats()["cpu_copy_bytes"], 0)
        self.assertEqual(self.provider.fills, [])

    def test_registration_covers_only_owned_aligned_storage(self):
        import torch
        self.cache.close()
        logical = PAGESIZE + 1
        def unaligned(size, **kw):
            self.assertTrue(kw["pin_memory"])
            raw = torch.zeros(size + 1, dtype=torch.uint8)
            return raw.narrow(0, int(raw.data_ptr() % PAGESIZE == 0), size)
        with patch("torch.empty", side_effect=unaligned):
            cache = HostPageCache(logical, register_with=self.store)
        self.addCleanup(cache.close)
        address = torch.frombuffer(self.provider.slab, dtype=torch.uint8).data_ptr()
        self.assertEqual(address % PAGESIZE, 0)
        self.assertEqual(self.provider.slab.nbytes, 2 * PAGESIZE)
        self.assertEqual(cache.stats()["capacity_bytes"], logical)
        self.assertEqual(cache.stats()["backing_allocation_bytes"], 3 * PAGESIZE - 1)

    def test_uncertain_background_write_keeps_slab_and_prevents_retry(self):
        ref = self.store.put("a", b"abcd")
        self.provider.error = DrainError("injected lost completion")
        self.assertTrue(self.cache.prefetch(self.store, ref))
        with self.assertRaises(DrainError):
            self.cache.wait_prefetch()
        self.assertEqual(self.cache.stats()["quarantined_bytes"], ref.size)
        self.assertEqual(self.store.window_used, ref.size)
        with self.assertRaises(DrainError):
            self.cache.try_acquire(self.store, ref)
        with self.assertRaises(DrainError):
            self.cache.close()
        self.assertEqual(self.provider.closes, 0)
        self.assertIs(_quarantined.pop(), self.cache)
