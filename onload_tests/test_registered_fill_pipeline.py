import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from hisparse_onload import DrainError, PageTransfer, RowLayout
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.ops import _quarantined
from hisparse_onload.testing import NativeKVFixture, load_test_sdk
from .test_dualreg_cache import OwnerWrite


class RegisteredFillPipelineTests(unittest.TestCase):
    def setUp(self):
        self.owner = NativeKVFixture()
        self.provider = OwnerWrite(self.owner)
        self.store = load_test_sdk().HiSparseStore(self.owner, 32, host_cache_provider=self.provider)
        self.refs = [self.store.put(k, k.encode() * 4) for k in "abcd"]
        self.layout = RowLayout.linear(4, 1)
        self.dst = bytearray(b"....")

    def make(self, capacity=16, workers=2, mode="exclusive", *, close=True, **options):
        self.cache = HostPageCache(capacity, pin_memory=False, register_with=self.store,
                                   fill_workers=workers, fill_cq_mode=mode, **options)
        if close:
            self.addCleanup(self.cache.close)
        self.transfer = PageTransfer(self.store, host_cache=self.cache, group_lookahead=False,
                                     admission_hits=1, profile=True)

    def item(self, i, target=None):
        return self.refs[i], self.dst, self.layout, self.layout, [(0, i if target is None else target)]

    def test_concurrent_fill_requires_cq_ownership(self):
        for workers, mode in ((2, "serial"), (1, "unknown"), (False, "exclusive"), (0, "per_group")):
            with self.subTest(workers=workers, mode=mode), self.assertRaises(ValueError):
                self.make(workers=workers, mode=mode)
        with self.assertRaisesRegex(ValueError, "dualreg"):
            HostPageCache(4, pin_memory=False, fill_workers=2, fill_cq_mode="per_group")
        self.assertEqual(self.provider.registrations, 0)

    def test_out_of_order_writes_ordered_delivery_and_rolling_bound(self):
        self.make(mode="per_group")
        started = threading.Event()
        written = threading.Event()
        original = self.provider.fill

        def delayed_first(key, *args):
            if key == self.refs[0].key:
                started.set()
                self.assertTrue(written.wait(2))
            if key == self.refs[1].key:
                self.assertTrue(started.wait(2))
            n = original(key, *args)
            if key == self.refs[1].key:
                written.set()
            return n

        with (patch.object(self.provider, "fill", side_effect=delayed_first),
              patch.object(self.owner, "get_read_only_buffers", side_effect=AssertionError("ordinary GET"))):
            self.transfer.gather_batch([self.item(0), self.item(1, 0), self.item(2), self.item(0, 1), self.item(3)])
        self.assertEqual(self.dst, b"bacd")
        stats = self.cache.stats()
        self.assertEqual(stats["pipeline_peak_active"], 2)
        self.assertEqual(stats["pipeline_submitted"], 4)
        self.assertEqual(stats["pipeline_failures"], 0)
        self.assertEqual(stats["pipeline_pending"], 0)
        self.assertEqual(stats["active_leases"], 0)
        self.assertEqual(len(self.provider.fills), 4)
        self.assertGreater(self.transfer.stats()["host_cache_pipeline_wait_ns"], 0)
        self.assertEqual(self.store.window_used, 0)

    def test_one_slot_prioritizes_next_consumer(self):
        self.make(capacity=4)
        with patch.object(self.owner, "get_read_only_buffers", side_effect=AssertionError("later read displaced demand")):
            self.transfer.gather_batch(self.item(i) for i in range(4))
        self.assertEqual(self.dst, b"abcd")
        self.assertEqual([f[0] for f in self.provider.fills], [r.key for r in self.refs])
        self.assertEqual(self.cache.stats()["peak_used_bytes"], 4)

    def test_serial_default_gates_foreground_and_speculative_writes(self):
        self.make(workers=1, mode="serial", prefetch_workers=2, max_pending=2)
        demand_waiting = threading.Event()
        wait_for = self.cache._changed.wait_for

        def observe_wait(*args):
            if self.cache._waiting_demands:
                demand_waiting.set()
            return wait_for(*args)

        self.provider.resume.clear()
        with patch.object(self.cache._changed, "wait_for", side_effect=observe_wait), ThreadPoolExecutor(1) as other:
            self.assertEqual(self.transfer.prefetch(self.refs[:2]), 2)
            self.assertTrue(self.provider.entered.wait(2))
            demand = other.submit(self.transfer.gather, *self.item(2))
            self.assertTrue(demand_waiting.wait(2))
            self.provider.resume.set()
            demand.result(timeout=3)
            self.cache.wait_prefetch()
        self.assertEqual(self.provider.fills[1][0], self.refs[2].key)
        self.assertEqual(self.cache.stats()["pipeline_peak_active"], 1)
        self.assertEqual(self.cache.stats()["pipeline_submitted"], 0)

    def test_reservations_share_half_window_across_batches(self):
        self.make(capacity=32, workers=4)
        refs = [self.store.put(key, b"12345678") for key in ("one", "two", "three")]
        self.provider.resume.clear()
        first = self.cache.start_fill(self.store, refs[0])
        second = self.cache.start_fill(self.store, refs[1])
        try:
            self.assertIsNone(self.cache.start_fill(self.store, refs[2]))
            stats = self.cache.stats()
            self.assertEqual(stats["pipeline_window_bypasses"], 1)
            self.assertEqual(stats["pipeline_pending"], 2)
            self.assertEqual(stats["used_bytes"], 16)
        finally:
            self.provider.resume.set()
            self.cache.take_fill(first).release()
            self.cache.take_fill(second).release()
        self.assertEqual(self.store.window_used, 0)

    def test_cancel_before_dispatch_returns_every_reservation(self):
        self.make()
        blockers = [self.cache._fill_pool.submit(self.provider.entered.wait, 2) for _ in range(2)]
        try:
            ticket = self.cache.start_fill(self.store, self.refs[0])
            self.assertTrue(ticket.cancel())
            self.assertEqual(self.cache.stats()["pipeline_pending"], 0)
            self.assertEqual(self.cache.stats()["used_bytes"], 0)
        finally:
            self.provider.entered.set()
            for task in blockers:
                task.result(timeout=3)
        self.assertFalse(self.provider.fills)
        self.transfer.gather(*self.item(0))
        self.assertEqual(self.dst, b"a...")

    def test_interrupted_demand_wait_releases_only_unposted_slot(self):
        self.make(capacity=8, workers=1, mode="serial", close=False)
        self.provider.resume.clear()
        try:
            self.assertTrue(self.cache.prefetch(self.store, self.refs[0]))
            self.assertTrue(self.provider.entered.wait(2))
            with (patch.object(self.cache._changed, "wait", side_effect=KeyboardInterrupt),
                  self.assertRaises(KeyboardInterrupt)):
                self.cache.fill_for_read(self.store, self.refs[1])
            self.assertEqual(self.cache._waiting_demands, 0)
            self.assertEqual(self.cache.stats()["used_bytes"], 4)
            self.assertEqual(self.cache._fills_by_scope[id(self.store)], 1)
            self.assertEqual(self.provider.fills, [(self.refs[0].key, 0, 4)])
        finally:
            self.provider.resume.set()
        self.cache.wait_prefetch()
        self.assertFalse(self.cache._fills_by_scope)
        self.assertFalse(self.cache._fills_by_object)
        self.transfer.gather(*self.item(1))
        self.assertEqual(self.dst, b".b..")
        self.cache.discard_scope(self.store)
        self.cache.close()
        self.assertEqual(self.provider.closes, 1)

    def test_interrupted_hint_and_pipeline_wait_return_reservations_once(self):
        self.make(close=False)
        with patch.object(self.cache._changed, "wait_for", side_effect=KeyboardInterrupt):
            self.assertTrue(self.cache.prefetch(self.store, self.refs[0]))
            ticket = self.cache.start_fill(self.store, self.refs[1])
            with self.assertRaises(KeyboardInterrupt):
                ticket.result(timeout=3)
            self.cache._executor.shutdown(wait=True)
            self.cache._fill_pool.shutdown(wait=True)
        stats = self.cache.stats()
        self.assertEqual((stats["prefetch_cancelled"], stats["pipeline_failures"]), (1, 1))
        for field in ("pending_prefetch", "pending_prefetch_bytes", "pipeline_pending", "used_bytes", "quarantined_bytes"):
            self.assertEqual(stats[field], 0)
        self.assertFalse(self.cache._fills_by_scope)
        self.assertFalse(self.cache._fills_by_object)
        self.assertFalse(self.provider.fills)
        self.cache.close()
        self.assertEqual(self.provider.closes, 1)

    def test_retirement_before_delivery_discards_first_lease(self):
        self.make()
        take = self.cache.take_fill

        def retire(ticket):
            ticket.result()
            self.cache.discard_scope(self.store)
            return take(ticket)

        with patch.object(self.cache, "take_fill", side_effect=retire), self.assertRaisesRegex(RuntimeError, "retired"):
            self.transfer.gather_batch([self.item(0), self.item(1)])
        self.assertEqual(self.dst, b"....")
        self.assertEqual(self.cache.stats()["active_leases"], 0)
        self.assertEqual(self.cache.stats()["used_bytes"], 0)

    def test_checksum_error_never_retries_and_drains_the_other_slot(self):
        self.make()
        self.owner.objects[self.refs[0].key] = b"bad!"
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.transfer.gather_batch([self.item(0), self.item(1)])
        self.assertEqual(self.dst, b"....")
        self.assertEqual(len(self.provider.fills), 2)
        stats = self.cache.stats()
        self.assertEqual((stats["pipeline_pending"], stats["pipeline_failures"], stats["active_leases"]), (0, 1, 0))
        self.assertEqual(self.store.window_used, 0)
        self.assertIsNone(self.cache.try_acquire(self.store, self.refs[0]))

    def test_failed_submission_releases_accepted_sibling(self):
        self.make()
        submit = self.cache._fill_pool.submit

        def fail_second(fn, page, **options):
            if page.ref == self.refs[1]:
                raise RuntimeError("submission failed")
            return submit(fn, page, **options)

        with patch.object(self.cache._fill_pool, "submit", side_effect=fail_second), self.assertRaisesRegex(RuntimeError, "submission"):
            self.transfer.gather_batch([self.item(0), self.item(1)])
        self.assertEqual(self.cache.stats()["pipeline_pending"], 0)
        self.assertEqual(self.cache.stats()["active_leases"], 0)
        self.assertEqual(self.store.window_used, 0)
        self.transfer.gather(*self.item(1))
        self.assertEqual(self.dst, b".b..")

    def test_background_ambiguity_survives_an_earlier_consumer_failure(self):
        self.make(close=False)
        bad, lost = self.refs[:2]
        issued = threading.Event()

        def fail(key, *args):
            if key == bad.key:
                self.assertTrue(issued.wait(2))
                raise OSError("first failure")
            self.assertEqual(key, lost.key)
            issued.set()
            raise DrainError("unconfirmed WRITE")

        with patch.object(self.provider, "fill", side_effect=fail), self.assertRaises(DrainError):
            self.transfer.gather_batch([self.item(0), self.item(1)])
        self.assertEqual(self.cache.stats()["quarantined_bytes"], lost.size)
        self.assertEqual(self.store.window_used, lost.size)
        self.assertEqual(self.cache.stats()["pipeline_pending"], 0)
        with self.assertRaises(DrainError):
            self.cache.close()
        self.assertIs(_quarantined.pop(), self.cache)
        self.assertEqual(self.provider.closes, 0)

    def test_singleton_demand_avoids_executor(self):
        self.make()
        with patch.object(self.cache._fill_pool, "submit", side_effect=AssertionError("offloaded singleton")):
            self.transfer.gather(*self.item(0))
        self.assertEqual(self.dst, b"a...")
        self.assertEqual(self.cache.stats()["pipeline_submitted"], 0)
