"""Exact range integration with native-length validation and immutable publication."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import os
from pathlib import Path
import sys
import threading
from types import SimpleNamespace
from unittest import skipUnless
from unittest.mock import patch

from hisparse_onload import mooncake, open_store
from .mooncake_exact_probe import compare, probe
from .test_mooncake import MooncakeFixture

_MASTER = os.getenv("MOONCAKE_TEST_MASTER")
if _MASTER:
    import mooncake as _real_mooncake


class TestMooncakeExact(MooncakeFixture):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="0", HISPARSE_INTEGRITY_MODE="strict"))
        self.config.update(integrity_mode="standard", window_bytes=1 << 20)

    def test_missing_commit_readback_fails_before_publication(self):
        self.native.batch_get_buffer = None
        with self.assertRaisesRegex(RuntimeError, "batch_get_buffer"):
            self.open()
        self.assertTrue(self.native.closed)
        self.assertFalse(self.native.objects)

    def test_immutable_conflict_prevents_receipt_without_registered_scratch(self):
        store = self.open(ranges="required")
        arena = store.register_mooncake_source_pool(
            128, lambda view: SimpleNamespace(bind_slice=lambda *a: None, close=lambda: None))
        data = bytes(range(256)) * 2
        ref = store._payload_ref("collision", memoryview(data))
        self.native.objects[ref.key] = bytes(len(data))
        with self.assertRaises(self.sdk.CommitConflict):
            store.put("collision", data)
        self.assertIsNone(store.query_commit("collision"))
        ok = store.put("fresh", data)
        self.assertEqual(store.profile_snapshot()["write_confirm_bytes"], len(data))
        self.assertEqual(arena.stats()["mooncake_source_allocations"], 0)
        with store.acquire_sparse_reads([(ok, [(31, 11)])])[0][0] as lease:
            self.assertEqual(lease.view, data[31:42])
        self.assertEqual(arena.stats()["mooncake_source_allocations"], 1)
        store.close()

    def test_gapped_over_256_and_reordered_snapshot_keeps_one_native_call(self):
        store = self.open(ranges="required", snapshot_keys=2)
        pages = [bytes(range(256)) * 8, bytes(reversed(range(256))) * 8]
        refs = store.put_batch(zip(("a", "b"), pages))
        self.assertEqual(store.prepare_read_ranges(refs), 2)
        self.assertTrue(all(".m.data3." in r.key and not r.chunk_digests for r in refs))
        parts = [(5 * i + 1, 2) for i in range(300)]
        order = sorted(range(2), key=lambda i: refs[i].key, reverse=True)
        leases, stats = store.acquire_sparse_reads([(refs[i], parts) for i in order])
        with ExitStack() as stack:
            for lease in leases:
                stack.callback(lease.release)
            self.assertEqual(self.native.calls[0][0], [[refs[i].key for i in order]])
            self.assertEqual(len(self.native.calls), 1)
            self.assertEqual((stats["verified_bytes"], stats["exact_bytes"], stats["sparse_copy_bytes"]), (0, 1200, 0))
            for i, lease in zip(order, leases, strict=True):
                self.assertTrue(lease.view.readonly)
                self.assertEqual(lease.view, b"".join(pages[i][s:s+n] for s, n in parts))
        self.assertEqual(store.window_used, 0)
        self.assertEqual(store.profile_snapshot()["mooncake_snapshot_reuses"], 1)
        store.close()

    def test_sampled_and_legacy_readers_reject_damaged_content(self):
        producer = self.open()
        ref = producer.put("cold", bytes(1024))
        self.native.objects[ref.key] = b"X" * ref.size
        for mode in ("sample", "strict"):
            consumer = open_store(dict(self.config, integrity_mode=mode, integrity_sample_bps=10000))
            self.assertEqual(consumer.sparse_read_granularity(ref), 0)
            with self.assertRaisesRegex(ValueError, "checksum"):
                consumer.acquire_sparse_reads([(ref, [(15, 3)])])
            self.assertEqual(consumer.window_used, 0)
            consumer.close()
        self.assertFalse(self.native.calls)
        producer.close()

    def test_mixed_chunked_exact_and_sampled_references(self):
        page = bytes(range(256)) * 8
        with patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="576"):
            legacy = open_store(dict(self.config, integrity_mode="strict"))
            old = legacy.put("legacy", page)
        sampled = open_store(dict(self.config, integrity_mode="sample", integrity_sample_bps=5000))
        objects = {}
        for i in range(32):
            ref = sampled.put(f"mixed-{i}", page)
            objects[sampled.is_sampled(ref)] = ref
            if len(objects) == 2:
                break
        refs = [objects[False], old, objects[True]]
        self.assertEqual([sampled.sparse_read_granularity(r) for r in refs], [1, 576, 0])
        leases, stats = sampled.acquire_sparse_reads([(r, [(27, 4)]) for r in refs])
        with ExitStack() as stack:
            for lease in leases:
                stack.callback(lease.release)
            self.assertEqual([lease.view for lease in leases], [page[27:31], page[:576], page])
            self.assertEqual(stats["verified_bytes"], len(page) + 576)
            self.assertEqual((stats["exact_bytes"], stats["sparse_sampled_pages"]), (4, 1))
            self.assertEqual((stats["native_calls"], len(self.native.calls)), (2, 1))
        self.assertEqual(sampled.window_used, 0)
        legacy.close()
        sampled.close()

    def test_async_short_read_fences_reuse_and_closing(self):
        store = self.open(snapshot_keys=1)
        ref = store.put("pending", bytes(1024))
        entered, resume = threading.Event(), threading.Event()

        def short(*args):
            entered.set()
            self.assertTrue(resume.wait(5))
            return [[[2]]]

        self.native.get_into_ranges = short
        with patch.object(mooncake, "_quarantine", []) as isolated, ThreadPoolExecutor(1) as worker:
            job = worker.submit(store.acquire_sparse_reads, [(ref, [(34, 3)])])
            try:
                self.assertTrue(entered.wait(5))
                with self.assertRaises(BufferError):
                    store._reader.delete([ref.key])
                with self.assertRaises(BufferError):
                    store.close()
            finally:
                resume.set()
            with self.assertRaisesRegex(RuntimeError, "incomplete"):
                job.result()
            self.assertEqual(len(isolated[0][1].buffer), 3)
            with self.assertRaisesRegex(RuntimeError, "unavailable"):
                store.acquire_read(ref)
            self.assertFalse(self.native.closed)

    def test_short_allocation_rejected_before_submission(self):
        store = self.open()
        ref = store.put("short", bytes(1024))
        with patch.object(store._reader._pool, "acquire", return_value=SimpleNamespace(buffer=b"x", ptr=1)):
            with self.assertRaisesRegex(ValueError, "shorter"):
                store.acquire_sparse_reads([(ref, [(30, 32)])])
        self.assertFalse(self.native.calls)
        self.assertEqual(store.window_used, 0)
        store.close()

    def test_staged_c4_layout_against_page_baseline(self):
        outputs = set()
        for mode in ("strict", "standard"):
            report = compare(self.config, {}, {}, mode=mode, steps=4, warmup=1, pause_ms=0, snapshot_keys=4, rounds=1)
            cases = {r["policy"]: r for r in report["reports"]}
            self.assertEqual(cases["whole"]["sdk"]["materialized_bytes"], 8 * 37440)
            self.assertEqual(cases["auto8"]["sdk"]["materialized_bytes"], 8 * 37440)
            if mode == "standard":
                self.assertEqual(cases["exact"]["sdk"]["read_exact_bytes"], 8 * 9344)
                self.assertEqual(cases["exact"]["sdk"]["mooncake_snapshot_subset_hits"], 4)
                self.assertLess(cases["gap24"]["sdk"]["mooncake_range_fragments"],
                                cases["exact"]["sdk"]["mooncake_range_fragments"])
            else:
                self.assertEqual(cases["auto32"]["sdk"]["read_verified_bytes"], 8 * 9792)
            outputs.update(c["output_sha256"] for c in cases.values())
        self.assertEqual(len(outputs), 1)

    @skipUnless(_MASTER, "set MOONCAKE_TEST_MASTER to run the native TCP C4 comparison")
    def test_real_cross_client_exact_ranges(self):
        self.enterContext(patch.dict(sys.modules, mooncake=_real_mooncake))
        report = probe(Path(_MASTER), steps=4, warmup=1, pause_ms=0, rounds=1)
        self.assertEqual(report["status"], "VERIFIED")
