import os
import unittest
from unittest.mock import patch

from hisparse_onload import DrainError, PageTransfer, ReadPolicy, RowLayout, bridge
from hisparse_onload.batch_groups import gather_scoped
from .test_exact_reads import Packed, sdk


class StagedRanges(unittest.TestCase):
    def setUp(self):
        self.client = Packed()
        self.store = sdk.HiSparseStore(self.client, 64, profile=True, packed_intervals=True,
                                       integrity_mode="standard")
        self.requests = [self.store.private_request() for _ in range(4)]
        self.rows = RowLayout.linear(32, 1)
        self.dst = bytearray(16)
        self.refs = [r.put("data", bytes(range(32*i, 32*i+32))) for i, r in enumerate(self.requests)]
        for r in self.requests:
            self.addCleanup(r.close)

    def tx(self, acquire=4, submit=2, budget=8, entries=64, mode="exact", **flags):
        with patch.dict(os.environ, HISPARSE_SCOPED_READS="1", HISPARSE_PACK_READS="1",
                        HISPARSE_STAGED_ACQUIRE_PAGES=str(acquire), HISPARSE_STAGED_SUBMIT_PAGES=str(submit),
                        HISPARSE_STAGED_CACHE_BYTES=str(budget), HISPARSE_STAGED_CACHE_ENTRIES=str(entries), **flags):
            return PageTransfer(self.store, profile=True, read_policy=ReadPolicy(mode))

    def reads(self, tx, row=1):
        return [(tx.for_store(req.store), str(i), (ref, self.dst, self.rows, self.rows,
                                                  [(row, i), (row + 2, i+4)]))
                for i, (req, ref) in enumerate(zip(self.requests, self.refs))]

    def test_native_get_and_copy_width_are_independent(self):
        for a, b, native, submitted in ((2, 2, 2, 2), (4, 2, 1, 2), (4, 4, 1, 1), (1, 1, 4, 4)):
            with self.subTest(widths=(a, b)), patch("hisparse_onload.packed_reads.gather_packed",
                                                    return_value=None) as packed:
                tx = self.tx(a, b, 0)
                self.client.requests.clear()
                gather_scoped(self.reads(tx))
                self.assertEqual(self.dst[:8], bytes([1, 33, 65, 97, 3, 35, 67, 99]))
                self.assertEqual(len(self.client.requests), native)
                self.assertEqual(packed.call_count, submitted)
                self.assertEqual(tx.stats()["read_staged_submit_batches"], submitted)
                self.assertEqual(tx.stats()["read_staged_acquire_batches"], native)
                self.assertEqual(self.store.window_used, 0)

    def test_hot_identity_uses_version_scope_and_ranges(self):
        tx = self.tx()
        gather_scoped(self.reads(tx))
        self.dst[:] = bytes(len(self.dst))
        gather_scoped(self.reads(tx))
        self.assertEqual(self.dst[:8], bytes([1, 33, 65, 97, 3, 35, 67, 99]))
        self.assertEqual(tx.stats()["read_sparse_planned_bytes"], 8)
        self.assertEqual(tx.stats()["read_sparse_raw_cold_bytes"], 8)
        self.assertEqual(tx.stats()["read_staged_cache_hits"], 4)
        self.assertEqual(len(self.client.requests), 1)
        bad = self.reads(tx)
        bad[2] = (*bad[2][:2], bad[0][2])
        with self.assertRaises(ValueError):
            gather_scoped(bad)
        req = self.requests[0]
        req.discard(self.refs[0])
        self.assertEqual(req.put("data", bytes(range(32))), self.refs[0])
        gather_scoped(self.reads(tx))
        self.assertEqual(len(self.client.requests[-1]), 2)
        gather_scoped(self.reads(tx, 2))
        self.assertEqual(self.dst[:4], bytes([2, 34, 66, 98]))
        self.assertEqual(tx.stats()["read_staged_cache_peak_bytes"], 8)
        self.assertGreater(tx.stats()["read_staged_cache_evictions"], 0)
        tx.for_store(req.store).discard_host_cache()
        tx.clear_staged_cache()
        self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 0)
        self.assertEqual(self.store.window_used, 0)

    def test_second_touch_ignores_fanout_and_bounds_one_off_history(self):
        tx = self.tx(HISPARSE_STAGED_CACHE_ADMISSION_HITS="2", entries=4)
        first = self.reads(tx)[0]
        gather_scoped([first, first])
        self.assertEqual(tx.stats()["read_staged_cache_deferred_bytes"], 2)
        self.assertEqual(tx.stats()["read_staged_cache_entries"], 0)
        gather_scoped([first])
        self.assertEqual(tx.stats()["read_staged_cache_fill_bytes"], 2)
        gather_scoped([first])
        self.assertEqual(tx.stats()["read_staged_cache_hits"], 1)
        for row in range(4, 12):
            gather_scoped(self.reads(tx, row))
        self.assertEqual(tx.stats()["read_staged_cache_fill_bytes"], 2)
        self.assertEqual(len(tx.staged_cache.recent), 4)
        tx.clear_staged_cache()
        self.assertFalse(tx.staged_cache.recent)
        with self.assertRaises(ValueError):
            self.tx(budget=0, HISPARSE_STAGED_CACHE_ADMISSION_HITS="2")

    def test_window_split_recounts_only_successful_reads(self):
        tx = self.tx(budget=128, mode="page")
        gather_scoped(self.reads(tx))
        self.assertEqual(tx.stats()["read_scoped_window_splits"], 1)
        self.assertEqual(tx.stats()["read_staged_cache_misses"], 4)
        gather_scoped(self.reads(tx))
        self.assertEqual(tx.stats()["read_staged_cache_hit_bytes"], 128)
        self.assertEqual(self.store.window_used, 0)

    def test_mixed_hit_and_bad_cold_read_release_all_guards(self):
        tx = self.tx(entries=2)
        gather_scoped(self.reads(tx))
        self.assertEqual(tx.stats()["read_staged_cache_entries"], 2)
        self.store._reader.bad_call = 2
        self.dst[:] = bytes(len(self.dst))
        with self.assertRaises((ValueError, RuntimeError)):
            gather_scoped(self.reads(tx))
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.dst, bytes(len(self.dst)))
        self.assertEqual(tx.stats()["read_staged_cache_fill_bytes"], 8)
        for req, ref in zip(self.requests, self.refs):
            req.discard(ref)

    def test_unknown_completion_keeps_only_submitted_hits_charged_through_clear(self):
        tx = self.tx()
        gather_scoped(self.reads(tx))
        with patch.object(bridge, "_quarantined", []) as held, patch(
                "hisparse_onload.packed_reads.gather_packed", side_effect=DrainError("lost fence")):
            with self.assertRaisesRegex(DrainError, "lost fence"):
                gather_scoped(self.reads(tx))
            tx.clear_staged_cache()
            self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 4)
            self.assertEqual(tx.stats()["read_staged_cache_entries"], 2)
            with self.assertRaises(BufferError):
                self.requests[0].discard(self.refs[0])
            self.requests[3].discard(self.refs[3])
            for lease in held[0]:
                lease.release()
        self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 0)

    def test_ordinary_scope_fallback_and_configuration_guards(self):
        with patch.object(self.store, "acquire_scoped_sparse_reads", None):
            tx = self.tx()
            self.assertFalse(tx.scoped_reads)
            gather_scoped(self.reads(tx))
            self.assertEqual(len(self.client.requests), 4)
        for flags in [dict(acquire=1, submit=2), dict(acquire=10001), dict(entries=0), dict(budget=-1),
                      dict(HISPARSE_BATCH_ACQUIRE="0")]:
            with self.assertRaises(ValueError):
                self.tx(**flags)

    def test_decode_replay_preserves_attention_and_retires_private_cache(self):
        from .replay_kv import KVShape, ReplayKV
        from .replay_workload import ReplaySpec, run_replay

        spec = ReplaySpec(requests=4, steps=4, context_rows=32, layers=2, topk=4, hot_rows=8,
                          pattern="controlled", miss_count=2)
        results = []
        for enabled in (0, 1):
            store = sdk.HiSparseStore(Packed(), 65536, profile=True, packed_intervals=True,
                                      integrity_mode="standard")
            with patch.dict(os.environ, HISPARSE_SCOPED_READS=str(enabled), HISPARSE_BATCH_ACQUIRE="1",
                            HISPARSE_READ_POLICY="exact", HISPARSE_STAGED_CACHE_BYTES=str(enabled * 4096),
                            HISPARSE_STAGED_ACQUIRE_PAGES="28", HISPARSE_STAGED_SUBMIT_PAGES="2"):
                data = ReplayKV(KVShape(8, 1, 4, layout="split-kv"), context_rows=32, layers=2,
                                hot_rows=8, store=store, io_workers=1)
                try:
                    report = run_replay(spec, data, max_active=4, batch_size=4)
                finally:
                    data.close()
            stats = data.stats()
            self.assertEqual(stats["verified_attention_outputs"], 32)
            self.assertEqual(store.window_used, 0)
            results.append((report["trace_id"], report["batch_schedule_id"], stats["selected_onload_bytes"]))
            if enabled:
                self.assertGreater(stats["transfer"]["read_staged_cache_peak_bytes"], 0)
                self.assertEqual(stats["transfer"]["read_staged_cache_used_bytes"], 0)
                self.assertEqual(stats["transfer"]["read_scoped_batches"], 8)
        self.assertEqual(*results)

    def test_empty_selection_and_oversized_cache_bypass(self):
        tx = self.tx(budget=1)
        first, *others = self.reads(tx)
        gather_scoped([(*first[:2], (*first[2][:4], [])), *others])
        self.assertEqual(tx.stats()["read_staged_cache_entries"], 0)
        self.assertEqual(tx.stats()["read_staged_cache_misses"], 3)
        self.assertEqual(len(self.client.requests[0]), 6)
        self.assertEqual(self.store.window_used, 0)
