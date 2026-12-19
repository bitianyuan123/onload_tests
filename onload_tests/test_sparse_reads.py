"""Staged byte-address equivalence, admission and trial evidence."""

import os
import random
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout, Segment
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.layout import CompactSource, compile_spans
from hisparse_onload.packed_reads import _plan
from hisparse_onload.sparse_reads import RangeMap, acquire_staged, choose_ranges, share_ranges
from hisparse_onload.testing import Buffer, NativeKVFixture, load_test_sdk
from . import residency_counters as counters, residency_matched as matched


class IntervalFixture(NativeKVFixture):
    def __init__(self):
        super().__init__()
        self.calls = []
        self.enabled = True
        self.corrupt = None

    def supports_read_intervals(self):
        return self.enabled

    def read_intervals(self, requests):
        self.calls.append(requests)
        return [Buffer(bytes(n) if key == self.corrupt else self.objects[key][start:start+n])
                for key, start, n in requests]


class StagedReads(unittest.TestCase):
    def setUp(self):
        self.kv = IntervalFixture()
        self.store = load_test_sdk().HiSparseStore(self.kv, 4096, sparse_chunk_bytes=4, profile=True)
        self.src = RowLayout.linear(64, 4)
        self.dst = bytearray([255] * 256)
        self.tx = PageTransfer(self.store, profile=True, read_policy=ReadPolicy("sparse"))
        self.refs = [self.store.put(f"p{i}", bytes(j ^ i for j in range(256))) for i in (0, 1)]

    def tearDown(self):
        self.assertEqual(self.store.window_used, 0)

    def item(self, page, pairs):
        return self.refs[page], self.dst, self.src, self.src, pairs

    def packed(self):
        self.kv.packed_intervals = True
        read = self.kv.read_intervals

        class Result(list):
            def compact_view(self, start, count):
                return b"".join(bytes(x.immutable_data()) for x in self[start:start+count])

        self.kv.read_intervals = lambda requests: Result(read(requests))
        self.tx.read_policy = ReadPolicy("sparse", share_ranges=True)

    def test_shared_page_joins_one_physical_read_with_disjoint_destinations(self):
        self.packed()
        a, b = self.refs
        self.tx.gather_batch([self.item(0, [(1, 0), (7, 1)]), self.item(0, [(7, 2), (15, 3)]),
                              self.item(1, [(1, 4)])])
        self.assertEqual(self.kv.calls, [[(a.key, 4, 4), (a.key, 28, 4), (a.key, 60, 4), (b.key, 4, 4)]])
        self.assertEqual(self.dst[:16], b"".join(bytes(range(i, i+4)) for i in (4, 28, 28, 60)))
        self.assertEqual(self.dst[16:20], self.kv.objects[b.key][4:8])
        self.assertEqual(self.dst[20:], bytes([255])*236)
        self.assertEqual(self.store.profile_snapshot()["read_joined_refs"], 1)
        self.assertEqual(self.store.profile_snapshot()["materialized_bytes"], 16)

    def test_shared_corruption_stops_entire_batch(self):
        self.packed()
        self.kv.corrupt = self.refs[0].key
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.tx.gather_batch([self.item(0, [(1, 0)]), self.item(0, [(12, 3)])])
        self.assertEqual(self.dst, bytes([255])*256)

    def test_union_respects_receipt_budget_and_policy(self):
        self.packed()
        a = self.refs[0]
        original = [(a, ((0, 4),)), (a, ((8, 4),))]
        for policy, cap in ((ReadPolicy("sparse"), None), (self.tx.read_policy, 3),
                            (ReadPolicy("auto", sge_cost_bytes=170, share_ranges=True), 4),
                            (ReadPolicy("sparse", max_ranges=1, share_ranges=True), None)):
            requests = original.copy()
            share_ranges(self.store, requests, policy, max_spans=cap)
            self.assertEqual(requests, original)
        requests = original.copy()
        share_ranges(self.store, requests, self.tx.read_policy, max_spans=4)
        self.assertEqual(requests, [(a, ((0, 4), (8, 4)))]*2)
        with patch.dict(os.environ, HISPARSE_SHARE_RANGES="bad"), self.assertRaises(ValueError):
            ReadPolicy.from_env()

    def test_compact_cross_page_permuted_and_repeated_rows(self):
        self.tx.gather_batch([self.item(0, [(42, 1), (17, 7), (3, 0), (17, 2)]), self.item(1, [(6, 3)])])
        a, b = self.refs
        self.assertEqual(self.kv.calls, [[(a.key, 12, 4), (a.key, 68, 4), (a.key, 168, 4), (b.key, 24, 4)]])
        expected = bytearray([255] * len(self.dst))
        for token, slot in ((3, 0), (42, 1), (17, 7), (17, 2), (70, 3)):
            page, i = divmod(token, 64)
            expected[slot*4:slot*4+4] = self.kv.objects[self.refs[page].key][i*4:i*4+4]
        self.assertEqual(self.dst, expected)
        tx = self.tx.stats()
        row = counters.metrics(dict(transfer=tx, sdk=self.store.profile_snapshot()), {"HISPARSE_READ_POLICY": 1})
        self.assertEqual((row["read_sparse_pages"], row["read_sparse_ranges"], row["read_sparse_bytes"],
                          row["read_sparse_saved_bytes"], row["read_sparse_pack_bytes"]), (2, 4, 16, 496, 12))
        self.assertEqual(tx["read_selected_bytes"], 20)
        self.assertEqual(row["materialized_bytes"], 16)
        with self.assertRaisesRegex(ValueError, "accounting"):
            counters.metrics(dict(transfer=tx), {"HISPARSE_READ_POLICY": 2})

    def test_different_strides_two_planes_and_last_short_chunk(self):
        src = RowLayout(8, 95, (Segment(0, 8, 5), Segment(64, 4, 3)))
        dst = RowLayout(8, 64, (Segment(0, 8, 5), Segment(5, 8, 3)))
        ref = self.store.put("planes", bytes(range(95)))
        self.tx.gather(ref, self.dst, src, dst, [(7, 0), (2, 6)])
        self.assertEqual(self.dst[:8], bytes([56, 57, 58, 59, 60, 92, 93, 94]))
        self.assertEqual(self.dst[48:56], bytes([16, 17, 18, 19, 20, 72, 73, 74]))
        self.assertEqual(self.kv.calls[0][-1], (ref.key, 92, 3))

    def test_pack_plan_remaps_before_dma(self):
        leases, mapped = acquire_staged(self.tx, [self.item(0, [(42, 0), (1, 1)])], ())
        with leases[0]:
            plan = _plan(leases, mapped, len(self.dst), 256)
            self.assertEqual(plan.pages[0][1].tolist(), [[4, 0, 4], [0, 4, 4]])
            self.assertEqual(plan.payload, 8)

    def test_bad_second_object_cannot_scatter_first(self):
        self.kv.corrupt = self.refs[1].key
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.tx.gather_batch([self.item(0, [(3, 0)]), self.item(1, [(4, 2)])])
        self.assertEqual(self.dst, bytes([255] * 256))
        self.assertEqual(len(self.kv.calls), 1)
        self.assertFalse(self.tx.stats().get("read_pages"))

    def test_wrong_lease_coverage_releases_all_before_copy(self):
        acquire = self.store.acquire_sparse_reads
        def malformed(items):
            leases, stats = acquire(items)
            leases[-1].ranges = ((0, 4),)
            return leases, stats
        with patch.object(self.store, "acquire_sparse_reads", malformed), self.assertRaisesRegex(ValueError, "coverage"):
            self.tx.gather_batch([self.item(0, [(3, 0)]), self.item(1, [(4, 2)])])
        self.assertEqual(self.dst, bytes([255] * 256))

    def test_empty_and_invalid_plan_do_not_read(self):
        self.tx.gather(*self.item(0, []))
        with self.assertRaises(ValueError):
            self.tx.gather_batch([self.item(0, [(2, 1)]), self.item(1, [(64, 1)])])
        self.assertFalse(self.kv.calls)

    def test_unavailable_native_preserves_whole_object_verification(self):
        self.kv.enabled = False
        self.tx.gather(*self.item(0, [(42, 3)]))
        self.assertEqual(self.dst[12:16], bytes(range(168, 172)))
        self.assertEqual(self.tx.stats()["read_sparse_fallback_pages"], 1)
        self.assertFalse(self.kv.calls)

    def test_worker_promotion_is_one_shot_bounded_and_does_not_cache_addresses(self):
        with patch.dict(os.environ, HISPARSE_READ_PROMOTE_RANGES="2", HISPARSE_READ_PROMOTE_BUDGET_BYTES="256",
                        HISPARSE_READ_TRACK_PAGES="2"):
            tx = PageTransfer(self.store, profile=True, read_policy=ReadPolicy("auto"))
            with self.assertRaisesRegex(ValueError, "promotion"):
                PageTransfer(self.store, read_policy=ReadPolicy("page"))
        for p in (0, 1):
            for j in range(6):
                tx.gather(*self.item(p, [(j, 0)]))
                self.assertEqual(self.dst[:4], bytes(v ^ p for v in range(4*j, 4*j+4)))
        self.assertEqual(len(self.kv.calls), 11)
        self.assertEqual(tx.stats()["read_sparse_promoted_pages"], 1)
        self.assertEqual(tx.stats()["read_sparse_promoted_bytes"], 256)
        self.assertEqual(tx.range_history.remaining, 0)
        self.assertEqual(len(tx.range_history.recent), 2)
        self.assertEqual(tx.stats()["read_selected_bytes"], 48)

    def test_hot_admission_never_publishes_a_fragment(self):
        cache = HostPageCache(256, pin_memory=False)
        self.addCleanup(cache.close)
        tx = PageTransfer(self.store, host_cache=cache, admission_hits=2, profile=True,
                          read_policy=ReadPolicy("auto"), group_lookahead=False)
        for i in (3, 18, 63):
            tx.gather_batch([self.item(0, [(i, 0)])])
            self.assertEqual(self.dst[:4], bytes(range(i*4, i*4+4)))
        self.assertEqual(len(self.kv.calls), 1)
        self.assertEqual(tx.stats()["read_sparse_admit_pages"], 1)
        self.assertEqual(tx.stats()["read_host_cache_pages"], 1)

    def test_growing_history_five_storage_layouts(self):
        from .growing_replay import GrowingHistory
        from .replay_kv import KVShape
        from .replay_workload import ReplaySpec, run_replay

        spec = ReplaySpec(requests=4, steps=20, layers=2, context_rows=512, topk=8, hot_rows=16,
                          pattern="hotspot", hotspot_fraction=.9, seed=2026)
        traces = set()
        for layout in ("linear", "split-kv", "head-major", "plane-major", "padded"):
            sizes = {}
            for mode in ("page", "sparse", "auto"):
                store = load_test_sdk().HiSparseStore(IntervalFixture(), 1 << 20, profile=True,
                                                       sparse_chunk_bytes=128 if layout == "split-kv" else 256)
                with patch.dict(os.environ, HISPARSE_READ_POLICY=mode, HISPARSE_PRIVATE_TAIL_BYTES=str(1 << 18)):
                    data = GrowingHistory(KVShape(16, 2, 32, "float16", layout), context_rows=512, decode_steps=20,
                                          layers=2, hot_rows=16, store=store, verify=True, warmup_steps=2)
                    try:
                        run = run_replay(spec, data, max_active=4, batch_size=4)
                    finally:
                        data.close()
                stats = data.stats()
                self.assertEqual(store.window_used, 0)
                self.assertEqual(stats["verified_attention_outputs"], 160)
                self.assertEqual(stats["verified_decode_rows"], 160)
                self.assertEqual(stats["decode_commits"], 16 if layout == "split-kv" else 8)
                traces.add((run["trace_id"], run["batch_schedule_id"], stats["selected_onload_bytes"]))
                sizes[mode] = stats["sdk"]["materialized_bytes"]
                if mode != "page":
                    self.assertGreater(stats["cache_phases"]["later"]["read_sparse_pages"], 0)
                self.assertEqual(sizes[mode] + stats["transfer"].get("read_sparse_saved_bytes", 0), sizes["page"])
            self.assertLess(max(sizes["sparse"], sizes["auto"]), sizes["page"])
        self.assertEqual(len(traces), 1)

    def test_auto_mixed_pages_differential_replay(self):
        rng = random.Random(2026)
        tx = PageTransfer(self.store, read_policy=ReadPolicy("auto", max_ranges=4, range_cost_bytes=4),
                          profile=True)
        for step in range(80):
            expected = bytearray(self.dst)
            groups = []
            for page, count in enumerate((1 + step % 5, 32)):
                rows = rng.sample(range(64), count)
                pairs = [(row, page * 32 + idx) for idx, row in enumerate(rows)]
                for i, j in pairs:
                    expected[j*4:j*4+4] = bytes(v ^ page for v in range(i*4, i*4+4))
                groups.append(self.item(page, pairs))
            tx.gather_batch(groups)
            self.assertEqual(self.dst, expected)
        self.assertEqual(tx.stats()["read_sparse_auto_pages"], 160)
        self.assertEqual(tx.stats()["read_sparse_pages"], 80)


class RangeDecisions(unittest.TestCase):
    def test_same_payload_with_sparse_scales_and_index_budget(self):
        from .sparse_layouts import measure
        page = measure("c4-run", "page", chunk=0)
        compact = measure("c4-run", "auto")
        bounded = measure("c4-run", "auto", bps=100, cost=4096)
        distant = measure("c4-strided", "auto")
        self.assertEqual((page["selected_bytes"], page["materialized_bytes"]), (9344, 37440))
        self.assertEqual((bounded["actual_chunk"], bounded["table_base64_bytes"]), (9216, 216))
        self.assertLess(bounded["record_bytes"], compact["record_bytes"])
        self.assertEqual(bounded["materialized_bytes"], 9792)
        self.assertEqual(compact["materialized_bytes"], 9792)
        self.assertEqual(distant["materialized_bytes"], page["materialized_bytes"])
        linear = measure("linear", "page")
        self.assertEqual(linear["read_amplification"], 32)
        self.assertEqual(measure("linear", "sparse")["read_amplification"], 1)
        self.assertEqual(measure("linear", "auto", bps=100)["read_amplification"], 4)

    def test_holes_and_contiguous_coverage(self):
        mapping = RangeMap([(8, 2), (10, 2), (22, 3)], 7, 32)
        self.assertEqual(mapping.offset(9, 3), 1)
        self.assertEqual(mapping.offset(23, 2), 5)
        for row in ((3, 1), (11, 2), (25, 1), (0, -1)):
            with self.assertRaises(ValueError):
                mapping.offset(*row)
        for ranges in ([(8, 3), (9, 4)], [(31, 7)], [(0, 1)]):
            with self.assertRaises(ValueError):
                RangeMap(ranges, 7, 32)
        bogus = SimpleNamespace(packed_size=4, logical_size=32, offset=lambda *args: 3)
        layout = RowLayout.linear(8, 4)
        with self.assertRaisesRegex(ValueError, "compact span"):
            compile_spans(CompactSource(layout, bogus), layout, [(1, 0)], 4, 32)

    def test_cost_and_peak_budget_and_closest_gaps(self):
        ref = SimpleNamespace(size=128)
        store = SimpleNamespace(window_bytes=256)
        ranges = [(2, 2), (18, 1), (98, 6)]
        def choose(**kw):
            return choose_ranges(store, ref, ranges, ReadPolicy("auto", **kw), granularity=8)
        self.assertEqual(choose(max_ranges=2), ((0, 24), (96, 8)))
        self.assertEqual(choose(range_cost_bytes=8), ((0, 24), (96, 8)))
        self.assertEqual(choose(range_cost_bytes=64), ((0, 128),))
        self.assertEqual(choose(fixed_cost_bytes=96), ((0, 128),))
        self.assertEqual(choose(max_percent=18), ((0, 128),))
        self.assertEqual(choose(max_ranges=1), ((0, 128),))
        self.assertEqual(choose_ranges(store, ref, ranges, ReadPolicy("sparse"), admit=True), ((0, 128),))
        store.window_bytes = 47
        self.assertEqual(choose(), ((0, 128),))
        store.packed_intervals = True
        self.assertEqual(choose(range_cost_bytes=64), ((0, 8), (16, 8), (96, 8)))
        self.assertEqual(choose(sge_cost_bytes=8), ((0, 24), (96, 8)))
        self.assertEqual(choose(sge_cost_bytes=64), ((0, 128),))

    def test_policy_configuration_and_trial_gates(self):
        with patch.dict(os.environ, {"HISPARSE_READ_POLICY": "2", "HISPARSE_READ_MAX_PERCENT": "35"}):
            self.assertEqual(ReadPolicy.from_env(), ReadPolicy("auto", max_percent=35))
        env = dict(HISPARSE_SPARSE_CHUNK_BYTES=256, HISPARSE_READ_POLICY=2)
        p = matched.plan(shared_policy=dict(env=env))
        self.assertEqual(p["policies"]["staged"]["env"]["HISPARSE_READ_POLICY"], 2)
        for name, invalid in (("SPARSE_CHUNK_BYTES", 1 << 63), ("SPARSE_CHUNK_BYTES", 4096), ("READ_POLICY", 4),
                              ("CHUNK_INDEX_MAX_BPS", 10001), ("READ_MAX_PERCENT", 101), ("READ_MAX_RANGES", 0), ("SCOPED_READS", 1)):
            with self.assertRaises(ValueError):
                matched.plan(shared_policy=dict(env={**env, "HISPARSE_" + name: invalid}))
        rows = [dict(samples=1000, read_sparse_fallback_pages=2)] * 3
        reasons, _ = matched._assess(p, {"trials": {"staged": rows}}, "path", 5)
        with self.assertRaisesRegex(ValueError, "owner metadata"):
            counters.metrics({"transfer": {"read_rh2d_pages": 2}}, {"HISPARSE_REQUIRE_OWNER_METADATA": 1})
        self.assertIn("no_verified_sparse_read", reasons)
        self.assertIn("unmeasured_or_fallback_read", reasons)
