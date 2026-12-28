"""Trace, offset, release, timing and counter checks. No transport or hardware is required."""

import gc
import hashlib
import os
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np

from row_decode import (
    LAYOUTS, SHAPES, Lifecycle, access_spec, check, check_binding, check_lifecycle, check_pair, check_sdk,
    grouped_plan, interleave, materialize, measure, packed_bytes, prepare, retire, row_indexes, trace,
)
from shared_decode import payload, plan_step, role
from replay_gc import ReplayGC, coincidence, policy


class Rows(unittest.TestCase):
    def test_true_packed_bytes_and_repeated_destinations(self):
        source = np.frombuffer(b"".join(payload(1, i) for i in range(64)), np.uint8).reshape(64, -1)
        packed = interleave(source)
        self.assertEqual(packed.shape, (64, 37376))
        self.assertEqual(packed.tobytes(), b"".join(payload(1, i, "interleaved") for i in range(64)))
        lease = SimpleNamespace(view=memoryview(b"abcd"), spans=np.array([[0, 2, 2], [0, 0, 2], [2, 4, 2]], np.int64))
        self.assertEqual(packed_bytes(lease, 6, 4), b"ababcd")
        lease.spans[0, 0] = 1
        with self.assertRaisesRegex(RuntimeError, "invalid source"):
            packed_bytes(lease, 6, 4)

    def test_explicit_gap_must_match_bytes_offsets_and_nonoverlapping_spans(self):
        lease = SimpleNamespace(view=memoryview(b"ab12cd"), spans=np.array(
            [[0, 2, 2], [0, 0, 2], [4, 4, 2]], np.int64))
        with self.assertRaisesRegex(RuntimeError, "payload"):
            packed_bytes(lease, 6, 4)
        self.assertEqual(packed_bytes(lease, 6, 4, extra=[(2, b"12")]), b"ababcd")
        for extra in ([(3, b"12")], [(0, b"ab")], [(2, b"13")], [(2, b"12"), (4, b"cd")]):
            with self.assertRaises(RuntimeError):
                packed_bytes(lease, 6, 4, extra=extra)
        lease.spans[-1, 0] = 2
        with self.assertRaises(RuntimeError):
            packed_bytes(lease, 6, 4, extra=[(2, b"12")])

    def test_cpu_pd_writes_and_grouped_overlap(self):
        from hisparse_onload.testing import load_test_sdk
        from test_adaptive_decode import Endpoint, LocalEndpoint
        sdk = load_test_sdk()
        if not hasattr(sdk, "PageSlice"):
            self.skipTest("P/D write replay requires the matching DataSystem Python SDK")
        opts = dict(integrity_mode="standard", native_read_mode="worker", extent_pages=64,
                    request_index_format="compact", profile=True)
        hashes = set()
        for layout in LAYOUTS:
            objects = {}
            with patch.dict(os.environ, HISPARSE_NATIVE_READ_GROUPS="1", HISPARSE_NATIVE_READ_SHARD_BYTES="0"):
                p = sdk.HiSparseStore(LocalEndpoint(objects), 8 << 20, **opts)
                d = sdk.HiSparseStore(Endpoint(objects, "deep"), 8 << 20, native_read_prebind="all", **opts)
                args = SimpleNamespace(requests=4, pages=128, mode="worker", layout=layout)
                life = Lifecycle()
                sources = prepare(p, d, args, lambda *_: None, layout=layout, recorder=life)
                local, _ = materialize(sources, 128, "local")
                for pattern in ("hot", "contiguous", "mixed"):
                    rows, expected = trace(128, 4, 64, 15, pattern)
                    access = access_spec(rows, layout)
                    before = d.profile_snapshot()
                    _, raw = measure(d, "grouped", local, rows, True, layout=layout, access=access)
                    self.assertEqual(raw, expected)
                    stats = {k: v - before.get(k, 0) for k, v in d.profile_snapshot().items()}
                    check_sdk("grouped", "worker", 4, 64, stats, access=access)
                life.call("retire", retire, p, d, sources)
                self.assertFalse(objects)
                record = life.summary(args)
                info = dict(**vars(args), lifecycle=record, page_bytes=LAYOUTS[layout][1])
                check_lifecycle(info)
                self.assertEqual(record["calls"].get("repack", 0), 8 if layout == "interleaved" else 0)
                hashes.add(record["input_sha256"])
                with patch.dict(record, write_ns=record["write_ns"] + 1), self.assertRaisesRegex(RuntimeError, "timing"):
                    check_lifecycle(info)
                with patch.dict(record["calls"], ack=3), self.assertRaisesRegex(RuntimeError, "P/D transfer"):
                    check_lifecycle(info)
        self.assertEqual(len(hashes), 1)

    def test_pattern_reconstruction_and_dynamic_planes(self):
        rows, _ = trace(128, 4, 64, 15, "hot")
        spec = access_spec(rows, "interleaved")
        self.assertEqual((spec["requested_rows"], spec["unique_rows"], spec["intervals"]), (256, 64, 64))
        self.assertTrue(spec["plane_eligible"])
        rows, _ = trace(128, 4, 64, 15, "contiguous")
        contiguous = access_spec(rows, "interleaved")
        self.assertFalse(contiguous["plane_eligible"])
        self.assertLessEqual(contiguous["intervals"], 8)
        cross = np.array([(0, 4095, 0), (0, 4096, 1), (1, 4095, 2), (0, 4095, 3)])
        self.assertEqual(access_spec(cross, "interleaved")["intervals"], 3)
        self.assertEqual(access_spec(cross, "c4")["intervals"], 6)
        inputs, outputs, samples = hashlib.sha256(), hashlib.sha256(), []
        for step, (n, count) in enumerate(SHAPES * 4):
            rows, expected = trace(128, n, count, step + 12, "mixed")
            inputs.update(rows)
            outputs.update(expected)
            samples.append(dict(row_input_sha256=hashlib.sha256(rows).hexdigest(),
                                access=access_spec(rows, "interleaved")))
        self.assertEqual([s["access"]["plane_eligible"] for s in samples[3::6]], [False, False, True, False])
        info = dict(warmup=12, pages=128, requests=4, layout="interleaved", pattern="mixed",
                    inputs=inputs.hexdigest(), digest=outputs.hexdigest())
        check_binding(info, samples)
        with patch.dict(samples[3]["access"], unique_rows=256), self.assertRaisesRegex(RuntimeError, "step differs"):
            check_binding(info, samples)
        with patch.dict(info, digest="altered"), self.assertRaisesRegex(RuntimeError, "logical input"):
            check_binding(info, samples)

    def test_same_trace_and_grouped_plan_as_adaptive(self):
        sources = [(slot, {role(i): i for i in range(128)}, None) for slot in range(4)]
        local, _ = materialize(sources, 128, "local")
        for step, (n, misses) in enumerate(SHAPES, 12):
            rows, expected = trace(128, n, misses, step)
            plans, original = plan_step(SimpleNamespace(pages=128, rows=misses), sources[:n], step)
            self.assertEqual(b"".join(original), expected)
            self.assertEqual(rows.dtype, np.int64)
            self.assertEqual(rows.shape, (n * misses, 3))
            expected_plan = [item for plan in plans for item in plan]
            self.assertEqual(grouped_plan(sources, rows, False), expected_plan)
            self.assertEqual(grouped_plan(local, rows, True), expected_plan)

    def test_storage_layout_preserves_logical_rows_and_intervals(self):
        for layout, (height, size, segments) in LAYOUTS.items():
            page = payload(3, 19, layout)
            self.assertEqual(len(page), size)
            original = payload(3, 19, "c4")
            for i in range(height):
                raw = b"".join(page[start + i * stride:start + i * stride + length]
                               for start, stride, length in segments)
                self.assertEqual(raw, original[i * 576:i * 576 + 576] + original[36864 + i * 8:36872 + i * 8])
            # The joint period of six shapes and 128 page offsets includes crossing Extent boundaries.
            for step in range(384):
                n, misses = SHAPES[step % len(SHAPES)]
                rows, _ = trace(128, n, misses, step)
                ranges = []
                for slot, logical, _ in rows.tolist():
                    page_id, row = divmod(logical, height)
                    parent, index = divmod(page_id, 64)
                    for start, stride, length in segments:
                        offset = index * size + start + stride * row
                        ranges.append((slot, parent, offset, offset + length))
                prev, count = None, 0
                for slot, parent, start, end in sorted(ranges):
                    count += (slot, parent, start) != prev
                    prev = slot, parent, end
                self.assertEqual(count, n * misses * (1 if layout == "interleaved" else 2))

    def test_interleaved_policy_checks_actual_segments_without_fixing_wr_count(self):
        args = SimpleNamespace(mode="client", arm="indexed", profile=False, table="local", layout="interleaved",
                               page_bytes=37376, depth=1, chain=8, issuer_trace=False, compact_plan=True,
                               check_compact_plan=True, dst_sge=2, planes=False)
        sdk = dict(read_index_batches=1, read_native_row_batches=1, read_index_bytes=2336, read_index_scopes=4,
                   read_index_keys=4, read_index_pages=4, read_index_misses=4, read_index_intervals=4,
                   read_native_client_calls=1, read_native_ns=20)
        native = dict(batches=1, intervals=4, bytes=2336, wrs=5, completed=5, dst_sges=5, compact_plan_keys=4,
                      compact_plan_batches=1, compact_plan_ranges=4)
        sample = dict(step=1, requests=4, rows=1, table="local", bytes=2336, layout="interleaved", cap=1, chain=8,
                      peak_chains=1, peak_rails=1, calls=1, sdk=sdk, native=native, wall_ns=40, plan_ns=0, acquire_ns=40,
                      release_ns=2, wall_plus_release_ns=42, cpu_plus_release_ns=20, cpu_ns=18, release_cpu_ns=2)
        check(args, sample)
        args.planes = True
        with self.assertRaisesRegex(RuntimeError, "destination plan"):
            check(args, sample)
        native.update(c4_plane_batches=1, dst_sges=10)
        check(args, sample)
        for target, updates in ((sample, dict(cap=4, chain=16, layout="c4")),
                                (native, dict(intervals=8, dst_sges=5, bytes=37376, compact_plan_ranges=8))):
            for key, value in updates.items():
                with patch.dict(target, {key: value}), self.assertRaises(RuntimeError):
                    check(args, sample)

    def test_local_table_expands_once_and_preserves_scope(self):
        scope, ticket, ref = object(), object(), object()
        table = Mock()
        table.__getitem__ = Mock(return_value=ref)
        sources = [(scope, table, ticket)]
        compact, first = materialize(sources, 1, "compact")
        self.assertIs(compact, sources)
        self.assertEqual(sum(first.values()), 0)
        table.__getitem__.assert_not_called()
        with patch("row_decode.now", side_effect=[10, 17]), patch("row_decode.cpu", side_effect=[20, 24]):
            local, info = materialize(sources, 1, "local")
        self.assertEqual(local, [(scope, (ref,), ticket)])
        self.assertEqual((info["materialize_ns"], info["materialize_cpu_ns"], info["materialized_pages"]), (7, 4, 1))
        self.assertGreater(info["materialized_shallow_bytes"], 0)
        reader = Mock()
        rows, raw = trace(128, 1, 1, 0)
        reader.select_native_rows.return_value.pages = [(0, 0, 1, 0)]
        reader.acquire_native_rows.return_value = Mock(view=memoryview(raw), spans=np.array([[0, 0, 584]], np.int64))
        with patch("row_decode.role", side_effect=AssertionError("compact lookup on hot path")):
            for _ in range(2):
                self.assertEqual(grouped_plan(local, rows, True)[0][:2], (scope, ref))
                self.assertEqual(measure(reader, "native_rows", local, rows, True)[1], raw)
                self.assertEqual(reader.acquire_native_rows.call_args.args[1], [(scope, ref)])
        table.__getitem__.assert_called_once_with(role(0))

    def test_index_is_installed_once_and_cleared_after_last_release(self):
        d, owner, ref = Mock(), object(), object()
        scope = [(owner, (ref,), None)]
        index = d.new_row_index.return_value
        index.set.return_value = True
        index.storage_bytes = 48
        rows, raw = trace(128, 1, 1, 0)
        lease = Mock(view=memoryview(raw), spans=np.array([[0, 0, 584]], np.int64))
        d.acquire_indexed_rows.return_value = lease
        with row_indexes(d, "indexed", scope) as (indexes, stats):
            self.assertEqual(indexes, [{0: index}])
            self.assertEqual(stats["indexed_pages"], 1)
            self.assertEqual(stats["index_chunk_bytes"], 48)
            for _ in range(2):
                sample, actual = measure(d, "indexed", scope, rows, True, indexes)
                self.assertEqual(actual, raw)
                self.assertEqual(sample["plan_ns"], 0)
                args = d.acquire_indexed_rows.call_args.args
                self.assertIs(args[0], rows)
                self.assertIs(args[1], indexes)
                self.assertEqual(args[-2:], ([584], 1))
            d.select_native_rows.assert_not_called()
            d.acquire_native_rows.assert_not_called()
            d.new_row_index.assert_called_once_with(64)
            index.set.assert_called_once_with(0, owner, ref, (1 << 64) - 1)
            index.flush.assert_called_once()
            self.assertEqual(lease.release.call_count, 2)
            index.clear.assert_not_called()
        index.clear.assert_called_once()
        self.assertEqual(indexes, [{}])

    def test_index_decline_and_partial_install_do_not_reuse_scopes(self):
        d = Mock()
        with self.assertRaisesRegex(RuntimeError, "local page tables"):
            with row_indexes(d, "indexed", [(object(), {}, None)]):
                self.fail("accepted compact table")
        first, second = Mock(), Mock()
        first.set.return_value = True
        second.set.side_effect = RuntimeError("invalid grant")
        d.new_row_index.side_effect = [first, second]
        with self.assertRaisesRegex(RuntimeError, "invalid grant"):
            with row_indexes(d, "indexed", [(object(), (object(),), None)] * 2):
                self.fail("accepted partial index")
        first.clear.assert_called_once()
        second.clear.assert_called_once()
        d.acquire_indexed_rows.return_value = None
        with self.assertRaisesRegex(RuntimeError, "declined"):
            measure(d, "indexed", [], trace(128, 1, 1, 0)[0], True, [{0: first}])
        d.acquire_native_rows.assert_not_called()

    def test_index_counter_proof_is_separate_from_native_rows(self):
        sdk = dict(read_native_row_batches=1, read_index_batches=1, read_index_bytes=584, read_index_keys=1,
                   read_index_pages=1, read_index_misses=1, read_index_intervals=2, read_index_scopes=1,
                   read_native_worker_calls=1, read_native_ns=1)
        check_sdk("indexed", "worker", 1, 1, sdk)
        with self.assertRaisesRegex(RuntimeError, "fell back"):
            check_sdk("native_rows", "worker", 1, 1, sdk)
        for name in sdk:
            with patch.dict(sdk, {name: 0}), self.assertRaises(RuntimeError):
                check_sdk("indexed", "worker", 1, 1, sdk)

    def test_gc_thresholds_scope_and_error_cleanup(self):
        callbacks, thresholds = list(gc.callbacks), gc.get_threshold()
        with patch.dict(os.environ, HISPARSE_GC_THRESHOLDS="1000000,1000,1000", HISPARSE_GC_TRACE="1"):
            with self.assertRaisesRegex(RuntimeError, "test failure"):
                with ReplayGC(policy(), ("plan", "read")):
                    self.assertEqual(gc.get_threshold(), (1000000, 1000, 1000))
                    self.assertEqual(len(gc.callbacks), len(callbacks) + 1)
                    raise RuntimeError("test failure")
        self.assertEqual((gc.callbacks, gc.get_threshold()), (callbacks, thresholds))
        with patch.dict(os.environ, HISPARSE_GC_THRESHOLDS="0,0,0"):
            with self.assertRaisesRegex(ValueError, "positive"):
                policy()
        with patch.dict(os.environ, HISPARSE_GC_THRESHOLDS="7000,100,100", HISPARSE_GC_TRACE="0"):
            with ReplayGC(policy(), ("read",)):
                self.assertEqual(gc.callbacks, callbacks)
        self.assertEqual(gc.get_threshold(), thresholds)

    def test_gc_excludes_verification_and_separates_release(self):
        probe = ReplayGC(dict(trace=True), ("plan", "read", None, "release"))
        probe.pending.extend([(2, 8, 12, 3, 0), (1, 20, 28, 4, 1), (0, 31, 33, 1, 0)])
        sample = dict(wall_ns=6_000_000, sdk=dict(read_native_ns=100))
        probe.record(sample, 0, 10, 20, 30, 40)
        self.assertEqual(sample["gc"][0]["phase_ns"], dict(plan=2, read=2))
        self.assertEqual(sample["gc"][1]["phase_ns"], dict(release=2))
        self.assertEqual(probe.by_generation[1]["timed_ns"], 0)
        self.assertEqual(probe.by_generation[1]["pause_ns"], 8)
        other = dict(sample, gc=sample["gc"][1:])
        result = coincidence([sample, other], "wall_ns")
        self.assertEqual(result["generations"], [0, 0, 1])
        self.assertEqual(result["with_gc"]["over_5ms"], 1)
        self.assertEqual(result["without_gc"]["over_5ms"], 1)

    def test_gc_snapshot_outside_timed_regions(self):
        with patch.dict(os.environ, HISPARSE_GC_THRESHOLDS="", HISPARSE_GC_TRACE="1"):
            with ReplayGC(policy(), ("read",)) as probe:
                for _ in range(130):
                    probe.record({}, 0, 1)
        summary = probe.summary()
        self.assertEqual([p["step"] for p in summary["memory"]], [0, 128, 130])
        self.assertEqual(summary["steps"], 130)
        with self.assertRaisesRegex(RuntimeError, "different GC"):
            check_pair(dict(table="local", gc_policy=dict(trace=True)), dict(table="local"))

    def test_pair_requires_same_table(self):
        with self.assertRaisesRegex(RuntimeError, "different page table"):
            check_pair(dict(table="local"), dict(table="compact"))
        with self.assertRaisesRegex(RuntimeError, "different compact"):
            check_pair(dict(table="local", compact_plan=True), dict(table="local", compact_plan=False))
        with self.assertRaisesRegex(RuntimeError, "invalid page table"):
            materialize([], 1, "stale")

    def test_unordered_spans_must_cover_both_buffers_exactly(self):
        def read(spans):
            lease = SimpleNamespace(view=memoryview(b"abcd"), spans=np.array(spans, np.int64))
            return packed_bytes(lease, 4)

        self.assertEqual(read([[2, 0, 2], [0, 2, 2]]), b"cdab")
        for spans in ([[2, 0, 2], [1, 2, 2]], [[2, 1, 2], [0, 2, 2]], [[0, 0, 3]],
                      [[-1, 0, 4]], [[0, 0, 5]], [[0, 0, 0]]):
            with self.assertRaises(RuntimeError):
                read(spans)

    def test_decline_does_not_retry_and_validation_error_releases(self):
        reader = Mock()
        reader.select_native_rows.return_value.pages = [(0, 0, 1, 0)]
        rows, _ = trace(128, 1, 1, 0)
        sources = [(0, {role(0): 0}, None)]
        reader.acquire_native_rows.return_value = None
        with self.assertRaisesRegex(RuntimeError, "declined"):
            measure(reader, "native_rows", sources, rows, False)
        lease = Mock(view=memoryview(bytes(584)), spans=np.array([[0, 0, 583]], np.int64))
        reader.acquire_native_rows.return_value = lease
        with self.assertRaisesRegex(RuntimeError, "incomplete"):
            measure(reader, "native_rows", sources, rows, False)
        lease.release.assert_called_once()
        reader.acquire_scoped_sparse_reads.assert_not_called()

    def test_identical_timing_boundaries(self):
        reader = Mock()
        rows, raw = trace(128, 1, 1, 0)
        sources = [(0, {role(0): 0}, None)]
        reader.select_native_rows.return_value.pages = [(0, 0, 1, 0)]
        lease = Mock(view=memoryview(raw), spans=np.array([[0, 0, 584]], np.int64))
        reader.acquire_native_rows.return_value = lease
        reader.acquire_scoped_sparse_reads.return_value = ([lease], {})
        for arm in ("grouped", "native_rows"):
            with patch("row_decode.now", side_effect=[10, 12, 17, 100, 103]), \
                    patch("row_decode.cpu", side_effect=[20, 24, 50, 51]):
                result, actual = measure(reader, arm, sources, rows, False)
            self.assertEqual(actual, raw)
            self.assertEqual(result, dict(wall_ns=7, cpu_ns=4, plan_ns=2, acquire_ns=5,
                                          release_ns=3, release_cpu_ns=1, wall_plus_release_ns=10,
                                          cpu_plus_release_ns=5))

    def test_rejects_amplification_fallback_rebind_and_wrong_policy(self):
        args = SimpleNamespace(mode="worker", arm="native_rows", profile=True, table="local")
        sdk = dict(read_native_row_batches=1, read_native_row_pages=1, read_native_row_bytes=584,
                   read_native_row_intervals=2, read_native_worker_calls=1, read_native_ns=4)
        native = dict(batches=1, intervals=2, bytes=584, wrs=2, completed=2, rpc_calls=1,
                      profile_batches=1, client_proxy_rpc_ns=2, client_total_ns=3, client_finish_ns=1)
        sample = dict(step=0, rows=1, requests=1, table="local", bytes=584, calls=1, cap=4, chain=16, peak_chains=1,
                      peak_rails=1, sdk=sdk, native=native, wall_ns=7, cpu_ns=4, plan_ns=2, acquire_ns=5,
                      release_ns=3, release_cpu_ns=1, wall_plus_release_ns=10, cpu_plus_release_ns=5)
        check(args, sample)
        args.check_compact_plan = args.compact_plan = True
        with self.assertRaisesRegex(RuntimeError, "compact plan"):
            check(args, sample)
        with patch.dict(native, compact_plan_batches=1, compact_plan_ranges=2, compact_plan_keys=1):
            check(args, sample)
            with patch.dict(native, compact_plan_ranges=3), self.assertRaisesRegex(RuntimeError, "compact plan"):
                check(args, sample)
            args.compact_plan = False
            with self.assertRaisesRegex(RuntimeError, "compact plan"):
                check(args, sample)
        check(args, sample)
        for target, values in ((sample, dict(cap=1, chain=32, table="compact")), (sdk, dict(read_native_row_batches=0)),
                               (native, dict(bytes=585, binds=1, rpc_calls=2, wrs=3, auto_batches=1,
                                             client_total_ns=4, profile_batches=0))):
            for key, value in values.items():
                with patch.dict(target, {key: value}), self.assertRaises(RuntimeError):
                    check(args, sample)


if __name__ == "__main__":
    unittest.main()
