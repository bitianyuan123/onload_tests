"""Trace, offset, release, timing and counter checks. No transport or hardware is required."""

import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np

from row_decode import (
    SHAPES, check, check_pair, check_sdk, grouped_plan, materialize, measure, packed_bytes, row_indexes, trace,
)
from shared_decode import plan_step, role


class Rows(unittest.TestCase):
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

    def test_pair_requires_same_table(self):
        with self.assertRaisesRegex(RuntimeError, "different page table"):
            check_pair(dict(table="local"), dict(table="compact"))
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
        for target, values in ((sample, dict(cap=1, chain=32, table="compact")), (sdk, dict(read_native_row_batches=0)),
                               (native, dict(bytes=585, binds=1, rpc_calls=2, wrs=3, auto_batches=1,
                                             client_total_ns=4, profile_batches=0))):
            for key, value in values.items():
                with patch.dict(target, {key: value}), self.assertRaises(RuntimeError):
                    check(args, sample)


if __name__ == "__main__":
    unittest.main()
