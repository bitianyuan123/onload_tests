import unittest
from itertools import product
from types import SimpleNamespace
from unittest.mock import patch

import torch

from hisparse_onload import DrainError
from hisparse_onload.ops import _quarantined
from onload_tests.fixture import NativeKVFixture, fixture_store
from onload_tests.replay_kv import DTYPES, LAYOUTS, KVShape, ReplayKV
from onload_tests.replay_workload import ReplaySpec, run_replay


def select(rid, rows, slots, misses, step=0):
    return SimpleNamespace(request_id=rid, step=step, rows=rows, slots=slots, misses=misses)


class PlacementKV(NativeKVFixture):
    consumer = False

    def get_object_locations(self, keys):
        workers = ["b", "a"] if self.consumer else ["b"]
        return [(len(data), workers) for data in self.get(keys)]


class TestReplayKV(unittest.TestCase):
    def test_layout_contract_round_trips_and_rejects_ambiguous_wire_fields(self):
        from hisparse_onload import ShardLayout

        for name in LAYOUTS:
            shape = KVShape(16, 2, 32, "float16", name)
            descriptors = shape.shard_layouts()
            self.assertEqual([d["role"] for d in descriptors], ["K", "V"] if name == "split-kv" else ["KV"])
            for (src, _), record in zip(shape.layouts(4), descriptors, strict=True):
                self.assertEqual(ShardLayout.from_dict(record).layout, src)
                self.assertEqual(ShardLayout.from_dict(record).to_dict(), record)
                for change in (dict(version=True), dict(version=2), dict(address=0), dict(row_shape=[0]),
                               dict(segments=[[0, 0, 1]]), dict(segments=[[0, 1, True]]), dict(page_bytes=1)):
                    with self.assertRaises(ValueError):
                        ShardLayout.from_dict({**record, **change})

    def test_layer_trace_times_each_batch_and_counts_real_shards(self):
        spec = ReplaySpec(requests=2, layers=1, steps=2, context_rows=8, topk=3, hot_rows=2,
                          pattern="controlled", miss_count=0, repeats=1)
        shape = KVShape(1, 1, 2, layout="split-kv")
        for verify in (False, True):
            data = ReplayKV(shape, context_rows=8, layers=1, hot_rows=2, io_workers=2, verify=verify)
            self.addCleanup(data.close)
            events = []
            run_replay(spec, data, max_active=2, batch_size=2, layer_trace=events.append)
            ends = [r for r in events if r["event"] == "layer_end"]
            self.assertEqual([r["issued_shards"] for r in ends], [8, 0])
            self.assertEqual([r["selected_onload_bytes"] for r in ends], [4 * shape.row_bytes, 0])
            distribution = data.stats()["batch_layer_onload_ns"]
            for group, event in zip(("with_misses", "all_hits"), ends):
                self.assertEqual(distribution[group]["samples"], 1)
                self.assertEqual(distribution[group]["quantiles"]["p99"], event["onload_ns"])
            for r in ends:
                durations = [r[key] for key in ("planning_ns", "onload_ns", "attention_ns", "verification_ns")]
                self.assertTrue(all(t >= 0 for t in durations))
                self.assertLessEqual(sum(durations), r["end_ns"] - r["start_ns"])
                self.assertEqual(r["verification_ns"] > 0, verify)
            for key in ("onload_ns", "attention_ns", "verification_ns", "issued_shards", "selected_onload_bytes"):
                self.assertEqual(sum(r[key] for r in ends), data.stats()[key])

    def test_backend_failure_preserves_completed_phase_timing(self):
        data = ReplayKV(KVShape(2, 1, 3), context_rows=8, layers=1, hot_rows=2)
        self.addCleanup(data.close)
        spec = ReplaySpec(requests=1, steps=1, layers=1, context_rows=8, topk=2, hot_rows=2)
        events = []
        with patch("onload_tests.replay_kv._attention", side_effect=ValueError("private diagnostic detail")):
            with self.assertRaises(ValueError):
                run_replay(spec, data, max_active=1, batch_size=1, layer_trace=events.append)
        self.assertFalse(data.requests)
        end = events[-1]
        self.assertEqual((end["status"], end["phase"], end["error_type"]), ("error", "attention", "ValueError"))
        self.assertGreater(end["onload_ns"], 0)
        self.assertEqual(end["requests"], [dict(request_id=0, step=0, miss_rows=2)])
        self.assertIsNone(end["attention_ns"])
        self.assertIsNone(end["verification_ns"])
        self.assertNotIn("private diagnostic detail", str(end))

    def test_layout_dtype_batched_attention_and_actual_backing(self):
        for layout, dtype, pooled in product(LAYOUTS, DTYPES, (False, True)):
            with self.subTest(layout=layout, dtype=dtype, pooled=pooled):
                shape = KVShape(3, 2, 4, dtype, layout)
                client = PlacementKV()
                store = fixture_store(8192, client=client) if pooled else None
                opts = dict(store=store, owner_id="b", consumer_id="a") if pooled else {}
                data = ReplayKV(shape, layers=2, context_rows=5, hot_rows=3, io_workers=2, **opts)
                try:
                    ids = (17, 31)
                    for rid in ids:
                        data.admit(rid)
                        values = list(data.requests[rid].pages.values())
                        self.assertEqual(sum(v.size if pooled else v.numel() for v in values), shape.request_bytes(5, 2))
                        self.assertEqual(len(values), 4 * (2 if layout == "split-kv" else 1))
                    for layer in range(2):
                        data.layer(layer, [select(r, (4, 0, 4), (1, 2, 1), ((4, 1), (0, 2))) for r in ids])
                        data.layer(layer, [select(r, (0, 4, 1), (2, 1, 0), ((1, 0),), 1) for r in ids])
                        data.layer(layer, [select(r, (4, 0, 1), (1, 2, 0), (), 2) for r in ids])
                    client.consumer = True
                finally:
                    data.close()
                stats = data.stats()
                self.assertEqual(stats["selected_onload_bytes"], 12 * shape.row_bytes)
                self.assertEqual(stats["verified_attention_outputs"], 12)
                self.assertEqual(stats["duplicate_selections"], 4)
                self.assertEqual(stats["hot_hit_unique_rows"], 20)
                self.assertEqual(stats["live_local_source_bytes"], 0)
                self.assertEqual(stats["peak_local_source_bytes"], 0 if pooled else 2 * shape.request_bytes(5, 2))
                self.assertEqual(stats["issued_shards"], 12 * (2 if layout == "split-kv" else 1))
                if pooled:
                    self.assertEqual(stats["transfer"]["read_selected_bytes"], stats["selected_onload_bytes"])
                    self.assertGreater(stats["owner_only_pages_at_admission"], 0)
                    self.assertEqual(stats["post_read_checked_pages"], stats["owner_checked_pages"])
                    self.assertEqual(stats["consumer_replica_pages_after_read"], stats["post_read_checked_pages"])
                    self.assertEqual(store.window_used, 0)
                else:
                    self.assertIsNone(stats["consumer_replica_pages_after_read"])

    def test_pack_and_scatter_bytes_for_nonconsecutive_rows_and_destinations(self):
        for layout in LAYOUTS:
            with self.subTest(layout=layout):
                shape = KVShape(3, 2, 4, "bfloat16", layout)
                data = ReplayKV(shape, context_rows=7, layers=1, hot_rows=4)
                data.admit(5)
                state = data.requests[5]
                state.packed = torch.zeros(4, shape.row_bytes, dtype=torch.uint8)
                state.indices = torch.zeros(4, dtype=torch.int64)
                state.packed_device = torch.empty_like(state.packed)
                state.indices_device = torch.empty_like(state.indices)
                data.layer(0, [select(5, (5, 2, 3), (1, 3, 0), ((5, 1), (2, 3), (3, 0)))])
                self.assertEqual(state.indices[:3].tolist(), [1, 0, 3])
                data.close()

    def test_verify_exposes_stale_hot_slot(self):
        data = ReplayKV(KVShape(3, 2, 2), context_rows=4, layers=1, hot_rows=1)
        self.addCleanup(data.close)
        data.admit(1)
        data.layer(0, [select(1, (0,), (0,), ((0, 0),))])
        with self.assertRaisesRegex(AssertionError, "hot KV"):
            data.layer(0, [select(1, (1,), (0,), (), 1)])

    def test_quarantine_unknown_write_and_release_other_requests(self):
        data = ReplayKV(KVShape(2, 1, 3), context_rows=3, layers=1, hot_rows=1, io_workers=2)
        for rid in (0, 1):
            data.admit(rid)
        state = data.requests[0]
        real = data._fill

        def partial(request, *args):
            if request is state:
                raise DrainError("unconfirmed")
            return real(request, *args)

        with patch.object(data, "_fill", partial), self.assertRaises(DrainError):
            data.layer(0, [select(r, (2,), (0,), ((2, 0),)) for r in (0, 1)])
        data.close()
        self.assertIs(_quarantined.pop(), state)
        self.assertFalse(data.requests)

    def test_placement_probe_failure_closes_private_request(self):
        store = fixture_store(128, client=PlacementKV())
        data = ReplayKV(KVShape(2, 1, 1), store=store, owner_id="b", consumer_id="a",
                        context_rows=2, layers=1, hot_rows=1)
        data.admit(0)
        data.layer(0, [select(0, (1,), (0,), ((1, 0),))])
        state = data.requests[0]
        with patch.object(state.scope.store, "locations", side_effect=OSError("directory failed")), self.assertRaises(OSError):
            data.release(0)
        self.assertFalse(data.requests)
        self.assertFalse(any(store._reader.exist([r.key])[0] for r in state.pages.values()))

    def test_uncertain_close_keeps_scope_and_reports_placement_error(self):
        data = ReplayKV(KVShape(2, 1, 1), context_rows=2, layers=1, hot_rows=1, store=fixture_store(128))
        data.admit(0)
        state = data.requests[0]
        with (patch.object(data, "_check_placement", side_effect=OSError("first failure")),
              patch.object(state.scope, "close", side_effect=BufferError("cleanup failed")),
              self.assertRaisesRegex(OSError, "first failure") as err):
            data.release(0)
        self.assertIsInstance(err.exception.__cause__, BufferError)
        self.assertFalse(data.requests)
        self.assertIs(_quarantined.pop(), state)
        state.scope.close()

    def test_invalid_configs(self):
        with self.assertRaisesRegex(ValueError, "pinned"):
            ReplayKV(KVShape(3, 1, 1), context_rows=1, layers=1, hot_rows=1, local_pinned=True)
        with self.assertRaisesRegex(ValueError, "window"):
            ReplayKV(KVShape(128, 8, 16), context_rows=1, layers=1, hot_rows=1, store=fixture_store(128))

    @unittest.skipUnless(torch.cuda.is_available(), "needs a CUDA device")
    def test_cuda_pinned_and_batched_attention(self):
        data = ReplayKV(KVShape(4, 2, 8, "float16", "plane-major"), context_rows=8, layers=1, hot_rows=2,
                        device="cuda", local_pinned=True, io_workers=2)
        self.addCleanup(data.close)
        for rid in (0, 1):
            data.admit(rid)
            self.assertTrue(all(p.is_pinned() for p in data.requests[rid].pages.values()))
        data.layer(0, [select(r, (5, 1), (1, 0), ((5, 1), (1, 0))) for r in (0, 1)])
        self.assertEqual(data.stats()["verified_attention_outputs"], 2)
