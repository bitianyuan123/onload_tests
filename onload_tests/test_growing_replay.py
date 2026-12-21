import os
from unittest import TestCase
from unittest.mock import patch

from . import replay, residency_matrix
from .fixture import NativeKVFixture, fixture_store
from .growing_replay import GrowingDevice, GrowingHistory, Incremental
from .replay_diagnose import diagnose
from .replay_kv import KVShape, LAYOUTS
from .replay_workload import ReplaySpec, run_replay
from .test_native_pinned import _CPUPlan


class _GrowingCPUPlan(Incremental, _CPUPlan):
    pass


class GrowingTests(TestCase):
    def run_case(self, spec, kind, layout="linear", budget=0, workers=1, scoped=False, depth=0, cache=0):
        shape = KVShape(4, 2, 4, "float16", layout)
        kwargs = {"max_active": 2} if kind is _GrowingCPUPlan else {}
        client = NativeKVFixture()
        with patch.dict(os.environ, HISPARSE_PROFILE="1", HISPARSE_PRIVATE_TAIL_BYTES=str(budget),
                        HISPARSE_WRITE_PIPELINE=str(depth), HISPARSE_SCOPED_READS=str(int(scoped)),
                        HISPARSE_REPLAY_BATCH_INDEX="1", HISPARSE_REPLAY_HBM_UPLOAD_BYTES="512"):
            if kind == "pool":
                kwargs.update(store=fixture_store(1 << 16, client=client), cache_bytes=cache)
                kind = GrowingHistory
            backend = kind(shape, context_rows=spec.context_rows, decode_steps=spec.steps, layers=spec.layers,
                           hot_rows=spec.hot_rows, io_workers=workers, warmup_steps=1, measure_cpu=True, **kwargs)
            events = []
            try:
                result = run_replay(spec, backend, max_active=2, batch_size=2, layer_trace=events.append)
            finally:
                backend.close()
        self.assertFalse(client.objects)
        data = backend.stats()
        n = spec.requests * spec.layers * spec.steps
        self.assertEqual(data["verified_attention_outputs"], n)
        self.assertEqual(data["decode_written_rows"], n)
        self.assertEqual(data["verified_decode_rows"], n)
        self.assertEqual(data["decode_written_bytes"], n * shape.row_bytes)
        self.assertGreater(data["residency_timings"]["writeback_ns"]["p99"], 0)
        self.assertEqual(sum(row.get("writeback_ns", 0) for row in events), data["decode_writeback_ns"])
        self.assertEqual(data["final_kv_bytes_per_request"], shape.request_bytes(spec.context_rows + spec.steps, spec.layers))
        return data, result["trace_id"], result["batch_schedule_id"]

    def test_newest_visible_row_and_non_aligned_prompt_in_all_layouts(self):
        spec = ReplaySpec(requests=3, steps=6, context_rows=9, layers=2, topk=3, hot_rows=3,
                          pattern="window", locality_rows=3)
        for layout in LAYOUTS:
            traces = set()
            for kind in (GrowingHistory, GrowingDevice, "pool", _GrowingCPUPlan):
                if kind is _GrowingCPUPlan and layout != "linear":
                    continue
                with self.subTest(layout=layout, backend=kind):
                    data, trace, schedule = self.run_case(spec, kind, layout, 8192, workers=2, depth=2)
                    traces.add((trace, schedule))
                    if kind == "pool":
                        self.assertGreater(data["transfer"]["read_tail_pages"], 0)
                        self.assertEqual(data["transfer"]["tail_used_bytes"], 0)
                        self.assertEqual(data["transfer"]["write_base_read_bytes"], 3 * 2 * data["page_bytes"])
            self.assertEqual(len(traces), 1)

    def test_tails_change_object_count_not_logical_work(self):
        spec = ReplaySpec(requests=2, steps=10, context_rows=16, layers=2, topk=4, hot_rows=4,
                          pattern="window", locality_rows=4)
        traces = set()
        for budget, scoped, depth, cache in ((0, False, 0, 0), (8192, False, 0, 0),
                                            (8192, True, 2, 0), (8192, False, 2, 512)):
            data, trace, schedule = self.run_case(spec, "pool", "split-kv", budget, 1, scoped, depth, cache)
            traces.add((trace, schedule, data["selected_onload_bytes"]))
            self.assertEqual(data["decode_commits"], 16 if budget else 80)
            self.assertEqual(data["transfer"]["write_base_read_bytes"], 0 if budget else 56 * 64)
            self.assertEqual(data["sdk"]["commits"], data["decode_commits"] + 32)
            self.assertEqual(data["decode_unsealed_bytes"], 256 if budget else 0)
            self.assertEqual(data["decode_unsealed_shards"], 8 if budget else 0)
            self.assertGreater(data["decode_write_metadata_ns"], 0)
            self.assertLess(data["decode_write_metadata_ns"], data["sdk"]["write_metadata_ns"])
        self.assertEqual(len(traces), 1)

    def test_seal_batching_with_and_without_foreground_fence(self):
        spec = ReplaySpec(requests=2, steps=8, context_rows=16, layers=2, topk=4, hot_rows=4,
                          pattern="window", locality_rows=4)
        for fence in ("0", "1"):
            with patch.dict(os.environ, HISPARSE_SEAL_BATCH_PAGES="4", HISPARSE_SEAL_NX_WORKERS="2",
                            HISPARSE_ASYNC_SEAL_DEPTH="8", HISPARSE_REPLAY_SEAL_FENCE=fence, HISPARSE_SEAL_TRACE_LIMIT="3",
                            HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_SEAL_BORROW="1", HISPARSE_TAIL_ARENA="1"):
                data, _, _ = self.run_case(spec, "pool", "split-kv", 8192)
            self.assertEqual(data["decode_commits"], 16)
            self.assertEqual(data["decode_write_intent_verify_calls"], 4)
            self.assertFalse(data.get("decode_write_receipt_set_keys"))
            self.assertEqual(data["transfer"]["seal_batch_pages"], 16)
            self.assertEqual(bool(data.get("seal_fence_ns")), fence == "1")
            self.assertEqual(len(data["seal_group_trace"]), 3)
            for group in data["seal_group_trace"]:
                self.assertEqual(group["sdk"]["write_intent_verify_calls"], 1)
                self.assertEqual(group["sdk"]["write_data_set_keys"], 4)
                self.assertEqual(len({tuple(p["step_key"]) for p in group["pages"]}), 4)
                for page in group["pages"]:
                    self.assertTrue(page["queued_ns"] <= group["submit_ns"] <= group["start_ns"]
                                    <= group["commit_ns"] <= group["prepared_ns"] <= page["installed_ns"])

    def test_aligned_end_commits_every_appended_byte(self):
        spec = ReplaySpec(requests=2, steps=8, context_rows=16, layers=2, topk=4, hot_rows=4,
                          pattern="window", locality_rows=4)
        for budget in (0, 8192):
            data, _, _ = self.run_case(spec, "pool", "split-kv", budget)
            self.assertEqual(data["decode_unsealed_bytes"], 0)
            self.assertEqual(data["decode_committed_bytes"], data["decode_written_bytes"] * (1 if budget else 4))
            times = data["residency_timings"]
            self.assertEqual(times["writeback_boundary_samples"], 4)
            self.assertEqual(times["writeback_partial_samples"], 10)

    def test_detects_corruption_after_last_selection(self):
        spec = ReplaySpec(requests=1, steps=3, context_rows=8, layers=1, topk=2, hot_rows=2)
        original = Incremental._pool_append

        def corrupt(kv, layer, selections):
            original(kv, layer, selections)
            if selections[0].step == 2:
                kv.requests[selections[0].request_id].pages[layer, 2, 0].data[64] ^= 1

        with patch.object(Incremental, "_pool_append", corrupt), self.assertRaisesRegex(AssertionError, "digest"):
            self.run_case(spec, "pool", budget=8192)

    def test_matrix_capacity_and_required_gate(self):
        opt = dict(decode_writeback=True)
        with self.assertRaisesRegex(ValueError, "private tails"):
            residency_matrix.plan("smoke", workload=opt)
        policies = {"required": dict(env=dict(HISPARSE_PRIVATE_TAIL_BYTES=1 << 20))}
        p = residency_matrix.plan("smoke", workload=opt, policies=policies)
        self.assertEqual(p["history_bytes"], 2 * p["final_kv_bytes_per_request"])
        self.assertGreater(p["history_bytes"], 2 * p["request_kv_bytes"])
        for arm in p["arms"]:
            flags = residency_matrix.flags(p, "r1", arm) + ["--describe"]
            result = replay.execute(replay.parser(flags).parse_args(flags))
            self.assertEqual(result["final_kv_bytes_per_request"], p["final_kv_bytes_per_request"])
            self.assertEqual(result["max_active_history_bytes"], p["history_bytes"])
            self.assertEqual(result["decode_source_bytes"], p["decode_source_bytes"])
            self.assertTrue(result["decode_writeback"])
        with self.assertRaisesRegex(ValueError, "need decode_writeback"):
            residency_matrix.plan("smoke", policies=policies)

    def test_background_publication_reserves_growing_batch_before_launch(self):
        spec = ReplaySpec(requests=4, steps=8, context_rows=4, layers=1, topk=3, hot_rows=3,
                          pattern="window", locality_rows=3)
        shape = KVShape(4, 1, 2)
        for pages, bypass in ((6, 1), (7, 0)):
            with patch.dict(os.environ, HISPARSE_PROFILE="1", HISPARSE_ASYNC_WRITE_BYTES=str(shape.page_bytes),
                            HISPARSE_ASYNC_CLOSE_DEPTH="1", HISPARSE_SCOPED_READS="1"):
                kv = GrowingHistory(shape, context_rows=4, layers=1, hot_rows=3, decode_steps=8,
                                    store=fixture_store(pages * shape.page_bytes))
                try:
                    run_replay(spec, kv, max_active=3, batch_size=2)
                finally:
                    kv.close()
            data = kv.stats()
            self.assertEqual(data["lifecycle"]["history_window_bypasses"], bypass)
            self.assertEqual(data["lifecycle"]["foreground_reserve_bytes"], 6 * shape.page_bytes)
            probe = kv.store.private_request()
            scoped = hasattr(probe.store, "scope_write_snapshot")
            probe.close()
            if scoped or bypass:
                self.assertGreater(data["decode_write_metadata_ns"], 0)
                self.assertLess(data["decode_write_metadata_ns"], data["sdk"]["write_metadata_ns"])
                if scoped:
                    self.assertEqual(data["decode_write_data_set_keys"], 32)
            else:
                self.assertNotIn("decode_write_metadata_ns", data)
            self.assertEqual(data["verified_decode_rows"], 32)

    def test_trace_counts_incremental_writeback_separately(self):
        import json
        from pathlib import Path
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "trace.jsonl"
            flags = ["--backend", "fixture", "--decode-writeback", "--steps", "6", "--cache-warmup-steps",
                     "1", "--layer-trace", str(path)]
            report = replay.execute(replay.parser(flags).parse_args(flags))
            diag = diagnose(report, map(json.loads, path.read_text().splitlines()))
            self.assertIn("writeback_ns", str(diag))
