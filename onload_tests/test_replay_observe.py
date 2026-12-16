"""Exercise diagnostics and ordering without pretending the CPU is a device measurement."""

from contextlib import nullcontext, redirect_stderr, redirect_stdout
import gc
from io import StringIO
import json
import os
from unittest import TestCase, skipUnless
from unittest.mock import patch, Mock

import torch

from hisparse_onload import DrainError
from .attention_probe import main, Tails
from .replay_kv import KVShape
from .replay_workload import ReplaySpec, Selection, run_replay
from .resident_kv import DeviceHistory, TimedReplay


class Diagnostics(TestCase):
    def probe(self, *args):
        with redirect_stdout(StringIO()) as stream:
            self.assertEqual(main(["--warmup", "1", "--steps", "5", "--interleave-steps", "2", *args]), 0)
        return json.loads(stream.getvalue())

    def test_same_process_rotation_and_pure_gather(self):
        for op, labels in (("full", ["host", "device", "selected"]), ("gather", ["host", "device"])):
            result = self.probe("--device", "cpu", "--source", "all", "--operation", op)
            self.assertEqual([r["source"] for r in result["cases"]], labels)
            self.assertEqual(result["tails"]["grouping"], "consecutive_first_end")
            self.assertEqual(result["steps"], 5)
            for record in result["cases"]:
                self.assertEqual(record["verified_batches"], 4)
                self.assertEqual(record["group_wall_ns"]["samples"], 20)
                self.assertGreater(record["layers_per_active_second"], 0)

    def test_batched_fences_report_group_wall_and_never_invent_layer_tails(self):
        result = self.probe("--device", "cpu", "--source", "device", "--fence-layers", "4")
        self.assertIsNone(result["tails"])
        self.assertEqual(result["group_wall_ns"]["samples"], 5)
        for flags in (("--device", "cpu", "--source", "device", "--graph"),
                      ("--source", "selected", "--operation", "gather"), ("--source", "all", "--graph")):
            with self.assertRaises(SystemExit), redirect_stderr(StringIO()):
                main(flags)

    def test_strict_threshold_and_first_slow_layer_end_like_r2(self):
        tails = Tails(10, None, 270, 15)
        for start, wall in ((0, 11), (80, 12), (100, 10), (260, 21), (282, 1), (534, 17)):
            tails.add(start * 10**6, 0, {"wall_ns": wall * 10**6})
        result = tails.summary()
        self.assertEqual((result["slow_layers"], result["clusters"]), (4, 3))
        self.assertEqual(result["intervals_250_300ms"], 2)
        self.assertEqual(result["cluster_first_end_delta_ns"]["p50"], 270_000_000)
        self.assertEqual(result["cluster_start_delta_ns"]["p50"], 267_000_000)

    def make(self, every="1", fence="2", verify=False, kind=DeviceHistory, **options):
        with patch.dict(os.environ, HISPARSE_REPLAY_OBSERVE_EVERY=every, HISPARSE_REPLAY_FENCE_LAYERS=fence,
                        HISPARSE_REPLAY_BATCH_INDEX="1"):
            kv = kind(KVShape(4, 1, 4), layers=3, context_rows=8, hot_rows=3, verify=verify, **options)
        self.addCleanup(kv.close)
        return kv

    def test_rotating_sample_thread_metrics_no_extra_clock_on_plain_run(self):
        for stride in ("3", "0"):
            kv = self.make(every=stride, kind=TimedReplay, io_workers=2, verify=True)
            events = []
            spec = ReplaySpec(requests=2, context_rows=8, steps=4, layers=3, hot_rows=3, topk=2,
                              pattern="controlled", miss_count=1)
            run_replay(spec, kv, max_active=2, batch_size=2, layer_trace=events.append)
            sampled = [r for r in events if "observe_ordinal" in r]
            self.assertEqual([r["observe_ordinal"] for r in sampled], [0, 4, 8, 9] if stride != "0" else [])
            for row in sampled:
                self.assertEqual(row["observe_batch"], row["observe_ordinal"] // 3)
                self.assertGreater(row["observe_main_cpu_ns"], 0)
                self.assertEqual(row["observe_read_workers"], 2)
                self.assertGreater(row["observe_read_cpu_ns"], 0)
                self.assertNotIn("observe_cuda_index_ns", row)
            run_replay(spec, kv, max_active=2, batch_size=2)
            self.assertEqual(kv.counts["observe_samples"], len(sampled))
            self.assertEqual(kv.counts["verified_attention_outputs"], 48)

    def test_hot_layers_skip_worker_submission_and_event_cache_is_reclaimed(self):
        kv = self.make(kind=TimedReplay, io_workers=2, verify=True)
        spec = ReplaySpec(requests=2, context_rows=8, steps=4, layers=3, hot_rows=3, topk=2,
                          pattern="controlled", miss_count=0)
        events = []
        run_replay(spec, kv, max_active=2, batch_size=2, layer_trace=events.append)
        self.assertEqual(kv.counts["read_worker_avoided_jobs"], 18)
        self.assertEqual([e["observe_read_workers"] for e in events if "observe_ordinal" in e], [2]*3 + [0]*9)
        self.assertEqual(kv.counts["verified_attention_outputs"], 24)
        with (patch.dict(os.environ, HISPARSE_REUSE_EVENTS="1", HISPARSE_PACK_REUSE_BYTES="0"),
              patch("hisparse_onload.ops.clear_pack_cache", create=True) as clear):
            kv.close()
            clear.assert_called_once()

    def test_bad_settings_require_explicit_fix(self):
        for opts in (dict(fence="3"), dict(every="-1")):
            with self.assertRaises(ValueError):
                self.make(**opts)

    def test_completed_worker_reads_reuse_ready_only_after_join(self):
        from .fixture import fixture_store

        with patch.dict(os.environ, HISPARSE_REPLAY_COMPLETED_READS="1", HISPARSE_REUSE_EVENTS="1"):
            kv = self.make(kind=TimedReplay, io_workers=2, store=fixture_store(4096))
            self.assertFalse(self.make(kind=TimedReplay, io_workers=2)._completed_reads)
        main, worker = Mock(), Mock()
        self.assertTrue(kv._completed_reads)
        group = [Selection(0, 0, (0,), (0,), ((0, 0),))]
        with (patch.object(kv, "_fill_on_worker", return_value=(1, None)),
              patch.object(kv, "_sync") as sync):
            for _ in range(2):
                self.assertEqual(kv._fill_parallel(0, group, main, None), 1)
            sync.assert_not_called()
        main.record_event.assert_called_once()
        main.record_event.return_value.record.assert_called_once_with(main)
        self.assertEqual(kv.counts["read_worker_saved_drains"], 2)
        kv.threads.stream = worker
        with (patch.object(kv, "_read_selection", side_effect=[1, 0, 1]),
              patch.object(torch.cuda, "stream", return_value=nullcontext())):
            kv._fill_on_worker(0, group, None, None)
            worker.synchronize.assert_not_called()
            kv._fill_on_worker(0, group, None, None)
            kv._completed_reads = False
            kv._fill_on_worker(0, group, None, None)
        self.assertEqual(worker.synchronize.call_count, 2)

    def test_submit_failure_drains_previous_jobs_even_if_wait_interrupted(self):
        kv = self.make(kind=TimedReplay, io_workers=2)
        selections = [Selection(i, 0, (0,), (0,), ((0, 0),)) for i in range(3)]
        for failed_drain in (False, True):
            first, second = Mock(), Mock()
            first.result.side_effect = [KeyboardInterrupt(), (1, None)]
            first.done.return_value = False
            second.result.side_effect = DrainError("unknown completion") if failed_drain else ValueError("read error")
            second.done.return_value = True
            with patch.object(kv.pool, "submit", side_effect=[first, second, RuntimeError("submit failed")]):
                with self.assertRaisesRegex(DrainError if failed_drain else RuntimeError,
                                            "unknown completion" if failed_drain else "submit failed"):
                    kv._fill_parallel(0, selections, None, None)
            self.assertEqual(first.result.call_count, 2)
            second.result.assert_called_once()

    def test_parallel_scope_keeps_request_order_and_handles_one_request(self):
        kv = self.make(kind=TimedReplay, io_workers=3)
        selections = [Selection(i, 0, (0,), (0,), ((0, 0),)) for i in range(7)]
        for batch, expected in ((7, [(0, 1, 2), (3, 4, 5), (6,)]), (1, [(0,)])):
            with (patch.object(kv, "transfer", Mock(scoped_reads=True)),
                  patch.object(kv, "_fill_scoped", side_effect=lambda _, group, stream: len(group)) as fill):
                self.assertEqual(kv._fill_parallel(0, selections[:batch], None, None), batch)
                received = [tuple(s.request_id for s in call.args[1]) for call in fill.call_args_list]
            self.assertEqual(sorted(received), expected)

    def test_gc_probe_detaches_on_exception(self):
        kv = self.make()
        kv.admit(0)
        row = {}
        previous = list(gc.callbacks)

        def fail(*_):
            gc.collect(0)
            raise ValueError("injected")

        with patch("onload_tests.replay_kv._attention", fail), self.assertRaisesRegex(ValueError, "injected"):
            kv.layer_with_diagnostics(0, [Selection(0, 0, (1,), (1,), ())], row)
        self.assertEqual(gc.callbacks, previous)
        self.assertGreaterEqual(row["observe_gc_count"], 1)

    def test_event_sampling_never_adds_a_fence_to_an_unfinished_layer(self):
        kv = self.make()
        kv.admit(0)
        selected = kv.shape.values(0, 0, [1]).unsqueeze(0)
        kv.device = torch.device("cuda")
        stream = Mock()
        events = [Mock() for _ in range(3)]
        for event in events:
            event.elapsed_time.return_value = 1.25
        layers = [{}, {}, {}]
        with (patch.object(kv, "_select_batch", return_value=selected),
              patch("torch.cuda.current_stream", return_value=stream),
              patch("torch.cuda.Event", side_effect=events)):
            for i, row in enumerate(layers):
                kv.layer_with_diagnostics(i, [Selection(0, 0, (1,), (1,), ())], row)
                self.assertEqual(stream.synchronize.call_count, (0, 1, 2)[i])
        self.assertEqual(layers[0]["observe_cuda_skipped"], 1)
        self.assertNotIn("observe_cuda_attention_ns", layers[0])
        self.assertEqual(layers[1]["observe_cuda_attention_ns"], 1250000)
        self.assertEqual(kv.counts["attention_deferred_layers"], 1)
        self.assertEqual(kv.counts["attention_fences"], 2)
        self.assertIsNone(kv._inflight_attention)

    def test_partial_batch_is_drained_before_release_and_unsafe_storage_is_held(self):
        for failure in (False, True):
            kv = self.make()
            kv.admit(0)
            state = kv.requests[0]
            kv.device = torch.device("cuda")
            stream = Mock()
            held = []
            with (patch.object(kv, "_select_batch", return_value=kv.shape.values(0, 0, [1]).unsqueeze(0)),
                  patch("torch.cuda.current_stream", return_value=stream),
                  patch("onload_tests.replay_kv._quarantined", held)):
                kv.layer(0, [Selection(0, 0, (1,), (1,), ())])
                self.assertFalse(stream.synchronize.called)
                if failure:
                    stream.synchronize.side_effect = RuntimeError("unknown fence")
                    with self.assertRaises(DrainError):
                        kv.close()
                    self.assertIs(held[-1], state)
                    self.assertTrue(state.quarantined)
                else:
                    kv.release(0)
                    self.assertFalse(held)
                self.assertEqual(stream.synchronize.call_count, 1)

    @skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_gpu_graph_and_grouped_attention(self):
        for source in ("selected", "device"):
            run = self.probe("--graph", "--source", source, "--events", "--fence-layers", "4")
            self.assertEqual(run["durations"]["event_graph_ns"]["samples"], 20)
        kv = self.make(device="cuda", every="1")
        spec = ReplaySpec(requests=2, context_rows=8, steps=4, layers=3, hot_rows=3, topk=2)
        trace = []
        run_replay(spec, kv, max_active=2, batch_size=2, layer_trace=trace.append)
        self.assertEqual(kv.counts["attention_fences"], 8)
        self.assertEqual(kv.counts["attention_deferred_layers"], 4)
        self.assertEqual(kv.counts["batch_index_scratch_bytes"], 64)
        self.assertEqual(sum("observe_cuda_attention_ns" in r for r in trace), 8)
