import unittest

import numpy as np

from onload_tests.replay_workload import ReplaySpec, run_replay


class Backend:
    def __init__(self):
        self.time = 0
        self.live = {}
        self.batches = []
        self.selections = []

    def admit(self, rid):
        self.live[rid] = {}
        self.time += 1_000_000

    def layer(self, layer, selections):
        self.batches.append((layer, [s.request_id for s in selections]))
        for s in selections:
            self.selections.append((layer, s))
            slots = self.live[s.request_id].setdefault(layer, {})
            for row, slot in s.misses:
                slots[slot] = row
            if tuple(slots[slot] for slot in s.slots) != s.rows:
                raise AssertionError("selected an overwritten slot")
        self.time += 1_000_000

    def release(self, rid):
        del self.live[rid]
        self.time += 1_000_000

    def sleep(self, seconds):
        self.time += round(seconds * 1e9)

    def run(self, spec, max_active=4, batch_size=2, **kwargs):
        return run_replay(spec, self, max_active=max_active, batch_size=batch_size, clock_ns=lambda: self.time,
                          sleep=self.sleep, **kwargs)


class TestReplay(unittest.TestCase):
    def test_rotates_ready_requests_and_times_callbacks(self):
        b = Backend()
        metric = b.run(ReplaySpec(requests=3, steps=2, layers=2), max_active=2, batch_size=1)
        self.assertFalse(b.live)
        self.assertEqual(b.batches[::2], [(0, [rid]) for rid in (0, 1, 0, 1, 2, 2)])
        self.assertEqual(metric["observed_peak_active"], 2)
        first = metric["per_request"][0]
        self.assertEqual((first["arrival_ms"], first["admit_ms"], first["history_ready_ms"]), (0, 0, 1))
        self.assertEqual((first["token_ms"], first["itl_ms"], first["tpot_ms"]), ([4, 8], [4], 4))
        self.assertEqual(metric["decode_active_s"], 0.012)
        self.assertEqual(metric["decode_active_tokens_per_s"], 500)
        self.assertEqual(metric["per_request"][2]["queue_ms"], 9)
        self.assertEqual(metric["wall_s"], 0.018)
        cohort = metric["itl_by_residency"]
        self.assertEqual((cohort["unchanged"]["samples"], cohort["admit_or_release"]["samples"]), (2, 1))
        self.assertEqual(cohort["admit_or_release"]["quantiles_ms"]["p50"], 6)

    def test_open_loop_arrivals_and_single_token(self):
        b = Backend()
        spec = ReplaySpec(requests=2, steps=1, layers=1, arrival_offsets_ms=(0, 30))
        metric = b.run(spec)
        self.assertEqual([r["ttft_proxy_ms"] for r in metric["per_request"]], [2, 2])
        self.assertEqual(metric["observed_peak_active"], 1)
        self.assertIsNone(metric["itl_ms"])
        self.assertIsNone(metric["tpot_ms"])
        self.assertEqual(metric["itl_by_residency"]["unchanged"], {"samples": 0, "quantiles_ms": None})
        self.assertAlmostEqual(metric["tokens_per_s"], 2 / .033)

    def test_trace_matches_token_clock_and_records_batch_once(self):
        spec = ReplaySpec(requests=2, steps=2, layers=1, context_rows=12, topk=3, hot_rows=3,
                          pattern="controlled", miss_count=0, repeats=1)
        events = []
        backend = Backend()
        backend.time = 123_000_000
        summary = backend.run(spec, layer_trace=events.append)
        self.assertEqual(summary["run_start_ns"], 123_000_000)
        original = Backend().run(spec)
        self.assertNotIn("run_start_ns", original)
        self.assertEqual(summary["trace_id"], original["trace_id"])
        self.assertEqual(summary["batch_schedule_id"], original["batch_schedule_id"])
        self.assertEqual([r["event"] for r in events], ["layer_start", "layer_end"] * 2)
        for step, (begin, end) in enumerate(zip(events[::2], events[1::2])):
            self.assertEqual(begin["run_start_ns"], 123_000_000)
            self.assertEqual(begin["start_ns"], end["start_ns"])
            self.assertEqual(begin["clock"], "monotonic_ns")
            self.assertEqual(end["end_ns"] - begin["start_ns"], 1_000_000)
            self.assertEqual((end["layer"], end["phase"], end["status"]), (0, "complete", "ok"))
            self.assertIsNone(end["onload_ns"])
            self.assertEqual(begin["requests"], [dict(request_id=i, step=step, miss_rows=None) for i in range(2)])
            self.assertEqual(end["requests"], [dict(request_id=i, step=step, miss_rows=0 if step else 2)
                                               for i in range(2)])
            for request in summary["per_request"]:
                self.assertEqual(request["token_ms"][step], (end["end_ns"] - end["run_start_ns"]) / 1e6)

    def test_planning_failure_keeps_layer_and_request_identity(self):
        spec = ReplaySpec(requests=1, steps=1, layers=1, context_rows=4, topk=1, hot_rows=1, pattern="recorded")
        events = []
        backend = Backend()
        with self.assertRaises(ValueError):
            backend.run(spec, row_trace=np.array([[[[9]]]]), layer_trace=events.append)
        self.assertFalse(backend.live)
        self.assertEqual([r["event"] for r in events], ["layer_start", "layer_end"])
        end = events[-1]
        self.assertEqual((end["status"], end["phase"], end["error_type"]), ("error", "planning", "ValueError"))
        self.assertEqual(end["requests"], [dict(request_id=0, step=0, miss_rows=None)])
        self.assertIsNone(end["planning_ns"])

    def test_policy_invariant_trace_with_controlled_misses_and_duplicates(self):
        for pattern in ("hotspot", "window", "uniform", "controlled"):
            spec = ReplaySpec(requests=5, steps=8, layers=3, context_rows=48, topk=8, hot_rows=10,
                              repeats=2, pattern=pattern, miss_count=3 if pattern == "controlled" else None)
            runs, schedules = [], []
            for cap, batch in ((1, 1), (4, 2)):
                b = Backend()
                result = b.run(spec, max_active=cap, batch_size=batch)
                for _, s in b.selections:
                    self.assertEqual(len(set(s.rows)), 6)
                    self.assertEqual(len(set(s.slots)), 6)
                if pattern == "controlled":
                    self.assertEqual(result["miss_histogram_by_step"], [{6: 15}] + [{3: 15}] * 7)
                runs.append(result["trace_id"])
                schedules.append(result["batch_schedule_id"])
            self.assertEqual(*runs)
            self.assertNotEqual(*schedules)

    def test_recorded_hits_are_protected_even_if_misses_appear_first(self):
        spec = ReplaySpec(requests=1, steps=3, layers=1, context_rows=8, topk=3, hot_rows=2, pattern="recorded")
        trace = np.array([[[[0, 1, 1]], [[2, 0, 0]], [[0, 2, 0]]]], dtype=np.int32)
        b = Backend()
        summary = b.run(spec, row_trace=trace)
        self.assertEqual(summary["miss_histogram_by_step"], [{2: 1}, {1: 1}, {0: 1}])
        _, last = b.selections[-1]
        self.assertEqual(last.rows, (0, 2, 0))
        self.assertEqual(last.slots, (0, 1, 0))
        self.assertEqual(summary["per_request"][0]["token_ms"], [2, 3, 4])

    def test_reject_invalid_trace_and_release_live_requests(self):
        spec = ReplaySpec(requests=1, steps=1, layers=1, context_rows=4, topk=2, hot_rows=2, pattern="recorded")
        for trace in (np.array([[[[4, 1]]]]), np.array([[[[-1, 1]]]]), np.zeros((2, 2)),
                      np.array([[[[0., 1.]]]])):
            b = Backend()
            with self.assertRaises(ValueError):
                b.run(spec, row_trace=trace)
            self.assertFalse(b.live)

    def test_invalid_parameters(self):
        for bad in (dict(steps=0), dict(layers=0), dict(arrival_offsets_ms=(1, 0)),
                    dict(topk=3, repeats=3), dict(context_rows=6, hot_rows=3, topk=4),
                    dict(pattern="controlled", hot_rows=16, context_rows=16, miss_count=8),
                    dict(pattern="uniform", miss_count=1)):
            with self.assertRaises(ValueError):
                ReplaySpec(**bad)
