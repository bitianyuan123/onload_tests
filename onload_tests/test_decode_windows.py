from dataclasses import asdict
import unittest
from unittest.mock import patch

from .field_archive import run_summary
from .replay_workload import ReplaySpec, run_replay
from .residency_matrix import _decode_metrics


class ClockedBackend:
    def __init__(self, warmup, measure):
        self.wall = self.cpu = 0
        self.warmup_steps = warmup
        self.measure_cpu = measure

    def admit(self, request):
        self.wall += 1_000_000
        self.cpu += 400_000

    def release(self, request):
        self.wall += 1_000_000
        self.cpu += 300_000

    def layer(self, layer, selections):
        self.wall += 1_000_000
        self.cpu += 200_000

    def sleep(self, seconds):
        self.wall += round(seconds * 1e9)


def run(spec, active=2, batch=2, warmup=1, measure=True):
    clock = ClockedBackend(warmup, measure)
    with patch("onload_tests.replay_workload.time.process_time_ns", lambda: clock.cpu):
        return run_replay(spec, clock, max_active=active, batch_size=batch, clock_ns=lambda: clock.wall,
                          sleep=clock.sleep)


class DecodeWindowTests(unittest.TestCase):
    def test_steady_window_counts_batch_once_and_cpu_excludes_admission_and_retirement(self):
        spec = ReplaySpec(requests=4, steps=4, layers=2)
        result = run(spec)
        self.assertEqual(result["decode_active_process_cpu_ns"], 3_200_000)
        self.assertAlmostEqual(result["decode_active_s"], .016)
        self.assertAlmostEqual(result["wall_s"], .024)
        window = result["steady_decode"]
        self.assertEqual((window["batches"], window["batch_layers"], window["tokens"]), (6, 12, 12))
        self.assertEqual((window["active_ns"], window["process_cpu_ns"]), (12_000_000, 2_400_000))
        stable = window["intervals"]["stable"]
        self.assertEqual((stable["samples"], stable["tokens"], stable["elapsed_ns"]), (4, 8, 8_000_000))
        self.assertNotIn("p99_ms", stable)
        metrics = _decode_metrics(result, 1, 2, 12)
        self.assertEqual(metrics["steady_active_tokens_per_s"], 1000)
        self.assertEqual(metrics["steady_batch_tokens_per_s"], 1000)
        self.assertEqual(metrics["steady_active_cpu_ms_per_token"], .2)
        self.assertEqual(metrics["decode_active_cpu_ms_per_token"], .2)
        self.assertGreater(metrics["decode_active_tokens_per_s"], result["tokens_per_s"])

    def test_rotating_active_set_distinguishes_inter_batch_from_per_request(self):
        result = run(ReplaySpec(requests=2, steps=4, layers=1), batch=1, measure=False)
        self.assertNotIn("decode_active_process_cpu_ns", result)
        groups = result["steady_decode"]["intervals"]
        self.assertEqual(groups["rotated"]["samples"], 4)
        self.assertEqual(groups["same_batch"]["samples"], 0)
        self.assertEqual(groups["admit_or_release"]["samples"], 1)
        self.assertEqual(groups["stable"]["p50_ms"], 1)
        self.assertEqual(result["itl_ms"]["p50"], 2)

    def test_mixed_step_breaks_continuity_and_retirement_wait_is_separate(self):
        result = run(ReplaySpec(requests=2, steps=4, layers=1, arrival_offsets_ms=(0, 3)))
        window = result["steady_decode"]
        self.assertEqual((window["batches"], window["tokens"]), (4, 5))
        groups = window["intervals"]
        self.assertEqual(groups["same_batch"]["samples"], 1)
        self.assertEqual(groups["stable"]["elapsed_ns"], 1_000_000)
        self.assertEqual(groups["admit_or_release"]["elapsed_ns"], 2_000_000)

    def test_empty_and_large_intervals_keep_denominators(self):
        empty = run(ReplaySpec(requests=1, steps=1, layers=1))["steady_decode"]
        self.assertEqual(empty["batches"], 0)
        self.assertIsNone(empty["active_tokens_per_s"])
        spec = ReplaySpec(requests=2, steps=258, layers=1)
        result = run(spec)
        metrics = _decode_metrics(result, 1, 1, 257)
        self.assertEqual(metrics["steady_batch_samples"], 256)
        self.assertEqual(metrics["steady_batch_p99_ms"], 1)
        result["steady_decode"]["intervals"]["stable"]["samples"] += 1
        with self.assertRaisesRegex(ValueError, "grouping"):
            _decode_metrics(result, 1, 1, 257)

    def test_archive_drops_unknown_fields_and_accepts_legacy_measurements(self):
        spec = ReplaySpec(requests=2, steps=4, layers=1)
        replay = run(spec)
        item = dict(replay=replay, workload=asdict(spec), verify=False, data={},
                    host_cache_policy=dict(warmup_steps=1), shape=dict(layout="linear", dtype="float16"))
        replay["steady_decode"]["intervals"]["stable"]["opaque"] = "private"
        record = run_summary(item)
        self.assertEqual(record["steady_decode"]["active_ns"], 3_000_000)
        self.assertNotIn("opaque", record["steady_decode"]["intervals"]["stable"])
        self.assertEqual(record["cpu"]["decode_active_process_cpu_ns"], 800_000)
        del replay["steady_decode"], replay["decode_active_process_cpu_ns"]
        self.assertNotIn("steady_decode", run_summary(item))
        self.assertEqual(_decode_metrics(replay, 1, 1, 3)["decode_active_tokens_per_s"], 2000)
        del replay["decode_active_tokens_per_s"], replay["decode_active_s"]
        self.assertEqual(_decode_metrics(replay, 1, 1, 3), {})


if __name__ == "__main__":
    unittest.main()
