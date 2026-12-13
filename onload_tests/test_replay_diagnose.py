import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path

from onload_tests.replay import main as replay_main
from onload_tests.replay_diagnose import diagnose, main


def timeline():
    origin = 10**12
    report = {
        "run_id": "test", "layer_trace_enabled": True, "status": "OK", "workload": {"layers": 1},
        "replay": {
            "run_start_ns": origin, "batches_by_size": {"1": 4},
            "per_request": [
                {"request_id": 0, "arrival_ms": 0, "token_ms": [4, 11]},
                {"request_id": 1, "arrival_ms": 0, "token_ms": [6, 12]},
            ],
        },
    }
    events = []
    for rid, step, start, end in [(0, 0, 1, 3), (1, 0, 4.5, 5.5), (0, 1, 7, 9), (1, 1, 11, 11.5)]:
        base = dict(run_id="test", clock="monotonic_ns", run_start_ns=origin, layer=0,
                    start_ns=origin + round(start * 1e6))
        req = dict(request_id=rid, step=step)
        events.append(dict(base, event="layer_start", requests=[dict(req, miss_rows=None)]))
        events.append(dict(base, event="layer_end", end_ns=origin + round(end * 1e6), status="ok",
                           requests=[dict(req, miss_rows=2)], onload_ns=300_000))
    return report, events


class TestReplayDiagnose(unittest.TestCase):
    def test_hand_timed_slow_tokens(self):
        report, events = timeline()
        result = diagnose(report, iter(events), metric="itl", limit=1)
        self.assertEqual(result["completed_layers"], 4)
        tail, = result["tails"]
        self.assertEqual((tail["request_id"], tail["step"], tail["latency_ms"]), (0, 1, 7))
        self.assertEqual((tail["own_batch_ns"], tail["other_batch_ns"], tail["outside_layers_ns"]),
                         (2_000_000, 1_000_000, 4_000_000))
        self.assertEqual(tail["slowest_own_layer"]["request_miss_rows"], 2)
        self.assertEqual(tail["slowest_own_layer"]["onload_ns"], 300_000)
        first, = diagnose({"run": report}, events, metric="ttft", limit=1)["tails"]
        self.assertEqual((first["request_id"], first["step"], first["latency_ms"]), (1, 0, 6))
        self.assertEqual((first["own_batch_ns"], first["other_batch_ns"], first["outside_layers_ns"]),
                         (1_000_000, 2_000_000, 3_000_000))

    def test_reject_mismatch_and_incomplete_pairs(self):
        report, events = timeline()
        wrong_step = [dict(r, requests=[dict(r["requests"][0], step=1)]) for r in events[:2]]
        for invalid in (events[:-1], events[2:], events[::2],
                        [dict(r, run_id="other") for r in events],
                        [dict(r, run_start_ns=0) for r in events],
                        [*events[:3], dict(events[3], status="error"), *events[4:]],
                        wrong_step + events[2:],
                        [*events[:-1], dict(events[-1], end_ns=10**12 + 13_000_000)]):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                diagnose(report, invalid)

    def test_cpu_replay_cli_trace_reuse_and_malformed_jsonl(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            output = path / "report.json"
            trace = path / "layers.jsonl"
            args = ["--backend", "local", "--device", "cpu", "--requests", "2", "--layers", "2", "--steps", "2",
                    "--max-active", "2", "--batch-size", "1", "--layer-trace", str(trace), "--output", str(output)]
            with redirect_stdout(StringIO()):
                self.assertEqual(replay_main(args), 0)
            original = trace.read_bytes()
            report = json.loads(output.read_text())
            self.assertEqual(len(original.splitlines()), 16)
            for metric in ("itl", "ttft"):
                with redirect_stdout(StringIO()) as stdout:
                    self.assertEqual(main(["--result", str(output), "--trace", str(trace), "--metric", metric]), 0)
                result = json.loads(stdout.getvalue())
                self.assertEqual(result["completed_layers"], 8)
                self.assertEqual(len(result["tails"]), 2)
                for row in result["tails"]:
                    total = row["own_batch_ns"] + row["other_batch_ns"] + row["outside_layers_ns"]
                    self.assertAlmostEqual(total / 1e6, row["latency_ms"])
                    self.assertEqual(sum(row["own_layer_phases_ns"].values()) + row["other_own_layer_ns"],
                                     row["own_batch_ns"])
                    self.assertIsNotNone(row["slowest_own_layer"]["onload_ns"])
            with redirect_stderr(StringIO()):
                self.assertEqual(replay_main(args), 1)
                self.assertEqual(replay_main([*args, "--output", str(trace)]), 1)
            self.assertEqual(trace.read_bytes(), original)
            self.assertEqual(json.loads(output.read_text()), report)
            trace.write_bytes(original + b"{")
            with redirect_stdout(StringIO()) as stdout, redirect_stderr(StringIO()):
                self.assertEqual(main(["--result", str(output), "--trace", str(trace)]), 2)
                self.assertEqual(stdout.getvalue(), "")
