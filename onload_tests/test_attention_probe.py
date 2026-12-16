from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import unittest
from unittest.mock import patch

import torch

from .attention_probe import Tails, main


class ProbeTests(unittest.TestCase):
    def test_clusters_gaps_relative_timing_and_bounded_examples(self):
        probe = Tails(threshold_ms=10, gap_ms=60, period_ms=270, tolerance_ms=15)
        start = 9_000_000
        for i in range(12):
            for layer in range(4):
                probe.add(start + 12_000_000 * layer, layer, dict(wall_ns=11_400_000))
            probe.add(start + 60_000_000, 0, dict(wall_ns=50_000))
            start += 300_000_000 if i == 1 else 270_000_000
        probe.add(start, 0, dict(wall_ns=45_000_000))
        result = probe.summary()
        self.assertEqual(result["clusters"], 13)
        self.assertEqual(result["slow_layers"], 49)
        self.assertEqual(result["intervals_within_tolerance"], 11)
        self.assertEqual(result["cluster_start_delta_ns"]["p50"], 270_000_000)
        self.assertEqual(result["first_clusters"][0]["span_ns"], 47_400_000)
        self.assertEqual(result["first_clusters"][0]["slow_layers"], 4)
        self.assertEqual(len(result["first_clusters"]), 8)
        self.assertEqual(result["worst"]["start_ns"], start)

    def check_probe(self, flags):
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(main([*flags, "--steps", "3", "--warmup", "1", "--threshold-ms", "0.001"]), 0)
        encoded = output.getvalue()
        self.assertLess(len(encoded), 16384)
        self.assertEqual(len(encoded.splitlines()), 1)
        self.assertNotIn("/", encoded)
        run = json.loads(encoded)
        self.assertEqual(run["verified_batches"], 4)
        self.assertEqual(run["durations"]["wall_ns"]["samples"], 12)
        self.assertIsNone(run["durations"]["wall_ns"].get("p99"))
        self.assertGreater(run["tails"]["worst"]["wall_ns"], 0)
        return run

    def test_fixed_index_and_attention_only_reference(self):
        for source in ("host", "device", "selected"):
            for layout in ("hot", "hbm"):
                with self.subTest(source=source, layout=layout):
                    result = self.check_probe(["--source", source, "--device", "cpu", "--layout", layout])
                    self.assertNotIn("event_index_ns", result["durations"])
                    self.assertEqual(result["durations"]["stream_wait_ns"]["maximum"], 0)

    def test_no_fallback_from_cuda_or_events(self):
        with patch("torch.cuda.is_available", return_value=False), redirect_stdout(StringIO()) as output:
            self.assertEqual(main(["--source", "host"]), 77)
            self.assertEqual(json.loads(output.getvalue())["status"], "BLOCKED")
        for args in (["--events"], ["--period-ms", "nan"], ["--steps", "0"]):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                main(["--device", "cpu", "--source", "device", *args])

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_actual_stream_events_and_pinned_upload(self):
        for source in ("host", "pinned", "device", "selected"):
            result = self.check_probe(["--source", source, "--events"])
            for name in ("event_index_ns", "event_gather_ns", "event_compute_ns"):
                self.assertEqual(result["durations"][name]["samples"], 12)
