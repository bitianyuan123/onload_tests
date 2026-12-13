import contextlib
import copy
import io
import json
import tempfile
import unittest
from pathlib import Path

from onload_tests.optimization_pairs import compare, main
from onload_tests.replay import execute, parser


class TestOptimizationPairs(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        args = ["--case", "one-miss", "--requests", "2", "--steps", "3", "--layers", "1",
                "--page-rows", "4", "--context-rows", "16", "--hot-rows", "4", "--topk", "2",
                "--heads", "1", "--head-dim", "4", "--no-verify",
                "--ttft-slo-ms", "10000", "--tpot-slo-ms", "10000"]
        cls.records = [execute(parser(args).parse_args(args)) for _ in range(4)]

    def test_noise_and_differences_from_actual_runs(self):
        a, b, c, d = self.records
        out = compare([(a, b)], [(c, d)])
        self.assertEqual(out["status"], "OBSERVATIONS_ONLY")
        self.assertEqual(out["samples_per_run"], {"ttft_proxy_ms": 2, "tpot_ms": 2, "itl_ms": 4, "request_latency_ms": 2})
        metric = "itl_ms_p99"
        self.assertEqual(out["aa_absolute_noise"][metric], abs(b["replay"]["itl_ms"]["p99"] - a["replay"]["itl_ms"]["p99"]))
        self.assertEqual(out["ab"][0]["difference"][metric], d["replay"]["itl_ms"]["p99"] - c["replay"]["itl_ms"]["p99"])
        self.assertEqual(out["ab"][0]["token_rate_ratio"], d["replay"]["tokens_per_s"] / c["replay"]["tokens_per_s"])
        self.assertIn("good_requests_per_s", out["ab"][0]["guard_difference"])
        self.assertTrue(out["warnings"])

    def test_incompatible_or_reused_runs(self):
        a, b, c, d = self.records
        with self.assertRaisesRegex(ValueError, "reused"):
            compare([(a, b)], [(a, d)])
        for key, value in (("device", "cuda"), ("batch_size", 7), ("mode", "required"), ("verify", True),
                           ("layer_trace_enabled", True)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                compare([(a, b)], [(c, {**d, key: value})])
        for section, key, value in (("data", "selected_onload_bytes", 3), ("replay", "batches_by_size", {"1": 9}),
                                    ("workload", "steps", 4), ("shape", "dtype", "bfloat16"),
                                    ("capacity", "trace_id", "other")):
            changed = copy.deepcopy(d)
            changed[section][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                compare([(a, b)], [(c, changed)])

    def test_legacy_and_pressure_inputs(self):
        legacy = [{k: v for k, v in r.items() if k not in ("run_id", "layer_trace_enabled")} for r in self.records]
        a, b, c, d = legacy
        self.assertTrue(any("Legacy" in w for w in compare([(a, b)], [(c, d)])["warnings"]))
        with self.assertRaisesRegex(ValueError, "reused"):
            compare([(a, b)], [(copy.deepcopy(a), d)])
        captures = [{"run": r, "returncode": 0, "arm": "local-low", "capture_id": str(i)} for i, r in enumerate(legacy)]
        with tempfile.TemporaryDirectory() as tmp:
            paths = [Path(tmp) / str(i) for i in range(4)]
            for path, record in zip(paths, captures):
                path.write_text(json.dumps(record))
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                self.assertEqual(main(["--aa", *map(str, paths[:2]), "--ab", *map(str, paths[2:])]), 0)
            self.assertEqual(json.loads(output.getvalue())["samples_per_run"]["itl_ms"], 4)
        captures[3]["arm"] = "pool-high"
        with self.assertRaisesRegex(ValueError, "arm"):
            compare([captures[:2]], [captures[2:]])


if __name__ == "__main__":
    unittest.main()
