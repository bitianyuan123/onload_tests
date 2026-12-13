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

    def test_miss_batch_p99_uses_noise_from_matching_schedules_only(self):
        a, b, c, d = copy.deepcopy(self.records)
        for r, timing_ns in zip((a, b, c, d), (1_000_000, 1_200_000, 1_100_000, 800_000)):
            r["workload"]["layers"] = 100
            r["data"]["attention_batches"] = sum(r["replay"]["batches_by_size"].values()) * 100
            r["data"]["batch_layer_onload_ns"] = {
                "with_misses": {"samples": r["data"]["attention_batches"],
                                "quantiles": {"p50": 1_000, "p95": 2_000, "p99": timing_ns}},
                "all_hits": {"samples": 0, "quantiles": None},
            }
        def report():
            return compare([(a, b)], [(c, d)])["ab"][0]

        good = report()["miss_batch_layer"]
        self.assertEqual(good["samples"], [300, 300])
        self.assertAlmostEqual(good["aa_absolute_noise_ms"], .2)
        self.assertAlmostEqual(good["p99_difference_ms"], -.3)
        self.assertTrue(good["outside_observed_aa_noise"])
        for record in (c, d):
            record["replay"]["batch_schedule_id"] = "different-matched-members"
        self.assertIsNone(report()["miss_batch_layer"]["p99_difference_ms"])
        self.assertIsNone(report()["miss_batch_layer"]["outside_observed_aa_noise"])
        d["replay"]["batch_schedule_id"] = "different-right-arm"
        self.assertIsNone(report()["miss_batch_layer"]["batch_schedule_id"])
        self.assertIn("itl_ms_p99", report()["difference"])
        c["replay"]["batch_schedule_id"] = d["replay"]["batch_schedule_id"] = a["replay"]["batch_schedule_id"]
        for r in (c, d):
            groups = r["data"]["batch_layer_onload_ns"]
            groups["with_misses"]["samples"] = 255
            groups["all_hits"] = {"samples": 45, "quantiles": {"p50": 10., "p95": 20., "p99": 30.}}
        self.assertIsNone(report()["miss_batch_layer"]["p99_difference_ms"])
        del c["data"]["batch_layer_onload_ns"]
        del c["replay"]["batch_schedule_id"]
        self.assertIsNone(report()["miss_batch_layer"]["samples"][0])
        self.assertIsNotNone(report()["token_rate_ratio"])
        d["data"]["batch_layer_onload_ns"]["with_misses"]["samples"] = 254
        with self.assertRaisesRegex(ValueError, "latency counts"):
            report()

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
