from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest

from . import r9_aggregation_sweep as sweep
from . import r9_bond_compare as compare
from .test_r9_aggregation_sweep import _Site


def measured(arm, phase="clean", repeat=1):
    one = arm == "rail-1"
    old = arm == "bond-stock"
    row = dict(arm=arm, phase=phase, round=repeat, status="VERIFIED", build_sha256="0" * 64,
               common_sha256="a" * 64, workload_sha256="b" * 64, output_sha256="c" * 64,
               batch_routing="legacy", stripe_threshold_bytes=1, bond_batch=4 if arm == "bond-list" else 0,
               bond_sge=0, route="write", target="host", strategy="zero-copy", total_depth=8, post_chain=4,
               max_sge=4, cq_batch=16, max_wr_bytes=8192, samples=1000, warmup=100,
               payload_bytes=4096000, post_calls=1000, wrs=4000, sges=8000, cqes=4000,
               copy_bytes=0, fallbacks=0, p99_ns=12000 if old else 9000,
               cpu_a_ns=3000000, cpu_b_ns=5000000 if old else 1000000)
    if phase == "diag":
        n = 1 if one else 2
        row.update(p99_ns=9999999, cpu_a_ns=None, cpu_b_ns=None, retries=0,
                   ports={f"p{i}": dict(tx_bytes=4200000 // n, rx_bytes=4100000 // n,
                                        payload_bytes=4096000 // n, lower_posts=(4000 if old else 1000) // n)
                          for i in range(n)})
    return row


def paired():
    return [measured(arm, phase, repeat) for arm in ("bond-stock", "bond-list")
            for phase, repeat in (("clean", 1), ("diag", 1))]


class BondComparisonTests(unittest.TestCase):
    def test_all_arms_and_separate_windows(self):
        rows = [measured(a, "clean", i) for i in (3, 1, 2) for a in compare._ARMS]
        rows.extend(dict(measured(a, "diag"), samples=500, output_sha256="d" * 64) for a in compare._ARMS)
        report = compare.compare(rows)
        self.assertFalse(report["physical_path_verified"])
        self.assertFalse(report["exploratory"])
        self.assertEqual(len(report["paired"]), 6)
        ratios = report["paired"][0]["candidate_over_control"]
        self.assertEqual(ratios["p99_ns"], dict(median=0.75, ratios=[0.75] * 3, wins=3))
        self.assertEqual(ratios["cpu_total_ns"]["median"], 0.5)
        self.assertEqual(ratios["lower_posts"]["median"], 0.25)
        self.assertEqual(report["arms"]["rail-1"]["diag"][0]["ports"]["p0"]["payload_bytes"], 4096000)
        self.assertEqual(report["arms"]["bond-list"]["clean"]["post_calls"], [1000] * 3)
        self.assertIsNone(report["arms"]["bond-list"]["diag"][0]["doorbells"])
        self.assertEqual(report["arms"]["bond-list"]["diag"][0]["wrs_per_lower_post"], 4)
        self.assertEqual(report["arms"]["bond-stock"]["diag"][0]["wrs_per_lower_post"], 1)

    def test_incomplete_attribution_is_not_a_speedup(self):
        for change in (dict(retries=1), dict(retries=None), dict(ports=None), dict(round=3)):
            with self.subTest(change=change):
                rows = paired()
                rows[-1].update(change)
                result = compare.compare(rows)
                self.assertIsNone(result["paired"][0]["candidate_over_control"]["lower_posts"])
        for key in ("lower_posts", "tx_bytes", "rx_bytes", "payload_bytes"):
            with self.subTest(key=key):
                rows = paired()
                rows[-1]["ports"]["p0"][key] = None
                report = compare.compare(rows)
                self.assertIsNone(report["paired"][0]["candidate_over_control"]["lower_posts"])
                self.assertIn(f"p0.{key}", report["arms"]["bond-list"]["diag"][0]["gaps"])

    def test_stock_idle_link_and_missing_cpu(self):
        rows = paired()
        rows[0]["cpu_a_ns"] = None
        rows[-1]["ports"] = dict(p0=measured("rail-1", "diag")["ports"]["p0"],
                                 p1=dict(tx_bytes=100, rx_bytes=100, payload_bytes=0, lower_posts=0))
        data = compare.compare(rows)
        ratios = data["paired"][0]["candidate_over_control"]
        self.assertIsNone(ratios["cpu_total_ns"])
        self.assertIsNone(ratios["lower_posts"])
        self.assertIn("unexpected active link count", data["arms"]["bond-list"]["diag"][0]["gaps"])
        self.assertTrue(data["exploratory"])

    def test_clean_only_and_zero_observed_cpu(self):
        rows = [dict(measured(arm), cpu_b_ns=0) for arm in ("rail-1", "rail-2")]
        ratios = compare.compare(rows)["paired"][0]["candidate_over_control"]
        self.assertIsNone(ratios["lower_posts"])
        self.assertIsNone(ratios["cpu_b_ns"])
        self.assertEqual(ratios["cpu_total_ns"]["median"], 1)

    def test_inconsistent_measurements(self):
        for change in (dict(output_sha256="3" * 64), dict(common_sha256="c" * 64), dict(total_depth=16),
                       dict(warmup=1), dict(ports={}), dict(fallbacks=1), dict(status="FAILED"),
                       dict(post_calls=1100), dict(cqes=3999), dict(sges=7000), dict(copy_bytes=100),
                       dict(round=2), dict(samples=500), dict(route="read"), dict(cpu_b_ns=-1),
                       dict(bond_batch=8), dict(bond_batch=0), dict(bond_sge=4), dict(stripe_threshold_bytes=8192),
                       dict(batch_routing="contiguous"), dict(p99_ns=True), dict(max_sge=14), dict(payload_bytes=1), dict(target="gpu")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                rows = paired()
                rows[2].update(change)
                compare.compare(rows)
        for key, value in (("tx_bytes", 0), ("rx_bytes", 0), ("lower_posts", 4000), ("payload_bytes", 1)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                rows = paired()
                rows[-1]["ports"]["p0"][key] = value
                compare.compare(rows)
        with self.assertRaises(ValueError):
            compare.compare(paired() + paired())
        with self.assertRaises(ValueError):
            compare.compare([measured("bond-list")])

    def test_join_sweep_and_cli(self):
        with tempfile.TemporaryDirectory() as tmp:
            records = []
            for arm, rails in (("rail-1", 1), ("rail-2", 2)):
                spec_options = dict(target="host", routes=["write"], rails=rails, depths=[8], total_depth=8,
                                    lists=[1], sges=[1], cq_batches=[16], iterations=3, warmup=1, rounds=1)
                spec = sweep.plan(**spec_options)
                recipe = dict(options=spec_options, plan=sweep._id(spec))
                stream = StringIO()
                sweep.run(spec, _Site, stream)
                row = json.loads(stream.getvalue())
                kwargs = dict(arm=arm, phase="clean", batch_routing="legacy", stripe_threshold_bytes=1,
                              common_sha256="d" * 64, build_sha256="e" * 64)
                records.append(compare.from_sweep(recipe, row, **kwargs))
                diag = compare.from_sweep(recipe, row, **dict(kwargs, phase="diag"))
                self.assertEqual(diag["doorbells"], row["native"]["doorbells"])
                with self.assertRaises(ValueError):
                    compare.from_sweep(recipe, row, **dict(kwargs, phase="diag", doorbells=1))
                with self.assertRaises(ValueError):
                    compare.from_sweep(recipe, dict(row, plan="wrong"), **kwargs)
                with self.assertRaises(ValueError):
                    compare.from_sweep(recipe, row, **dict(kwargs, arm="rail-2" if rails == 1 else "rail-1"))
            runs, output = Path(tmp) / "input.jsonl", Path(tmp) / "summary.json"
            runs.write_text("".join(json.dumps(r) + "\n" for r in records))
            self.assertEqual(compare.main(["--runs", str(runs), "--output", str(output)]), 0)
            report = json.loads(output.read_text())
            self.assertEqual(report["paired"][0]["candidate"], "rail-2")
            self.assertEqual(report["windows"]["clean"]["payload_bytes"], 4672 * 3)
            self.assertTrue(report["exploratory"])
