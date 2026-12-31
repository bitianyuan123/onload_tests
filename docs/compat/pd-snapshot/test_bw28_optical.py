import json
from pathlib import Path
from statistics import median
from unittest import TestCase

import bw28_optical as optical


class OpticalReplay(TestCase):
    def test_abba_and_baab(self):
        a, b, c, d = ({"wall": v} for v in (2, 5, 13, 17))
        expected = {"wall": [5 / 2, 13 / 17]}
        self.assertEqual(optical.pairs([a, b, c, d], ["wall"], "ABBA"), expected)
        self.assertEqual(optical.pairs([b, a, d, c], ["wall"], "BAAB"), expected)
        with self.assertRaises(ValueError):
            optical.pairs([a, b], ["wall"], "ABBA")

    def test_repeated_section(self):
        with self.assertRaises(ValueError):
            optical.sections("=== ./data ===\n1\n=== ./data ===\n2\n")

    def test_cpu_seconds_and_cores(self):
        r = {
            "begin_ns": 20,
            "end_ns": 2020,
            "cpu": {"runtime_ns": 3900},
            "matched": 8,
            "focus_and_top": [{"runtime_ns": 1800}],
            "phase_ns": {"read": 1300, "verify_and_bookkeeping": 400},
        }
        t = optical.threads(r)
        self.assertEqual(t["focus_cores"], 0.9)
        self.assertEqual(t["process_cores"], 1.95)
        self.assertEqual((t["listed"], t["matched"]), (1, 8))

    def test_bpf_denominators(self):
        e = {
            "span_ns": 5000,
            "censored": 20,
            "totals": {"wake_calls": 9},
            "completed": [
                {"op": op, "result": rc, "calls": n}
                for op, rc, n in [
                    (128, -11, 3),
                    (128, 0, 2),
                    (137, -11, 21),
                    (129, 0, 7),
                    (129, "positive", 2),
                ]
            ],
        }
        f = optical.futex(e)
        self.assertEqual(f["eagain_fraction"], 3 / 5)
        self.assertEqual(f["wake_zero_fraction"], 7 / 9)

    def test_sq_weighting_and_missing_trace(self):
        sq = {
            "wrs": 524288,
            "posts": 8192,
            "sampled": 512,
            "ring_posts": 0,
            "peak_hi_wr": 256,
            "empty_lo_ns": 1,
            "empty_hi_ns": 2,
            "cqe_lo_wr_ns": 50,
            "cqe_hi_wr_ns": 60,
        }
        r = {"batches": 512, "per_sq": [dict(**sq, window_ns=t) for t in (8, 10, 8, 14)]}
        summary = optical.occupancy(r, 0)
        self.assertEqual(summary["mean_wr"], [5, 6])
        self.assertEqual(summary["empty_fraction"], [0.1, 0.2])
        with self.assertRaises(ValueError):
            optical.occupancy(r, 1)
        r["per_sq"].pop()
        with self.assertRaises(ValueError):
            optical.occupancy(r, 0)

    def test_published_data_and_figure(self):
        out = Path(__file__).resolve().parents[1] / "native-read"
        report = json.loads((out / "bw28-optical.json").read_text())
        sdk = report["sdk"]
        for key in optical.LIMITS:
            med = []
            for name, r in sdk["rounds"].items():
                ratios = optical.pairs(r["legs"], [key], r["order"])[key]
                self.assertEqual(ratios, r["pairs"][key])
                if name != "hold":
                    med.append(median(ratios))
            self.assertAlmostEqual(median(med), sdk["training"][key])
        self.assertEqual(list(sdk["pairs_over_limit"].values()), [0, 1, 8])
        self.assertFalse(sdk["retain"])
        a, b = report["shape16"]["scatter_steady"]["pairs"]["mean_us"]
        self.assertGreater(a, 1)
        self.assertLess(b, 1)
        self.assertEqual(optical.chart(report), (out / "bw28-optical.svg").read_text())
