from unittest import TestCase
from unittest.mock import patch

from .r9_row_cost import run


class RowCostTests(TestCase):
    def test_equal_work_and_guards(self):
        for pattern, unique_hits in (("hot", 32), ("partial", 24), ("rotate", 0)):
            results = []
            for mode in ("packed", "pull"):
                for cache in ("off", "rows"):
                    with self.subTest(mode=mode, pattern=pattern, cache=cache):
                        data = run(mode, pattern, cache, steps=12, warmup=2, move_targets=True)
                        results.append(data["output_sha256"])
                        hits = 12 * unique_hits if cache == "rows" else 0
                        self.assertEqual(data["hits"], hits)
                        self.assertEqual(data["cold_bytes"], (12 * 32 - hits) * 584)
                        self.assertEqual(data["steady_wall_ns"]["samples"], 12)
                        self.assertEqual(data["queue"]["wrs"], data["queue"]["completions"])
                        self.assertTrue(data["released"])
                        self.assertFalse(data["physical_transport_verified"])
            self.assertEqual(len(set(results)), 1)

    def test_equal_hits_equal_source_different_batch_coverage(self):
        for mode in ("pull", "packed"):
            a, b = [run(mode, pattern, "rows", warmup=20, steps=40) for pattern in ("burst", "spread")]
            for key in ("source_histogram_sha256", "cold_bytes", "hits"):
                self.assertEqual(a[key], b[key])
            self.assertEqual(a["hits"], 1216)
            self.assertEqual((a["full_hits"], b["full_hits"]), (38, 0))
            self.assertEqual(a["wall_by_cold_rows_ns"][32]["samples"], 2)
            self.assertEqual(b["p99_tail_n"], b["p99_tail_cold"])

    def test_planar_slots_reduce_descriptors(self):
        a, b = [run("pull", "rotate", "rows", warmup=4, steps=28, planes=planes)
                for planes in (False, True)]
        for k in ("output_sha256", "cold_bytes"):
            self.assertEqual(a[k], b[k])
        self.assertEqual(a["queue"]["wrs"], b["queue"]["wrs"])
        self.assertLess(b["queue"]["sges"], a["queue"]["sges"])

    def test_reject_invalid_and_profile_separately(self):
        with self.assertRaises(ValueError):
            run("pull", "hot", "off", steps=0)
        with patch.dict("os.environ", HISPARSE_ROW_ENGINE="python"):
            report = run("pull", "partial", "rows", steps=4, warmup=0, profile=True)
        self.assertTrue(report["profile_calls_self_cumulative_ns"])
        self.assertEqual(report["native_batches"], 0)
