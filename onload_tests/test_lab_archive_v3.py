import json
from pathlib import Path
from random import Random
import unittest

from . import lab_archive_v3 as archive


def _row(arm, i, ns):
    return dict(group="final", arm=arm, round=str(i), **dict.fromkeys(archive._METRICS, str(ns)))


class ArchiveV3Test(unittest.TestCase):
    def test_pairs_use_round_id_and_preserve_the_whole_pair(self):
        rows = [_row("read", i, 1000 + i*100) for i in range(8)]
        rows.extend(_row("write", i, 998 + i*100) for i in reversed(range(8)))
        arms = archive._rounds("final", rows)
        stats = archive._pair(arms["read"], arms["write"])["onload_p99_ns"]
        self.assertEqual(stats["paired_deltas_ns"], [-2]*8)
        self.assertEqual(stats["improved_pairs"], 8)
        self.assertEqual(stats["paired_ci95_ns"], [-2, -2])
        small = archive._pair(arms["read"][:2], arms["write"][:2])
        self.assertIsNone(small["onload_p99_ns"]["paired_ci95_ns"])
        for bad in (rows[:-1], rows + rows[:1], [dict(rows[0], arm="/redacted/host"), *rows[1:]],
                    [dict(rows[0], onload_p99_ns="1"), *rows[1:]]):
            with self.assertRaises(ValueError):
                archive._rounds("final", bad)

    def test_nearest_rank_pooled_limits(self):
        self.assertEqual(archive._pooled_bounds(list(range(8)), 127), [2, 7])
        rng = Random(47)
        for size in (1, 25, 100, 127, 128, 1024):
            samples = [sorted(rng.randrange(9000) for _ in range(size)) for _ in range(8)]
            q = [r[(99*size-1)//100] for r in samples]
            pooled = sorted(t for r in samples for t in r)[(99*size*8-1)//100]
            lo, hi = archive._pooled_bounds(q, size)
            self.assertLessEqual(lo, pooled)
            self.assertLessEqual(pooled, hi)

    def test_strata_keep_threshold_ties_in_normal_and_weight_by_population(self):
        text = ("# active_steps=100 slow_kept=1 normal_kept=2 of 99\n"
                "ordinal,onload_ns,wall_ns,misses,pages,newest,classification\n"
                "1,105,109,108,28,0,slow\n"
                "2,4,10,108,28,0,normal\n"
                "3,6,11,108,28,0,normal\n")
        profile = dict(active_steps=100, onload_p99_ns=6, onload_max_ns=105)
        stats = archive._strata(text, profile)
        self.assertEqual(stats["population_weighted_mean_estimate_ns"]["onload"], 6)
        self.assertEqual(stats["slow_minus_sampled_normal_mean_ns"]["onload"], 100)
        for bad in (text.replace("3,6", "2,6"), text.replace("3,6", "3,7"),
                    text.replace("2,4,10", "2,4,1"), text.replace("normal_kept=2", "normal_kept=3")):
            with self.assertRaises(ValueError):
                archive._strata(bad, profile)

    def test_checked_in_audit(self):
        raw = (Path(__file__).resolve().parents[1] / "docs/compat/lab-archive-v3-stats.json").read_text()
        data = json.loads(raw)
        self.assertNotIn("/root/", raw)
        self.assertEqual(data["evidence"]["empty_campaigns"], ["decode"])
        self.assertEqual(data["evidence"]["index_line_mismatches"]["rounds-decode.csv"], dict(indexed=10, actual=0))
        claims = data["claimed_with_write_pooled_p99"]
        self.assertEqual(claims["final"]["read-combined"]["feasible_range_ns"], [1684529, 1857119])
        self.assertFalse(claims["final"]["read-combined"]["compatible_after_rounding"])
        self.assertTrue(claims["holdout"]["read-combined"]["compatible_after_rounding"])
        arm = data["groups"]["final"]["paired"]["read-combined_minus_read"]
        self.assertEqual(arm["onload_p99_ns"]["paired_ci95_ns"], [1006.625, 28302.625])
        self.assertEqual(arm["with_write_p99_ns"]["mean_delta_ns"], -10378911)
        self.assertTrue(data["ablations"]["planner-cross"]["matches_rounded_summary"])
        self.assertFalse(data["ablations"]["submit"]["raw_pairs"])
        samples = data["stratified_samples"]
        self.assertEqual(samples["strata"]["normal"]["kept"], 514)
        self.assertEqual(samples["above_1ms_gap_counts_steps"]["3840"], 11)
        self.assertEqual(samples["strata"]["slow"]["onload"]["max_ns"], 42493101)
