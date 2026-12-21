import json
from pathlib import Path
import unittest

from . import lab_archive_v71 as audit


class ArchiveV71Test(unittest.TestCase):
    def test_sign_interval_and_missing_values(self):
        self.assertEqual(audit._estimate("−5.2", ["−8.1", "-1.0"])["verdict"], "faster")
        self.assertEqual(audit._estimate("+5.2", ["1.0", "8.1"])["verdict"], "slower")
        self.assertEqual(audit._estimate("5.2", ["0", "8.1"])["verdict"], "inconclusive")
        self.assertEqual(audit._estimate("5.2", None)["verdict"], "unknown")
        for value, ci in (("NaN", None), ("1", ["2", "3"]), ("-5.0", ["-6.0"]), ("0", ["0", "1", "2"])):
            with self.assertRaises(ValueError):
                audit._estimate(value, ci)

    def test_single_rejects_misalignment_and_duplicates(self):
        header = "label,candidate,metric,mean_delta_us,ci95_low_us,ci95_high_us,improved_pairs\n"
        row = "x,a256,onload_p50,4.00,0.00,0.00,0\n"
        self.assertEqual(audit._table(header + row, False)["x"]["a256"]["verdict"], "unknown")
        for bad in (row + row, row.replace("p50", "p99"), row.replace("x,", "x,extra,")):
            with self.assertRaises(ValueError):
                audit._table(header + bad, False)

    def test_malformed_dynamic_table_must_match_markdown(self):
        labels = list(audit._LOCAL + audit._REMOTE)
        md = ["## §5.2", "|header|", "|---|"]
        raw = ["label,group,mean_delta_us,note"]
        for label in labels:
            row = [label, "off(tiled,off候选)", "−2.0", "[−3.0, −1.0]", "ok"]
            md.append("| " + " | ".join(row) + " |")
            raw.append(" , ".join(row) + " ,")
        raw += ["- 验收", "无行表"]
        text = "\n".join(raw)
        result = audit._dynamic(text, "\n".join(md))
        self.assertEqual(result["remote_faster"], list(audit._REMOTE))
        for bad in (text.replace("−2.0", "+2.0", 1), text + "\nextra"):
            with self.assertRaises(ValueError):
                audit._dynamic(bad, "\n".join(md))

    def test_checked_in_comparisons(self):
        content = (Path(__file__).resolve().parents[1] / "docs/compat/lab-archive-v71-stats.json").read_text()
        self.assertNotIn("/root/", content)
        data = json.loads(content)
        self.assertEqual(data["originals_index_bytes"], 0)
        self.assertEqual(data["v3_reference_onload"], audit._v3())
        screens = data["v71_screening_onload_p50"]
        gaps = screens["history_screen2"]["gaps_if_common_baseline_us"]
        self.assertEqual((gaps["local_minus_native"], gaps["local_minus_pinned"]), (299.07, 49.38))
        self.assertNotIn("local_minus_native", screens["history_device"]["gaps_if_common_baseline_us"])
        self.assertEqual(data["single_onload_p50"]["wins_le_two_with_interval"], 4)
        self.assertEqual(data["single_onload_p50"]["missing_intervals"], 73)
        formal = data["formal_mean_of_paired_deltas"]
        self.assertEqual(formal["ci_below_zero_counts"], dict(onload_p50=5, onload_p99=4, wall_p99=3,
                                                              cpu_mean=5, with_write_p99=1, sequence_per_step=4))
        direct = formal["contrasts"]["formald"]
        self.assertEqual(direct["reported_unspecified_onload_delta_us"], -55.4)
        self.assertEqual(direct["metrics"]["onload_p99"]["delta_us"], -56.83)
        self.assertEqual(direct["metrics"]["with_write_p99"]["verdict"], "inconclusive")
        dynamic = data["sec5_dynamic"]
        self.assertEqual(len(dynamic["remote_slower"]), 7)
        self.assertEqual(len(dynamic["remote_fixed_controls"]), 4)
        self.assertTrue(set(dynamic["remote_fixed_controls"]) <= set(dynamic["remote_slower"]))
        self.assertFalse(data["profile_sec6"]["cold_read_measured"])
        self.assertTrue(data["limitations"]["formald_sequence_conflict"])


if __name__ == "__main__":
    unittest.main()
