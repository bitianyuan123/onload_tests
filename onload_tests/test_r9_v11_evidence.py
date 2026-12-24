from unittest import TestCase

from .r9_v11_evidence import ALL, REMOTE, audit


def _archive():
    timing = """=== ./records/section5-rounds-v11.md ===
r9_step_profile（10 steady batches，totals_ms，slowest 单批 ms）：
| arm | wall | onload | writeback | wait | commit | intent_set | data_set | confirm | 慢批 wall |
|---|---|---|---|---|---|---|---|---|---|
"""
    final = """=== ./records/section6-finals-evidence-v11.md ===
| arm | n | mean tok/s | CV | 五轮值 |
|---|---|---|---|---|
"""
    return (timing + "".join(f"| {arm} | 100 | 10 | 90 | 80 | 75 | 30 | 30 | — | 15 |\n" for arm in REMOTE)
            + final + "".join(f"| {arm} | 5 | 101 | 1.0% | 100/101/102/101/101 |\n" for arm in ALL)
            + "=== ./private/run.sh ===\nprivate text\n")


class SummaryTests(TestCase):
    def test_timing_scope_and_rounded_values(self):
        result = audit(_archive().replace("\n", "\r\n"))
        self.assertEqual(result["scope"], "text_summary_only")
        self.assertEqual(result["diagnostic"]["pull-gpu"]["wait_pct"], 80)
        self.assertEqual(result["diagnostic"]["pull-host"]["average_ms"]["intent_plus_data"], 6)
        self.assertEqual(result["final_repeat"]["packed"]["rounded_values_mean"], 101)
        self.assertNotIn("private", str(result))

    def test_incomplete_invalid_or_ambiguous_summary(self):
        text = _archive()
        for bad in (text * 2, text.replace("pull-gpu", "pull-host"), text.replace("80 |", "91 |"),
                    text.replace("100/101", "nan/101"), text.replace("100/101", "100")):
            with self.assertRaises(ValueError):
                audit(bad)
