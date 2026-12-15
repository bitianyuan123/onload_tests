import json
from pathlib import Path
import tempfile
import unittest

from .field_evidence import audit_series


def capture(phase, arm, duration):
    nbytes = 3 * 2048
    row = dict(phase=phase, arm=arm, fill=arm, status="OK", tokens=2560, wall_s=duration, elapsed_s=duration,
               miss_batch_samples=2304, steady_itl_samples=2272, steady_itl_p99_ms=duration,
               steady_onload_p99_ms=duration, tokens_per_s=2560 / duration, admissions=3, lookups=8, hits=5,
               replay_cpu_ms=5120, a_worker_cpu_ms=2560, b_owner_cpu_ms=2560,
               verified_attention_outputs=10240 if phase == "check" else 0, quarantined_bytes=0,
               cpu_copy_bytes=nbytes, sdk_materialized_bytes=nbytes, registered_fill_bytes=0,
               registered_provider_elapsed_ms=0)
    if arm == "dualreg":
        row.update(cpu_copy_bytes=0, sdk_materialized_bytes=0, registered_fill_bytes=nbytes,
                   registered_provider_elapsed_ms=15, registered_rails=1,
                   rails=dict(rail_0=dict(posted_wrs=3, posted_bytes=nbytes, completed_bytes=nbytes, cq_errors=0)))
    return row


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.rows = [capture(phase, arm, ms) for phase in ("check", "r1", "r2", "r3")
                     for arm, ms in (("copy", 10), ("dualreg", 15))]

    def audit(self):
        (self.root / "sample-summary.json").write_text(json.dumps(dict(rows=self.rows)))
        return audit_series(self.root, "sample", 3, 1)

    def test_empty_raw_is_reported_and_check_round_excluded(self):
        (self.root / "sample-r3-dualreg.json").touch()
        self.rows[0]["steady_itl_p99_ms"] = 300
        self.rows[0]["endpoint"] = "private"
        result = self.audit()
        self.assertEqual(result["raw_coverage"]["r3-dualreg"], "empty")
        self.assertEqual(result["raw_timed_pairs"], [])
        self.assertEqual(result["paired_delta_over_copy_median_pct"]["steady_itl_p99_ms"], 50)
        self.assertEqual(result["arms"]["dualreg"]["three_process_cpu_ms_per_token"], 4)
        self.assertNotIn("private", json.dumps(result))

    def test_no_silent_selection_of_duplicate_or_unpaired_work(self):
        self.rows.append(self.rows[-1])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            self.audit()
        self.rows.pop()
        self.rows[-1].update(hits=6, lookups=9)
        with self.assertRaisesRegex(ValueError, "work differs"):
            self.audit()

    def test_reject_wrong_completion_and_wrong_sample_count(self):
        rail = self.rows[-1]["rails"]["rail_0"]
        rail["completed_bytes"] = 0
        with self.assertRaisesRegex(ValueError, "completion"):
            self.audit()
        rail["completed_bytes"] = rail["posted_bytes"]
        self.rows[-1]["miss_batch_samples"] = 288
        with self.assertRaisesRegex(ValueError, "incomplete sample"):
            self.audit()
