import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import uuid4

from .residency_tune import select
from .residency_matrix import plan


class TestSelection(unittest.TestCase):
    def setUp(self):
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.dirs = []
        self.reports = {}
        for i, (cost, cpu) in enumerate(((12, 8), (8, 8), (3, 11))):
            folder = Path(work.name) / str(i)
            folder.mkdir()
            p = plan(arms=["staged"], policies={"staged": dict(io_workers=i+1)})
            p["trial_id"] = uuid4().hex
            (folder / "plan.json").write_text(json.dumps(p))
            ids = {k: "a" * 64 for k in ("software_id", "client_id", "route_config_id", "residency_environment_id")}
            (folder / "check-staged.json").write_text(json.dumps(dict(provenance=ids, gpu="gpu",
                replay=dict(trace_id="x", batch_schedule_id="y"))))
            row = dict(samples=1200, steady_itl_samples=1300, cpu_ms_per_token=cpu,
                       tokens_per_s=10, onload_p99_ms=cost, steady_itl_p99_ms=20)
            self.reports[folder] = dict(plan_id=str(i), medians=dict(staged=row),
                                        trials=dict(staged=[row.copy() for _ in range(3)]))
            self.dirs.append(folder)
        helper = patch("onload_tests.residency_tune.compare", side_effect=self.reports.get)
        helper.start()
        self.addCleanup(helper.stop)

    def test_cpu_and_variation_lose_to_stable_gain(self):
        selected = select(self.dirs, ["staged"])
        self.assertEqual(selected["policies"]["staged"]["io_workers"], 2)
        self.assertEqual(selected["candidates"]["staged"][2]["excluded"], ["cpu"])
        self.reports[self.dirs[1]]["trials"]["staged"][0]["tokens_per_s"] = 1
        self.assertEqual(select(self.dirs, ["staged"])["policies"]["staged"]["io_workers"], 1)
        self.reports[self.dirs[0]]["trials"]["staged"][0]["onload_p99_ms"] = 1
        with self.assertRaisesRegex(ValueError, "unstable"):
            select(self.dirs, ["staged"])

    def test_distinct_batch_support_and_lifecycle_ranking(self):
        with self.assertRaisesRegex(ValueError, "distinct"):
            select(self.dirs, ["staged"], goal="decode")
        for i, trial in enumerate(self.reports.values()):
            for record in [trial["medians"]["staged"], *trial["trials"]["staged"]]:
                record.update(steady_batch_samples=1100, steady_batch_tokens_per_s=100 + i,
                              steady_active_cpu_ms_per_token=4, steady_itl_p99_ms=20-i, tokens_per_s=10-i/10)
        self.assertEqual(select(self.dirs, ["staged"], goal="decode")["policies"]["staged"]["io_workers"], 2)
        self.assertEqual(select(self.dirs, ["staged"], goal="lifecycle")["policies"]["staged"]["io_workers"], 1)
        self.reports[self.dirs[1]]["medians"]["staged"]["steady_active_cpu_ms_per_token"] = 8
        self.assertEqual(select(self.dirs, ["staged"], goal="decode")["policies"]["staged"]["io_workers"], 1)

    def test_different_unsealed_bytes_rejected(self):
        for i, directory in enumerate(self.dirs):
            path = directory / "plan.json"
            p = json.loads(path.read_bytes())
            p["workload"]["decode_writeback"] = True
            path.write_text(json.dumps(p))
            for row in self.reports[directory]["trials"]["staged"]:
                row["decode_unsealed_bytes"] = i * 256
        with self.assertRaisesRegex(ValueError, "unsealed"):
            select(self.dirs, ["staged"])

    def test_foreign_configuration_and_duplicate_trial_rejected(self):
        with self.assertRaises(ValueError):
            select([self.dirs[0]] * 2, ["staged"])
        path = self.dirs[2] / "check-staged.json"
        row = json.loads(path.read_text())
        row["provenance"]["client_id"] = "c" * 64
        path.write_text(json.dumps(row))
        with self.assertRaisesRegex(ValueError, "mixed"):
            select(self.dirs, ["staged"])
