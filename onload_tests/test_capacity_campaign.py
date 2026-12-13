from contextlib import ExitStack
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch

from . import capacity_campaign as campaign
from . import capacity_sweep
from .test_capacity_sweep import ARGS, invoke


class TestCapacityCampaign(unittest.TestCase):
    def setUp(self):
        stack = self.stack = ExitStack()
        self.addCleanup(stack.close)
        self.root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        rc, raw = invoke("plan", *ARGS, "--out", str(self.root))
        self.assertEqual(rc, 0)
        self.args = SimpleNamespace(plan=self.root / "plan.json", gate=self.root / "gate.json",
                                    routes="staged", scope_runner=self.root / "runner",
                                    config=self.root / "config.json", deployment_manifest=self.root / "manifest",
                                    evidence_key_file=self.root / "key", owner_id="B", consumer_id="A",
                                    environment_id="site")
        self.tag = {"condition_id": "site", "scope_runner_sha256": "test"}
        self.args.plan.write_text(raw)
        self.args.gate.write_text(json.dumps({"status": "BLOCKED", "condition_id": "site", "modes": {
            "staged": {"status": "VERIFIED", "run_id": "unique"}, "required": {"status": "BLOCKED"}}}))
        stack.enter_context(patch.object(campaign, "conditions", return_value=self.tag))
        self.point_dir, self.point = next(campaign.frozen_points(self.args.plan))
        self.touched = []

    def fake_scope(self, args, **kwargs):
        phase = args[args.index("--phase") + 1]
        variant = args[args.index("--variant") + 1]
        path = self.point_dir / f"{phase}-{variant}.json"
        self.assertTrue(path.with_suffix(".pending").is_file())
        self.assertFalse(path.with_suffix(".scope-ok").exists())
        self.touched.append(path)
        path.write_text(json.dumps({"capture_id": path.stem}))
        return SimpleNamespace(returncode=0)

    def test_failed_finish_keeps_capture_pending_and_blocks_resume(self):
        def fail_after_work(*args, **kwargs):
            self.fake_scope(*args, **kwargs)
            return SimpleNamespace(returncode=1)

        with patch.object(campaign.subprocess, "run", side_effect=fail_after_work) as runner:
            result = campaign.campaign(self.args)
            self.assertEqual((result["status"], result["phase"], result["variant"]), ("FAILED", "check", "local-serial"))
            path, = self.touched
            self.assertTrue(path.exists())
            self.assertTrue(path.with_suffix(".pending").exists())
            self.assertFalse(path.with_suffix(".scope-ok").exists())
            with self.assertRaisesRegex(ValueError, "unresolved"):
                capacity_sweep.verify_receipt(path)
            with self.assertRaisesRegex(ValueError, "unresolved"):
                campaign.campaign(self.args)
            runner.assert_called_once()

    def test_staged_campaign_reuses_only_closed_scopes_with_matching_sha(self):
        def checked(directory, point, phase, variant):
            self.assertEqual(directory, self.point_dir)
            self.assertEqual(point, self.point)
            return {"run": {"backend": "local" if variant.startswith("local") else "datasystem",
                            "provenance": {"evidence_gaps": []}}}
        with (patch.object(campaign.subprocess, "run", side_effect=self.fake_scope) as runner,
              patch.object(capacity_sweep, "read_capture", side_effect=checked),
              patch.object(campaign.replay_pressure, "capture_gaps", return_value=[]),
              patch.object(campaign.replay_pressure, "pool_read_gaps", return_value=[])):
            report = campaign.campaign(self.args)
            self.assertEqual((report["status"], report["completed_captures"]), ("CAPACITY_SCOPES_COMPLETE", 16))
            self.assertTrue((self.root / "capacity-campaign.json").is_file())
            self.assertTrue(all("required" not in p.name for p in self.touched))
            for path in self.touched:
                self.assertFalse(path.with_suffix(".pending").exists())
                capacity_sweep.verify_receipt(path)
            self.assertEqual(campaign.campaign(self.args), report)
            self.assertEqual(runner.call_count, 16)
            self.touched[0].write_text("{}")
            with self.assertRaisesRegex(ValueError, "scope receipt"):
                campaign.campaign(self.args)
            self.assertEqual(runner.call_count, 16)

    def test_blocks_missing_required_and_mixed_manual_directory(self):
        with patch.object(campaign.subprocess, "run") as runner:
            self.args.routes = "both"
            self.assertEqual(campaign.campaign(self.args)["status"], "BLOCKED")
            self.assertFalse((self.root / "capacity-campaign.json").exists())
            self.args.routes = "staged"
            (self.point_dir / "r1-local-low.json").write_text("{}")
            with self.assertRaisesRegex(ValueError, "manual"):
                campaign.campaign(self.args)
            runner.assert_not_called()


if __name__ == "__main__":
    unittest.main()
