import json
from pathlib import Path
import tempfile
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from onload_tests import capacity_campaign, field_campaign as campaign, replay_evidence, route_matrix
from onload_tests.test_route_matrix import observed


class TestFieldCampaign(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.args = SimpleNamespace(out=root / "runs", config=root / "cfg.json", evidence_key_file=root / "key",
                                    deployment_manifest=root / "site.json", environment_id="test", owner_id="B",
                                    consumer_id="A", scope_runner=root / "scope", all_cells=False, cell=["split"],
                                    ttft_slo_ms=None, tpot_slo_ms=None)
        self.args.evidence_key_file.write_bytes(b"k" * 32)
        self.options = root / "options.json"
        self.options.write_text('{"token":"private-test-only"}')
        self.args.config.write_text(json.dumps({"client_options_file": str(self.options), "rh2d_mode": "required"}))
        self.args.deployment_manifest.write_text(json.dumps({
            "schema": 1, "software": {k: "a" * 64 for k in replay_evidence.SOFTWARE_FIELDS},
            "deployment": {k: "b" * 64 for k in replay_evidence.DEPLOYMENT_FIELDS}}))
        self.args.scope_runner.touch()

    def step(self, directory, label, module, flags):
        mode, name = label.split("-")
        self.assertEqual(flags[flags.index("--config") + 1], str(self.args.config))
        self.assertEqual(flags[flags.index("--mode") + 1], mode)
        if name == "preflight":
            return 0, dict(status="PREFLIGHT_OK", mode=mode)
        rid = flags[flags.index("--run-id") + 1]
        if name == "view":
            return 0, dict(status="OK", mode=mode, initial_placement_checked=True, private_request_closed=True,
                           checked_guard_bytes=320, selected_bytes=256, window_bytes=0,
                           route_pages={"rh2d_fallback": 0, "rh2d": int(mode == "required")},
                           sampled_consumer_replica_after_read=False,
                           materialized_bytes=1024 if mode == "staged" else 0)
        if name == "smoke":
            return 0, dict(run_id=rid, rh2d_mode=mode, device="cuda", prefill_pages=3,
                           check={"matched_tokens": 24, "attention": "passed"})
        return 0, dict(run_id=rid, purged_test_pages=3)

    def gate(self, step):
        with patch.object(campaign, "execute_step", side_effect=step):
            report = campaign.gate(self.args)
        self.args.gate = Path(report["report"])
        return report

    def test_pd_and_immutable_policies_change_capture_identity(self):
        for key, value in (("HISPARSE_PD_EXTENT_PAGES", "16"), ("HISPARSE_PD_PUBLIC_PAGES", "2"),
                           ("HISPARSE_PD_PIPELINE", "1"), ("DATASYSTEM_IMMUTABLE_GROUP_MODE", "batch"),
                           ("DATASYSTEM_IMMUTABLE_BATCH_WORKERS", "4")):
            with self.subTest(key=key), patch.dict(os.environ, {}):
                os.environ.pop(key, None)
                prior = campaign.conditions(self.args)
                os.environ[key] = value
                self.assertNotEqual(campaign.conditions(self.args), prior)

    def test_missing_required_still_measures_staged_and_never_launches_paired_sweep(self):
        def missing(directory, label, module, flags):
            if label == "required-preflight":
                return 77, {}
            return self.step(directory, label, module, flags)

        report = self.gate(missing)
        self.assertEqual(report["modes"]["staged"]["status"], "VERIFIED")
        self.assertEqual(report["modes"]["required"]["step"], "preflight")
        with patch.object(campaign.subprocess, "run") as run:
            self.assertEqual(campaign.sweep(self.args)["status"], "BLOCKED")
            run.assert_not_called()
        self.assertNotIn("private-test", self.args.gate.read_text())

    def test_staged_only_gate_never_probes_or_releases_paired_routes(self):
        self.args.routes = "staged"
        steps = []
        def step(directory, label, module, flags):
            steps.append(label)
            return self.step(directory, label, module, flags)

        record = self.gate(step)
        self.assertEqual(steps, ["staged-preflight", "staged-view", "staged-smoke", "staged-purge"])
        self.assertEqual(record["status"], "STAGED_FUNCTIONAL_READY")
        identity = record["condition_id"]
        self.assertIsNone(capacity_campaign.check_gate(record, "staged", identity))
        self.assertEqual(capacity_campaign.check_gate(record, "both", identity), "BLOCKED")
        self.assertEqual(campaign.sweep(self.args)["status"], "BLOCKED")
        record["modes"]["staged"]["run_id"] = ""
        with self.assertRaises(ValueError):
            capacity_campaign.check_gate(record, "staged", identity)

    def test_bad_subview_receipt_stops_before_benchmark(self):
        def wrong(directory, label, module, flags):
            rc, result = self.step(directory, label, module, flags)
            if label == "required-view":
                result["materialized_bytes"] = 1
            return rc, result

        out = self.gate(wrong)
        self.assertEqual((out["status"], out["modes"]["required"]["step"]), ("FAILED", "view"))

    def test_unconfirmed_scope_with_no_capture_is_not_restarted(self):
        self.gate(self.step)
        with patch.object(campaign.subprocess, "run", return_value=SimpleNamespace(returncode=1)) as runner:
            self.assertEqual(campaign.sweep(self.args)["status"], "FAILED")
            with self.assertRaisesRegex(ValueError, "reconcile incomplete worker"):
                campaign.sweep(self.args)
            runner.assert_called_once()

    def test_scope_settings_track_the_worker_launcher_and_limit(self):
        hook = self.args.out.parent / "start"
        hook.write_text("start v1")
        with patch.dict(os.environ, {"HS_A_WORKER_START": str(hook), "HS_MEMORY_MAX_BYTES": "256"}):
            before = campaign.scope_settings(self.args)
            hook.write_text("start v2")
            self.assertNotEqual(campaign.scope_settings(self.args), before)
            self.assertEqual(before["scope_limit"], "256")

    def test_resume_validates_raw_captures_order_and_bound_config(self):
        report = self.gate(self.step)
        self.assertEqual(report["status"], "PAIRED_FUNCTIONAL_READY")
        calls = []

        def scope(argv, **kwargs):
            mode, phase = (argv[argv.index("--" + k) + 1] for k in ("mode", "phase"))
            output = route_matrix.capture_path(self.args.out, "split", phase, mode)
            output.parent.mkdir(exist_ok=True)
            output.write_text(json.dumps(observed("split", phase, mode)))
            calls.append((phase, mode))
            return SimpleNamespace(returncode=0)

        with patch.object(campaign.subprocess, "run", side_effect=scope):
            self.assertEqual(campaign.sweep(self.args)["status"], "MATCHED_ROUTE_REPLAY")
            self.assertEqual(campaign.sweep(self.args)["status"], "MATCHED_ROUTE_REPLAY")
            self.assertEqual(calls, [(m["phase"], m["mode"]) for m in route_matrix.plan("split")["order"]])
            path = route_matrix.capture_path(self.args.out, "split", "r2", "required")
            saved = json.loads(path.read_bytes())
            saved["run"]["data"]["transfer"]["read_rh2d_fallback_pages"] = 1
            path.write_text(json.dumps(saved))
            with self.assertRaisesRegex(ValueError, "digest unconfirmed"):
                campaign.sweep(self.args)
            with self.assertRaisesRegex(ValueError, "delivered work"):
                route_matrix.arm_gaps(saved, "required", False)
            self.options.write_text('{"token":"changed"}')
            with self.assertRaisesRegex(ValueError, "conditions differ"):
                campaign.sweep(self.args)
