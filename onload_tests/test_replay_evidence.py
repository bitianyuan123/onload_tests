from copy import deepcopy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from onload_tests.replay_evidence import collect_evidence, resolve_client_options


class TestReplayEvidence(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.base = Path(workspace.name)
        self.key = self.base / "local-secret"
        self.key.write_bytes(b"a" * 32)
        self.manifest = self.base / "deployment"
        self.document = dict(
            schema=1, software=dict(worker_a_sha256="a"*64, worker_b_sha256="b"*64, driver_version="570",
                                    cuda_runtime_version="12.8", ub_version="b089", provider_build="test0123",
                                    bindings_build="test4567"),
            deployment=dict(worker_a_common_flags_sha256="c"*64, worker_b_common_flags_sha256="d"*64,
                            topology_id="private-topology-1", placement_id="a-is-reader-b-is-owner",
                            observer_profile_id="profile-1"),
        )
        self.manifest.write_text(json.dumps(self.document))
        self.config = dict(local={"host": "private-address-a"}, owner={"host": "private-address-b"},
                           client_options={"token": "low-entropy-private-value"}, window_bytes=4096, profile=True)

    def evidence(self, config=None):
        return collect_evidence(config=self.config if config is None else config,
                                manifest_path=self.manifest, key_file=self.key, store=object())

    @patch("onload_tests.replay_evidence._runtime_identity", return_value={"bridge": "content-A"})
    def test_comparison_fingerprints_and_no_secrets(self, runtime):
        before = self.evidence()
        self.assertEqual(before["evidence_gaps"], [])
        direct = {**self.config, "rh2d_mode": "required", "rh2d_provider": "multirail",
                  "rh2d_multirail": {"rails": ["private-a", "private-b"]}}
        result = self.evidence(direct)
        staged = self.evidence({**direct, "rh2d_mode": "staged"})
        pull = self.evidence({**self.config, "read_transport": {"provider": "private-reader"}})
        self.assertEqual(pull["store_client_id"], staged["store_client_id"])
        self.assertNotEqual(pull["client_id"], staged["client_id"])
        self.assertNotEqual(pull["route_config_id"], staged["route_config_id"])
        self.assertNotEqual(pull["store_client_id"], self.evidence({**self.config, "namespace": "new"})["store_client_id"])
        for k in ("common_config_id", "placement_id", "software_id"):
            self.assertEqual(staged[k], result[k])
        self.assertNotEqual(before["common_config_id"], result["common_config_id"])
        self.assertNotEqual(staged["route_config_id"], result["route_config_id"])
        self.assertNotEqual(result["route_config_id"], self.evidence({**direct, "rh2d_multirail": {}})["route_config_id"])
        self.assertEqual(before, self.evidence({**self.config, "rh2d_mode": "staged"}))
        self.assertNotIn("private", json.dumps(result))
        for field, off, on in (("HISPARSE_BATCH_ACQUIRE", "0", "1"),
                               ("HISPARSE_PUBLISH_WORKERS", "0", "2"),
                               ("HISPARSE_CLOSE_BATCH_SIZE", "1", "256")):
            with patch.dict("os.environ", {field: off}):
                changed = self.evidence()
            with patch.dict("os.environ", {field: on}):
                enabled = self.evidence()
            self.assertNotEqual(changed["common_config_id"], enabled["common_config_id"])
        self.assertNotEqual(before["common_config_id"], self.evidence({**self.config, "window_bytes": 8192})["common_config_id"])
        runtime.return_value = {"bridge": "content-B"}
        self.assertNotEqual(before["software_id"], self.evidence()["software_id"])
        self.key.write_bytes(b"b"*32)
        self.assertNotEqual(before["common_config_id"], self.evidence()["common_config_id"])

    @patch("onload_tests.replay_evidence._runtime_identity", return_value={"bridge": "content-A"})
    def test_changed_manifest_is_attributed_to_the_correct_id(self, _runtime):
        before = self.evidence()
        for section, field, value, metric in (
            ("software", "worker_a_sha256", "0"*64, "software_id"),
            ("deployment", "worker_b_common_flags_sha256", "2"*64, "common_config_id"),
            ("deployment", "observer_profile_id", "profile-2", "common_config_id"),
            ("deployment", "placement_id", "reversed", "placement_id"),
        ):
            doc = deepcopy(self.document)
            doc[section][field] = value
            self.manifest.write_text(json.dumps(doc))
            with self.subTest(field=field):
                self.assertNotEqual(self.evidence()[metric], before[metric])

    @patch("onload_tests.replay_evidence._runtime_identity", return_value={})
    def test_external_options_are_frozen_and_private(self, _runtime):
        before = self.evidence()
        config = dict(self.config)
        external = self.base / "private-path"
        external.write_text(json.dumps(config.pop("client_options")))
        config["client_options_file"] = str(external)
        merged = resolve_client_options(config)
        self.assertEqual(self.evidence(merged), before)
        self.assertEqual(self.evidence(config), before)
        external.write_text('{"token":"rotated"}')
        self.assertNotEqual(self.evidence(config)["common_config_id"], before["common_config_id"])
        self.assertEqual(self.evidence(merged), before)
        self.assertIn("client_options_file", config)
        external.unlink()
        failure = self.evidence(config)
        self.assertTrue(failure["evidence_gaps"])
        self.assertNotIn(str(external), str(failure))
        with self.assertRaisesRegex(ValueError, "only one"):
            resolve_client_options({**config, "client_options": {}})

    def test_missing_config_and_unloaded_modules_do_not_create_proof(self):
        with patch.dict(sys.modules, {"yr.datasystem.lib.libds_client_py": None}):
            self.assertIsNone(self.evidence()["software_id"])
        self.key.unlink()
        incomplete = self.evidence()
        self.assertTrue(incomplete["evidence_gaps"])
        self.assertIsNone(incomplete["common_config_id"])
        self.key.write_bytes(b"x"*32)
        self.manifest.write_text('{"schema":1,"software":{"worker_a_sha256":"private-wrong"}}')
        failure = self.evidence()
        self.assertTrue(failure["evidence_gaps"])
        self.assertIsNone(failure["software_id"])
        self.assertIsNone(failure["common_config_id"])
        self.assertIsNone(failure["placement_id"])
        self.assertNotIn("private-", str(failure))
