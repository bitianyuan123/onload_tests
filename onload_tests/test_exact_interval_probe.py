"""Exercise the field probe without a worker or the URMA runtime."""

from contextlib import redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk
from . import exact_interval_probe as exact
from .test_packed_interval_probe import _PackedClient


class _Reader(_PackedClient):
    def supports_exact_packed_intervals(self):
        return True

    def set_immutable(self, *args, **kwargs):
        raise AssertionError("payload and metadata must be written by B")


class ExactIntervalProbeTest(unittest.TestCase):
    def setUp(self):
        self.reader, self.writer = _Reader(), _PackedClient()
        self.reader.objects = self.writer.objects
        self.config = dict(local=dict(host="read", port=1), owner=dict(host="write", port=2),
                           namespace="existing", durable=True, window_bytes=73728, rh2d_mode="required")
        clients = {"read": self.reader, "write": self.writer}
        modules = {"yr.datasystem.hisparse": load_test_sdk(),
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: clients[kw["host"]])}
        for change in (patch.dict(sys.modules, modules),
                       patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="0", HISPARSE_CHUNK_INDEX_MAX_BPS="0",
                                  HISPARSE_PACKED_INTERVALS="0", HISPARSE_INTEGRITY_MODE="strict")):
            change.start()
            self.addCleanup(change.stop)

    def tearDown(self):
        self.assertEqual(self.writer.objects, {"unrelated": b"preserve"})
        self.assertFalse(self.reader.packed_intervals)
        self.assertEqual(self.config["namespace"], "existing")
        self.assertTrue(self.config["durable"])

    def test_remote_coverage_split_and_full_read_controls(self):
        report = exact.probe(self.config, "B", "A")
        self.assertEqual(report["status"], "VERIFIED")
        self.assertEqual(report["exact_consumer_replicas"], 0)
        self.assertEqual(report["placement_checks"], 5)
        self.assertEqual(report["write_confirm_bytes"], 73728)
        self.assertEqual(report["unaligned"]["exact_bytes"], 86)
        self.assertEqual(report["unaligned"]["native_calls"], 1)
        self.assertEqual(report["split"]["sparse_split_bytes"], 259)
        self.assertEqual(report["split"]["native_calls"], 2)
        self.assertEqual(len(self.reader.intervals), 265)
        self.assertEqual(report["sample"]["sparse_sampled_pages"], 2)
        for mode in ("sample", "strict"):
            self.assertEqual(report[mode]["verified_bytes"], 73728)
            self.assertEqual(report[mode]["consumer_replicas_after_full_read"], 2)
        self.assertEqual(report["window_used"], 0)
        self.assertEqual(report["cleanup"], "completed")

    def test_legacy_requires_explicit_worker_rejection(self):
        with patch.object(_Reader, "read_intervals", side_effect=RuntimeError("Invalid packed key or group size")) as get:
            report = exact.probe(self.config, "B", "A", expect_legacy_rejection=True)
            self.assertEqual(report["status"], "REJECTION_VERIFIED")
            self.assertEqual(report["window_used"], 0)
            get.assert_called_once()
            with self.assertRaises(exact.Unsupported):
                exact.probe(self.config, "B", "A")
        with patch.object(_Reader, "read_intervals", side_effect=RuntimeError("completion unknown")) as get:
            with self.assertRaisesRegex(RuntimeError, "completion unknown"):
                exact.probe(self.config, "B", "A", expect_legacy_rejection=True)
            get.assert_called_once()
        with self.assertRaisesRegex(exact.ProbeError, "worker accepted"):
            exact.probe(self.config, "B", "A", expect_legacy_rejection=True)

    def test_data_or_replica_or_binding_failures_are_not_success(self):
        for damage in ("calls", "corrupt", "replica", "missing"):
            with self.subTest(damage=damage), patch.object(self.reader, "damage", damage):
                with self.assertRaises((ValueError, RuntimeError)):
                    exact.probe(self.config, "B", "A")
                self.assertEqual(self.writer.objects, {"unrelated": b"preserve"})
        with patch.object(_Reader, "supports_exact_packed_intervals", return_value=False):
            with self.assertRaises(exact.Unsupported):
                exact.probe(self.config, "B", "A", expect_legacy_rejection=True)

    def test_preflight_refuses_bad_endpoints_window_and_index(self):
        for opts in (dict(owner=self.config["local"]), dict(window_bytes=73727), dict(backend="mooncake"),
                     dict(expected_owner_id="other")):
            with self.subTest(opts=opts), self.assertRaises(exact.ProbeError):
                exact.probe(dict(self.config, **opts), "B", "A")
        with self.assertRaises(exact.ProbeError):
            exact.probe(self.config, "B", "B")
        with patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="576"), self.assertRaises(exact.ProbeError):
            exact.probe(self.config, "B", "A")
        self.assertFalse(self.reader.intervals)

    def test_redacted_cli_does_not_overwrite_or_hide_failure(self):
        with TemporaryDirectory() as dirname:
            config, output = Path(dirname) / "config.json", Path(dirname) / "report.json"
            config.write_text(json.dumps(self.config))
            args = ["--config", str(config), "--owner-id", "B", "--consumer-id", "A"]
            for error, code in (("Invalid packed key or group size", 77), ("private error", 1)):
                out = StringIO()
                with patch.object(_Reader, "read_intervals", side_effect=RuntimeError(error)), redirect_stdout(out):
                    self.assertEqual(exact.main(args), code)
                    self.assertNotIn(error, out.getvalue())
            self.assertEqual(exact.main(args + ["--output", str(output)]), 0)
            text = output.read_text()
            self.assertNotIn("existing", text)
            self.assertNotIn("hs1.", text)
            self.assertEqual(json.loads(text)["status"], "VERIFIED")
            with self.assertRaises(SystemExit), patch("sys.stderr", StringIO()):
                exact.main(args + ["--output", str(output)])
            self.assertEqual(output.read_text(), text)
