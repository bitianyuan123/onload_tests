import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk
from . import r9_shm_owner_check as check
from .test_read_segments import PoolKV


class _MappedKV(PoolKV):
    def set_immutable(self, key, value, **options):
        super().set_immutable(key, value, **options)
        if len(value) == 37440:
            self.map_page(SimpleNamespace(key=key, size=len(value)), name=key, offset=64, size=131072)


class TestOwnerCheck(TestCase):
    def setUp(self):
        sdk = load_test_sdk()
        self.kv = _MappedKV()
        self.store = sdk.HiSparseStore(self.kv, 2 << 20, integrity_mode="standard", profile=True)
        self.enterContext(patch.dict(sys.modules, {"yr.datasystem.hisparse": sdk}))
        self.enterContext(patch.object(check, "_open", return_value=self.store))

    def tearDown(self):
        self.assertFalse(self.kv.objects)
        self.assertEqual(self.store.window_used, 0)

    def test_only_admission_touches_worker_with_both_segment_sizes(self):
        for chunk in (0, 65536):
            row = check.probe({}, owner_id="B", chunk_bytes=chunk)
            self.assertEqual(row["spans"], 1024)
            self.assertEqual(row["selected_bytes"], 299008)
            self.assertEqual(row["reclaimed_keys"], 12)
            self.assertEqual(row["owner"]["registered_bytes"], 4 * (chunk or 131072))
            self.assertFalse(row["physical_transport_verified"])
            self.assertFalse(any(row["steady"].values()))
        self.assertEqual(self.kv.lookups, [4, 4])

    def test_refused_registration_is_reclaimed(self):
        with self.assertRaises(BufferError):
            check.probe({}, owner_id="B", max_registered_bytes=65536)

    def test_failed_check_does_not_echo_credentials(self):
        with TemporaryDirectory() as temp:
            config, output = Path(temp) / "input", Path(temp) / "report"
            config.write_text(json.dumps(dict(expected_owner_id="private-identity")))
            status = check.main(["--config", str(config), "--owner-id", "actual-owner", "--output", str(output)])
            self.assertEqual(status, 1)
            self.assertNotIn("private-identity", output.read_text())
            self.assertNotIn("actual-owner", output.read_text())
