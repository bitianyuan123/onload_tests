from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload.ops import DrainError
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.owner_read_exports import OwnerReadExports
from hisparse_onload.registered_transport import BindUnsupported
from hisparse_onload.testing import load_test_sdk
from .staged_c4_probe import _PackedKV


class ExportTests(TestCase):
    def setUp(self):
        self.kv = _PackedKV()
        self.store = load_test_sdk().HiSparseStore(self.kv, 128, namespace="pull", integrity_mode="standard")
        self.private = self.store.private_request()
        self.refs = [self.private.put(str(i), bytes([i+1]) * 32) for i in range(3)]
        self.allowed = set(self.refs)
        self.table = OwnerMetadata()
        self.scope = self.table.install("peer", 1, self.private.store, self.refs, is_live=self.allowed.__contains__)
        self.ids = self.table.describe(self.scope, self.refs)
        self.revoke = Mock(return_value=None)
        self.seg = SimpleNamespace(read_only=True, isolated=True, registered_bytes=4096, descriptor=b"test",
                                   revoke_and_drain=self.revoke)
        self.register = Mock(return_value=self.seg)
        self.exports = OwnerReadExports(self.table, self.register, max_bytes=96, max_registered_bytes=8192,
                                        max_entries=3, reserve_bytes=48)

    def tearDown(self):
        self.exports.close()
        self.table.close()
        self.private.close()
        self.assertEqual(self.store.window_used, 0)
        self.assertFalse(self.kv.objects)

    def issue(self, i=0):
        return self.exports.issue(self.scope, self.refs[i], handle=self.ids[i], registered_bytes=4096)

    def test_revoke_before_returning_bytes(self):
        reply = self.issue()
        self.assertEqual(reply["handle"], self.ids[0])
        self.assertEqual(reply["source_bytes"], 32)
        self.assertEqual(bytes(self.register.call_args.args[0]), bytes([1])*32)
        with self.assertRaises(TimeoutError):
            self.table.discard(self.scope, self.refs[:1])
        self.assertEqual(self.store.window_used, 32)
        self.revoke.side_effect = lambda: self.assertEqual(self.store.window_used, 32)
        self.exports.revoke(reply["generation"])
        self.revoke.assert_called_once()
        self.assertEqual(self.store.window_used, 0)
        self.table.discard(self.scope, self.refs[:1])
        with self.assertRaises(PermissionError):
            self.issue()
        with self.assertRaises(PermissionError):
            self.exports.revoke(reply["generation"])

    def test_budgets_and_version(self):
        with self.assertRaises(PermissionError):
            self.exports.issue(self.scope, self.refs[0], handle=self.ids[1], registered_bytes=4096)
        self.issue()
        self.issue(1)
        with self.assertRaises(BufferError):
            self.issue(2)
        self.assertEqual(self.exports.stats(), dict(exports=2, used_bytes=64, registered_bytes=8192, quarantined=0))
        self.exports.close()
        self.assertEqual(self.revoke.call_count, 2)

    def test_unsafe_segment_or_known_rejection(self):
        self.seg.isolated = False
        with self.assertRaises(PermissionError):
            self.issue()
        self.revoke.assert_called_once()
        self.register.side_effect = BindUnsupported("no isolated segment")
        with self.assertRaises(BindUnsupported):
            self.issue()
        self.assertEqual(self.store.window_used, 0)

    def test_revocation_error_never_returns_source(self):
        # Use a separate synthetic session. An unresolved registration deliberately cannot be closed.
        table = OwnerMetadata()
        view = memoryview(b"1234")
        lease = SimpleNamespace(view=view, release=Mock(return_value=None))
        guard = Mock()
        ref = SimpleNamespace(key="test", size=4, digest="data")
        store = Mock(window_used=0, window_bytes=32, acquire_read=Mock(return_value=lease),
                     acquire_cached_read_guard=Mock(return_value=guard), cached_read_version=Mock(return_value=1))
        scope = table.install("owner", 1, store, [ref], is_live=lambda _: True)
        handle, = table.describe(scope, [ref])
        exports = OwnerReadExports(table, self.register, max_bytes=8, max_registered_bytes=4096,
                                   max_entries=1, reserve_bytes=4)
        self.revoke.side_effect = TimeoutError()
        reply = exports.issue(scope, ref, handle=handle, registered_bytes=4096)
        with patch("hisparse_onload.owner_read_exports._quarantined", []) as held:
            with self.assertRaises(DrainError):
                exports.revoke(reply["generation"])
            self.assertEqual(held, [exports])
        with self.assertRaises(DrainError):
            exports.close()
        lease.release.assert_not_called()
        self.assertEqual(exports.stats()["quarantined"], 1)
