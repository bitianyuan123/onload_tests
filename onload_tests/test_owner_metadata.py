from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from hisparse_onload.owner_metadata import OwnerMetadata, OwnerScope
from hisparse_onload.registered_transport import BindRejected, DataSystemPoolEndpoint
from hisparse_onload.testing import NativeKVFixture, fixture_store


def _identity(ref):
    return ref.key, ref.size, ref.digest


class OwnerMetadataTests(unittest.TestCase):
    def setUp(self):
        self.kv = NativeKVFixture()
        self.store = fixture_store(1024, client=self.kv)
        self.request = self.store.private_request()
        self.refs = [self.request.put(str(i), bytes([i]) * 16) for i in range(4)]
        self.table = OwnerMetadata()
        self.allowed = set(self.refs)
        self.scope = self.table.install("decode", 1, self.request.store, self.refs[:2],
                                        is_live=self.allowed.__contains__)
        self.bind = Mock(return_value=SimpleNamespace(release=lambda: None))
        self.endpoint = DataSystemPoolEndpoint({"rail": None}, resolve_object=self.table,
                                               bind_registered_group=self.bind)

    def tearDown(self):
        self.table.close()
        self.request.close()
        self.assertEqual(self.store.window_used, 0)
        self.assertFalse(self.kv.objects)

    def resolve(self, refs, *tokens):
        grant = SimpleNamespace(owner_scopes=tokens)
        return self.endpoint.acquire_verified_sources(list(map(_identity, refs)), owner_grant=grant)

    def test_atomic_append_authorized_refs_only_and_no_directory_on_read(self):
        self.allowed.remove(self.refs[3])
        with self.assertRaises(PermissionError):
            self.table.append(self.scope, self.refs[2:])
        with self.assertRaises(PermissionError):
            self.resolve([self.refs[2]], self.scope)
        self.allowed.add(self.refs[3])
        self.table.append(self.scope, self.refs[2:])
        with patch.object(self.kv, "exist", side_effect=AssertionError("directory lookup")):
            sources, stats = self.resolve(self.refs, self.scope)
        self.assertEqual(stats["owner_resolve_keys"], 4)
        self.assertEqual(stats["owner_local_metadata_hits"], 4)
        self.assertEqual(stats["owner_resolve_calls"], 0)
        self.assertGreater(stats["owner_resolve_ns"], 0)
        for source in sources:
            source.release()
        self.table.discard(self.scope, self.refs[:2])
        with self.assertRaises(PermissionError):
            self.resolve(self.refs, self.scope)
        with self.assertRaises(PermissionError):
            self.table.append(self.scope, self.refs[:2])
        sources, _ = self.resolve(self.refs[2:], self.scope)
        for source in sources:
            source.release()

    def test_untrusted_or_stale_handles_cannot_select_scopes(self):
        other = OwnerMetadata()
        foreign = other.install("decode", 1, self.request.store, self.refs, is_live=self.allowed.__contains__)
        for tokens in ((), (foreign,), (OwnerScope("decode", 1),), (self.scope, foreign), ("decode",)):
            with self.subTest(tokens=tokens), self.assertRaises(PermissionError):
                self.resolve(self.refs[:1], *tokens)
        other.close()
        with self.assertRaises(PermissionError):
            self.endpoint.acquire_verified_source(*_identity(self.refs[0]))
        self.table.revoke(self.scope)
        with self.assertRaises(PermissionError):
            self.table.install("decode", 1, self.request.store, [], is_live=self.allowed.__contains__)
        replacement = self.table.install("decode", 2, self.request.store, self.refs, is_live=self.allowed.__contains__)
        with self.assertRaises(PermissionError):
            self.table.append(self.scope, [])
        with self.assertRaises(PermissionError):
            self.resolve(self.refs[:1], self.scope)
        sources, _ = self.resolve(self.refs[:1], replacement)
        sources[0].release()

    def test_shared_object_survives_one_request_revocation(self):
        other = self.table.install("another", 0, self.request.store, self.refs, is_live=self.allowed.__contains__)
        self.table.revoke(self.scope)
        with self.assertRaises(PermissionError):
            self.resolve(self.refs, self.scope)
        sources, _ = self.resolve(self.refs, other)
        for source in sources:
            source.release()

    def test_version_aba_and_foreign_scope_are_rejected(self):
        ref = self.refs[0]
        self.request.discard(ref)
        self.assertEqual(self.request.put(ref.op_id, bytes(16)), ref)
        with self.assertRaises(PermissionError):
            self.resolve([ref], self.scope)
        with self.assertRaises(ValueError):
            self.table.install("wrong", 0, self.store, [ref], is_live=self.allowed.__contains__)
        with self.assertRaises(PermissionError):
            self.table.acquire([self.scope], [(ref.key, ref.size + 1, ref.digest)])
        self.assertFalse(self.store.window_used)

    def test_failed_batch_releases_prior_permissions_before_any_fetch(self):
        self.allowed.remove(self.refs[1])
        with patch.object(self.kv, "get_read_only_buffers", side_effect=AssertionError("early fetch")):
            with self.assertRaises(PermissionError):
                self.resolve(self.refs[:2], self.scope)
        self.table.revoke(self.scope)
        self.request.close()

    def test_discard_and_revoke_fail_closed_then_drain(self):
        ref = self.refs[0]
        (source,), _ = self.resolve([ref], self.scope)
        with self.assertRaises(TimeoutError):
            self.table.discard(self.scope, [ref])
        with self.assertRaises(PermissionError):
            self.resolve([ref], self.scope)
        with self.assertRaises(BindRejected):
            source.bind("destination", rails=("rail",))
        self.bind.assert_not_called()
        with self.assertRaises(BufferError):
            self.request.discard(ref)
        source.release()
        self.table.discard(self.scope, [ref])
        self.request.discard(ref)
        self.table.revoke(self.scope)

    def test_close_waits_for_registered_group_and_blocks_new_calls(self):
        (source,), _ = self.resolve(self.refs[:1], self.scope)
        group = source.bind("destination", rails=("rail",))
        with self.assertRaises(TimeoutError):
            self.table.close()
        with self.assertRaises(PermissionError):
            self.resolve(self.refs[:1], self.scope)
        with self.assertRaises(BufferError):
            source.release()
        with ThreadPoolExecutor(1) as executor:
            draining = executor.submit(self.table.close, timeout_s=3)
            group.release()
            source.release()
            draining.result(timeout=4)
        with self.assertRaises(PermissionError):
            self.table.install("later", 2, self.request.store, [], is_live=self.allowed.__contains__)

    def test_concurrent_append_cannot_resurrect_revoked_scope(self):
        checking, resume = Event(), Event()

        def live(ref):
            checking.set()
            return resume.wait(3)

        token = self.table.install("delayed", 1, self.request.store, [], is_live=live)
        with ThreadPoolExecutor(1) as executor:
            future = executor.submit(self.table.append, token, self.refs)
            try:
                self.assertTrue(checking.wait(2))
                with self.assertRaises(TimeoutError):
                    self.table.revoke(token)
            finally:
                resume.set()
            with self.assertRaises(PermissionError):
                future.result(timeout=4)
        self.table.revoke(token)
