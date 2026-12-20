from concurrent.futures import ThreadPoolExecutor
from threading import Event
import unittest
from unittest.mock import patch

from hisparse_onload.owner_metadata import OwnerMetadata, OwnerScope
from hisparse_onload.testing import NativeKVFixture, fixture_store


def identity(ref):
    return ref.key, ref.size, ref.digest


class OwnerHandleTests(unittest.TestCase):
    def setUp(self):
        self.kv = NativeKVFixture()
        self.store = fixture_store(1024, client=self.kv)
        self.request = self.store.private_request()
        self.refs = [self.request.put(str(i), bytes([i]) * 16) for i in range(3)]
        self.allowed = set(self.refs)
        self.table = OwnerMetadata()
        self.scope = self.install(self.table)

    def install(self, table, name="decode", generation=1):
        return table.install(name, generation, self.request.store, self.refs[:2],
                             is_live=self.allowed.__contains__)

    def tearDown(self):
        self.table.close()
        self.request.close()
        self.assertEqual(self.store.window_used, 0)
        self.assertFalse(self.kv.objects)

    def test_lazy_incremental_local_expansion_in_requested_order(self):
        refs = self.refs
        table, token = self.table, self.scope
        with patch.object(self.kv, "exist", side_effect=AssertionError("directory lookup")), \
                patch.object(self.kv, "get_read_only_buffers", side_effect=AssertionError("payload read")):
            _, (permit,) = table.acquire([token], [identity(refs[0])])
            permit.release()
            with self.assertRaises(PermissionError):
                table.describe(token, refs)
            self.assertIsNone(table._handles)
            first, second = table.describe(token, refs[:2])
            table.append(token, refs[2:])
            handles = table.describe(token, (refs[1], refs[2], refs[0], refs[1]))
            self.assertTrue(all(type(h) is int and 1 <= h < 1 << 63 for h in handles))
            self.assertEqual(len(set(handles)), 3)
            self.assertEqual(handles, (second, handles[1], first, second))
            identities = table.expand(handles)
            self.assertEqual(identities, [identity(refs[i]) for i in (1, 2, 0, 1)])
            resolved, permits = table.acquire([token], identities, handles=handles)
            for p in permits:
                p.release()
            self.assertEqual([identity(r) for _, r in resolved], identities)

    def test_handles_do_not_grant_authority_or_redirect_objects(self):
        table, token = self.table, self.scope
        handles = table.describe(token, self.refs[:2])
        other = self.install(table, "other")
        alternate = table.describe(other, self.refs[:2])
        self.assertTrue(set(handles).isdisjoint(alternate))
        ids = table.expand(handles)
        for tokens, bad in (([other], handles), ([token], alternate), ([token], handles[::-1]),
                            ([token], handles[:1]), ([token], handles * 2), ([], handles),
                            ([OwnerScope("decode", 1)], handles)):
            with self.subTest(tokens=tokens, handles=bad), self.assertRaises(PermissionError):
                table.acquire(tokens, ids, handles=bad)
        for number in (True, None, -1, 0, float(handles[0]), 1 << 63, [handles[1]]):
            with self.subTest(handle=number), self.assertRaises(PermissionError):
                table.expand([number])
        for key, size, digest in ((ids[0][0], 17, ids[0][2]), (ids[0][0], 16, "forged"),
                                  (ids[0][0], 16.0, ids[0][2])):
            with self.assertRaises(PermissionError):
                table.acquire([token], [(key, size, digest)], handles=handles[:1])
        _, permits = table.acquire([token, other], ids, handles=(handles[0], alternate[1]))
        try:
            self.assertIs(permits[0].identity.scope.token, token)
            self.assertIs(permits[1].identity.scope.token, other)
        finally:
            for p in permits:
                p.release()
        table.revoke(token)
        with self.assertRaises(PermissionError):
            table.acquire([other], ids, handles=handles)
        self.assertEqual(table.expand(alternate), ids)

    def test_revocation_discard_generation_close_and_new_session(self):
        table, token = self.table, self.scope
        handles = table.describe(token, self.refs[:2])
        ids = table.expand(handles)
        _, (permit,) = table.acquire([token], ids[:1], handles=handles[:1])
        try:
            with self.assertRaises(TimeoutError):
                table.discard(token, self.refs[:1])
            with self.assertRaises(PermissionError):
                table.expand(handles)
            with self.assertRaises(BufferError):
                self.request.discard(self.refs[0])
        finally:
            permit.release()
        table.discard(token, self.refs[:1])
        self.assertEqual(table.expand(handles[1:]), ids[1:])
        table.revoke(token)
        renewed = self.install(table, generation=2)
        new_handles = table.describe(renewed, self.refs[:2])
        self.assertTrue(set(handles).isdisjoint(new_handles))
        with self.assertRaises(PermissionError):
            table.acquire([renewed], ids, handles=handles)
        table.close()
        with self.assertRaises(PermissionError):
            table.expand(new_handles)
        self.table = OwnerMetadata()
        session = self.install(self.table)
        self.assertTrue(set(new_handles).isdisjoint(self.table.describe(session, self.refs[:2])))
        with self.assertRaises(PermissionError):
            self.table.expand(new_handles)

    def test_expansion_is_not_a_pin_and_acquire_revalidates_liveness_and_version(self):
        table, token = self.table, self.scope
        handles = table.describe(token, self.refs[:2])
        ids = table.expand(handles)
        self.allowed.remove(self.refs[1])
        with self.assertRaises(PermissionError):
            table.acquire([token], ids, handles=handles)
        ref = self.refs[0]
        self.request.discard(ref)
        self.assertEqual(self.request.put(ref.op_id, bytes(16)), ref)
        with self.assertRaises(PermissionError):
            table.acquire([token], ids[:1], handles=handles[:1])
        with self.assertRaises(PermissionError):
            table.describe(token, [ref])
        table.revoke(token)

    def test_revoke_during_description_cannot_issue_stale_number(self):
        checking, resume = Event(), Event()

        def live(ref):
            if enabled:
                checking.set()
                return resume.wait(3)
            return True

        enabled = False
        token = self.table.install("delayed", 1, self.request.store, self.refs, is_live=live)
        enabled = True
        with ThreadPoolExecutor(1) as executor:
            future = executor.submit(self.table.describe, token, self.refs)
            try:
                self.assertTrue(checking.wait(2))
                with self.assertRaises(TimeoutError):
                    self.table.revoke(token)
            finally:
                resume.set()
            with self.assertRaises(PermissionError):
                future.result(timeout=4)
        self.assertIsNone(self.table._handles)
        self.table.revoke(token)
