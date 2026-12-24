"""CPU-only adapter integration with the paired DataSystem SDK."""

import os
import unittest
from unittest.mock import patch

from hisparse_onload import PageTransfer, RowLayout
from hisparse_onload.async_seal import DeferredSeals, commit_confirmed
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.testing import ConfirmedKVFixture, load_test_sdk


class NativeEndpoint(ConfirmedKVFixture):
    def supports_native_reads(self):
        return True

    def release_native_keys(self, keys):
        pass


class ConfirmedSealTest(unittest.TestCase):
    def setup_owner(self, budget=32):
        sdk = load_test_sdk()
        if not hasattr(getattr(sdk, "_PrivateStore", None), "begin_decode_write"):
            self.skipTest("requires the creation-aware DS SDK")
        store = sdk.HiSparseStore(NativeEndpoint(), budget, integrity_mode="standard",
                                  native_read_mode="worker", profile=True)
        self.owner = store.private_request()
        self.addCleanup(self.owner.close)
        self.store = self.owner.store

    @patch.dict(os.environ, HISPARSE_CONFIRM_CREATED="1", HISPARSE_DECODE_IDENTITY="1")
    def test_lost_receipt_must_match_this_lease(self):
        self.setup_owner()
        lease = self.store.begin_decode_write("op", memoryview(b"abcd"))
        commit = self.store.commit

        def lose(w):
            commit(w)
            raise TimeoutError()

        with patch.object(self.store, "commit", lose):
            result = commit_confirmed(self.store, lease, "op", 4)
        self.assertIsNone(result.digest)
        second = self.store.begin_decode_write("op", memoryview(b"efgh"))
        with self.assertRaises(RuntimeError):
            commit_confirmed(self.store, second, "op", 4)
        self.store.abort(second)
        self.assertNotEqual(HostPageCache._identity(self.store, result),
                            HostPageCache._identity(self.store, second.decode_ref))
        self.assertFalse(self.store.window_used)

    @patch.dict(os.environ, HISPARSE_CONFIRM_CREATED="1", HISPARSE_DECODE_IDENTITY="1",
                HISPARSE_ASYNC_SEAL_DEPTH="2", HISPARSE_PRIVATE_TAIL_BYTES="32")
    def test_borrow_and_no_digest_after_drain(self):
        self.setup_owner()
        os.environ.pop("HISPARSE_SEAL_BORROW", None)
        tx, queue, layout = PageTransfer(self.store, profile=True), DeferredSeals(), RowLayout.linear(2, 2)
        tail = tx.write("a", b"ab", layout, layout, [(0, 0)], 4, tail_valid=1)
        full = tx.write("b", b"cd", layout, layout, [(0, 1)], 4, tail_valid=3, base_ref=tail,
                        tail_exclusive=True, defer_seal=True)
        refs = []
        queue.submit(full, "op", refs.append)
        queue.close()
        self.assertEqual(tx.stats()["seal_borrowed_bytes"], 4)
        self.assertEqual(len(refs), 1)
        self.assertIsNone(refs[0].digest)
        self.assertEqual(self.store.profile_snapshot()["write_decode_identity_keys"], 1)
        self.assertEqual(self.store._writer.objects[refs[0].key], b"abcd")

    @patch.dict(os.environ, HISPARSE_CONFIRM_CREATED="1")
    def test_copy_on_write_one_or_two_window_slots(self):
        for budget in (4, 8):
            self.setup_owner(budget)
            tx, layout = PageTransfer(self.store, profile=True), RowLayout.linear(2, 2)
            old = self.owner.put("old", b"abcd")
            # Supply the local lease from the real SDK's ordinary read path.
            with patch.object(self.store, "_native_reader", None):
                new = tx.write("new", b"ef", layout, layout, [(0, 1)], 4, base_ref=old)
                with self.store.acquire_read(new) as lease:
                    self.assertEqual(lease.view, b"abef")
            self.assertEqual(tx.stats()["write_cow_direct_bytes" if budget == 8 else "write_cow_snapshot_bytes"], 4)
            self.assertEqual(self.store.window_used, 0)
