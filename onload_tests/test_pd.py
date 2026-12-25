import os
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout
from hisparse_onload.pd import HandoffPending, claim_request, publish_request
from hisparse_onload.testing import NativeKVFixture, fixture_store, load_test_sdk

from .r9_client_loopback import setup
from .r9_pd_probe import _resolve, run


class RequestTests(TestCase):
    def setUp(self):
        self.kv = NativeKVFixture()
        self.sender = self.connection()
        self.receiver = self.connection()
        self.stores = [self.sender.private_request() for _ in range(2)]
        self.refs = {f"k{i}": (s, s.put("row", bytes([i]) * 8)) for i, s in enumerate(self.stores)}

    def connection(self):
        return fixture_store(65536, "pd", self.kv)

    def offer(self, public=()):
        return publish_request(
            self.sender, "ticket", metadata={"length": 214}, public_keys=public, private=self.refs
        )

    def drain(self, sender):
        self.assertTrue(sender.poll())
        sender.close()
        sender.purge_offline()
        self.assertFalse(any(self.kv.refcounts.values()))

    def test_separate_decoder_processes(self):
        from .r9_pd_process import run as contest

        self.assertEqual(contest()["after_finish_bytes"], 8192)

    @patch.dict(os.environ, HISPARSE_PD_JOIN_READS="1")
    def test_handoff_both_client_destinations(self):
        results = []
        for mode in ("staged", "required"):
            report = run(mode)
            results.append(report["digest"])
            tx = report["transfer"]
            self.assertEqual(report["single_row_bytes"], 74752)
            self.assertEqual(report["mixed_bytes"], 2336)
            self.assertEqual(tx["pull_ds_prepare_calls"], 1)
            self.assertEqual(tx["pull_ds_release_calls"], 1)
            self.assertEqual(tx["pull_ds_preregistered"], 4)
            self.assertEqual(tx["pull_joined_scopes"], 3)
            self.assertEqual(tx["pull_ds_snapshot_bytes"], 0)
        self.assertEqual(*results)
        for token in (-1, 214):
            with self.assertRaises(IndexError):
                _resolve([], token)

    def test_single_winner_and_surviving_borrow(self):
        sender = self.offer()
        barrier = Barrier(6)

        def contest(i):
            store = self.connection()
            barrier.wait()
            try:
                return claim_request(store, "ticket", f"nonce{i}")
            except load_test_sdk().CommitConflict:
                return None

        with ThreadPoolExecutor(6) as workers:
            (claim,) = filter(None, workers.map(contest, range(6)))
        self.assertFalse(sender.cancel())
        self.assertFalse(sender.poll())
        with self.assertRaises(ValueError):
            claim.store_for("k1").acquire_read(claim.shards["k0"])
        with claim.store_for("k0").acquire_read(claim.shards["k0"]) as read:
            claim.ack()
            claim.ack()
            self.assertTrue(sender.poll())
            with self.assertRaises(BufferError):
                claim.release()
            self.assertEqual(bytes(read.view), bytes(8))
        claim.release()
        claim.release()
        self.drain(sender)
        self.assertFalse(self.kv.objects)

    def test_detached_public_hold(self):
        for i in range(2):
            ref = self.sender.put(f"p{i}", b"123")
            self.sender.publish_manifest(f"public{i}", {"kv": ref}, op_id=f"pub{i}")
        sender = self.offer(["public0", "public1"])
        claim = claim_request(self.receiver, "ticket", "D")
        self.assertIs(claim_request(self.receiver, "ticket", "D"), claim)
        with self.assertRaises(ValueError):
            claim_request(self.receiver, "ticket", "D2")
        hold = claim.detach_public("public0")
        with self.assertRaises(KeyError):
            claim.detach_public("public0")
        claim.ack()
        claim.release()
        self.assertTrue(sender.poll())
        self.assertEqual(sum(self.kv.refcounts.values()), 1)
        hold.release()
        self.drain(sender)

    def test_cancel_and_abort(self):
        sender = self.offer()
        self.assertTrue(sender.cancel())
        with self.assertRaises(KeyError):
            claim_request(self.receiver, "ticket", "loser")
        self.drain(sender)
        self.assertFalse(self.kv.objects)

    def test_abort_partial_admission(self):
        sender = self.offer()
        claim = claim_request(self.receiver, "ticket", "D")
        with self.assertRaises(BufferError):
            sender.close()
        claim.abort()
        claim.abort()
        self.drain(sender)
        self.assertFalse(self.kv.objects)

    def test_no_partial_publication_or_scope_confusion(self):
        with self.assertRaises(ValueError):
            publish_request(self.receiver, "wrong", metadata={}, public_keys=[], private=self.refs)
        self.assertEqual(self.receiver.handoff_status("wrong"), "missing")
        owner, ref = self.refs["k1"]
        with owner.store.acquire_read(ref):
            with self.assertRaises(HandoffPending) as error:
                self.offer()
        self.assertTrue(error.exception.handle.poll())
        self.assertEqual(self.sender.handoff_status("ticket"), "missing")
        error.exception.handle.purge_offline()
        self.assertFalse(self.kv.objects)
        self.assertFalse(any(self.kv.refcounts.values()))

    @patch.dict(os.environ, HISPARSE_PD_BATCH_SCOPES='0')
    def test_recover_lost_child_gate_response(self):
        sender = self.offer()
        original = self.receiver.claim_handoff
        calls = []

        def lost(ticket, nonce, **kwargs):
            claim = original(ticket, nonce, **kwargs)
            calls.append(ticket)
            if len(calls) == 2:
                raise TimeoutError
            return claim

        with patch.object(self.receiver, "claim_handoff", side_effect=lost):
            with self.assertRaises(HandoffPending):
                claim_request(self.receiver, "ticket", "D")
            claim = claim_request(self.receiver, "ticket", "D")
        claim.ack()
        claim.release()
        self.drain(sender)
        self.assertFalse(self.kv.objects)

    def test_root_receipt_retries_without_regrant(self):
        sender = self.offer()
        claim = claim_request(self.receiver, "ticket", "D")
        original = claim._root.ack

        def lost():
            original()
            raise OSError

        with patch.object(claim._root, "ack", side_effect=lost):
            with self.assertRaises(OSError):
                claim.ack()
        self.assertTrue(sender.poll())
        with self.assertRaises(BufferError):
            claim.abort()
        claim.ack()
        with claim.store_for("k1").acquire_read(claim.shards["k1"]) as lease:
            self.assertEqual(bytes(lease.view), b"\x01" * 8)
        claim.release()
        self.drain(sender)

    @patch.dict(os.environ, HISPARSE_PD_BATCH_SCOPES='0')
    def test_abort_after_child_adoption(self):
        sender = self.offer()
        claim = claim_request(self.receiver, "ticket", "D")
        last = list(claim._children.values())[-1]
        with patch.object(last, "adopt", side_effect=BufferError):
            with self.assertRaises(BufferError):
                claim.ack()
        claim.abort()
        self.drain(sender)
        self.assertFalse(self.kv.objects)

    def test_cannot_release_with_live_registration(self):
        link, store = setup("staged", source="partition")
        transfer = PageTransfer(store, read_policy=ReadPolicy("exact"))
        owner = store.private_request()
        ref = owner.put("private", b"123")
        sender = publish_request(store, "pd", public_keys=[], metadata={}, private={"r": (owner, ref)})
        claim = claim_request(store, "pd", "claim")
        items = [(claim.store_for("r"), ref)]
        with self.assertRaisesRegex(ValueError, "another client session"):
            PageTransfer(self.receiver).retain_scoped_reads(items)
        first = transfer.retain_scoped_reads(items * 2)
        second = transfer.retain_scoped_reads(items)
        claim.ack()
        sender.poll()
        with ThreadPoolExecutor(4) as threads:
            list(threads.map(lambda _: first(), range(4)))
        with self.assertRaises(BufferError):
            claim.release()
        second()
        claim.release()
        self.assertEqual(link.kv.events, [("grant", 1), ("release", 1)])
        transfer.close_reads()
        sender.purge_offline()
        self.assertFalse(link.kv.objects)

    def test_ticket_cannot_be_claimed_outside_its_root(self):
        sender = self.offer()
        child = next(iter(sender._sources))
        with self.assertRaises(load_test_sdk().CommitConflict):
            self.receiver.claim_handoff(child, "alien")
        with self.assertRaises(load_test_sdk().CommitConflict):
            self.receiver.claim_handoff(child, "alien", parent_ticket="ticket")
        claim = claim_request(self.receiver, "ticket", "D")
        claim.ack()
        claim.release()
        self.drain(sender)

    @patch.dict(os.environ, HISPARSE_PD_BATCH_SCOPES='0')
    def test_abort_unconfirmed_child_receive(self):
        sender = self.offer()
        original = self.receiver.claim_handoff

        def conflict(ticket, nonce, **kwargs):
            if ticket == sender._tickets[-1]:
                raise load_test_sdk().CommitConflict("child denied")
            return original(ticket, nonce, **kwargs)

        with patch.object(self.receiver, "claim_handoff", side_effect=conflict):
            with self.assertRaises(load_test_sdk().CommitConflict):
                claim_request(self.receiver, "ticket", "D")
        self.assertEqual(self.sender.handoff_status("ticket"), "aborted")
        self.drain(sender)
        self.assertFalse(self.kv.objects)

    def test_producer_commit_does_not_acquire_read_grants(self):
        link, store = setup("staged", source="partition")
        owner = store.private_request()
        tx = PageTransfer(store, read_policy=ReadPolicy("exact"))
        writer = tx.for_store(owner.store, prepare_writes=False)
        layout = RowLayout.linear(2, 2)
        ref = writer.write("prefix", b"abcd", layout, layout, [(0, 0), (1, 1)], 4)
        self.assertFalse(link.kv.events)
        sender = publish_request(store, "handoff", metadata={}, public_keys=[], private={"kv": (owner, ref)})
        sender.close()
        sender.purge_offline()
        tx.close_reads()
        self.assertFalse(link.kv.objects)
