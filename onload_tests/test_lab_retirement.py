"""CPU coverage for private snapshot publication and deferred retirement."""

import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload.lab_retirement import RetirementError, UnconfirmedWrite, VersionWriter
from hisparse_onload.private_tail import PrivateTail
from hisparse_onload.testing import NativeKVFixture, fixture_store
from .lab_tail import SnapshotWriter


class BatchKV(NativeKVFixture):
    supports_immutable_batch = True

    def __init__(self):
        super().__init__()
        self.batches = []

    def get_object_locations(self, keys):
        return [(len(self.objects[key]), ["owner"]) if key in self.objects else (0, []) for key in keys]

    def set_immutable_batch(self, entries, *, durable):
        self.batches.append([key for key, _ in entries])
        for key, payload in entries:
            self.set_immutable(key, payload, durable=durable)


class RetirementTests(unittest.TestCase):
    def setUp(self):
        settings = patch.dict(os.environ, HISPARSE_PRIVATE_DATA_RECEIPT="0", HISPARSE_NATIVE_NX_BATCH="1")
        settings.start()
        self.addCleanup(settings.stop)
        self.kv = BatchKV()
        self.store = fixture_store(128, client=self.kv)
        self.items = [("a", b"foo"), ("b", b"bar")]
        self.next = [("b", b"two"), ("a", b"one")]

    def writer(self, **kwargs):
        result = VersionWriter(self.store, **kwargs)
        self.addCleanup(result.close)
        return result

    def assert_read(self, writer, expected):
        with writer.borrow_many([key for key, _ in expected]) as pairs:
            for (scope, ref), (_, data) in zip(pairs, expected, strict=True):
                with scope.acquire_read(ref) as lease:
                    self.assertEqual(bytes(lease.view), data)

    def test_batch_order_and_idempotent_publication(self):
        writer = self.writer(batch_size=2)
        with self.assertRaises(KeyError):
            with writer.borrow("a"):
                self.fail()
        before = writer.publish(self.items, txn_id=8)
        self.assertIs(before[0][0], before[1][0])
        self.assertEqual(writer.publish(self.items, txn_id=8), before)
        self.assertEqual([len(batch) for batch in self.kv.batches], [2, 2, 2])
        self.assert_read(writer, self.items)
        with self.assertRaises(ValueError):
            writer.publish(self.next, txn_id=8)
        after = writer.publish(self.next)
        self.assertIsNot(before[0][0], after[0][0])
        self.assertEqual([self.kv.objects[ref.key] for _, ref in after], [b"two", b"one"])
        with self.assertRaises(ValueError):
            writer.publish(self.items, txn_id=8)
        writer.drain()
        self.assert_read(writer, self.next)
        self.assertFalse(any(ref.key in self.kv.objects for _, ref in before))
        self.assertEqual(writer.stats["last_txn_id"], 9)
        self.assertEqual(writer.stats["published_objects"], 4)
        self.assertEqual(writer.stats["retired_bytes"], 6)
        writer.close()
        writer.close()
        self.assertFalse(self.kv.objects)
        with self.assertRaises(RuntimeError):
            writer.publish(self.items)
        with self.assertRaises(RuntimeError):
            with writer.borrow("b"):
                self.fail()

    def test_private_data_receipt_recovery_and_cleanup(self):
        with patch.dict(os.environ, HISPARSE_PRIVATE_DATA_RECEIPT="1"):
            store = fixture_store(128, client=self.kv)
        writer = VersionWriter(store, verify_payload=False)
        self.addCleanup(writer.close)
        owner = store.private_request()
        put = owner.put_batch

        def lost(ops):
            put(ops)
            raise TimeoutError("lost response")

        with patch.object(store, "private_request", return_value=owner), patch.object(owner, "put_batch", lost):
            writer.publish(self.items)
        self.assertEqual(len(self.kv.objects), 4)
        self.assertEqual([len(group) for group in self.kv.batches], [2, 2])
        self.assertEqual(writer.stats["recovered_batches"], 1)
        self.assert_read(writer, self.items)
        writer.close()
        self.assertFalse(self.kv.objects)

    def test_even_fast_path_checks_recovered_digest(self):
        writer = self.writer(verify_payload=False)
        writer.publish(self.items)
        owner = self.store.private_request()
        bad = owner.store._payload_ref("snapshot-2-0", memoryview(b"bad"))
        with (patch.object(self.store, "private_request", return_value=owner),
              patch.object(owner, "put_batch", side_effect=TimeoutError),
              patch.object(owner.store, "query_commit", return_value=bad)):
            with self.assertRaises(UnconfirmedWrite) as raised:
                writer.publish(self.next)
            self.assertIn("payload mismatch", str(raised.exception.__cause__))
        self.assert_read(writer, self.items)

    def test_batch_limits_before_allocating_scope(self):
        for args in (dict(batch_size=501), dict(max_pending_batches=0), dict(max_pending_bytes=-1)):
            with self.assertRaises(ValueError):
                VersionWriter(self.store, **args)
        writer = self.writer(batch_size=2, max_pending_bytes=6)
        for items in ([], [("x", b"")], [("a", b"a")] * 2, self.items + [("c", b"!")], [("x", b"x"*7)]):
            with self.assertRaises(ValueError):
                writer.publish(items)
        self.assertFalse(self.kv.objects)
        writer.publish(self.items)
        with self.assertRaises(ValueError):
            writer.publish(self.items[:1])
        self.assert_read(writer, self.items)

    def test_old_view_survives_until_dma_and_lease_exit(self):
        writer = self.writer(max_pending_bytes=6, max_pending_batches=1)
        writer.publish(self.items)
        with ThreadPoolExecutor(1) as producer:
            with writer.borrow("a") as (scope, old), scope.acquire_read(old) as lease:
                writer.publish(self.next)
                self.assert_read(writer, self.next)
                self.assertEqual(bytes(lease.view), b"foo")
                self.assertEqual(writer.stats["pending_bytes"], 6)
                with self.assertRaises(BufferError):
                    writer.drain()
                waiting = Event()
                result = writer._queue[0].future.result

                def wait():
                    waiting.set()
                    return result()

                with patch.object(writer._queue[0].future, "result", wait):
                    future = producer.submit(writer.publish, self.items)
                    self.assertTrue(waiting.wait(3))
                    self.assertFalse(future.done())
                    self.assertIn(old.key, self.kv.objects)
            future.result(3)
        writer.drain()
        self.assertNotIn(old.key, self.kv.objects)
        self.assertEqual(writer.stats["backpressure_count"], 1)
        self.assertEqual(writer.stats["peak_pending_bytes"], 6)
        self.assertEqual(writer.stats["pending_batches"], 0)
        self.assert_read(writer, self.items)

    def test_failed_delete_keeps_new_view_and_retries(self):
        writer = self.writer()
        old = writer.publish(self.items)
        with patch.object(self.kv, "delete", return_value=["partial"]):
            writer.publish(self.next)
            with self.assertRaises(RetirementError):
                writer.drain()
            self.assert_read(writer, self.next)
            self.assertIn(old[0][1].key, self.kv.objects)
            self.assertEqual(writer.stats["pending_batches"], 1)
        writer.drain()
        self.assertEqual(writer.stats["retire_failures"], 1)
        self.assertEqual(writer.stats["retired_objects"], 2)
        self.assertNotIn(old[0][1].key, self.kv.objects)

    def test_sdk_lease_without_borrow_blocks_delete(self):
        writer = self.writer()
        (scope, ref), _ = writer.publish(self.items)
        with scope.acquire_read(ref) as lease:
            writer.publish(self.next)
            with self.assertRaises(RetirementError) as raised:
                writer.drain()
            self.assertIsInstance(raised.exception.__cause__, BufferError)
            self.assertEqual(bytes(lease.view), b"foo")
        writer.drain()
        self.assertNotIn(ref.key, self.kv.objects)

    def test_recover_lost_ack_from_all_receipts(self):
        writer = self.writer()
        owner = self.store.private_request()
        put = owner.put_batch

        def lost(ops):
            put(ops)
            raise TimeoutError("lost response")

        with patch.object(self.store, "private_request", return_value=owner), patch.object(owner, "put_batch", lost):
            writer.publish(self.items)
        self.assert_read(writer, self.items)
        self.assertEqual(writer.stats["queries"], 2)
        self.assertEqual(writer.stats["recovered_batches"], 1)
        self.assertEqual(writer.stats["published_batches"], 1)

    def test_partial_ack_does_not_publish_and_retry_uses_same_namespace(self):
        writer = self.writer()
        writer.publish(self.items)
        owner = self.store.private_request()
        put = owner.put_batch
        ops_seen = []

        def partial(ops):
            ops_seen.append(ops)
            return put(ops[:1])

        with patch.object(self.store, "private_request", return_value=owner), patch.object(owner, "put_batch", partial):
            with self.assertRaises(UnconfirmedWrite):
                writer.publish(self.next)
        self.assert_read(writer, self.items)
        with self.assertRaises(UnconfirmedWrite):
            writer.publish(self.items)
        with self.assertRaises(UnconfirmedWrite):
            writer.publish(self.next, txn_id=3)
        with patch.object(owner, "put_batch", wraps=put) as retry:
            after = writer.publish(self.next, txn_id=2)
            retry.assert_called_once_with(ops_seen[0])
        self.assertIs(after[0][0], owner.store)
        self.assertEqual(writer.stats["retries"], 1)
        self.assert_read(writer, self.next)
        writer.close()
        self.assertFalse(self.kv.objects)

    def test_stale_or_corrupt_receipt_keeps_previous_view(self):
        writer = self.writer(verify_payload=False)
        (_, old), _ = writer.publish(self.items)
        owner = self.store.private_request()
        with (patch.object(self.store, "private_request", return_value=owner),
              patch.object(owner, "put_batch", return_value=[old, old]),
              patch.object(owner.store, "query_commit", return_value=replace(old, op_id="snapshot-2-0"))):
            with self.assertRaises(UnconfirmedWrite):
                writer.publish(self.next)
        self.assert_read(writer, self.items)
        self.assertEqual(writer.stats["published_batches"], 1)
        writer.close()
        self.assertEqual(writer.stats["published_batches"], 1)
        self.assertFalse(self.kv.objects)

    def test_lost_query_in_close_is_retryable(self):
        writer = self.writer()
        owner = self.store.private_request()
        with (patch.object(self.store, "private_request", return_value=owner),
              patch.object(owner, "put_batch", side_effect=TimeoutError),
              patch.object(owner.store, "query_commit", side_effect=TimeoutError)):
            with self.assertRaises(UnconfirmedWrite):
                writer.publish(self.items)
            with self.assertRaises(UnconfirmedWrite):
                writer.close()
        writer.close()
        self.assertEqual(writer.stats["published_batches"], 0)
        self.assertFalse(self.kv.objects)

    def test_sync_wait_with_own_borrow_is_rejected_before_write(self):
        writer = self.writer(async_retire=False)
        writer.publish(self.items)
        with writer.borrow("b"):
            with self.assertRaises(BufferError):
                writer.publish(self.next)
        self.assert_read(writer, self.items)
        writer.publish(self.next)
        self.assertEqual(writer.stats["pending_batches"], 0)
        self.assert_read(writer, self.next)

    def test_writer_never_exposes_partly_written_view(self):
        writer = self.writer()
        writer.publish(self.items)
        owner = self.store.private_request()
        put = owner.put_batch
        first, release = Event(), Event()

        def blocked(ops):
            result = put(ops[:1])
            first.set()
            if not release.wait(3):
                raise TimeoutError()
            return result + put(ops[1:])

        with (patch.object(self.store, "private_request", return_value=owner),
              patch.object(owner, "put_batch", blocked), ThreadPoolExecutor(1) as pool):
            pending = pool.submit(writer.publish, self.next)
            try:
                self.assertTrue(first.wait(3))
                self.assert_read(writer, self.items)
            finally:
                release.set()
            pending.result(3)
        self.assert_read(writer, self.next)

    def test_snapshot_writer_opt_in_tracks_each_scope_and_drains(self):
        for use_async in (False, True):
            with self.subTest(use_async=use_async), patch.dict(os.environ, HISPARSE_LAB_ASYNC_RETIRE=str(int(use_async))):
                store = fixture_store(2 * 37440)
                owner = store.private_request()
                tx = SimpleNamespace(store=owner.store)
                page = SimpleNamespace(transfer=tx, users=1, ref=PrivateTail(tx, bytearray(37440), 0))
                writer = SnapshotWriter(2)
                tracked = []
                try:
                    for count in range(1, 6):
                        page.ref.data[(count-1)*576] = count
                        page.ref.mask = page.valid = (1 << count) - 1
                        writer.append(page, count)
                    info = writer.finish(lambda scope, ref: tracked.append((scope, ref)))
                    self.assertEqual(info["acknowledged"], 5)
                    self.assertEqual(info["retired"], 2)
                    self.assertEqual("async_retirement" in info, use_async)
                    self.assertEqual(len({id(scope) for scope, _ in tracked}), 3 if use_async else 1)
                    for scope, ref in tracked:
                        scope._check_ref(ref)
                    self.assertEqual([ref.key in store._writer.objects for _, ref in tracked], [False, False, True])
                finally:
                    writer.close()
                    owner.close()
                self.assertFalse(store._writer.objects)
