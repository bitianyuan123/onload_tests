import os
from threading import Event, get_ident
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import PageTransfer, RowLayout
from hisparse_onload.async_seal import DeferredSeals
from hisparse_onload.testing import fixture_store


class SealTests(TestCase):
    def setUp(self):
        self.store = fixture_store(128)
        self.scope = self.store.private_request()
        self.addCleanup(self.scope.close)
        self.writer = self.scope.store
        with patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="32", HISPARSE_ASYNC_SEAL_DEPTH="2",
                        HISPARSE_ASYNC_SEAL_WORKERS="2"):
            self.tx = PageTransfer(self.writer, profile=True)
            self.queue = DeferredSeals()
        self.layout = RowLayout.linear(2, 2)

    def tail(self, ident):
        partial = self.tx.write(ident + "0", b"ab", self.layout, self.layout, [(0, 0)], 4, tail_valid=1)
        return self.tx.write(ident, b"cd", self.layout, self.layout, [(0, 1)], 4, tail_valid=3,
                             base_ref=partial, tail_exclusive=True, defer_seal=True)

    def test_drain_store_leaves_other_pending_store_pinned(self):
        other = self.store.private_request()
        self.addCleanup(other.close)
        with patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="32"):
            alt = PageTransfer(other.store, profile=True)
        ready, resume, installed = Event(), Event(), []
        commit = self.writer.commit

        def slow(lease):
            ready.set()
            self.assertTrue(resume.wait(4))
            return commit(lease)

        with patch.object(self.writer, "commit", slow):
            try:
                self.queue.submit(self.tail("slow"), "slow", installed.append)
                self.assertTrue(ready.wait(3))
                with patch.object(self, "tx", alt):
                    self.queue.submit(self.tail("quick"), "quick", installed.append)
                self.queue.drain_store(other.store)
                self.assertEqual([r.op_id for r in installed], ["quick"])
                self.assertEqual(self.queue.held, 4)
                other.close()
            finally:
                resume.set()
                self.queue.close()
        self.assertEqual([r.op_id for r in installed], ["quick", "slow"])
        self.assertFalse(self.store.window_used)

    def test_backpressure_accepts_any_finished_seal(self):
        from concurrent.futures import wait

        allow_second, third, early = Event(), Event(), []
        commit = self.writer.commit
        installed = []

        def ordered(lease):
            if lease.op_id == "first":
                early.append(third.wait(4))
            elif lease.op_id == "second":
                self.assertTrue(allow_second.wait(4))
            return commit(lease)

        def wake(futures, **options):
            allow_second.set()
            return wait(futures, **options)

        with (patch.object(self.writer, "commit", ordered),
              patch("hisparse_onload.async_seal.wait", wake)):
            try:
                for name in ("first", "second", "third"):
                    self.queue.submit(self.tail(name), name, lambda ref: installed.append(ref.op_id))
                self.assertEqual(installed, ["second"])
                self.assertEqual(self.tx.stats()["seal_backpressure_waits"], 1)
            finally:
                allow_second.set()
                third.set()
                self.queue.close()
        self.assertEqual(early, [True])
        self.assertCountEqual(installed, ["first", "second", "third"])
        self.assertFalse(self.store.window_used)

    def test_read_during_commit_and_out_of_order_install_on_caller(self):
        ready, resume = Event(), Event()
        receipts = []
        caller, commit = get_ident(), self.writer.commit
        def delayed(lease):
            if lease.op_id == "slow":
                ready.set()
                if not resume.wait(5):
                    raise TimeoutError
            return commit(lease)

        def install(ref):
            receipts.append((ref.op_id, get_ident()))

        with patch.object(self.writer, "commit", delayed):
            try:
                tail = self.tail("slow")
                self.queue.submit(tail, "slow", install)
                self.assertTrue(ready.wait(5))
                self.queue.submit(self.tail("fast"), "fast", install)
                self.queue.jobs[-1][0].result(timeout=5)
                self.queue.poll()
                self.assertEqual(receipts, [("fast", caller)])
                dst = bytearray(4)
                tail.gather_batch([(tail, dst, self.layout, self.layout, [(0, 0), (1, 1)])])
                self.assertEqual(dst, b"abcd")
            finally:
                resume.set()
                self.queue.close()
        self.assertEqual(receipts, [("fast", caller), ("slow", caller)])
        self.assertEqual(self.tx.stats()["seal_confirmed"], 2)
        self.assertFalse(self.store.window_used)

    def test_read_only_tail_lives_until_completion_without_second_copy(self):
        if not hasattr(self.writer, "begin_sealed_write"):
            self.skipTest("needs the sealed write SDK")
        self.queue.borrow = True
        tail, refs = self.tail("borrow"), []
        with patch.object(self.writer, "begin_write", side_effect=AssertionError("unexpected allocation")):
            self.queue.submit(tail, "borrow", refs.append)
            with self.assertRaises(TypeError):
                tail.data[0] = 0
            self.queue.close()
        self.assertEqual(bytes(tail.data), b"abcd")
        self.assertEqual(refs[0].op_id, "borrow")
        self.assertEqual(self.tx.stats()["seal_borrowed_bytes"], 4)
        self.assertNotIn("seal_copy_bytes", self.tx.stats())
        self.assertFalse(self.store.window_used)

    def test_recover_lost_reply(self):
        commit = self.writer.commit
        def lost(lease):
            commit(lease)
            raise OSError("lost")
        refs = []
        with patch.object(self.writer, "commit", lost):
            self.queue.submit(self.tail("lost"), "lost", refs.append)
            self.queue.close()
        self.assertEqual([r.op_id for r in refs], ["lost"])
        self.assertFalse(self.store.window_used)

    def test_failed_submission_poison_and_release(self):
        with patch("hisparse_onload.async_seal.ThreadPoolExecutor.submit", side_effect=OSError):
            with self.assertRaises(OSError):
                self.queue.submit(self.tail("bad"), "bad", self.fail)
        with self.assertRaisesRegex(RuntimeError, "seal failed"):
            self.queue.close()
        self.assertFalse(self.store.window_used)

    def test_inline_when_window_is_too_small(self):
        refs = []
        with patch.object(type(self.writer), "window_bytes", 8):
            self.queue.submit(self.tail("tiny"), "tiny", refs.append)
        self.queue.close()
        self.assertEqual(refs[0].op_id, "tiny")
        self.assertEqual(self.tx.stats()["seal_inline"], 1)
        self.assertFalse(self.store.window_used)

    @patch.dict(os.environ, HISPARSE_ASYNC_SEAL_DEPTH="8", HISPARSE_SEAL_BATCH="8",
                HISPARSE_ASYNC_SEAL_WORKERS="2", HISPARSE_SEAL_BALANCE="1", HISPARSE_SEAL_MAX_BYTES="16")
    def test_split_on_available_credit_and_drain_while_holding_borrowed_views(self):
        from threading import Barrier

        queue = DeferredSeals()
        started = Barrier(3, timeout=4)
        allow = Event()
        result = []

        def batch(leases):
            started.wait()
            self.assertTrue(allow.wait(4))
            return [self.writer.commit(lease) for lease in leases]

        with patch.object(self.writer, "commit_decode_batch", batch, create=True):
            try:
                queue.submit_many([(self.tail(k), k, result.append) for k in ("a", "b", "c", "d")])
                started.wait()
                self.assertEqual((queue.pending, queue.held, len(queue.jobs)), (4, 16, 2))
                self.assertFalse(result)
            finally:
                allow.set()
                queue.close()
        self.assertCountEqual([ref.op_id for ref in result], list("abcd"))
        stats = self.tx.stats()
        self.assertEqual(stats["seal_drain_pages"], 4)
        self.assertEqual(stats["seal_group_peak"], 2)
        self.assertEqual(stats["seal_outstanding_groups_peak"], 2)
        self.assertEqual(stats["seal_held_peak_bytes"], 16)
        self.assertGreaterEqual(stats["seal_commit_ns"], stats["seal_commit_max_ns"])
        self.assertGreater(stats["seal_worker_cpu_ns"], 0)
        self.assertFalse(self.store.window_used)

    def test_affinity_error_releases_prepared_leases(self):
        self.queue.affinity = {0}
        with patch("os.sched_setaffinity", side_effect=OSError("affinity failure")):
            self.queue.submit(self.tail("unavailable"), "unavailable", self.fail)
            with self.assertRaisesRegex(RuntimeError, "seal failed"):
                self.queue.close()
        self.assertEqual((self.queue.held, self.queue.pending, self.store.window_used), (0, 0, 0))

    def test_batch_window_and_depth_are_charged_per_page(self):
        refs = []
        self.queue.batch = 16
        updates = [(self.tail(name), name, refs.append) for name in ("one", "two", "three")]
        self.queue.submit_many(updates)
        self.queue.close()
        self.assertCountEqual([r.op_id for r in refs], ["one", "two", "three"])
        stats = self.tx.stats()
        self.assertEqual((stats["seal_peak"], stats["seal_groups"], stats["seal_submitted"]), (2, 2, 3))
        self.assertEqual((self.queue.pending, self.queue.held, self.store.window_used), (0, 0, 0))

    def test_partial_batch_replays_the_original_leases_only(self):
        self.queue.batch = 2
        refs, issued, retried = [], [], []
        commit = self.writer.commit

        def uncertain(leases):
            issued.extend(leases)
            raise TimeoutError("lost group response")

        def retry(lease):
            retried.append(lease)
            return commit(lease)

        with (patch.object(self.writer, "commit_decode_batch", uncertain, create=True),
              patch.object(self.writer, "commit", retry)):
            self.queue.submit_many([(self.tail(name), name, refs.append) for name in ("a", "b")])
            self.queue.close()
        self.assertEqual(issued, retried)
        self.assertEqual([r.op_id for r in refs], ["a", "b"])
        self.assertEqual(self.tx.stats()["seal_batch_recoveries"], 1)
        self.assertFalse(self.store.window_used)

    def test_invalid_receipt_order_poison_before_any_install(self):
        self.queue.batch = 2
        refs = []

        def reversed_group(leases):
            return [self.writer.commit(w) for w in reversed(leases)]

        with patch.object(self.writer, "commit_decode_batch", reversed_group, create=True):
            self.queue.submit_many([(self.tail(name), name, refs.append) for name in ("a", "b")])
            with self.assertRaisesRegex(RuntimeError, "seal failed"):
                self.queue.close()
        self.assertFalse(refs)
        self.assertFalse(self.store.window_used)

    def test_partial_reservation_failure_releases_all_pages(self):
        self.queue.batch = 2
        self.queue.borrow = False
        begin = self.writer.begin_write

        def reserve(op, size):
            if op == "b":
                raise BufferError
            return begin(op, size)

        with (patch.object(self.writer, "begin_write", reserve), self.assertRaises(BufferError)):
            self.queue.submit_many([(self.tail(name), name, self.fail) for name in ("a", "b")])
        self.assertFalse(self.store.window_used)
        self.assertFalse(self.queue.pending)

    def test_cross_scope_group_commit_with_real_sdk(self):
        from hisparse_onload.testing import ConfirmedKVFixture, load_test_sdk

        if not hasattr(self.writer, "commit_decode_batch"):
            self.skipTest("requires grouped sealed writes")
        store = load_test_sdk().HiSparseStore(ConfirmedKVFixture(), 512, profile=True, integrity_mode="standard")
        owners = [store.private_request() for _ in range(2)]
        for owner in owners:
            self.addCleanup(owner.close)
        with patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="32"):
            tx = PageTransfer(store, profile=True)
        updates, refs = [], []
        for i, owner in enumerate(owners):
            with patch.object(self, "tx", tx.for_store(owner.store)):
                updates.append((self.tail(str(i)), str(i), refs.append))
        self.queue.batch = 2
        self.queue.submit_many(updates)
        self.queue.drain_store(owners[1].store)
        self.queue.close()
        self.assertEqual(tx.stats()["seal_batch_pages"], 2)
        self.assertEqual(store.profile_snapshot()["write_decode_batch_calls"], 1)
        self.assertEqual([r.op_id for r in refs], ["0", "1"])
        for ref, owner in zip(refs, owners):
            with owner.store.acquire_read(ref) as lease:
                self.assertEqual(bytes(lease.view), b"abcd")
        self.assertFalse(store.window_used)
