import os
import threading
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout
from hisparse_onload.batch_groups import gather_scoped
from .test_exact_reads import Packed, sdk
from .residency_matrix import plan


class StagedPipelineTests(TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, HISPARSE_STAGED_PIPELINE="1", HISPARSE_SCOPED_READS="1",
                                     HISPARSE_STAGED_ACQUIRE_PAGES="2", HISPARSE_STAGED_SUBMIT_PAGES="2",
                                     HISPARSE_STAGED_RANGE_CACHE_BYTES="0", HISPARSE_BATCH_ACQUIRE="1"))
        self.kv = Packed()
        self.layout = RowLayout.linear(16, 1)
        self.dst = bytearray(b"........")
        self.store = sdk.HiSparseStore(self.kv, 1024, packed_intervals=True, integrity_mode="standard", profile=True)
        self.tx = PageTransfer(self.store, profile=True, read_policy=ReadPolicy("exact"))
        self.addCleanup(self.tx.staged_pipeline._executor.shutdown)
        self.items = [self.item(self.store, i) for i in range(6)]

    def item(self, store, i):
        ref = store.put(f"obj{i}", bytes(range(16)))
        return ref, self.dst, self.layout, self.layout, [(i, i + 1)]

    def test_one_batch_ahead_overlaps_current_copy(self):
        self.store._window.peak = 0
        entered, allow = threading.Event(), threading.Event()
        native, copy = self.store._reader.read_intervals, self.tx._copy_leases
        caller = threading.get_ident()

        def read(requests):
            if threading.get_ident() != caller:
                entered.set()
                self.assertTrue(allow.wait(3))
            return native(requests)

        def consume(*args):
            self.assertEqual(threading.get_ident(), caller)
            self.assertTrue(entered.wait(3))
            allow.set()
            return copy(*args)

        with patch.object(self.store._reader, "read_intervals", read), patch.object(self.tx, "_copy_leases", consume):
            self.tx.gather_batch(self.items)
        self.assertEqual(self.dst, b"." + bytes(range(6)) + b".")
        self.assertEqual(self.store.window_used, 0)
        self.assertLessEqual(self.store.peak_window_bytes, 4)
        self.assertEqual(self.tx.stats()["read_pipeline_submitted"], 2)
        self.assertEqual(self.tx.stats()["read_sparse_planned_bytes"], 6)
        self.assertEqual(len(self.kv.requests), 3)

    def test_short_future_is_not_consumed(self):
        self.store._reader.bad_call = 2
        with self.assertRaises((RuntimeError, ValueError)):
            self.tx.gather_batch(self.items)
        self.assertEqual(len(self.kv.requests), 2)
        self.assertEqual(self.dst[3:], b".....")
        self.assertEqual(self.store.window_used, 0)

    def test_failed_consumer_drains_pending_lease(self):
        future_done = threading.Event()
        read = self.store._reader.read_intervals

        def trigger(requests):
            result = read(requests)
            if len(self.kv.requests) == 2:
                future_done.set()
            return result

        def fail(*args, **kwargs):
            self.assertTrue(future_done.wait(3))
            raise ValueError("copy failed")

        from hisparse_onload import bridge
        with patch.object(self.store._reader, "read_intervals", trigger), patch.object(bridge, "gather_rows", fail):
            with self.assertRaisesRegex(ValueError, "copy failed"):
                self.tx.gather_batch(self.items)
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.dst, b"........")
        self.assertEqual(len(self.kv.requests), 2)

    def test_cross_scope_and_no_miss(self):
        reads = []
        for i in range(6):
            scope = self.store.private_request()
            self.addCleanup(scope.close)
            reads.append((self.tx.for_store(scope.store), str(i), self.item(scope, i)))
        gather_scoped(reads)
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.dst, b"." + bytes(range(6)) + b".")
        self.assertEqual(self.tx.stats()["read_scoped_batches"], 3)
        self.tx.gather_batch([(*v[:4], []) for v in self.items])
        self.assertEqual(len(self.kv.requests), 3)

    def test_bounded_window_retries_only_pressure(self):
        self.store._window.limit = 2
        consumed = threading.Event()
        reserve = self.store._window.reserve
        copy = self.tx._copy_leases
        def notify(size):
            try:
                reserve(size)
            except BufferError:
                consumed.set()
                raise

        def wait(*args):
            self.assertTrue(consumed.wait(3))
            return copy(*args)

        with patch.object(self.store._window, "reserve", notify), patch.object(self.tx, "_copy_leases", wait):
            self.tx.gather_batch(self.items)
        self.assertEqual(self.dst, b"." + bytes(range(6)) + b".")
        self.assertEqual(self.tx.stats()["read_pipeline_window_retries"], 1)
        self.assertEqual(len(self.kv.requests), 3)
        self.assertEqual(self.store.window_used, 0)

    def test_no_second_batch_or_occupied_executor_stays_inline(self):
        with patch.object(self.tx.staged_pipeline._executor, "submit", side_effect=AssertionError):
            self.tx.gather_batch(self.items[:2])
            with self.tx.staged_pipeline._active:
                self.tx.gather_batch(self.items)
        self.assertEqual(len(self.kv.requests), 4)
        self.assertEqual(self.store.window_used, 0)

    def test_rejected_settings(self):
        with self.assertRaises(ValueError):
            PageTransfer(self.store)
        with patch.dict(os.environ, HISPARSE_STAGED_CACHE_BYTES="100"), self.assertRaises(ValueError):
            PageTransfer(self.store, read_policy=ReadPolicy("exact"))
        env = dict(HISPARSE_STAGED_PIPELINE=1, HISPARSE_READ_POLICY=3, HISPARSE_PACKED_INTERVALS=1,
                   HISPARSE_INTEGRITY_MODE=1, HISPARSE_STAGED_ACQUIRE_PAGES=2)
        plan("screen", arms=["staged"], policies={"staged": {"env": env}})
        with self.assertRaises(ValueError):
            plan("screen", arms=["staged"], policies={"staged": {"env": dict(env, HISPARSE_STAGED_ACQUIRE_PAGES=0)}})
