import json
import os
from concurrent.futures import wait
from threading import Event, get_native_id
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import PageTransfer, RowLayout
from hisparse_onload.async_seal import DeferredSeals
from hisparse_onload.testing import fixture_store


class SealTimingTests(TestCase):
    def setUp(self):
        env = patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="128", HISPARSE_ASYNC_SEAL_DEPTH="2",
                         HISPARSE_ASYNC_SEAL_WORKERS="2", HISPARSE_SEAL_TIMING="1",
                         HISPARSE_SEAL_BATCH="1", HISPARSE_SEAL_READY_DRAIN="0")
        env.start()
        self.addCleanup(env.stop)
        self.store = fixture_store(128)
        self.scope = self.store.private_request()
        self.addCleanup(self.scope.close)
        self.writer = self.scope.store
        self.tx = PageTransfer(self.writer, profile=True)
        self.layout = RowLayout.linear(2, 2)
        self.queue = DeferredSeals()
        self.addCleanup(self.queue.close)
        self.installed = []

    def update(self, key):
        tail = self.tx.write(key + "0", b"ab", self.layout, self.layout, [(0, 0)], 4, tail_valid=1)
        page = self.tx.write(key, b"cd", self.layout, self.layout, [(0, 1)], 4, tail_valid=3,
                             base_ref=tail, tail_exclusive=True, defer_seal=True)
        return page, key, self.installed.append

    def test_disabled(self):
        with patch.dict(os.environ, HISPARSE_SEAL_TIMING="0"):
            queue = DeferredSeals()
        queue.submit(*self.update("untraced"))
        queue.close()
        self.assertIsNone(queue.timeline_snapshot())
        self.assertNotIn("seal_result_ns", self.tx.stats())
        self.tx.profile = False
        self.queue.submit(*self.update("nodetail"))
        self.queue.close()
        self.assertEqual(self.queue.timeline_snapshot()["groups"], [])

    def test_receipt_install_and_caller_cpu_are_separate(self):
        self.queue.submit(*self.update("secret-identity"))
        self.queue.drain_store(self.writer)
        snap = self.queue.timeline_snapshot()
        self.assertNotIn("secret-identity", json.dumps(snap))
        self.assertEqual((snap["dropped"], snap["pending_pages"]), (0, 0))
        group, = snap["groups"]
        self.assertEqual((group["pages"], group["bytes"], group["reason"]), (1, 4, "store"))
        self.assertNotEqual(group["worker_tid"], get_native_id())
        clocks = [group[k + "_ns"] for k in ("prepare_start", "prepare_end", "submitted", "worker_start",
                                             "worker_end", "result_end", "installed")]
        self.assertEqual(clocks, sorted(clocks))
        c = self.tx.stats()
        self.assertEqual(c["seal_worker_cpu_ns"], group["worker_cpu_ns"])
        self.assertEqual(c["seal_result_ns"], group["result_end_ns"] - group["result_start_ns"])
        self.assertEqual(c["seal_install_ns"], group["installed_ns"] - group["result_end_ns"])
        self.assertEqual(c["seal_commit_ns"], group["worker_end_ns"] - group["worker_start_ns"])
        self.assertEqual(c["seal_result_cpu_ns"], group["result_cpu_ns"])
        self.assertEqual(c["seal_install_cpu_ns"], group["install_cpu_ns"])
        self.assertEqual(c["seal_queue_ns"], group["worker_start_ns"] - group["submitted_ns"])
        self.assertFalse(self.store.window_used)

    def test_first_completed_separated_from_install(self):
        ready = Event()
        commit = self.writer.commit

        def hold(lease):
            self.assertTrue(ready.wait(4))
            return commit(lease)

        def wake(jobs, **kw):
            ready.set()
            return wait(jobs, **kw)

        with patch.object(self.writer, "commit", hold), patch("hisparse_onload.async_seal.wait", wake):
            try:
                self.queue.submit_many([self.update(k) for k in ("a", "b", "c")])
            finally:
                ready.set()
                self.queue.close()
        snap = self.queue.timeline_snapshot()
        record, = snap["waits"]
        self.assertEqual((record["reason"], record["pending_pages"]), ("depth", 2))
        self.assertEqual({x["group"] for x in snap["groups"]}, {1, 2, 3})
        c = self.tx.stats()
        self.assertEqual(c["seal_backpressure_depth_waits"], 1)
        self.assertEqual(c["seal_backpressure_depth_ns"], c["seal_backpressure_ns"])
        self.assertEqual(c["seal_first_completed_ns"], record["end_ns"] - record["start_ns"])
        self.assertLessEqual(c["seal_first_completed_ns"], c["seal_backpressure_ns"])
        self.assertEqual(c["seal_first_completed_cpu_ns"], record["cpu_ns"])
        self.assertEqual(c["seal_result_ns"], c["seal_poll_wait_ns"] + c["seal_drain_wait_ns"])

    def test_single_held_page_limits_byte_budget(self):
        self.queue.max_bytes = 4
        self.queue.submit_many([self.update("a"), self.update("b")])
        self.queue.close()
        self.assertEqual(self.tx.stats()["seal_backpressure_bytes_waits"], 1)
        first, second = self.queue.timeline_snapshot()["groups"]
        self.assertEqual((first["reason"], first["constraint"], second["reason"]), ("pressure", "bytes", "drain"))

    def test_handle_ds_window_pressure_independently(self):
        reserve = self.writer.begin_write("reserved", 121)
        self.queue.borrow = False
        release = Event()
        commit, complete = self.writer.commit, self.queue._complete

        def hold(lease):
            self.assertTrue(release.wait(4))
            return commit(lease)

        def wake(job, reason):
            release.set()
            complete(job, reason)

        try:
            with patch.object(self.writer, "commit", hold), patch.object(self.queue, "_complete", wake):
                self.queue.submit_many([self.update("a"), self.update("b")])
        finally:
            release.set()
            self.queue.close()
            self.writer.abort(reserve)
        self.assertEqual(self.tx.stats()["seal_backpressure_window_waits"], 1)
        self.assertEqual(self.queue.timeline_snapshot()["groups"][0]["constraint"], "window")
        self.assertEqual(self.store.window_used, 0)

    def test_inline_commit_is_not_an_async_wait(self):
        self.queue.max_bytes = 2
        self.queue.submit(*self.update("inline"))
        self.queue.close()
        row, = self.queue.timeline_snapshot()["groups"]
        self.assertEqual(row["reason"], "inline")
        self.assertEqual(row["worker_tid"], get_native_id())
        self.assertEqual(row["result_end_ns"], row["result_start_ns"])
        self.assertEqual(self.tx.stats()["seal_inline_commit_cpu_ns"], row["worker_cpu_ns"])
        self.assertNotIn("seal_result_ns", self.tx.stats())

    def test_completion_order_and_bounded_trace(self):
        self.queue.ready_drain = True
        self.queue._timeline.limit = 1
        self.queue.submit_many([self.update("a"), self.update("b")])
        self.queue.close()
        snap = self.queue.timeline_snapshot()
        self.assertEqual(len(snap["groups"]), 1)
        self.assertEqual(snap["waits"][0]["reason"], "next_ready")
        self.assertEqual(snap["dropped"], 2)
        self.assertEqual(len(self.installed), 2)
        c = self.tx.stats()
        self.assertEqual(c["seal_ready_wait_ns"] + c["seal_result_ns"], c["seal_drain_wait_ns"])
