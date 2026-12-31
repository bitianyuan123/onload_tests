import os
from contextlib import ExitStack
from threading import Event, Barrier
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload import ops
from hisparse_onload.async_seal import DeferredSeals
from hisparse_onload.window_fences import WindowFences
from onload_tests import test_seal_timing


class WindowTests(TestCase):
    def submit(self, fences, stream, releases, event):
        stack = ExitStack()
        ticket = ops.Completion(event=event, release=lambda: releases.append(stream))
        stack.callback(ticket.wait)
        fences.attach(stack, ticket, SimpleNamespace(device=1, cuda_stream=stream))
        return stack

    def test_stream_changes_width_and_partial_group(self):
        f, releases = WindowFences(2), []
        events = [Mock() for _ in range(6)]
        stacks = [self.submit(f, s, releases, e) for s, e in zip([1, 1, 1, 2, 2], events)]
        self.assertEqual(releases, [])
        for st in stacks:
            st.close()
        self.submit(f, 2, releases, events[-1]).close()
        self.assertEqual([e.synchronize.call_count for e in events], [0, 1, 1, 0, 1, 1])
        self.assertEqual(releases, [1, 1, 1, 2, 2, 2])
        self.assertEqual((f.attempts, f.events), (4, 6))

    def test_concurrent_wait_does_not_release_before_confirmation(self):
        from concurrent.futures import ThreadPoolExecutor

        entered, ready, racing = Event(), Event(), Event()
        f, releases = WindowFences(2), []

        def slow():
            entered.set()
            self.assertTrue(ready.wait(3))

        def wait_other(stack):
            racing.set()
            stack.close()

        a = self.submit(f, 1, releases, Mock())
        b = self.submit(f, 1, releases, SimpleNamespace(synchronize=slow))
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(a.close)
            self.assertTrue(entered.wait(3))
            second = pool.submit(wait_other, b)
            try:
                self.assertTrue(racing.wait(3))
                self.assertFalse(second.done())
                self.assertFalse(releases)
            finally:
                ready.set()
            first.result()
            second.result()
        self.assertEqual((f.attempts, len(releases)), (1, 2))

    def test_group_error_quarantines_all_members(self):
        releases, f = [], WindowFences(4)
        a, b = Mock(), Mock()
        b.synchronize.side_effect = RuntimeError("unconfirmed")
        with patch.object(ops, "_quarantined", []):
            stacks = [self.submit(f, 1, releases, e) for e in (a, b)]
            for st in stacks:
                with self.assertRaises(ops.DrainError):
                    st.close()
            self.assertEqual(len(ops._quarantined), 2)
        self.assertFalse(releases)
        b.synchronize.assert_called_once()
        a.synchronize.assert_not_called()


class NotifyTests(test_seal_timing.SealTimingTests):
    def setUp(self):
        flags = patch.dict(os.environ, HISPARSE_SEAL_NOTIFY="1")
        flags.start()
        self.addCleanup(flags.stop)
        super().setUp()

    def test_skip_poll_and_force_on_store(self):
        release = Event()
        commit = self.writer.commit

        def wait_commit(lease):
            if not release.wait(3):
                raise TimeoutError()
            return commit(lease)

        with patch.object(self.writer, "commit", wait_commit):
            try:
                self.queue.submit(*self.update("held"))
                self.queue.poll()
                self.assertEqual(self.queue.notify_stats["seal_notify_checks_avoided"], 1)
                self.assertFalse(self.installed)
            finally:
                release.set()
            self.queue.drain_store(self.writer)
        self.assertEqual(len(self.installed), 1)

    def test_failure_with_missing_hint_must_surface_at_close(self):
        with patch.object(self.writer, "commit", side_effect=ValueError("failed")):
            queue = DeferredSeals()
            queue.submit(*self.update("fault"))
            queue.jobs[0][0].exception(timeout=3)
            queue._ready.clear()
            with self.assertRaisesRegex(RuntimeError, "decode seal failed"):
                queue.close()
        self.assertEqual((self.store.window_used, queue.pending, self.installed), (0, 0, []))

    def test_workers_own_independent_cpus(self):
        cpus = sorted(os.sched_getaffinity(0))[:2]
        if len(cpus) != 2:
            self.skipTest("requires two allowed CPUs")
        gate, called = Barrier(2), []
        original = self.writer.commit

        def commit(lease):
            called.append(tuple(os.sched_getaffinity(0)))
            gate.wait(timeout=3)
            return original(lease)

        with patch.dict(
            os.environ, HISPARSE_SEAL_PIN_WORKERS="1", HISPARSE_SEAL_CPUS=",".join(map(str, cpus))
        ):
            queue = DeferredSeals()
        with patch.object(self.writer, "commit", commit):
            queue.submit_many([self.update("x"), self.update("y")])
            queue.close()
        self.assertCountEqual(called, [(c,) for c in cpus])
