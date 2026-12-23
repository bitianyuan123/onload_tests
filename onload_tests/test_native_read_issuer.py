from importlib.util import find_spec
import ctypes as C
import os
from random import Random
import unittest
from unittest.mock import Mock, patch

from hisparse_onload.multirail import PostRejected
from hisparse_onload.ops import DrainError
from hisparse_onload.routing import request_scope
from hisparse_onload.urma_owner import OwnerQueueStats, OwnerRegistration
from hisparse_onload.urma_pull import ReadCompletionError, open_read_session
from . import test_urma_read_queue as fixture


@unittest.skipUnless(find_spec("_hisparse_read_plan"), "build HISPARSE_WITH_ROW_ENGINE")
class NativeIssuerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture.TestRegisteredReadQueue.setUpClass()
        cls.addClassCleanup(fixture.TestRegisteredReadQueue.doClassCleanups)

    def setUp(self):
        self.f = fixture.TestRegisteredReadQueue()
        self.addCleanup(self.f.doCleanups)
        self.f.setUp()
        self.lib = self.f.lib
        self.other = (C.c_uint8 * 32)(*range(100, 132))
        self.config = patch.dict(os.environ, HISPARSE_READ_ISSUER="native", HISPARSE_READ_PLANNER="native",
                                 HISPARSE_READ_TIMING="1")
        self.config.start()
        self.addCleanup(self.config.stop)
        self.held = []
        hold = patch("hisparse_onload.urma_pull._quarantined", self.held)
        hold.start()
        self.addCleanup(hold.stop)

    def session(self, count=1, implicit=False, live=None, depth=4, chain=4, spins=0,
                routing="legacy", threshold=1):
        bindings = {}
        for i in range(count):
            primary = self.lib.test_read_queue_new(i + 1, self.f.remote, self.f.local, 32)
            sibling = self.lib.test_read_sibling(primary, self.other, 32)
            bindings[str(i)] = self.f.wrap(primary), self.f.wrap(sibling)
        self.reg = OwnerRegistration(bindings, 30, Mock(), Mock(return_value=None), Mock(return_value=None))
        return open_read_session(
            self.reg, rails=tuple(bindings), source_bytes=(30, 30), read_library=self.lib, cq_batch=2,
            generation=7, is_live=live or (lambda g: g == 7), wait_reusable=lambda **kw: None,
            max_wr_bytes=4, queue_depth=depth, max_dst_sge=4, post_chain=chain, spin_polls=spins,
            stripe_threshold_bytes=threshold, batch_routing=routing,
            zero_length_read_cqe=implicit, stats=OwnerQueueStats())

    @patch.dict(os.environ, HISPARSE_READ_THREAD="1")
    def test_threaded_rejection_and_ambiguous_completions(self):
        self.test_rejected_suffix_drains_prefix_and_session_remains_usable()
        self.test_unknown_submission_bad_length_status_and_failed_visibility_retain_registration()

    @patch.dict(os.environ, HISPARSE_READ_THREAD="1")
    def test_worker_keeps_scope_and_rechecks_revocation(self):
        from contextvars import ContextVar
        from threading import get_ident
        token = ContextVar("token")
        token.set(7)
        threads = set()

        def live(generation):
            threads.add(get_ident())
            return token.get() == generation

        session = self.session(2, live=live, chain=1)
        for _ in range(10):
            result = session.read([(0, 0, 0, 12)], generation=7)
            self.assertTrue(result.thread_issue)
            self.assertGreater(result.timing["thread_cpu_ns"], 0)
            self.assertEqual(len(threads - {get_ident()}), 1)
        session.close()
        self.test_revoked_during_submission_drains_accepted_only()

    @patch.dict(os.environ, HISPARSE_READ_THREAD="1")
    def test_threaded_joined_growing_read(self):
        self.test_joined_growing_replay_over_registered_native_queues(threaded=True)

    def test_joined_growing_replay_over_registered_native_queues(self, threaded=False):
        from hisparse_onload.ops import _bytes
        from .r9_private_loopback import PrivateLoopback, run
        from .read_replay import pull_metrics

        def bind(link, view, target, *, kind, stream):
            self.assertEqual(len(view.regions), 1)
            source, dest = view.regions[0].array, _bytes(target, True)
            bindings = {str(i): (self.f.wrap(self.lib.test_read_lease(
                i+1, source.ctypes.data, dest.ctypes.data, source.nbytes, dest.nbytes)),) for i in range(2)}
            reg = OwnerRegistration(bindings, dest.nbytes, lambda **kw: None, lambda **kw: None, view.pin())
            return open_read_session(
                reg, rails=tuple(bindings), source_bytes=view.source_bytes, read_library=self.lib, cq_batch=8,
                generation=1, is_live=lambda g: link.live and g == 1, wait_reusable=lambda **kw: None,
                max_wr_bytes=4096, queue_depth=8, max_dst_sge=4, post_chain=4,
                batch_routing="contiguous", stripe_threshold_bytes=8), 1

        with patch.object(PrivateLoopback, "bind", bind):
            for mode, arm in (("staged", "pull-host"), ("required", "pull-gpu")):
                data, _, link = run(mode, pooled=True, join=True, delta=2, queue=True)
                metrics = pull_metrics(data, arm, dict(HISPARSE_PULL_JOIN=1, HISPARSE_NATIVE_READ=1, HISPARSE_READ_THREAD=int(threaded)))
                self.assertEqual(data["verified_attention_outputs"], 96)
                self.assertEqual(data["verified_decode_rows"], 96)
                self.assertEqual(metrics["pull_demand_prepare_calls"], 0)
                self.assertEqual(link.server.stats()["live_scopes"], 0)

    def test_single_native_plan_and_multi_rail_preserve_scatter_and_reverse_completions(self):
        spans = [(0, 16, 13, 2), (0, 18, 8, 2), (1, 0, 0, 8), (1, 16, 20, 10), (1, 16, 15, 2)]
        expected = bytearray([0xfa] * 32)
        for src, off, dst, n in spans:
            expected[dst + 1:dst + 1 + n] = bytes((self.f.remote, self.other)[src][off + 1:off + 1 + n])
        for planner in ("python", "native"):
            for rails in (1, 2):
                with self.subTest(planner=planner, rails=rails), patch.dict(os.environ, HISPARSE_READ_PLANNER=planner):
                    session = self.session(count=rails, depth=3)
                    session._next = (1 << 63) + 10
                    with patch.object(session._group, "post_chain", side_effect=AssertionError("Python posted")), \
                            patch.object(session._group, "wait_completions", side_effect=AssertionError("Python polled")):
                        for _ in range(2):
                            C.memset(self.f.local, 0xfa, 32)
                            result = session.read(spans, generation=7, fanout=True)
                            self.assertEqual(bytes(self.f.local), expected)
                            self.assertTrue(result.native_issue)
                            self.assertEqual(result.native_plan, planner == "native")
                            self.assertEqual(bool(session._packed_count), planner == "native")
                            self.assertEqual(result.nbytes, 24)
                            self.assertEqual(len(result.by_rail), rails)
                            self.assertEqual(result.wrs, result.completions)
                            self.assertGreater(result.timing["issuer_pack_ns"], 0)
                            self.assertGreater(result.timing["cq_polls"], 0)
                    self.assertEqual(session.queue_stats()["completion_events"], result.wrs * 2)
                    self.assertEqual(self.reg.confirm_drained.call_count, 2)
                    session.close()
                    self.reg.release.assert_called_once()

    def test_random_routing_matches_python_for_skew_striping_and_short_request_affinity(self):
        rng = Random(59380)
        for routing in ("legacy", "contiguous"):
            for rails in (2, 3, 4):
                for threshold in (1, 11):
                    with patch.dict(os.environ, HISPARSE_READ_ISSUER="python"):
                        baseline = self.session(rails, routing=routing, threshold=threshold)
                    candidate = self.session(rails, routing=routing, threshold=threshold)
                    for trial in range(50):
                        slots = rng.sample(range(10), rng.randint(1, 10))
                        spans = [(rng.randrange(2), rng.randrange(28), slot * 3, rng.randint(1, 3))
                                 for slot in slots]
                        rows = []
                        with request_scope(f"request-{trial}"):
                            for session in (baseline, candidate):
                                C.memset(self.f.local, 0xfa, 32)
                                r = session.read(spans, generation=7, fanout=True)
                                rows.append((r.by_rail, r.wrs, r.sges, r.nbytes, r.posts, bytes(self.f.local)))
                        self.assertEqual(*rows)
                    baseline.close()
                    candidate.close()

    def test_rejected_suffix_drains_prefix_and_session_remains_usable(self):
        session = self.session()
        self.lib.test_reject_at(1)
        with self.assertRaises(PostRejected):
            session.read([(0, 0, 0, 12)], generation=7)
        self.assertEqual(session.queue_stats()["posted_wrs"], 1)
        self.assertEqual(self.f.local[1:5], [1, 2, 3, 4])
        self.assertEqual(self.f.local[5], 0xfa)
        self.reg.confirm_drained.assert_called_once()
        self.lib.test_reject_at(-1)
        self.assertEqual(session.read([(0, 0, 0, 12)], generation=7).wrs, 3)
        session.close()

    def test_revoked_during_submission_drains_accepted_only(self):
        live = Mock(side_effect=[True, True, True, False])
        session = self.session(live=live, chain=1)
        with self.assertRaises(PermissionError):
            session.read([(1, 0, 0, 12)], generation=7)
        self.assertEqual(session.queue_stats()["posted_wrs"], 1)
        self.reg.confirm_drained.assert_called_once()
        self.assertFalse(self.held)
        session.close()

    def test_zero_requires_explicit_capability_and_empty_poll_uses_provider_wait(self):
        session = self.session(implicit=True, spins=1)
        self.lib.test_zero_completion(1)
        self.lib.test_skip_polls(3)
        r = session.read([(1, 0, 0, 8)], generation=7)
        self.assertEqual((r.inferred_cqes, r.inferred_bytes), (2, 8))
        self.assertEqual((r.timing["cq_polls"], r.timing["cq_empty"], r.timing["cq_activity_waits"]), (4, 3, 1))
        self.reg.wait_activity.assert_called_once()
        session.close()

    def test_unknown_submission_bad_length_status_and_failed_visibility_retain_registration(self):
        for mode in ("lost", "length", "status", "visible", "wait"):
            with self.subTest(mode=mode):
                self.lib.test_reset()
                session = self.session()
                if mode == "lost":
                    self.lib.test_lost_reply(1)
                elif mode == "visible":
                    self.reg.confirm_drained.return_value = False
                elif mode == "wait":
                    self.lib.test_skip_polls(3)
                    self.reg.wait_activity.side_effect = TimeoutError()
                else:
                    self.lib.test_zero_completion(-1 if mode == "status" else 1)
                with self.assertRaises(DrainError) as failure:
                    session.read([(0, 0, 0, 4)], generation=7)
                if mode == "status":
                    self.assertIsInstance(failure.exception.__cause__, ReadCompletionError)
                with self.assertRaises(DrainError):
                    session.close()
                self.assertIn(session, self.held)
                self.reg.release.assert_not_called()

    def test_wrong_issuer_releases_before_submission(self):
        with patch.dict(os.environ, HISPARSE_READ_ISSUER="bad"), self.assertRaises(ValueError):
            self.session()
        self.reg.release.assert_called_once()
        self.assertEqual(self.lib.test_post_calls(), 0)
