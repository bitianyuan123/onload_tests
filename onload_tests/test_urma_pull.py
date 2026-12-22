from dataclasses import replace
import unittest
from unittest.mock import Mock, patch

from hisparse_onload.multirail import Completion, PostRejected
from hisparse_onload.ops import DrainError
from hisparse_onload.urma_pull import RegisteredReadSession, _plan
from hisparse_onload.routing import request_scope


class SessionTests(unittest.TestCase):
    def setUp(self):
        self.cq = []
        self.posted = []
        self.group = Mock(read_rails=("a", "b"))
        self.group.wait_visible.return_value = self.group.release.return_value = None
        self.group.wait_completions.side_effect = lambda **kw: [self.cq.pop()]
        self.group.post_chain.side_effect = self.post
        self.fence = Mock(return_value=None)
        self.live = True
        self.session = RegisteredReadSession(
            self.group, rails=("a", "b"), source_bytes=128, destination_bytes=96, generation=1,
            is_live=lambda g: g == 1 and self.live, wait_reusable=self.fence, max_wr_bytes=4, queue_depth=2,
            post_chain=3, max_dst_sge=2, stripe_threshold_bytes=12)
        self.quarantine = []
        saved = patch("hisparse_onload.urma_pull._quarantined", self.quarantine)
        saved.start()
        self.addCleanup(saved.stop)

    def post(self, batch):
        self.posted.extend(batch)
        for rail, number, local, remote in batch:
            self.cq.append(Completion(number, rail, sum(n for _, n in local)))
        for rail in ("a", "b"):
            self.assertLessEqual(sum(c.rail == rail for c in self.cq), 2)
        return len(batch), None

    def read(self, spans=((0, 0, 32),)):
        return self.session.read(spans, generation=1)

    def test_timing_optional_without_queue_statistics(self):
        for enabled in ("0", "1"):
            with patch.dict("os.environ", HISPARSE_READ_TIMING=enabled):
                session = RegisteredReadSession(
                    self.group, rails=("a", "b"), source_bytes=128, destination_bytes=96, generation=1,
                    is_live=lambda g: g == 1, wait_reusable=self.fence, max_wr_bytes=4, queue_depth=2,
                    stripe_threshold_bytes=12)
            with patch("hisparse_onload.urma_pull.perf_counter_ns", side_effect=range(100)) as clock:
                r = session.read([(0, 0, 4)], generation=1)
            if enabled == "0":
                self.assertIsNone(r.timing)
                self.assertEqual(clock.call_count, 2)  # Existing plan timer only.
                self.group.queue_stats.assert_not_called()
            else:
                self.assertNotIn("cq_polls", r.timing)
                self.assertEqual(r.timing["cq_wait_calls"], 1)
                for key in ("session_lock_ns", "reuse_ns", "post_ns", "cq_wait_ns", "cq_process_ns", "visible_ns"):
                    self.assertEqual(r.timing[key], 1)
            session.close()

    def test_credit_and_order(self):
        r = self.read()
        self.assertEqual((r.wrs, r.completions, r.by_rail), (8, 8, {"a": 16, "b": 16}))
        self.assertEqual(self.read([(3, 2, 1), (4, 9, 1), (19, 7, 1)]).by_rail, {"a": 3})
        self.assertEqual(self.posted[-2:], [("a", 9, ((2, 1), (9, 1)), 3), ("a", 10, ((7, 1),), 19)])
        self.assertEqual(self.group.wait_visible.call_count, 2)
        self.session.close()
        self.session.close()
        self.group.release.assert_called_once()
        self.assertEqual(self.fence.call_count, 3)
        with self.assertRaises(PermissionError):
            self.read()

    def test_contiguous_keeps_almost_balanced_wrs_and_falls_back_for_skew(self):
        spans = [(0, 0, 9), (24, 32, 7)]
        old = _plan(spans, 64, 64, ("a", "b"), 16, 4, 1)
        new = _plan(spans, 64, 64, ("a", "b"), 16, 4, 1, contiguous=True)
        self.assertEqual(len(old), 3)
        self.assertEqual([(w.rail, w.dst_offset, w.nbytes) for w in new], [(0, 0, 9), (1, 24, 7)])
        skew = _plan([(0, 0, 15), (24, 32, 1)], 64, 64, ("a", "b"), 16, 4, 1, contiguous=True)
        self.assertEqual([sum(w.nbytes for w in skew if w.rail == i) for i in range(2)], [8, 8])

    def test_contiguous_small_read_affinity_rotation_and_failure(self):
        self.session = RegisteredReadSession(
            self.group, rails=("a", "b"), source_bytes=128, destination_bytes=96, generation=1,
            is_live=lambda g: g == 1, wait_reusable=self.fence, max_wr_bytes=4, queue_depth=2,
            post_chain=3, max_dst_sge=2, stripe_threshold_bytes=12, batch_routing="contiguous")
        short = [(3, 2, 1), (4, 9, 1), (19, 7, 1)]
        self.assertEqual(self.read(short).by_rail, {"a": 3})
        with request_scope("decode-7"):
            pinned = self.read(short).by_rail
            self.assertEqual(len(pinned), 1)
            self.assertEqual(self.read(short).by_rail, pinned)
        self.assertEqual(self.read(short).by_rail, {"b": 3})
        self.group.wait_completions.side_effect = lambda **kw: [replace(self.cq.pop(), status=7)]
        self.uncertain()

    def test_single_rail_deep_queue_uses_one_source_and_drains_reverse_cqes(self):
        group = Mock(read_rails=("a",))
        group.wait_visible.return_value = group.release.return_value = None
        pending = []
        peak = 0

        def post(batch):
            nonlocal peak
            for rail, number, local, (index, remote) in batch:
                self.assertEqual((index, remote), (0, (number - 1) * 8192))
                self.assertEqual(len(local), 2)
                pending.append(Completion(number, rail, 4096))
            peak = max(peak, len(pending))
            return len(batch), None

        group.post_chain.side_effect = post
        group.wait_completions.side_effect = lambda **kw: [pending.pop() for _ in range(min(16, len(pending)))]
        s = RegisteredReadSession(group, rails=("a",), source_bytes=(1 << 20,), destination_bytes=1 << 20,
                                  generation=1, is_live=lambda g: True, wait_reusable=self.fence,
                                  max_wr_bytes=4096, queue_depth=64, post_chain=16, max_dst_sge=2)
        spans = [(0, i * 8192 + j * 2048, i * 8192 + j * 4096, 2048)
                 for i in range(128) for j in (0, 1)]
        result = s.read(spans, generation=1, fanout=True)
        self.assertEqual((peak, result.posts, result.wrs, result.completions, result.sges), (64, 8, 128, 128, 256))
        self.assertEqual(result.by_rail, {"a": 128 * 4096})
        self.assertFalse(pending)
        group.wait_visible.assert_called_once()
        s.close()

    def test_rejected_second_rail_drains_only_accepted_first_rail(self):
        def reject_second(batch):
            if batch[0][0] == "b":
                raise PostRejected("second rail unavailable")
            return self.post(batch)

        self.group.post_chain.side_effect = reject_second
        with self.assertRaises(PostRejected):
            self.read()
        self.assertFalse(self.cq)
        self.assertEqual(len(self.posted), 2)
        self.group.wait_visible.assert_called_once()
        self.session.close()

    def test_bad_plan_or_generation_never_posts(self):
        for spans in ([], [(0, 0, 0)], [(1, 0, 2), (2, 8, 2)], [(1, 0, 2), (4, 1, 2)],
                      [(120, 0, 9)], [(0, 95, 2)], [(-1, 0, 1)]):
            with self.subTest(spans=spans), self.assertRaises(ValueError):
                self.read(spans)
        with self.assertRaises(PermissionError):
            self.session.read([(0, 0, 2)], generation=2)
        self.live = False
        with self.assertRaises(PermissionError):
            self.read()
        self.session.close()
        self.assertFalse(self.posted)

    def test_reject_drain_and_explicit_retry(self):
        def reject(batch):
            self.post(batch[:1])
            return 1, "suffix rejected"
        self.group.post_chain.side_effect = reject
        with self.assertRaises(PostRejected):
            self.read()
        self.assertFalse(self.cq)
        self.group.wait_visible.assert_called_once()
        self.group.post_chain.side_effect = self.post
        self.assertEqual(self.read().nbytes, 32)
        self.session.close()

    def test_expiry_stops_issue_and_drains_pending(self):
        def revoke(batch):
            self.live = False
            return self.post(batch)
        self.group.post_chain.side_effect = revoke
        with self.assertRaises(PermissionError):
            self.read()
        self.assertEqual(len(self.posted), 2)
        self.assertFalse(self.cq)
        self.session.close()

    def uncertain(self):
        with self.assertRaises(DrainError):
            self.read()
        with self.assertRaises(DrainError):
            self.session.close()
        self.group.release.assert_not_called()
        self.assertEqual(self.quarantine, [self.session])

    def test_provider_reports_no_success_length(self):
        self.group.wait_completions.side_effect = lambda **kw: [replace(self.cq.pop(), completed_bytes=0)]
        session = RegisteredReadSession(
            self.group, rails=("a", "b"), source_bytes=128, destination_bytes=96, generation=1,
            is_live=lambda g: g == 1, wait_reusable=self.fence, max_wr_bytes=4, queue_depth=2,
            post_chain=3, zero_length_read_cqe=True)
        result = session.read(((0, 0, 13),), generation=1)
        self.assertEqual((result.nbytes, result.inferred_cqes, result.inferred_bytes), (13, 4, 13))
        self.group.wait_completions.side_effect = lambda **kw: [replace(self.cq.pop(), completed_bytes=3)]
        with self.assertRaises(DrainError):
            session.read(((0, 0, 4),), generation=1)

    def test_missing_length_rejected_by_default(self):
        self.group.wait_completions.side_effect = lambda **kw: [replace(self.cq.pop(), completed_bytes=0)]
        self.uncertain()

    def test_failed_rail(self):
        self.group.wait_completions.side_effect = lambda **kw: [replace(self.cq.pop(), status=7)]
        self.uncertain()

    def test_duplicate(self):
        self.group.wait_completions.side_effect = lambda **kw: [self.cq[0]] * 2
        self.uncertain()

    def test_wrong_length(self):
        self.group.wait_completions.side_effect = lambda **kw: [replace(self.cq.pop(), completed_bytes=0)]
        self.uncertain()

    def test_lost_ack(self):
        self.group.post_chain.side_effect = TimeoutError()
        self.uncertain()

    def test_lost_cqe(self):
        self.group.wait_completions.side_effect = TimeoutError()
        self.uncertain()

    def test_visibility(self):
        self.group.wait_visible.return_value = False
        self.uncertain()

    def test_consumer_not_done(self):
        self.fence.return_value = False
        with self.assertRaises(DrainError):
            self.read()
        self.assertFalse(self.posted)
        with self.assertRaises(DrainError):
            self.session.close()
        self.group.release.assert_not_called()
