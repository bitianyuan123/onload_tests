from dataclasses import replace
import unittest
from unittest.mock import Mock, patch

from hisparse_onload.multirail import Completion, PostRejected
from hisparse_onload.ops import DrainError
from hisparse_onload.urma_pull import RegisteredReadSession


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
