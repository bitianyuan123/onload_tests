import os
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import torch

from hisparse_onload import DrainError, DrainedWriteError, PageTransfer, RowLayout, Segment
from hisparse_onload.multirail import MultiRailProvider
from hisparse_onload.routing import current_request
from hisparse_onload.testing import NativeKVFixture, load_test_sdk
from .test_multirail_integration import OwnerTransport
from .test_rh2d import cpu_destination


class DirectPipelineTests(unittest.TestCase):
    def setUp(self):
        self.log = []
        self.failure = {}
        self.store = SimpleNamespace(rh2d_mode="required", window_bytes=64, supports_request_affinity=True,
                                     acquire_device_read=self.acquire, acquire_read=Mock())
        self.dst = torch.full((64,), 255, dtype=torch.uint8)
        self.rows = RowLayout.linear(2, 4)
        self.isolated = []
        for p in (patch("hisparse_onload.bridge._rh2d_destination", side_effect=cpu_destination),
                  patch("hisparse_onload.bridge._quarantined", self.isolated)):
            p.start()
            self.addCleanup(p.stop)

    def transfer(self, depth=4, *, store=None):
        with patch.dict(os.environ, HISPARSE_DIRECT_DEPTH=str(depth), HISPARSE_DIRECT_CONCURRENT="1"):
            return PageTransfer(store or self.store, profile=True)

    def acquire(self, ref):
        def record(stage):
            self.log.append((stage, ref.tag, current_request()))
            error = self.failure.get((stage, ref.tag))
            if error:
                if callable(error):
                    error()
                else:
                    raise error

        def submit(dest, spans, *, stream):
            record("submit")

            def wait_visible():
                record("wait")
                for _, offset, size in spans.tolist():
                    dest[offset:offset + size].fill_(ref.tag)
                return int(spans[:, 2].sum())

            return SimpleNamespace(wait_visible=wait_visible)

        record("acquire")
        return SimpleNamespace(submit_gather=submit, release=lambda: record("release"))

    def item(self, tag, slot, *, dst=None, layout=None):
        return (SimpleNamespace(size=8, tag=tag), self.dst if dst is None else dst,
                self.rows, layout or self.rows, [(0, slot)])

    def items(self, n):
        return [self.item(i + 1, i) for i in range(n)]

    def trace(self, stage):
        return [tag for name, tag, _ in self.log if name == stage]

    def test_default_serial_and_explicit_capability_gate(self):
        with patch.dict(os.environ, HISPARSE_DIRECT_DEPTH="1", HISPARSE_DIRECT_CONCURRENT="0"):
            transfer = PageTransfer(self.store)
            self.assertIsNone(transfer.direct_pipeline)
            transfer.gather_batch(self.items(2), request_id="one")
            self.assertEqual([action for action, *_ in self.log], ["acquire", "submit", "wait", "release"] * 2)
        for depth in ("0", "2", "3", "8"):
            with patch.dict(os.environ, HISPARSE_DIRECT_DEPTH=depth, HISPARSE_DIRECT_CONCURRENT="0"):
                with self.assertRaises(ValueError):
                    PageTransfer(self.store)
                self.assertIsNone(PageTransfer(SimpleNamespace(rh2d_mode="staged")).direct_pipeline)

    def test_posts_before_first_fence_and_accounts_bytes_once(self):
        tx = self.transfer()
        tx.gather_batch(iter(self.items(5)), request_id="req")
        self.assertEqual([i for action, i, _ in self.log[:8] if action == "submit"], [1, 2, 3, 4])
        self.assertTrue(all(identity == "req" for _, _, identity in self.log))
        self.assertIsNone(current_request())
        self.assertEqual(self.trace("release"), [1, 2, 3, 4, 5])
        self.assertEqual(self.dst[:20:4].tolist(), [1, 2, 3, 4, 5])
        stats = tx.stats()
        self.assertEqual((stats["read_direct_peak_depth"], stats["read_direct_pages"],
                          stats["read_direct_serial_pages"]), (4, 4, 1))
        self.assertEqual((stats["read_rh2d_pages"], stats["read_rh2d_selected_bytes"]), (5, 20))
        self.assertGreater(stats["read_direct_queued_ns"], 0)
        self.assertEqual(tx.direct_pipeline._used, 0)

    def test_window_bounds_missing_identity_and_empty_plan(self):
        self.store.window_bytes = 19
        tx = self.transfer(8)
        tx.gather_batch([(*self.item(9, 0)[:4], []), *self.items(5)], request_id="req")
        self.assertEqual(self.trace("acquire"), [1, 2, 3, 4, 5])
        self.assertEqual(tx.stats()["read_direct_peak_depth"], 2)
        self.assertEqual(tx.stats()["read_direct_window_splits"], 2)
        tx = self.transfer()
        tx.gather_batch(self.items(3))
        self.assertEqual(tx.stats()["read_direct_peak_depth"], 1)

    def test_oversized_first_object_cannot_bypass_shared_or_private_budget(self):
        for shared, private in ((7, 64), (64, 7)):
            self.store.window_bytes = shared
            tx = self.transfer()
            other = SimpleNamespace(**{**vars(self.store), "window_bytes": private})
            with self.assertRaisesRegex(BufferError, "window"):
                tx.for_store(other).gather_batch(self.items(1), request_id="req")
            self.assertFalse(self.log)
            self.assertEqual(tx.direct_pipeline._used, 0)

    def test_physical_overlap_and_tensor_changes_fence_preceding_writes(self):
        tx = self.transfer()
        shifted = RowLayout(2, 12, (Segment(2, 4, 4),))
        tx.gather_batch([self.item(1, 1), self.item(2, 0, layout=shifted),
                         self.item(3, 2, dst=self.dst.view(-1))], request_id="one")
        self.assertEqual([action for action, *_ in self.log], ["acquire", "submit", "wait", "release"] * 3)
        self.assertEqual(self.dst[2:12].tolist(), [2, 2, 2, 2, 1, 1, 3, 3, 3, 3])
        self.assertEqual(tx.stats()["read_direct_overlap_splits"], 1)
        self.assertEqual(tx.stats()["read_direct_destination_splits"], 1)

    def test_distinct_planes_of_same_row_may_overlap_in_time(self):
        tx = self.transfer()
        left, right = (RowLayout(2, 16, (Segment(start, 8, 4),)) for start in (0, 4))
        tx.gather_batch([self.item(1, 0, layout=left), self.item(2, 0, layout=right)], request_id="one")
        self.assertEqual(tx.stats()["read_direct_peak_depth"], 2)
        self.assertEqual(self.dst[:8].tolist(), [1] * 4 + [2] * 4)

    def test_drained_failure_waits_all_peers_without_replaying(self):
        tx = self.transfer()
        self.failure["wait", 2] = DrainedWriteError("short WR")
        with self.assertRaisesRegex(DrainedWriteError, "short WR"):
            tx.gather_batch(self.items(6), request_id="one")
        for stage in ("submit", "wait", "release"):
            self.assertEqual(self.trace(stage), [1, 2, 3, 4])
        self.assertFalse(self.isolated)
        self.assertEqual(tx.direct_pipeline._used, 0)
        self.assertEqual(tx.stats()["read_direct_failed_groups"], 1)
        self.store.acquire_read.assert_not_called()

    def test_unknown_submit_keeps_its_grant_and_drains_previous_writes(self):
        tx = self.transfer()
        self.failure["submit", 3] = TimeoutError("post ack lost")
        with self.assertRaises(DrainError):
            tx.gather_batch(self.items(4), request_id="one")
        self.assertEqual(self.trace("submit"), [1, 2, 3])
        self.assertEqual(self.trace("release"), [1, 2])
        self.assertEqual(len(self.isolated), 1)
        self.assertGreater(tx.direct_pipeline._used, 0)
        with self.assertRaisesRegex(DrainError, "restart"):
            tx.for_store(self.store).gather(*self.item(4, 0))
        self.assertEqual(self.trace("acquire"), [1, 2, 3])
        self.store.acquire_read.assert_not_called()

    def test_unconfirmed_wait_overrides_later_bind_refusal(self):
        tx = self.transfer()
        self.failure["acquire", 4] = PermissionError("declined")
        self.failure["wait", 2] = TimeoutError("visibility unknown")
        with self.assertRaisesRegex(DrainError, "visibility"):
            tx.gather_batch(self.items(4), request_id="one")
        self.assertEqual(self.trace("wait"), [1, 2, 3])
        self.assertEqual(self.trace("release"), [1, 3])
        self.assertEqual(len(self.isolated), 1)

    def test_unconfirmed_release_prevents_another_group(self):
        tx = self.transfer()
        self.failure["release", 1] = OSError("lost release ack")
        with self.assertRaisesRegex(DrainError, "release"):
            tx.gather_batch(self.items(3), request_id="one")
        self.assertEqual(self.trace("wait"), [1, 2, 3])
        self.assertEqual(len(self.isolated), 1)
        with self.assertRaisesRegex(DrainError, "restart"):
            tx.gather_batch(self.items(1), request_id="two")
        self.assertEqual(self.trace("acquire"), [1, 2, 3])

    def test_shared_transfer_reserves_destination_until_visibility(self):
        tx = self.transfer()
        waiting, blocked, proceed = Event(), Event(), Event()

        def hold():
            blocked.set()
            if not proceed.wait(4):
                raise TimeoutError("test did not release first group")

        self.failure["wait", 1] = hold
        condition = tx.direct_pipeline._changed
        wait = condition.wait

        def observe_wait():
            waiting.set()
            return wait(timeout=4)

        with ThreadPoolExecutor(2) as pool, patch.object(condition, "wait", side_effect=observe_wait):
            first = pool.submit(tx.gather_batch, self.items(2), request_id="req1")
            try:
                self.assertTrue(blocked.wait(4))
                second = pool.submit(tx.for_store(self.store).gather_batch, [self.item(3, 1)], request_id="req2")
                self.assertTrue(waiting.wait(4))
                self.assertEqual(self.trace("submit"), [1, 2])
            finally:
                proceed.set()
            first.result(timeout=4)
            second.result(timeout=4)
        self.assertEqual(self.trace("release"), [1, 2, 3])
        self.assertEqual(tx.direct_pipeline._used, 0)
        self.assertEqual(self.dst[4].item(), 3)

    def test_real_multirail_scheduler_with_a_single_credit_and_private_scopes(self):
        client = NativeKVFixture()
        transport = OwnerTransport(client)
        provider = MultiRailProvider(transport, ["a", "b"], stripe_threshold_bytes=16, max_wr_bytes=4,
                                     max_src_sge=1, queue_depth=1, completion_timeout_s=2, profile=True)
        sdk = load_test_sdk()
        store = sdk.HiSparseStore(client, 64, rh2d_mode="required", device_read_provider=provider, profile=True)
        private = store.private_request()
        self.addCleanup(private.close)
        tx = self.transfer(store=store).for_store(private.store)
        items = [(private.put(f"p{n}", bytes([n + 1]) * 8), self.dst, self.rows, self.rows, [(0, n)])
                 for n in range(4)]
        with patch("hisparse_onload.bridge._rh2d_destination",
                   side_effect=lambda dst, stream: (memoryview(dst.numpy()), stream)):
            tx.gather_batch(items, request_id="one")
        self.assertEqual(self.dst[:16:4].tolist(), [1, 2, 3, 4])
        self.assertEqual(len({s.group.rails for s in transport.sources}), 1)
        self.assertTrue(all(s.released and s.group.fenced for s in transport.sources))
        self.assertEqual(provider._credits, [1, 1])
        self.assertEqual(len({wr[1] for s in transport.sources for wr in s.group.posted}), 4)
        self.assertEqual(store.profile_snapshot().get("materializations", 0), 0)
        self.assertEqual(store.window_used, 0)


if __name__ == "__main__":
    unittest.main()
