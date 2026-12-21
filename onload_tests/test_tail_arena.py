import ctypes
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from threading import Barrier
from unittest import TestCase, skipUnless
from unittest.mock import Mock, patch

import numpy as np
import torch

from hisparse_onload import DrainError, PageTransfer, RowLayout, Segment, ops
from hisparse_onload.private_tail import TailPool
from hisparse_onload.testing import fixture_store


class TailArenaTests(TestCase):
    def pool(self, capacity, mode="1"):
        with patch.dict(os.environ, HISPARSE_TAIL_ARENA=mode):
            return TailPool(capacity)

    def private_writer(self, mode):
        store = fixture_store(256)
        scope = store.private_request()
        self.addCleanup(scope.close)
        with patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="16", HISPARSE_TAIL_ARENA=mode):
            return PageTransfer(scope.store, profile=True)

    def test_alias_and_numpy_view_keep_exporter_alive_and_reuse_clears_bytes(self):
        pool = self.pool(32, "host")
        slot = pool.reserve(32)
        raw = ctypes.addressof(slot.obj)
        slot[:] = b"a" * 32
        alias = memoryview(slot)[1:].toreadonly()
        arr = np.frombuffer(alias, dtype=np.uint8)
        slot.release()
        alias.release()
        self.assertIsNone(pool.reserve(1))
        self.assertEqual(arr.tobytes(), b"a" * 31)
        del arr
        next_slot = pool.reserve(32)
        self.assertEqual(ctypes.addressof(next_slot.obj), raw)
        self.assertEqual(next_slot, bytes(32))
        self.assertEqual(pool.stats()["tail_arena_reuses"], 1)

    def test_borrowed_sdk_lease_holds_bytes_after_tail_is_dropped(self):
        tx = self.private_writer("1")
        if not hasattr(tx.store, "begin_sealed_write"):
            self.skipTest("requires SDK sealed writes")
        layout = RowLayout.linear(4, 4)
        old = tx.write("d0", b"cccc", layout, layout, [(0, 0)], 16, tail_valid=1)
        tail = tx.write("d1", b"d" * 12, layout, layout, [(0, 1), (1, 2), (2, 3)], 16,
                        base_ref=old, tail_valid=15, tail_exclusive=True, defer_seal=True)
        lease = tx.store.begin_sealed_write("d1", tail.data.toreadonly())
        del old, tail
        self.assertIsNone(tx.tail_pool.reserve(16))
        self.assertEqual(bytes(lease.view), b"cccc" + b"d" * 12)
        tx.store.abort(lease)
        self.assertEqual(tx.stats()["tail_used_bytes"], 0)
        self.assertEqual(tx.tail_pool.reserve(16), bytes(16))

    def test_fragmentation_falls_back_without_exceeding_cap_and_release_coalesces(self):
        pool = self.pool(12)
        a, b, c = [pool.reserve(4) for _ in range(3)]
        a.release()
        c.release()
        self.assertIsNone(pool.reserve(6))
        b.release()
        self.assertEqual(pool.reserve(12), bytes(12))
        self.assertEqual(pool.stats()["tail_arena_fragmented"], 1)
        self.assertEqual(pool.stats()["tail_arena_allocations"], 4)
        self.assertEqual(pool.stats()["tail_peak_bytes"], 12)

    def test_concurrent_allocations_have_disjoint_writable_storage(self):
        pool = self.pool(32)
        barrier = Barrier(4)

        def work(n):
            data = pool.reserve(8)
            data[:] = bytes([n]) * 8
            barrier.wait(timeout=5)
            self.assertEqual(bytes(data), bytes([n]) * 8)
            data.release()

        with ThreadPoolExecutor(4) as executor:
            list(executor.map(work, range(16)))
        self.assertEqual(pool.used, 0)
        self.assertEqual(pool.stats()["tail_arena_reuses"], 12)

    def test_unknown_completion_quarantines_slot(self):
        tx = self.private_writer("host")
        layout = RowLayout.linear(4, 4)
        held = []
        with patch("hisparse_onload.private_tail._quarantined", held), patch(
            "hisparse_onload.private_tail.write_blocks", side_effect=DrainError("dma")
        ), self.assertRaises(DrainError):
            tx.write("row", b"data", layout, layout, [(0, 0)], 16, tail_valid=1)
        self.assertEqual(len(held), 1)
        self.assertIsNone(tx.tail_pool.reserve(16))

    def test_failed_pin_refunds_budget_and_no_silent_fallback(self):
        with self.assertRaises(ValueError):
            self.pool(32, "on")
        self.assertNotIn("tail_arena_bytes", self.pool(32, "0").stats())
        quota = ops._PinnedBudget(64)
        with patch.object(ops, "_pinned_quota", quota), patch.object(torch, "empty") as alloc:
            with self.assertRaises(BufferError):
                self.pool(65, "pinned")
            alloc.assert_not_called()
            alloc.return_value.is_pinned.return_value = False
            with self.assertRaisesRegex(RuntimeError, "pinned CPU memory"):
                self.pool(32, "2")
            self.assertEqual(quota.used, 0)
            alloc.side_effect = RuntimeError("CUDA unavailable")
            with self.assertRaisesRegex(RuntimeError, "CUDA unavailable"):
                self.pool(32, "2")
            self.assertEqual(quota.used, 0)

    def test_pinned_reservation_lives_with_last_exported_view(self):
        quota = ops._PinnedBudget(64)
        pinned = torch.empty(64, dtype=torch.uint8)
        with patch.object(ops, "_pinned_quota", quota), patch.object(torch, "empty", return_value=pinned), \
                patch.object(torch.Tensor, "is_pinned", return_value=True):
            pool = self.pool(64, "2")
            self.assertEqual(pool.stats()["tail_arena_pinned_bytes"], 64)
            a, b = pool.reserve(32), pool.reserve(32)
            a[:] = b"a" * 32
            b[:] = b"b" * 32
            self.assertEqual(pinned.numpy().tobytes(), b"a" * 32 + b"b" * 32)
            alias = memoryview(b).toreadonly()
            del pool, a, b
            self.assertEqual(quota.used, 64)
            alias.release()
            self.assertEqual(quota.used, 0)

    def test_pinned_write_uses_d2h_spans_and_never_h2d_uva(self):
        layout = RowLayout(2, 8, (Segment(0, 2, 2), Segment(4, 1, 1)))
        src = torch.arange(8, dtype=torch.uint8)
        dst = torch.full_like(src, 255)
        stream, event = Mock(device=src.device), Mock()
        pool = self.pool(8)
        slot = pool.reserve(8)
        with patch.object(torch.Tensor, "is_pinned", return_value=True), \
                patch.object(torch.Tensor, "is_cuda", True), patch.object(ops, "_bytes", return_value=src), \
                patch.object(torch.cuda, "stream", return_value=nullcontext()), \
                patch.object(torch.cuda, "is_current_stream_capturing", return_value=False), \
                patch.object(ops, "_completion_event", return_value=(event, None)), \
                patch.object(ops, "_uva_min_spans", side_effect=AssertionError("UVA is H2D only")):
            done = ops.write_pinned_rows(src, dst, layout, layout, [(1, 0)], stream=stream, allocation=slot.obj)
            slot.release()
            self.assertEqual(pool.used, 8)
            event.record.assert_called_once_with(stream)
            event.synchronize.assert_not_called()
            done.wait()
            event.synchronize.assert_called_once()
            self.assertEqual(pool.used, 0)
        self.assertEqual(done.path, "tail_pinned")
        self.assertEqual(done.copied_bytes, 3)
        self.assertEqual(dst.tolist(), [2, 3, 255, 255, 5, 255, 255, 255])

    @skipUnless(torch.cuda.is_available(), "CUDA pinned private tails")
    def test_cuda_tail_roundtrip_without_temporary_staging(self):
        tx = self.private_writer("pinned")
        layout = RowLayout.linear(4, 4)
        src = torch.arange(12, device="cuda", dtype=torch.uint8)
        dst = torch.zeros_like(src)
        stream = torch.cuda.Stream()
        stream.wait_stream(torch.cuda.current_stream())
        with patch.object(ops, "_cuda_chunk", side_effect=AssertionError("unexpected staging")):
            tail = tx.write("row", src, layout, layout, [(2, 1), (1, 2)], 16, tail_valid=6, stream=stream)
            tail.gather_batch([(tail, dst, layout, layout, [(1, 0), (2, 2)])], stream=stream)
        self.assertEqual(bytes(tail.data), bytes(4) + bytes(range(8, 12)) + bytes(range(4, 8)) + bytes(4))
        self.assertEqual(dst.cpu().tolist(), [8, 9, 10, 11, 0, 0, 0, 0, 4, 5, 6, 7])
        self.assertEqual(tx.stats()["write_tail_pinned_bytes"], 8)
        self.assertEqual(tx.stats()["read_tail_pinned_bytes"], 8)
