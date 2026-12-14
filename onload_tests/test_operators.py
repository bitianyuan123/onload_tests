import unittest
from unittest.mock import Mock, patch

import numpy as np
import torch

from hisparse_onload import (
    DrainError,
    PageTransfer,
    RowLayout,
    Segment,
    compact_by_mask,
    compact_by_reach,
    gather_rows,
    ops,
    write_blocks,
)
from onload_tests.fixture import fixture_store


class TestOperators(unittest.TestCase):
    @unittest.skipUnless(torch.cuda.is_available(), "CUDA pinned H2D")
    def test_cached_gather_from_pinned_subview_on_consumer_stream(self):
        source = torch.arange(20, dtype=torch.uint8).pin_memory()[2:18]
        target = torch.full((12,), 255, dtype=torch.uint8, device="cuda")
        stream = torch.cuda.Stream()
        stream.wait_stream(torch.cuda.current_stream())
        layout = RowLayout.linear(4, 2)
        ticket = ops.gather_cached_rows(source, target[2:10], layout, layout, [(2, 0), (0, 3)], stream=stream)
        ticket.wait()
        self.assertEqual(ticket.copied_bytes, 4)
        self.assertEqual(target.cpu().tolist(), [255, 255, 6, 7, 255, 255, 255, 255, 2, 3, 255, 255])
        with self.assertRaisesRegex(ValueError, "pinned"):
            ops.gather_cached_rows(torch.arange(16, dtype=torch.uint8), target, layout, layout, [(0, 0)])

    def test_mapping_charges_both_partial_pages(self):
        size = ops.PAGESIZE
        backing = np.empty(size * 3, dtype=np.uint8)
        aligned = (-backing.ctypes.data) % size
        self.assertEqual(
            ops._registration_bytes(backing[aligned : aligned + size]), size
        )
        self.assertEqual(
            ops._registration_bytes(backing[aligned + size - 1 : aligned + size + 1]),
            size * 2,
        )

    def test_c4_page_boundary_and_asymmetric_physical_layouts(self):
        source = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
        target = RowLayout(2, 1200, (Segment(3, 594, 576), Segment(579, 594, 8)))
        raw = np.random.default_rng(17).integers(
            0, 256, source.page_bytes * 2, dtype=np.uint8
        )
        dst = np.full(target.page_bytes * 2, 251, dtype=np.uint8)
        expected = dst.copy()
        pairs = [(63, 0), (64, 1), (0, 3), (63, 0)]
        for src, out in pairs:
            for a, b in zip(source.segments, target.segments):
                end_a, end_b = source.end(src, a), target.end(out, b)
                expected[end_b - b.length : end_b] = raw[end_a - a.length : end_a]
        done = gather_rows(raw, dst, source, target, pairs)
        done.wait()
        self.assertEqual(done.copied_bytes, 3 * (576 + 8))
        np.testing.assert_array_equal(expected, dst)
        reverse = bytearray([239]) * raw.size
        write_blocks(dst, reverse, target, source, [(b, a) for a, b in pairs]).wait()
        self.assertEqual(
            reverse[source.page_bytes - 64 : source.page_bytes], bytes([239]) * 64
        )
        for row in (0, 63, 64):
            for seg in source.segments:
                end = source.end(row, seg)
                self.assertEqual(
                    reverse[end - seg.length : end],
                    raw[end - seg.length : end].tobytes(),
                )

    def test_strided_torch_view_and_offsets(self):
        tensor = torch.full((4, 2, 3, 5), 161, dtype=torch.uint8)
        layer = tensor[:, 1]
        layout = RowLayout.linear(3, 5, page_bytes=30)
        dense = RowLayout.linear(3, 5)
        gather_rows(bytes(range(15)), layer, dense, layout, [(1, 6), (2, 11)]).wait()
        self.assertEqual(tensor[2, 1, 0].tolist(), list(range(5, 10)))
        self.assertTrue(bool(torch.all(tensor[:, 0] == 161)))
        dst = bytearray(10)
        write_blocks(layer, dst, layout, dense, [(11, 0), (6, 1)]).wait()
        self.assertEqual(dst, bytes(range(10, 15)) + bytes(range(5, 10)))

    def test_invalid_plan_is_atomic_on_host(self):
        layout = RowLayout.linear(2, 2)
        for pairs in (
            [(-1, 0)],
            [(0, 0), (1, 0)],
            [(1, 1), (0, 2)],
            [(1, 2**63)],
            [(0.1, 0)],
        ):
            with self.subTest(pairs=pairs):
                sentinel = bytearray(b"xxxx")
                with self.assertRaises(ValueError):
                    gather_rows(b"abcd", sentinel, layout, layout, pairs)
                self.assertEqual(sentinel, b"xxxx")
        with self.assertRaises(ValueError):
            RowLayout(2, 7, (Segment(0, 2, 2), Segment(3, 1, 1)))
        with self.assertRaises(ValueError):
            gather_rows(sentinel, sentinel, layout, layout, [(1, 0)])
        gather_rows(b"", bytearray(), layout, layout, []).wait()

    def test_compact_plans_preserve_positions_and_mask_padding(self):
        src = np.array([[2, -1, 1], [5, 2, -99]])
        dst = np.array([[4, -1, 2], [8, 6, -1]])
        result = compact_by_mask(src, dst, dst >= 0)
        self.assertEqual(result.tolist(), [[2, 4], [1, 2], [5, 8], [2, 6]])
        (li, lp), (ri, rp) = compact_by_reach(result, [True, False, False, True])
        np.testing.assert_equal(result[li], lp)
        np.testing.assert_equal(result[ri], rp)
        self.assertEqual(li.tolist(), [0, 3])
        self.assertEqual(ri.tolist(), [1, 2])

    def test_outstanding_transfers_share_pinned_budget(self):
        pool = ops._PinnedBudget(80)
        first, mapped = pool.reserve(26, 50)
        self.assertTrue(mapped)
        second, mapped = pool.reserve(26, 40)
        self.assertFalse(mapped)
        with self.assertRaises(BufferError):
            pool.reserve(26, 0)
        done = ops.Completion(Mock())
        done._reservation = (pool, first)
        done.wait()
        done.wait()
        self.assertEqual(pool.used, second)
        pool.release(second)

    def test_waves_preserve_large_spans_under_byte_cap(self):
        spans = np.array([[13, 0, 17], [4, 17, 2]], dtype=np.int64)
        waves = list(ops._waves(spans, 6))
        self.assertTrue(all(w[:, 2].sum() <= 6 for w in waves))
        np.testing.assert_array_equal(
            np.concatenate(waves), [[13, 0, 6], [19, 6, 6], [25, 12, 5], [4, 17, 2]]
        )

    def test_per_page_window_copy_on_write_and_abort(self):
        store = fixture_store(4)
        owner = store.private_request()
        transfer = PageTransfer(owner.store, profile=True)
        layout = RowLayout.linear(2, 2)
        first = transfer.write("1", b"AB", layout, layout, [(0, 0)], 4)
        second = transfer.write("2", b"CD", layout, layout, [(0, 1)], 4, base_ref=first)
        dst = bytearray(4)
        transfer.gather(second, dst, layout, layout, [(0, 0), (1, 1)])
        self.assertEqual(dst, b"ABCD")
        with self.assertRaises(ValueError):
            transfer.write("bad", b"X", layout, layout, [(0, 0)], 4)
        self.assertIsNone(owner.store.query_commit("bad"))
        self.assertEqual(store.window_used, 0)
        self.assertEqual(store.peak_window_bytes, 4)
        profile = transfer.stats()
        self.assertEqual(profile["read_host_pages"], 1)
        self.assertEqual(profile["write_base_read_bytes"], 4)
        self.assertEqual(profile["write_selected_bytes"], 4)
        self.assertEqual(profile["write_object_bytes"], 8)
        owner.close()

    def test_cross_store_copy_on_write_and_uncertain_commit(self):
        store = fixture_store(4)
        old = store.put("old", b"abcd")
        owner = store.private_request()
        layout = RowLayout.linear(2, 2)
        observer = PageTransfer(store, profile=True)
        transfer = observer.for_store(owner.store)
        original_commit = owner.store._commit_bytes

        def lost_ack(op_id, data):
            original_commit(op_id, data)
            raise TimeoutError("injected after receipt")

        with patch.object(owner.store, "_commit_bytes", side_effect=lost_ack):
            ref = transfer.write(
                "new",
                b"XY",
                layout,
                layout,
                [(0, 1)],
                4,
                base_ref=old,
                base_store=store,
            )
        self.assertEqual(observer.stats()["write_pages"], 1)
        self.assertEqual(observer.stats()["write_base_read_bytes"], 4)
        with owner.store.acquire_read(ref) as lease:
            self.assertEqual(bytes(lease.view), b"abXY")
        with store.acquire_read(old) as lease:
            self.assertEqual(bytes(lease.view), b"abcd")
        owner.close()

    def test_interrupted_host_finalize_cannot_report_success(self):
        host_finalize = Mock(side_effect=KeyboardInterrupt())
        done = ops.Completion(Mock(), finalize=host_finalize)
        for _ in range(2):
            with self.assertRaises(KeyboardInterrupt):
                done.wait()
        host_finalize.assert_called_once()

    def test_interrupted_device_wait_retains_buffers(self):
        event = Mock()
        event.synchronize.side_effect = KeyboardInterrupt()
        held = (bytearray(1),)
        done = ops.Completion(event, held)
        for _ in range(2):
            with self.assertRaises(DrainError):
                done.wait()
        self.assertIs(ops._quarantined.pop(), held)
        event.synchronize.assert_called_once()

    def test_undrainable_transfer_keeps_lease_and_budget(self):
        store = fixture_store(4)
        owner = store.private_request()
        ref = owner.put("one", b"abcd")
        layout = RowLayout.linear(2, 2)
        with (
            patch.object(
                ops, "_submit", side_effect=DrainError("injected device failure")
            ),
            self.assertRaises(DrainError),
        ):
            PageTransfer(owner.store).gather(
                ref, bytearray(2), layout, layout, [(0, 0)]
            )
        self.assertEqual(store.window_used, 4)
        with self.assertRaises(BufferError):
            owner.close()
        # The injected error has no device work. Only the fixture can certify this.
        ops._quarantined.pop().release()
        owner.close()


if __name__ == "__main__":
    unittest.main()
