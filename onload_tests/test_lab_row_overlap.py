"""Exact mapped C4 hot/cold ordering with a deferred CUDA consumer on the CPU."""

from dataclasses import replace
from importlib.util import find_spec
import unittest
from unittest.mock import patch

import numpy as np

from hisparse_onload import ops
from hisparse_onload.lab_local import HostConsumer
from hisparse_onload.lab_ranges import C4
from . import test_lab_row_cache as harness
from .lab_staged import _check_gpu_submits, ProbeError


class MappedEvent(HostConsumer):
    mapped = True

    def __init__(self):
        self.pending = None
        self.descriptors = np.empty((1026, 3), np.int64)
        self.order = []

    def descriptor_target(self, count):
        if self.pending:
            raise AssertionError("still using the previous descriptor array")
        return self.descriptors[:count]

    def submit(self, *args):
        self.order.append("hot")
        self.pending = args
        return dict(read_lab_mapped_launches=1, read_lab_mapped_payload_bytes=args[2].selected)

    def finish(self):
        self.order.append("join")
        super().copy(*self.pending)
        self.pending = None
        return 21

    def copy(self, *args):
        if self.pending:
            raise AssertionError("cold scatter before hot completion")
        self.order.append("copy")
        stats = super().copy(*args)
        stats.update(read_lab_mapped_launches=1, read_lab_mapped_payload_bytes=args[2].selected)
        return stats


@unittest.skipUnless(find_spec("_hisparse_c4_rows") and find_spec("_hisparse_c4_plan"),
                     "build the C4 extensions")
@patch.dict("os.environ", HISPARSE_LAB_ROW_ENGINE="native", HISPARSE_LAB_PLAN="native",
            HISPARSE_LAB_ROW_FAST="1", HISPARSE_LAB_ROW_OVERLAP_MIN="2", HISPARSE_LAB_ROW_GRANULE="1")
class MappedOverlapTests(unittest.TestCase):
    _read = harness.RowCacheTests._read

    def _new(self, direct=True):
        harness.RowCacheTests._new(self, 32, mapped=True, direct=direct)
        self.gpu = MappedEvent()
        self.gather.consumers = self.gpu, None
        self._read([(0, [(2, 2), (5, 3)]), (1, [(0, 4)])])
        self.gpu.order.clear()
        self.work = [(0, [(2, 7), (2, 9), (3, 2), (63, 66)]), (1, [(0, 5), (1, 3), (1, 4)])]

    def test_hot_scatter_precedes_cold_read_and_releases_only_after_event(self):
        for direct in (True, False):
            self._new(direct)
            original = self.session.transfer

            def transfer(*args, **kwargs):
                self.assertIsNotNone(self.gpu.pending)
                self.assertEqual(self.cache.snapshot()["held_rows"], 2)
                self.gpu.order.append("cold")
                return original(*args, **kwargs)

            with patch.object(self.session, "transfer", transfer):
                self._read(self.work)
            self.assertEqual(self.gpu.order, ["hot", "cold", "join", "copy"])
            self.assertEqual(self.cache.snapshot()["held_rows"], 0)
            stats = self.tx.stats()
            self.assertEqual(stats["row_cache_overlap_tiles"], 1)
            self.assertEqual(stats["row_cache_overlap_selected_bytes"], 3 * 584)
            self.assertEqual(stats["read_lab_mapped_payload_bytes"], 10 * 584)
            self.assertEqual(stats["read_lab_mapped_launches"], 3)
            self.assertEqual(stats["row_cache_hot_gpu_ns"], 21)
            self.assertEqual(self.session.stats()["direct_bytes"], 6 * 584)
            self._read(self.work)
            self.assertEqual(self.gpu.order[-2:], ["copy", "copy"])
            self._read([(0, [(2, 0), (4, 3), (4, 4)])])
            self.assertEqual(self.tx.stats()["row_cache_overlap_tiles"], 1)

    def test_shared_granule_keeps_one_consumer(self):
        with patch.dict("os.environ", HISPARSE_LAB_ROW_GRANULE=str(1 << 20)):
            self._new()
            # Fix the address for the conflict check regardless of allocator alignment.
            storage = np.empty(2 << 20, np.uint8)
            offset = -storage.ctypes.data % (1 << 20)
            view = storage[offset:offset + (1 << 20)]
            separate = self.cache.native.separate

            def same_region(handle, slab, granule):
                self.assertEqual(slab.nbytes, view.nbytes)
                return separate(handle, view, granule)

            with patch.object(self.cache.native, "separate", side_effect=same_region):
                self._read(self.work)
            self.assertEqual(self.gpu.order, ["copy"])
            self.assertEqual(self.tx.stats()["row_cache_overlap_conflicts"], 1)
            self.assertEqual(self.cache.snapshot()["held_rows"], 0)

    def test_transfer_rejected_drains_hot_before_cancel(self):
        self._new()
        with patch.object(self.session, "transfer", side_effect=OSError("rejected")):
            with self.assertRaisesRegex(OSError, "rejected"):
                self._read(self.work)
        self.assertEqual(self.gpu.order, ["hot", "join"])
        self.assertEqual(self.cache.snapshot()["held_rows"], 0)
        self.assertEqual(self.cache.snapshot()["rows"], 3)
        self._read(self.work)

    def test_unknown_hot_submission_prevents_cold_read(self):
        self._new()
        before = len(ops._quarantined)
        with patch.object(self.gpu, "submit", side_effect=RuntimeError("unknown launch")), \
                patch.object(self.session, "transfer") as read:
            with self.assertRaises(ops.DrainError):
                self._read(self.work)
        read.assert_not_called()
        self.assertEqual(self.cache.snapshot()["held_rows"], 2)
        self.cache.native.cancel(self.cache.state)
        del ops._quarantined[before:]

    def test_lost_hot_completion_quarantines_both_ranges(self):
        self._new()
        before = len(ops._quarantined)
        with patch.object(self.gpu, "finish", side_effect=RuntimeError("lost event")):
            with self.assertRaises(ops.DrainError):
                self._read(self.work)
        self.assertGreater(len(ops._quarantined), before)
        self.assertTrue(self.session.active)
        self.assertEqual(self.cache.snapshot()["held_rows"], 2)
        with self.assertRaisesRegex(RuntimeError, "unconfirmed"):
            self._read(self.work)
        self.gpu.finish()
        self.cache.native.cancel(self.cache.state)
        self.session.release_buffer(next(iter(self.session.active)))
        del ops._quarantined[before:]

    def test_scope_check_and_retirement_include_nonidentical_equal_refs(self):
        self._new()
        page = self.pages[0]
        page.ref = replace(page.ref)
        self._read([(0, [(2, 1), (5, 2)])])
        with self.assertRaisesRegex(ValueError, "binding"):
            self.gather.gather([(self.pages[1].transfer, None, (page.ref, self.dst, C4, C4, [(2, 1)]))], stream=None)
        self.gather.retire(page)
        self.assertEqual(len(self.gather.fast_refs), 1)
        with self.assertRaisesRegex(ValueError, "binding"):
            self._read([(0, [(2, 1)])])

    def test_wrong_output_format_is_rejected_before_any_dma(self):
        self._new()
        before = self.session.stats()
        for dtype in (np.uint8, np.float64, np.int32):
            with self.subTest(dtype=dtype), patch.object(
                self.gpu, "descriptor_target", side_effect=lambda n: np.empty((n, 3), dtype)
            ):
                with self.assertRaisesRegex(ValueError, "descriptor destination"):
                    self._read(self.work)
            self.assertEqual(self.session.stats(), before)
            self.assertEqual(self.cache.snapshot()["held_rows"], 0)
        self._read(self.work)
        self.assertTrue(self.cache.recent)
        self.gather.retire(self.pages[1])
        self.assertFalse(self.cache.recent)

    def test_declared_gpu_overlap_requires_a_second_launch(self):
        summary = dict(device="cuda", arm="urma-read", mapped_confirmed=True, row_cache=dict(overlap_min=2),
                       totals=dict(row_cache_tiles=2, row_cache_overlap_tiles=1, row_cache_hits=2,
                                   row_cache_overlap_selected_bytes=1168, direct_bytes=1752, direct_transfers=2,
                                   read_selected_bytes=2920, read_direct_descriptor_bytes=240, read_lab_mapped_launches=3))
        _check_gpu_submits(summary)
        summary["totals"]["read_lab_mapped_launches"] = 2
        with self.assertRaises(ProbeError):
            _check_gpu_submits(summary)
