import unittest
from unittest.mock import patch

import numpy as np

from hisparse_onload import layout
from hisparse_onload.layout import RowLayout, Segment, compile_spans


class SmallPlanTests(unittest.TestCase):
    def compare(self, src, dst, pairs, src_size, dst_size):
        args = src, dst, pairs, src_size, dst_size
        with patch.object(layout, "_SMALL_PLAN", False):
            try:
                expected = compile_spans(*args)
            except (ValueError, TypeError, OverflowError) as exc:
                with patch.object(layout, "_SMALL_PLAN", True), self.assertRaises(type(exc)):
                    compile_spans(*args)
                return
        with patch.object(layout, "_SMALL_PLAN", True):
            actual = compile_spans(*args)
        self.assertTrue(actual.flags.c_contiguous)
        self.assertEqual(actual.dtype, np.int64)
        np.testing.assert_array_equal(actual, expected)

    def test_asymmetric_pages_planes_and_unsorted_mappings(self):
        c4 = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
        packed = RowLayout(2, 1200, (Segment(3, 594, 576), Segment(579, 594, 8)))
        mha = RowLayout(8, 1024, (Segment(0, 48, 48), Segment(512, 48, 48)))
        rng = np.random.default_rng(47)
        for src, dst in ((c4, packed), (mha, mha), (RowLayout.linear(3, 5, 31), RowLayout.linear(7, 5))):
            for count in range(1, 5):
                for _ in range(12):
                    source = rng.integers(0, src.page_rows * 2, count)
                    target = rng.choice(dst.page_rows * 2, count, replace=False)
                    data = np.column_stack((source, target))
                    for pairs in (data, data[::-1], data.tolist(), tuple(map(tuple, data.tolist())),
                                  data.astype(">u8"), data.astype(np.int16)):
                        self.compare(src, dst, pairs, src.page_bytes * 2, dst.page_bytes * 2)

    def test_duplicates_conflicts_and_truncated_storage(self):
        rows = RowLayout.linear(2, 4, 16)
        pairs = [[3, 0], [0, 3], [3, 0], [3, 1]]
        for data in (pairs, np.asarray(pairs), [(1, 2), (0, 2)], [[0, -1]], [[-1, 0]]):
            for src_size, dst_size in ((24, 24), (23, 24), (24, 23)):
                self.compare(rows, rows, data, src_size, dst_size)
        self.compare(rows, RowLayout.linear(2, 3), [(0, 0)], 10, 10)
        self.compare(rows, RowLayout(2, 16, (Segment(0, 4, 4), Segment(8, 4, 4))), [(0, 0)], 16, 16)

    def test_int64_offset_end_and_unsigned_overflow(self):
        limit = (1 << 63) - 1
        for rows in (RowLayout.linear(1, 1), RowLayout.linear(1, 3), RowLayout.linear(2, 4, 32)):
            for row in (0, 1, limit // 3, limit - 1, limit, limit + 1, 2 * limit):
                for data in ([[row, 1]], [[1, row]], np.array([[row, 0]], dtype=np.uint64)):
                    self.compare(rows, rows, data, limit + 32, limit + 32)

    def test_vector_path_keeps_input_coercion_and_shape_checks(self):
        rows = RowLayout.linear(8, 1)
        for data in ([], np.empty((0, 2)), [[True, False]], [[True, 2]], [[1.0, 2]], [(np.int64(1), 2)],
                     [[1]], [[1, 2, 3]], [0, 1], np.array([[1, 2]], dtype=object), None, np.array(1),
                     [[1, 2], [3]], np.arange(10).reshape(5, 2), [(i, i) for i in range(5)]):
            self.compare(rows, rows, data, 16, 16)

    @patch.object(layout, "_SMALL_PLAN", True)
    def test_fast_path_keeps_first_occurrence_without_numpy_reductions(self):
        rows = RowLayout.linear(8, 1)
        pairs = [(1, 2), (3, 0), (1, 2), (5, 4)]
        with patch.object(layout, "row_pairs", side_effect=AssertionError("unexpected vector path")):
            for data in (pairs, tuple(pairs), np.array(pairs)):
                self.assertEqual(compile_spans(rows, rows, data, 8, 8).tolist(),
                                 [[1, 2, 1], [3, 0, 1], [5, 4, 1]])
