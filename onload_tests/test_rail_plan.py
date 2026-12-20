import unittest
from collections import Counter

import numpy as np

from hisparse_onload.rail_plan import WriteRequest, _contiguous_groups, plan_writes


class TestRailPlan(unittest.TestCase):
    def plan(self, spans, **options):
        defaults = dict(
            source_bytes=64, destination_bytes=64, rails=(0,), max_wr_bytes=16, max_src_sge=3
        )
        return plan_writes(spans, **{**defaults, **options})

    def test_contiguous_assignment_nearest_legal_boundaries(self):
        rng = np.random.default_rng(4303)
        for count in (1, 2, 3, 4, 8, 16):
            for length in (count, 2*count+1, 64):
                weights = rng.integers(1, 1000, size=length).tolist()
                assigned = list(_contiguous_groups(weights, count))
                self.assertEqual(len(assigned), count)
                start = 0
                for i, (lo, end, size) in enumerate(assigned, 1):
                    self.assertEqual(lo, start)
                    self.assertEqual(size, sum(weights[lo:end]))
                    candidates = range(lo + 1, length - (count - i) + 1)
                    nearest = min(candidates, key=lambda j: abs(sum(weights[:j])*count - sum(weights)*i))
                    self.assertEqual(end, nearest)
                    start = end
                self.assertEqual(start, length)

    def test_sparse_source_sges_contiguous_destination_and_holes(self):
        spans = [(30, 6, 2), (2, 0, 2), (2, 2, 2), (20, 9, 3), (4, 4, 2)]
        writes = self.plan(spans)
        self.assertEqual(
            writes,
            (
                WriteRequest(0, 0, ((2, 2), (2, 4), (30, 2)), 8),
                WriteRequest(0, 9, ((20, 3),), 3),
            ),
        )

    def test_sge_and_wr_byte_limits(self):
        spans = [(12, 0, 4), (0, 4, 4), (24, 8, 8)]
        self.assertEqual(
            self.plan(spans, max_wr_bytes=10, max_src_sge=2),
            (WriteRequest(0, 0, ((12, 4), (0, 4)), 8), WriteRequest(0, 8, ((24, 8),), 8)),
        )
        self.assertEqual(
            self.plan(spans, max_wr_bytes=5),
            (
                WriteRequest(0, 0, ((12, 4), (0, 1)), 5),
                WriteRequest(0, 5, ((1, 3), (24, 2)), 5),
                WriteRequest(0, 10, ((26, 5),), 5),
                WriteRequest(0, 15, ((31, 1),), 1),
            ),
        )

    def test_large_range_is_balanced_and_interleaved(self):
        writes = self.plan([(0, 2, 26)], rails=(7, 2, 4), max_wr_bytes=6)
        self.assertEqual(
            [(wr.rail, wr.dst_offset, wr.nbytes) for wr in writes],
            [(7, 2, 6), (2, 11, 6), (4, 20, 6), (7, 8, 3), (2, 17, 3), (4, 26, 2)],
        )
        for wr in writes:
            self.assertEqual(wr.src_sges, ((wr.dst_offset - 2, wr.nbytes),))
        small = self.plan([(0, 0, 2)], rails=(9, 8, 7))
        self.assertEqual([wr.rail for wr in small], [9, 8])

    def test_single_selected_rail_and_empty_plan(self):
        writes = self.plan([(9, 0, 1), (12, 2, 1), (2, 4, 1)], rails=(4,))
        self.assertEqual([wr.rail for wr in writes], [4, 4, 4])
        self.assertEqual(self.plan(np.empty((0, 3), dtype=np.int64)), ())

    def test_validate_full_plan_and_destination_aliases(self):
        invalid = (
            [(1, 0, 2), (4, 5, 2), (4, 1, 1)],
            [(2, 0, 4), (2, 0, 4)],
            [(63, 0, 2)], [(0, 60, 5)], [(0, -1, 1)], [(-1, 0, 1)],
            [(0, 0, 0)], [(0, 0, -3)], [(0, 0, 1.5)], [(False, True, True)],
            [[0, 0]], [0, 0, 1], np.array([[2**63, 0, 1]], dtype=np.uint64),
        )
        for spans in invalid:
            with self.subTest(spans=spans), self.assertRaises(ValueError):
                self.plan(spans)
        limit = 2**63 - 1
        with self.assertRaises(ValueError):
            self.plan([(limit - 1, 0, 2)], source_bytes=limit)
        wr, = self.plan([(limit - 1, limit - 1, 1)], source_bytes=limit, destination_bytes=limit)
        self.assertEqual(wr, WriteRequest(0, limit - 1, ((limit - 1, 1),), 1))

    def test_invalid_options(self):
        for key, value in (
            ("rails", ()), ("rails", (1, 1)), ("rails", (False,)), ("rails", (-1,)),
            ("max_wr_bytes", 0), ("max_src_sge", -1), ("source_bytes", -1),
            ("destination_bytes", 2**63), ("max_wr_bytes", 1.5),
        ):
            with self.subTest(option=(key, value)), self.assertRaises(ValueError):
                self.plan([(0, 0, 1)], **{key: value})

    def test_shuffled_completion_preserves_reference_and_subview_sentinels(self):
        rng = np.random.default_rng(76)
        source = bytes(range(64))
        for _ in range(80):
            topk = int(rng.integers(1, 15))
            dest_rows = rng.choice(20, size=topk, replace=False)
            spans = [(int(rng.integers(0, 62)), int(row) * 3, 3) for row in dest_rows]
            rails = tuple(range(int(rng.integers(1, 5))))
            limit, sges = int(rng.integers(1, 9)), int(rng.integers(1, 4))
            writes = self.plan(spans, rails=rails, max_wr_bytes=limit, max_src_sge=sges)
            expected = bytearray([227]) * 80
            actual = expected.copy()
            destination = memoryview(actual)[7:71]
            for src, dst, length in spans:
                expected[7 + dst : 7 + dst + length] = source[src : src + length]
            counts = Counter()
            for wr_id in rng.permutation(len(writes)):
                wr = writes[wr_id]
                data = b"".join(source[src : src + length] for src, length in wr.src_sges)
                self.assertEqual(len(data), wr.nbytes)
                self.assertLessEqual(len(wr.src_sges), sges)
                self.assertLessEqual(wr.nbytes, limit)
                destination[wr.dst_offset : wr.dst_offset + wr.nbytes] = data
                counts[wr.rail] += wr.nbytes
            self.assertEqual(actual, expected)
            self.assertEqual(sum(counts.values()), topk * 3)
            self.assertLessEqual(max(counts[rail] for rail in rails) - min(counts[rail] for rail in rails), 1)
