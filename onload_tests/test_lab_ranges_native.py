"""Differential checks for the optional C4 planner. No CUDA or DataSystem required."""

from dataclasses import dataclass
import os
import random
import unittest
from unittest.mock import patch

import numpy as np

from hisparse_onload import lab_ranges as ranges


@dataclass(frozen=True)
class Ref:
    key: int
    size: int = 37440


def plan(groups, mode, policy="exact", bps=500, *, slow=False, capacity=9*37440):
    with patch.dict(os.environ, HISPARSE_LAB_PLAN=mode, HISPARSE_LAB_SLOW_SCATTER=str(int(slow))):
        return ranges.plan_c4(groups, capacity, policy, overread_bps=bps)


class C4FastPlanTest(unittest.TestCase):
    def test_forced_native_requires_extension(self):
        with patch.object(ranges, "_native_plan", None):
            with self.assertRaisesRegex(RuntimeError, "HISPARSE_WITH_LAB_PLAN"):
                plan([], "native")
            self.assertEqual(plan([(Ref(0), [(0, 1)])], "auto").payload, 584)
        with self.assertRaises(ValueError):
            plan([], "replay")

    def test_fast_python_and_original_descriptors(self):
        groups = [(Ref(0), [(2, 10), (6, 0), (2, 10), (2, 3)]), (Ref(1), [(12, 512)])]
        for policy in ("exact", "adaptive", "scale-span"):
            expected = plan(groups, "python", policy, slow=True)
            actual = plan(groups, "python", policy)
            self.assertIsInstance(expected.scatter, list)
            self.assertEqual(actual.scatter.dtype, np.int64)
            self.assertTrue(actual.scatter.flags.c_contiguous)
            np.testing.assert_array_equal(actual.scatter, expected.scatter)
            self.assertEqual(actual.ranges, expected.ranges)

    @unittest.skipUnless(ranges._native_plan, "requires HISPARSE_WITH_LAB_PLAN")
    def test_range_and_descriptor_equivalence(self):
        rng = random.Random(195)
        for size in [1, 2, 64, 108, 511, 513] + [rng.randint(1, 513) for _ in range(110)]:
            pages = rng.choice((1, 2, 28, 64, 513))
            groups = {}
            for slot in rng.sample(range(513), size):
                page, row = rng.randrange(pages), rng.randrange(64)
                items = groups.setdefault(Ref(page), [])
                items.append((row, slot))
                if rng.randrange(10) == 0:
                    items.append([np.int32(row), np.int64(slot)])
            groups = list(groups.items())
            groups.extend([(groups[0][0], []), (groups[0][0], groups[0][1][:1])])
            for policy in ("exact", "adaptive", "scale-span"):
                bps = rng.choice((0, 5, 50, 500, 1000, 10000))
                a = plan(groups, "python", policy, bps, slow=True)
                b = plan(groups, "native", policy, bps)
                self.assertEqual((a.refs, a.payload, a.selected, a.useful),
                                 (b.refs, b.payload, b.selected, b.useful))
                for values, ref, dtype in ((b.ranges, a.ranges, np.uint32), (b.scatter, a.scatter, np.int64)):
                    self.assertTrue(values.flags.c_contiguous)
                    self.assertFalse(values.flags.writeable)
                    self.assertEqual(values.dtype, dtype)
                    np.testing.assert_array_equal(values, ref)

    @unittest.skipUnless(ranges._native_plan, "requires HISPARSE_WITH_LAB_PLAN")
    def test_native_boundaries(self):
        for groups in ([], [(Ref(1), [])], [(Ref(1, 37439), [(0, 0)])],
                       [(Ref(0), [(1, 0)]), (Ref(1), [])], [(Ref(1), [(2, 3), (3, 3)])],
                       [(Ref(1), [(1, 0)]), (Ref(2), [(1, 0)])], [(Ref(1), [(0, 1, 2)])],
                       [(Ref(1), [(0, -1)])], [(Ref(1), [(0, 513)])], [(Ref(1), [(-1, 0)])],
                       [(Ref(1), [(64, 0)])], [(Ref(1), [(0, 2**71)])]):
            with self.subTest(groups=groups), self.assertRaises(ValueError):
                plan(groups, "native")
        with self.assertRaises(ValueError):
            plan([(Ref(1), [(0, 2)])], "native", capacity=36864+23)
        with self.assertRaises(TypeError):
            plan([(Ref(1), [(0, 1.5)])], "native")
        with self.assertRaises(ValueError):
            ranges._native_plan([(0, [(0, 0)]), (3, [(0, 2)])], 37440, 0, 500)
        pages = [(Ref(i), [(0, i)]) for i in range(513)]
        result = plan(pages, "native", "adaptive", 10000)
        self.assertEqual(len(result.ranges), 1026)
        self.assertEqual(result.selected, 513*584)
        self.assertEqual(result.payload, result.useful)
        self.assertIsInstance(plan(pages, "native", slow=True).scatter, list)

    @unittest.skipUnless(ranges._native_tiles, "requires fused C4 planning")
    def test_tiled_fanout_and_global_gap_budget(self):
        groups = [(Ref(p), [(63, p*4), (0, p*4+1), (63, p*4+2), (p+2, p*4+3)]) for p in range(29)]
        groups.extend([(Ref(2), [(0, 9), (63, 511)]), (Ref(3), []), (Ref(0), [(18, 512)])])
        pages, indexed = {}, []
        for ref, pairs in groups:
            indexed.append((pages.setdefault(ref, len(pages)), pairs))
        for policy in ("exact", "adaptive", "scale-span"):
            for bps in (0, 87, 500, 10000):
                full = plan(groups, "python", policy, bps)
                for width in (1, 4, 8, 28, 29, 65):
                    actual = ranges._compiled(pages, indexed, 9*37440, policy, bps, False, width)
                    for tile, ref in zip(actual, ranges.tiles(full, width), strict=True):
                        self.assertEqual((tile.refs, tile.payload, tile.selected, tile.useful),
                                         (ref.refs, ref.payload, ref.selected, ref.useful))
                        self.assertFalse(tile.ranges.flags.writeable)
                        self.assertFalse(tile.scatter.flags.writeable)
                        np.testing.assert_array_equal(tile.ranges, ref.ranges)
                        np.testing.assert_array_equal(tile.scatter, ref.scatter)

    @unittest.skipUnless(ranges._native_tiles, "requires fused C4 planning")
    def test_tiled_validates_all_destinations_before_return(self):
        for bad in ([], [(2, 3)], [(0, -1)], [(8, 513)], [(0, 2, 1)], [(24, 64)]):
            with self.assertRaises(ValueError):
                ranges._native_tiles([(0, [(3, 3)]), (1, bad)], 37440, 0, 0, 1)
        with self.assertRaises(ValueError):
            ranges._native_tiles([(0, [(3, 3)])], 37440, 0, 0, 0)

    @unittest.skipUnless(ranges._native_tiles, "requires fused C4 planning")
    def test_scratch_is_reentrant_and_outputs_stay_immutable(self):
        outer = [(0, [(2, 7)]), (1, [(1, 0), (1, 8)])]
        inner = [(0, [(63, 9)])]
        expected = ranges._native_tiles(outer, 37440, 0, 0, 1)
        inner_expected = ranges._native_plan(inner, 37440, 0, 0)

        def nested():
            yield outer[0]
            self.assertEqual(ranges._native_plan(inner, 37440, 0, 0), inner_expected)
            yield outer[1]

        observed = ranges._native_tiles(nested(), 37440, 0, 0, 1)
        self.assertEqual(ranges._native_plan(inner, 37440, 0, 0), inner_expected)
        self.assertEqual(observed, expected)

    @unittest.skipUnless(ranges._native_tiles, "requires fused C4 planning")
    def test_two_interleaved_issuers(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        barrier = Barrier(2, timeout=5)

        def issue(row):
            groups = [(0, [(row, 11)]), (1, [(row + 1, 12)])]

            def interleave():
                yield groups[0]
                barrier.wait()
                yield groups[1]

            expected = ranges._native_tiles(groups, 37440, 0, 0, 1)
            self.assertEqual(ranges._native_tiles(interleave(), 37440, 0, 0, 1), expected)

        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(issue, [21, 42]))
