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
