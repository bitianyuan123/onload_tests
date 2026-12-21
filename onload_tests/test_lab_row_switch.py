"""Run the native row cache through route changes using CPU consumers."""

from importlib.util import find_spec
import unittest
from unittest.mock import patch

import torch

from hisparse_onload import DrainError
from hisparse_onload.lab_row_auto import AutoRows
from . import test_lab_row_cache as harness, test_lab_row_native as native
from .test_lab_hybrid import simulate


class _Hybrid(harness._MappedDelayed):
    hybrid = True
    cold = None

    def bind_cold(self, offset, size):
        if self.cold is not None:
            raise AssertionError("rebound an active cold window")
        self.cold = offset, size

    def copy(self, source, dst, plan, stream):
        offset, size = self.cold
        self.cold = None
        if size != plan.useful or offset + size > len(source):
            raise AssertionError("incorrect cold window")
        for src, target, length in plan.scatter:
            if min(src, target, length) < 0 or src + length > len(source) or target + length > len(dst):
                raise AssertionError("invalid hybrid scatter")
        staging = torch.empty(size, dtype=torch.uint8)
        simulate(source.data_ptr(), dst.data_ptr(), plan.scatter.ctypes.data, len(plan.scatter), stream,
                 staging.data_ptr(), offset, size)
        return {}


@unittest.skipUnless(find_spec("_hisparse_c4_rows"), "requires the native C4 row extension")
@patch.dict("os.environ", HISPARSE_LAB_PLAN="native", HISPARSE_LAB_ROW_ENGINE="native",
            HISPARSE_LAB_ROW_REUSE="1", HISPARSE_LAB_SLOW_SCATTER="0")
class RowSwitchTests(unittest.TestCase):
    _read = harness.RowCacheTests._read

    def setUp(self):
        import _hisparse_c4_rows

        if not hasattr(_hisparse_c4_rows, "configure"):
            self.skipTest("requires the switchable C4 row extension")

    def _new(self, pipeline):
        self.control = AutoRows("remote", "compact,mapped,direct,hybrid", True, 32 * 584, epoch=4)
        self.mapped = harness._MappedDelayed(), harness._MappedDelayed()
        self.hybrid = _Hybrid(), _Hybrid()
        with patch.object(harness, "_MappedDelayed", harness.Delayed), patch.object(harness.DirectGather, "prepare"):
            native.NativeRowTests._new(self, 32, pipeline=pipeline, fill="interleaved")
        self.compact = self.gather.consumers
        self.gather.enable_auto(self.control, self.mapped, self.hybrid)
        self.gather.prepare(self.pages)

    def _route(self, route):
        def choose(*args):
            self.control.current = route
            return route

        with patch.object(self.control, "complete", side_effect=choose):
            self.gather.complete_step(1000, 2000)
        self.assertIs(self.gather.consumers, {"mapped": self.mapped, "direct": self.mapped,
                                             "hybrid": self.hybrid}.get(route, self.compact))
        self.assertEqual(self.cache.mapped, route in ("mapped", "direct", "hybrid"))
        self.assertEqual(self.cache.fill == "packed", route == "direct")

    def test_probe_each_route_with_cold_hits_and_fanout(self):
        for pipeline in ("sync", "event", "tiled"):
            with self.subTest(pipeline=pipeline):
                self._new(pipeline)
                for i, mode in enumerate(self.control.routes):
                    self.assertEqual(self.control.current, mode)
                    for j in range(4):
                        self._read([(0, [(0, j), (0, 65 + j), (i + 1, 15)]), (1, [(63, 92), (i, 31 + j)])])
                        self.gather.complete_step(1000, 2000)
                        self.assertFalse(self.session.active)
                        self.assertFalse(self.cache.snapshot()["held_rows"])
                    self.assertEqual(self.tx.stats()["row_auto_" + mode + "_tiles"], 8 if pipeline == "tiled" else 4)
                self.assertEqual(self.control.current, "off")
                self.assertEqual(self.control.switches, 5)
                self.assertEqual(self.tx.stats()["row_auto_bypass_rows"], 16)
                self.assertEqual(self.tx.stats()["row_cache_direct_rows"], 2)
                self.assertEqual(self.session.stats()["direct_bytes"], (16 + 4 + 3 * 2) * 584)
                self.assertEqual(self.cache.snapshot()["rows"], 10)
                self.assertTrue(all(c.cold is None for c in self.hybrid))

    def test_switch_rejected_while_either_window_is_held(self):
        self._new("tiled")
        self._route("direct")
        expected = self._read([(0, [(1, 63)]), (1, [(2, 64)])], drain=False)
        for slot in (0, 1):
            self.assertEqual(self.cache.snapshot()["held_rows"], 2 - slot)
            with self.assertRaises(DrainError):
                self._route("compact")
            with self.assertRaises(ValueError):
                self.cache.configure("compact")
            self.assertEqual(self.control.current, "direct")
            self.assertIs(self.gather.consumers, self.mapped)
            self.assertEqual(self.cache.fill, "packed")
            self.gather._finish(slot)
        self.assertTrue(torch.equal(self.dst, expected))
        self._route("compact")
        self._read([(0, [(1, 35)]), (1, [(2, 3)])])
        self.assertEqual(self.session.stats()["direct_bytes"], 2 * 584)

    def test_bypass_without_row_holds_still_requires_drain(self):
        self._new("event")
        expected = self._read([(0, [(0, 4), (1, 32)]), (1, [(63, 95)])], drain=False)
        self.assertEqual(self.cache.snapshot()["held_rows"], 0)
        self.assertEqual(len(self.session.active), 1)
        with self.assertRaises(DrainError):
            self._route("mapped")
        self.assertEqual(self.control.current, "off")
        self.gather.drain()
        self.assertTrue(torch.equal(self.dst, expected))
        self._route("mapped")
        self._read([(0, [(0, 4), (1, 32)]), (1, [(63, 95)])])
        self.assertEqual(self.session.stats()["direct_bytes"], 6 * 584)

    def test_switch_invalidates_both_scratch_windows_but_keeps_rows(self):
        self._new("tiled")
        hot = [(0, [(0, 41), (63, 71)]), (1, [(1, 1), (2, 2)])]
        self._route("compact")
        for _ in range(3):
            self._read(hot)
        self.assertEqual(self.tx.stats()["row_cache_reused_bytes"], 4 * 584)
        for i, mode in enumerate(("off", "mapped", "direct", "hybrid")):
            with self.subTest(mode=mode):
                self._route(mode)
                self.session.slab[:2 * self.cache.window].fill_(219)
                self._read([(0, [(4 + i, 2)]), (1, [(17 + i, 97)])])
                previous = self.tx.stats()["row_cache_reused_bytes"]
                wire = self.session.stats()["direct_bytes"]
                self._route("compact")
                self._read(hot)
                self.assertEqual(self.tx.stats()["row_cache_reused_bytes"], previous)
                self._read(hot)
                self.assertEqual(self.tx.stats()["row_cache_reused_bytes"], previous + 4 * 584)
                self.assertEqual(self.session.stats()["direct_bytes"], wire)
