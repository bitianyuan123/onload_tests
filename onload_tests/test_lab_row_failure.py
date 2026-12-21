"""Failure injection for C4 cache selection, identifier reuse and teardown."""

from collections import Counter, OrderedDict
from importlib.util import find_spec
import unittest
from unittest.mock import patch

import numpy as np

from hisparse_onload.lab_ranges import C4, plan_c4
from . import test_lab_row_cache as harness


class _FailureCase(unittest.TestCase):
    _new = harness.RowCacheTests._new
    _read = harness.RowCacheTests._read

    def _plan(self):
        plan = plan_c4([(self.pages[0].ref, [(1, 0)])], C4.page_bytes, "exact")
        plan.ranges = np.asarray(plan.ranges, np.uint32)
        plan.scatter = np.asarray(plan.scatter, np.int64)
        return plan

    def _check_close(self):
        self.assertFalse(self.session.active)
        self.assertEqual(self.cache.snapshot()["held_rows"], 0)
        self.gather.close()
        state = self.cache.snapshot()
        self.assertEqual((state["pages"], state["rows"], state["held_rows"]), (0, 0, 0))


@patch.dict("os.environ", HISPARSE_LAB_PLAN="python", HISPARSE_LAB_ROW_ENGINE="python",
            HISPARSE_LAB_ROW_FILL="interleaved", HISPARSE_LAB_ROW_TEMPLATES="1")
class PythonRowFailureTest(_FailureCase):
    def _check_poisoned(self):
        self.assertFalse(self.session.active)
        self.assertFalse(self.cache.snapshot()["held_rows"])
        before = self.session.stats()
        with self.assertRaisesRegex(RuntimeError, "incomplete row cache publication"):
            self._read([(1, [(1, 0)])])
        self.assertEqual(before, self.session.stats())
        self._check_close()

    def test_select_failure_after_unlink(self):
        class RejectPromotion(OrderedDict):
            def __setitem__(self, key, value):
                raise MemoryError("promotion")

        self._new(mapped=True, direct=True)
        self._read([(0, [(1, 0)])])
        self.cache.queues = self.cache.queues[0], RejectPromotion()
        with self.assertRaisesRegex(MemoryError, "promotion"):
            self._read([(0, [(1, 1)])])
        self._check_poisoned()

    def test_failed_touch_on_reuse_releases_window(self):
        self._new(mapped=True, direct=True)
        self._read([(0, [(1, 0)])])
        plan = self._plan()
        _, _, offset = self.cache.stage(self.session, plan, 0, False, Counter())
        self.cache.release(0)
        self.session.release_buffer(offset)
        self.assertTrue(self.cache.templates)
        with patch.object(self.cache, "_touch", side_effect=MemoryError("touch")), \
                patch.object(self.cache, "_select", side_effect=AssertionError("missed template")):
            with self.assertRaisesRegex(MemoryError, "touch"):
                self.cache.stage(self.session, plan, 0, False, Counter())
        self._check_poisoned()


@unittest.skipUnless(find_spec("_hisparse_c4_rows") and find_spec("_hisparse_c4_plan"),
                     "requires the native C4 extensions")
@patch.dict("os.environ", HISPARSE_LAB_PLAN="native", HISPARSE_LAB_ROW_ENGINE="native",
            HISPARSE_LAB_ROW_FILL="packed")
class NativeRowFailureTest(_FailureCase):
    def test_rejected_prepare_can_close_before_native_page_allocation(self):
        self._new(mapped=True, direct=True)
        plan = self._plan()
        plan.scatter = plan.scatter[:0]
        with self.assertRaisesRegex(ValueError, "malformed range or scatter buffers"):
            self.cache.stage(self.session, plan, 0, False, Counter())
        self.assertEqual(self.session.stats().get("direct_transfers", 0), 0)
        self._check_close()

    def test_recycled_identifier_survives_failed_insert(self):
        class RejectInsert(dict):
            def __setitem__(self, key, value):
                raise MemoryError("identifier insert")

        self._new(mapped=True, direct=True, count=3)
        self._read([(0, [(1, 0)]), (1, [(1, 1)])])
        self.gather.retire(self.pages[0])
        with patch.object(self.cache, "ids", RejectInsert(self.cache.ids)):
            with self.assertRaisesRegex(MemoryError, "identifier insert"):
                self._read([(2, [(1, 0)])])
        self._read([(2, [(1, 0)])])
        self.assertEqual(len(set(self.cache.ids.values())), 2)
        self._read([(1, [(1, 0)]), (2, [(1, 1)])])
        self.assertEqual(self.session.stats()["direct_bytes"], 3 * 584)
        self._check_close()

    def test_retire_can_retry_after_free_list_failure(self):
        class RejectAppend(list):
            def append(self, key):
                raise MemoryError("free identifier")

        self._new(mapped=True, direct=True, count=3)
        self._read([(0, [(1, 0)]), (1, [(1, 1)])])
        with patch.object(self.cache, "free", RejectAppend()):
            with self.assertRaisesRegex(MemoryError, "free identifier"):
                self.gather.retire(self.pages[0])
        self.gather.retire(self.pages[0])
        self._read([(2, [(1, 0)])])
        self._read([(1, [(1, 0)]), (2, [(1, 1)])])
        self.assertEqual(self.cache.snapshot()["invalidated"], 1)
        self.assertEqual(self.session.stats()["direct_bytes"], 3 * 584)
        self._check_close()
