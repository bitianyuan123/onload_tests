"""Descriptor ledger, slot coverage and optional compiled replay on anonymous SHM."""

import ctypes
import os
import unittest
from pathlib import Path

import numpy as np

import bw21_shm as bench


class ReplayTest(unittest.TestCase):
    def test_trace(self):
        for batch, miss, context in ((1, 8192, 524288), (4, 64, 4096), (64, 128, 8192)):
            shape = bench.Shape(batch, miss, context, 512, 23, "random")
            pairs, tags = shape.trace(3)
            self.assertEqual(shape.pitch % bench.PAGESIZE, 0)
            self.assertEqual(shape.rows, batch * miss)
            np.testing.assert_array_equal(pairs, shape.trace(3)[0])
            np.testing.assert_array_equal(np.sort(pairs[:, 1]), np.arange(shape.rows) + 64)
            np.testing.assert_array_equal(tags >> 22, np.arange(shape.rows) // miss)
            self.assertEqual(len(np.unique(pairs[:, 0] // 64)), shape.rows)
            np.testing.assert_array_equal((pairs[:, 0] - 64) % (context + 128), tags % (1 << 22))
        for bad in ((4, 65, 4096), (0, 32, 4096), (128, 64, 16384), (1, 1024, 6000)):
            with self.assertRaises(RuntimeError):
                bench.Shape(*bad, 512, 1, "linear")

    def test_slot_lifetime(self):
        with bench.mapped_window(1 << 20) as cache:
            addr = 2 << 20
            counts = bench.Counter()
            first = cache._acquire(addr, bench.PAGESIZE, object(), counts)
            try:
                with self.assertRaises(BufferError):
                    cache._remove(addr)
                self.assertEqual(first.alias, addr)
                self.assertGreater(cache.quota.used, 0)
                with self.assertRaises(RuntimeError):
                    cache.library.hisparse_map_host(addr, bench.PAGESIZE, 1, ctypes.byref(ctypes.c_void_p()))
            finally:
                first.users -= 1
        self.assertFalse(cache.library.live)

    def test_summary(self):
        data = [{"work_ns": ns, "calls": 5} for ns in range(1000, 101000, 1000)]
        self.assertEqual(bench.summary(data), {"work_ns": [50, 99]})


if __name__ == "__main__":
    if os.getenv("BW21_SHM_DS"):
        import rows_memory

        doc = bench.measure(
            Path(os.environ["BW21_SHM_DS"]), rows_memory, bench.Shape(4, 64, 4096, 128, 587, "random"), 8, 2
        )
        if not all(s["calls"] == 2 and s["payload"] == 256 * 656 for s in doc["samples"]):
            raise RuntimeError("missing complete two-window replay")
    unittest.main()
