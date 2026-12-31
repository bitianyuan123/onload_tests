import ctypes as ct
import mmap
import os
import subprocess
import unittest
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
from hisparse_onload import cpu_plan, ops, row_batch
from hisparse_onload.layout import CompactSource, RowLayout
from hisparse_onload.mapped_read import ReadMappings, _Declined

from bw21_routes import case, compare, replay_pool


class PlanTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        lib = Path(tmp.name) / "cpu.so"
        src = Path(ops.__file__).parent / "native" / "spans.cpp"
        subprocess.run(
            [
                "g++",
                "-O2",
                "-std=c++17",
                "-Wall",
                "-Wextra",
                "-Werror",
                "-fPIC",
                "-shared",
                str(src),
                "-o",
                str(lib),
            ],
            check=True,
        )
        cls.handle = ct.CDLL(str(lib))

    def setUp(self):
        self.enterContext(patch.object(ops, "_native", return_value=self.handle))
        self.enterContext(
            patch.dict(os.environ, HISPARSE_CPU_PLANS="1", HISPARSE_DS_MAP_STRIDE_BYTES="65536")
        )

    def test_split_and_destinations(self):
        for dtype in (np.int32, np.int64):
            for pct in (0, 25, 50, 75, 100):
                layer, rows, slots = case(8, 512, pct, 41, dtype=dtype)
                rows[::16, 0] = (1 + np.arange(len(rows[::16])) % 8 * 2048) * 64
                rows[1::16, 0] = ((1 + np.arange(len(rows[1::16])) % 8) * 2048) * 64
                answer = layer.split(rows, slots)
                self.assertEqual(layer.counters["native_route_batches"], 1)
                layer.cpu_plan = None
                compare(answer, layer.split(rows, slots))
                layer.cpu_plan = cpu_plan.library()
                for col, value in ((0, -1), (1, -1), (0, len(layer.shm) * 64), (1, slots), (1, rows[0, 1])):
                    broken = rows.copy()
                    broken[-1, col] = value
                    with self.assertRaises(ValueError):
                        layer.split(broken, slots)
                for pairs in (rows, np.column_stack([np.zeros(len(rows), dtype), rows])):
                    self.assertTrue(cpu_plan.disjoint(pairs, slots))
                    invalid = pairs.copy()
                    invalid[-1, -1] = invalid[0, -1]
                    with self.assertRaises(ValueError):
                        cpu_plan.disjoint(invalid, slots)
                self.assertFalse(cpu_plan.disjoint(rows[::2], slots))
        with patch.dict(os.environ, HISPARSE_CPU_PLANS="0"):
            self.assertIsNone(cpu_plan.library())

    def test_direct_pinned_descriptor_bounds(self):
        fn = cpu_plan.library().hisparse_direct_window
        spans = np.asarray([[656, 0, 656], [0, 656, 656]], np.int64)
        out = np.zeros_like(spans, dtype=np.uint64)
        bits = np.zeros(1, np.uint64)

        def pack(alias=65536):
            bits.fill(0)
            return fn(spans.ctypes.data, 2, 656, 1312, 1312, alias, bits.ctypes.data, out.ctypes.data)

        self.assertEqual(pack(), 0)
        np.testing.assert_array_equal(out, [[66192, 0, 656], [65536, 656, 656]])
        self.assertLess(pack(2**64 - 8), 0)
        for i, bad in enumerate((1312, 0, 655)):
            saved = spans[1, i]
            spans[1, i] = bad
            self.assertLess(pack(), 0)
            spans[1, i] = saved

    def test_registration(self):
        length = 512 * 1024
        mm = mmap.mmap(-1, length)
        self.addCleanup(mm.close)
        base = ct.addressof(ct.c_char.from_buffer(mm))

        def register(addr, size, readonly, ptr):
            ct.cast(ptr, ct.POINTER(ct.c_void_p))[0] = addr + ((addr - base) // 65536) * 0x200000
            return 0

        lib = SimpleNamespace(hisparse_map_host=register, hisparse_unmap_host=lambda a: 0)
        pool = ReadMappings(length, "cpu", lib, ops._PinnedBudget(length))
        counters = Counter()
        rng = np.random.default_rng(789)
        for width in (576, 584, 656):
            for n, start in ((32, 65535), (256, 1234), (512, 3), (128, 196598)):
                layout = RowLayout.linear(64, width)
                payload = n * width
                with memoryview(mm)[start : start + payload].toreadonly() as view:
                    lease = SimpleNamespace(view=view, shm_region=lambda: (base, length, start, mm))
                    pairs = np.empty((n, 2), np.int32)
                    spans = (
                        np.column_stack((rng.permutation(n), rng.permutation(n), np.ones(n, dtype=np.int64)))
                        * width
                    )
                    src = CompactSource._native(
                        layout, SimpleNamespace(packed_size=payload), layout, pairs, payload, spans
                    )

                    def plan():
                        with pool.plan([lease], [(None, None, src, layout, pairs)], payload, counters) as (
                            runs,
                            size,
                        ):
                            self.assertEqual(size, payload)
                            self.assertTrue(any(item.users for item in pool.regions.values()))
                            return runs.copy()

                    active = pool.cpu_plan
                    pool.cpu_plan = None
                    old = plan()
                    pool.cpu_plan = active
                    np.testing.assert_array_equal(old, plan())
                    self.assertTrue(all(not item.users for item in pool.regions.values()))
                    srcs = spans[:, 0].copy()
                    spans[0, 0] = payload
                    with self.assertRaises(ValueError):
                        plan()
                    spans[:, 0] = srcs
                    spans[-1, 1] = spans[0, 1]
                    with self.assertRaises(_Declined):
                        plan()
                    self.assertTrue(all(not item.users for item in pool.regions.values()))
        self.assertEqual(counters["read_ds_map_linear_batches"], 12)
        self.assertGreater(counters["read_ds_map_split_rows"], 0)
        with pool.lock:
            for addr in list(pool.regions):
                pool._remove(addr)
        self.assertEqual(pool.used, 0)

    def test_stripe_matches_stable_permutation(self):
        for n in (258, 510, 511, 512, 514, 1024, 3199, 8191):
            a = np.arange(n * 2).reshape(-1, 2)
            for width in (8, 16, 32):
                result, _ = row_batch._stripe(a, 256, width)
                num = n // width
                order = np.argsort(np.arange(num) % ((n + 255) // 256), kind="stable")
                expected = a.copy()
                expected[: num * width] = a[: num * width].reshape(num, width, 2)[order].reshape(-1, 2)
                np.testing.assert_array_equal(result, expected)


class ScratchTests(unittest.TestCase):
    def test_depth_budget_epoch(self):
        self.assertEqual([replay_pool(i)[0] for i in (1, 2, 3)], [257, 130, 3])
        with patch.dict(os.environ, HISPARSE_PACK_SLOTS="3"):
            q = ops._PinnedBudget(1024)
        key = (0, 1, False)
        live = []
        for size in (480, 240, 200):
            slot, epoch, _ = q.acquire_pack(key, size, 1024)
            self.assertIsNone(slot)
            live.append(SimpleNamespace(capacity=size))
        for slot in live:
            q.retire_pack(key, slot, 1024, epoch)
        hit, epoch, _ = q.acquire_pack(key, 220, 1024)
        self.assertIs(hit, live[1])
        q.reserve(750, 0)
        self.assertLessEqual(q.used + q.idle_bytes, q.limit)
        q.clear_packs()
        q.retire_pack(key, hit, 1024, epoch)
        q.release(750)
        self.assertEqual((q.used, q.idle_bytes), (0, 0))
