import os
import unittest

import torch

from hisparse_onload.device_plan import (
    BAD_COUNT,
    BAD_DESTINATION,
    BAD_SOURCE,
    CONFLICT,
    UNBOUND,
    DeviceRowPlan,
)
from onload_tests.device_plan_probe import run


def execute(plan, indices=None):
    if os.environ.get("TRITON_INTERPRET") == "1":
        from hisparse_onload import _device_plan_kernels as kernels

        kernels.gather(plan)
        if indices is not None:
            kernels.mask(plan.status, indices)
    else:
        plan.run()
        if indices is not None:
            plan.mask_attention_(indices)
    return int(plan.status)


class TestDevicePlan(unittest.TestCase):
    def setUp(self):
        self.src = torch.arange(12 * 17, dtype=torch.uint8).reshape(12, 17)
        self.pool = torch.full((3, 2, 4, 19), 255, dtype=torch.uint8)
        self.dst = self.pool[:, 1, :, 1:-1]
        self.from_rows = torch.tensor([[3, 5, 999], [3, 8, -1]], dtype=torch.int64)
        self.to_rows = torch.tensor([[10, 1, 232], [10, 5, -2]], dtype=torch.int32)
        self.counts = torch.tensor([2, 2], dtype=torch.int32)
        self.args = (self.src, self.dst, self.from_rows, self.to_rows, self.counts)

    def test_blocked_window_keeps_guard_bytes_and_coalesces_identical_writes(self):
        mapping = torch.tensor([1, 2, 0], dtype=torch.int32)
        plan = DeviceRowPlan(*self.args, row_map=mapping, map_block_rows=4)
        self.assertEqual(plan.workspace_bytes, 52)
        self.assertEqual(execute(plan), 0)
        wanted = torch.full_like(self.pool, 255)
        for src, dst in ((7, 10), (9, 1), (0, 5)):
            wanted[dst // 4, 1, dst % 4, 1:-1] = self.src[src]
        self.assertTrue(torch.equal(self.pool, wanted))
        self.pool.fill_(17)
        self.counts.zero_()
        self.assertEqual(execute(plan), 0)
        self.assertTrue((self.pool == 17).all())
        self.counts.fill_(2)
        mapping[2] = -1
        self.assertEqual(execute(plan), UNBOUND)
        self.assertTrue((self.pool == 17).all())

    def test_failures_are_sticky_and_never_partially_update(self):
        for label, tensor, value, code in (
            ("count", self.counts[1], 4, BAD_COUNT),
            ("negative count", self.counts[1], -1, BAD_COUNT),
            ("source", self.from_rows[1, 1], 12, BAD_SOURCE),
            ("negative source", self.from_rows[1, 1], -1, BAD_SOURCE),
            ("destination", self.to_rows[1, 1], 12, BAD_DESTINATION),
            ("negative destination", self.to_rows[1, 1], -1, BAD_DESTINATION),
            ("conflicting aliases", self.to_rows[1, 1], 1, CONFLICT),
        ):
            with self.subTest(label):
                old = tensor.clone()
                plan = DeviceRowPlan(*self.args)
                indices = torch.arange(8, dtype=torch.int32)
                tensor.fill_(value)
                self.assertEqual(execute(plan, indices), code)
                self.assertTrue((indices == -1).all())
                self.assertTrue((self.pool == 255).all())
                tensor.copy_(old)
                indices.fill_(3)
                self.assertEqual(execute(plan, indices), code)
                self.assertTrue((indices == -1).all())
                self.assertTrue((self.pool == 255).all())
                with self.assertRaisesRegex(RuntimeError, "plan failed"):
                    plan.check()
                plan.reset()
                indices.fill_(1)
                self.assertEqual(execute(plan, indices), 0)
                plan.check()
                self.assertTrue((indices == 1).all())
                self.assertTrue(torch.equal(self.dst[2, 2], self.src[3]))
                self.pool.fill_(255)

    def test_logical_window_above_int32_and_mapping_changes(self):
        base = (1 << 35) + 9
        self.from_rows.add_(base)
        mapping = torch.arange(12, dtype=torch.int64)
        plan = DeviceRowPlan(*self.args, row_map=mapping, logical_base=base)
        self.assertEqual(execute(plan), 0)
        self.assertTrue(torch.equal(self.dst[0, 1], self.src[5]))
        mapping[5] = 6
        self.assertEqual(execute(plan), 0)
        self.assertTrue(torch.equal(self.dst[0, 1], self.src[6]))
        mapping[5] = 1 << 55
        self.assertEqual(execute(plan), UNBOUND)
        plan.reset()
        self.from_rows[0, 1] = base - 1
        self.assertEqual(execute(plan), BAD_SOURCE)

    def test_bfloat16_is_copied_as_bytes_from_strided_source(self):
        storage = torch.arange(128, dtype=torch.int16).reshape(4, 2, 2, 8)
        source = storage[:, 1].view(torch.bfloat16)
        destination = torch.zeros((3, 8), dtype=torch.bfloat16)
        plan = DeviceRowPlan(
            source,
            destination,
            torch.tensor([[6]], dtype=torch.int32),
            torch.tensor([[2]]),
            torch.tensor([1]),
        )
        self.assertEqual(execute(plan), 0)
        self.assertTrue(torch.equal(destination[2].view(torch.int16), storage[3, 1, 0]))
        self.assertTrue((destination[:2] == 0).all())

    def test_rejects_invalid_geometry_and_aliased_control_buffers(self):
        for args in (
            (self.src, self.src, *self.args[2:]),
            (self.src, self.dst[..., :12], *self.args[2:]),
            (self.src, self.dst, self.from_rows, self.to_rows, self.counts[:, None]),
            (self.src, self.dst, self.from_rows, self.to_rows[:, :2], self.counts),
            (self.src, self.dst, self.from_rows.float(), self.to_rows, self.counts),
            (self.src, self.dst.as_strided((2, 4, 17), (1, 17, 1)), *self.args[2:]),
        ):
            with self.assertRaises((ValueError, TypeError)):
                DeviceRowPlan(*args)
        for options in (
            {"row_map": self.to_rows},
            {"row_map": self.counts, "map_block_rows": 5},
            {"map_block_rows": 2},
            {"logical_base": -1},
            {"logical_base": 1 << 63},
        ):
            with self.assertRaises(ValueError):
                DeviceRowPlan(*self.args, **options)
        plan = DeviceRowPlan(*self.args)
        with self.assertRaises(ValueError):
            plan.mask_attention_(self.to_rows)
        with self.assertRaises(ValueError):
            plan.mask_attention_(plan.status)

    def test_probe_exercises_zero_misses_and_changed_inputs(self):
        result = run(batch=2, capacity=3, width=17, misses=0, steps=3, warmup=1)
        self.assertEqual(result["payload_bytes"], 0)
        self.assertIn("recovered", result["checks"])
        self.assertFalse(result["transport"])
        dense = run(dense=True, batch=1, capacity=1, width=16, misses=1, steps=2, warmup=1)
        self.assertIn("source", dense["checks"])
        self.assertNotIn("unbound", dense["checks"])
        with self.assertRaises(ValueError):
            run(device="cpu", mode="graph")

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA graph capture")
    def test_real_cuda_graph_replays_and_guards_failures(self):
        result = run(
            device="cuda", mode="graph", batch=3, capacity=7, width=1152, misses=2, steps=8, warmup=2
        )
        self.assertEqual(result["payload_bytes"], 6912)
        self.assertIn("conflict", result["checks"])
        self.assertIn("sticky", result["checks"])
