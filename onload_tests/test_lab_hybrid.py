"""C4 hybrid consumers with emulated host pointers and optional SM89 execution."""

import ctypes
import os
from contextlib import ExitStack, nullcontext
from types import SimpleNamespace
from unittest import TestCase, skipUnless
from unittest.mock import Mock, patch

import numpy as np
import torch

from hisparse_onload import ops
from hisparse_onload.lab_ranges import C4Consumer, C4Plan


def mixed_plan(size):
    return C4Plan([], [], np.array([[1168, 0, 576], [1744, 576, 8], [0, 584, 576],
                                   [576, 1160, 8], [1752, 1168, 576], [2328, 1744, 8]], np.int64),
                  size, 3 * 584, 584)


def simulate(source, destination, plan, count, stream, cold=None, offset=0, nbytes=0):
    if nbytes:
        ctypes.memmove(cold, source + offset, nbytes)
    spans = (ctypes.c_int64 * (count * 3)).from_address(plan)
    for i in range(count):
        src, dst, length = spans[i * 3:i * 3 + 3]
        base = cold - offset if nbytes and offset <= src < offset + nbytes else source
        ctypes.memmove(destination + dst, base + src, length)
    return 0


class HybridSubmit(TestCase):
    def setUp(self):
        ctx = ExitStack()
        self.addCleanup(ctx.close)
        self.stream = Mock(device=torch.device("cpu"), cuda_stream=42)
        self.api = SimpleNamespace(hisparse_copy_hybrid=Mock(side_effect=simulate),
                                   hisparse_copy_pinned=Mock(side_effect=simulate),
                                   hisparse_copy_device=Mock())
        empty = torch.empty
        ctx.enter_context(patch.dict(os.environ, HISPARSE_LAB_HYBRID="1"))
        ctx.enter_context(patch.object(ops, "_native", return_value=self.api))
        ctx.enter_context(patch.object(torch, "empty", side_effect=lambda *a, **kw:
                                       empty(*a, **{**kw, "pin_memory": False})))
        ctx.enter_context(patch.object(torch.Tensor, "is_pinned", return_value=True))
        for op in ("stream", "device"):
            ctx.enter_context(patch.object(torch.cuda, op, return_value=nullcontext()))
        ctx.enter_context(patch.object(torch.cuda, "is_current_stream_capturing", return_value=False))
        ctx.enter_context(patch.object(torch.cuda, "Event", side_effect=lambda **kw: Mock()))
        self.consumer = C4Consumer(self.stream.device, True)
        self.slab = torch.arange(4 * 584, dtype=torch.int64).to(torch.uint8)
        self.dst = torch.full_like(self.slab, 173)
        self.plan = mixed_plan(len(self.slab))

    def test_mixed_offset_and_all_hot(self):
        c = self.consumer
        c.measure()
        c.bind_cold(1168, 584)
        counters = c.submit(self.slab, self.dst, self.plan, self.stream)
        self.assertTrue(torch.equal(c.payload[:584], self.slab[1168:1752]))
        self.assertTrue(torch.equal(self.dst[:1752], torch.cat((self.slab[1168:1752], self.slab[:584], self.slab[1752:]))))
        self.assertTrue(self.dst[1752:].eq(173).all())
        c.done.record.assert_called_once_with(self.stream)
        self.assertEqual(counters["read_direct_h2d_bytes"], 584)
        self.assertEqual(counters["read_lab_hybrid_calls"], 1)
        self.assertEqual(counters["read_lab_hybrid_tiles"], 1)
        self.assertEqual(counters["read_direct_h2d_calls"], 1)
        self.assertEqual(counters["read_lab_mapped_payload_bytes"], 1752)
        self.assertEqual(counters["gather_submit_ns"], sum(v for k, v in counters.items()
                         if k.startswith("gather_") and k not in ("gather_submit_ns", "gather_drain_release_ns")))
        c.timing = None
        c.finish()
        self.plan.useful = 0
        c.bind_cold(0, 0)
        hot = c.copy(self.slab, self.dst, self.plan, self.stream)
        self.api.hisparse_copy_pinned.assert_called_once()
        self.api.hisparse_copy_hybrid.assert_called_once()
        self.assertEqual(hot["read_direct_h2d_calls"], 0)
        self.assertEqual(hot["read_direct_h2d_bytes"], 0)
        self.assertEqual(hot["read_lab_hybrid_calls"], 0)
        self.assertEqual(hot["read_lab_hybrid_tiles"], 1)
        self.assertEqual(hot["read_lab_hybrid_cold_bytes"], 0)

    def test_binding_is_single_use_and_checked_before_launch(self):
        c = self.consumer
        self.assertFalse(C4Consumer(self.stream.device, False).hybrid)
        for pair in ((-8, 0), (1, 584), (0, -584), (0, 7), (0, 514 * 584)):
            self.assertRaises(ValueError, c.bind_cold, *pair)
        for pair in ((1752, 1168), (len(self.slab), 584)):
            c.bind_cold(*pair)
            self.assertRaises(ValueError, c.bind_cold, *pair)
            self.assertRaises(ValueError, c.submit, self.slab, self.dst, self.plan, self.stream)
        self.api.hisparse_copy_hybrid.assert_not_called()
        c.bind_cold(1168, 584)
        self.api.hisparse_copy_hybrid.side_effect = None
        self.api.hisparse_copy_hybrid.return_value = 1
        self.assertRaises(RuntimeError, c.submit, self.slab, self.dst, self.plan, self.stream)
        self.stream.synchronize.assert_called_once()
        self.assertRaises(ValueError, c.submit, self.slab, self.dst, self.plan, self.stream)
        self.api.hisparse_copy_hybrid.assert_called_once()

    def test_missing_native_symbol(self):
        del self.api.hisparse_copy_hybrid
        self.assertRaises(NotImplementedError, C4Consumer, self.stream.device, True)


@skipUnless(torch.cuda.is_available(), "requires CUDA")
class HybridCuda(TestCase):
    def test_registered_slab_and_scratch(self):
        if not hasattr(ops._native(), "hisparse_copy_hybrid"):
            self.skipTest("build with HISPARSE_WITH_CUDA=ON")
        stream = torch.cuda.Stream()
        with torch.cuda.stream(stream), patch.dict(os.environ, HISPARSE_LAB_HYBRID="1"):
            c = C4Consumer(stream.device, True)
            slab = torch.arange(4 * 584, dtype=torch.int64).to(torch.uint8).pin_memory()
            dst = torch.full_like(slab, 173, device=stream.device)
            c.bind_cold(1168, 584)
            metrics = c.submit(slab, dst, mixed_plan(len(slab)), stream)
            c.finish()
            self.assertEqual(metrics["read_lab_hybrid_cold_bytes"], 584)
            self.assertTrue(torch.equal(c.payload[:584].cpu(), slab[1168:1752]))
            self.assertTrue(torch.equal(dst[:1752].cpu(), torch.cat((slab[1168:1752], slab[:584], slab[1752:]))))
            self.assertTrue(dst[1752:].cpu().eq(173).all())
