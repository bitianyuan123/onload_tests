"""Host views and mapped descriptor lifetime. GPU registration is stubbed at the C ABI."""
import ctypes
import unittest
from contextlib import ExitStack, nullcontext
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from hisparse_onload import ops, packed_reads as pack


class TestReadViews(unittest.TestCase):
    def test_bytes_including_offset_stride_and_inference(self):
        raw = torch.arange(64, dtype=torch.uint8)
        with torch.inference_mode():
            inference = raw[1:17].clone()
        for target in (raw[1:10], raw[4:12:2], raw[4:56].view(torch.int32), raw[2:2], inference):
            with patch.object(ops, "_READ_VIEWS", False):
                ref = ops._bytes(target, False)
            with patch.object(ops, "_READ_VIEWS", True):
                actual = ops._bytes(target, True)
            np.testing.assert_array_equal(ref, actual)
            if len(actual):
                self.assertEqual(actual.ctypes.data, target.data_ptr())

    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.calls, self.allocations, self.resolutions = [], 0, 0
        self.quota = ops._PinnedBudget(4096)
        self.stream = SimpleNamespace(cuda_stream=9, synchronize=lambda: None)
        self.dst = torch.empty(1024, dtype=torch.uint8)

        def allocate(lib, size, device, scatter):
            self.allocations += 1
            event = SimpleNamespace(record=lambda _: None, synchronize=lambda: None)
            return pack._Scratch(size, torch.empty(size, dtype=torch.uint8), None, event)

        def launch(out, buf, size, stream):
            self.calls.append(ctypes.string_at(buf, size * 24))
            return 0

        def reuse(out, buf, size, stream, ptr):
            if not ptr[0]:
                self.resolutions += 1
                ptr[0] = buf
            self.assertEqual(ptr[0], buf)
            return launch(out, buf, size, stream)

        self.lib = SimpleNamespace(hisparse_copy_registered=launch, hisparse_copy_registered_reuse=reuse)
        for obj, attr, value in (
            (ops, "_pinned_quota", self.quota), (ops, "_native", lambda: self.lib),
            (ops, "_READ_VIEWS", True), (pack, "_REUSE_ALIAS", True), (pack, "_allocate", allocate),
            (torch.cuda, "device", nullcontext), (torch.cuda, "stream", nullcontext),
            (torch.cuda, "is_current_stream_capturing", lambda: False),
        ):
            stack.enter_context(patch.object(obj, attr, value))

    def plan(self, n):
        spans = np.arange(n * 3, dtype=np.uint64).reshape(-1, 3)
        return pack._MappedPlan(spans, n * 8, self.lib.hisparse_copy_registered, absolute=True)

    def submit(self, plan):
        return pack._submit(plan, self.dst, self.stream, None, {}, 1024)

    def test_alias_and_view_belong_to_slot_and_stream(self):
        first = self.submit(self.plan(8))
        second = self.submit(self.plan(2))
        self.assertEqual((self.allocations, self.resolutions), (2, 2))
        second.wait()
        first.wait()
        for n in (7, 3, 5):
            plan = self.plan(n)
            self.submit(plan).wait()
            self.assertEqual(self.calls[-1], plan.runs.tobytes())
        self.assertEqual((self.allocations, self.resolutions), (2, 2))
        self.stream.cuda_stream += 1
        self.submit(self.plan(1)).wait()
        self.assertEqual((self.allocations, self.resolutions), (3, 3))
        self.assertEqual(self.quota.used, 0)

    def test_no_launch_reuses_scratch_but_failed_alias_does_not(self):
        self.submit(self.plan(8)).wait()
        declined = self.plan(4)
        with patch.object(declined, "pack", side_effect=pack._Unmapped):
            self.assertIsNone(self.submit(declined))
        self.assertEqual((len(self.calls), self.quota.used, self.quota.idle_bytes), (1, 0, 192))
        self.submit(self.plan(4)).wait()
        self.assertEqual((self.allocations, self.resolutions), (1, 1))
        with patch.object(self.lib, "hisparse_copy_registered_reuse", return_value=-1):
            self.assertIsNone(self.submit(self.plan(4)))
        self.assertEqual((self.quota.used, self.quota.idle_bytes), (0, 0))

    def test_no_reuse_after_epoch_change_or_lost_event(self):
        ticket = self.submit(self.plan(3))
        self.quota.clear_packs()
        ticket.wait()
        self.assertEqual((self.quota.used, self.quota.idle_bytes), (0, 0))
        ticket = self.submit(self.plan(2))
        with (patch.object(ops, "_quarantined", []) as quarantined,
              patch.object(ticket._event, "synchronize", side_effect=RuntimeError)):
            with self.assertRaises(ops.DrainError):
                ticket.wait()
            self.assertEqual((len(quarantined), self.quota.used, self.quota.idle_bytes), (1, 48, 0))

    def test_old_library(self):
        del self.lib.hisparse_copy_registered_reuse
        plan = self.plan(5)
        self.submit(plan).wait()
        self.assertEqual(self.calls, [plan.runs.tobytes()])
        self.assertEqual(self.resolutions, 0)


class TestMirrorReuse(unittest.TestCase):
    class Runs(tuple):
        replayable_mirrors = True

        def single_rows(self, source_rows, blocks, page_rows):
            if all(n == 1 for _, _, n in self):
                return {dst // page_rows: (dst % page_rows, src) for src, dst, _ in self}

    def setUp(self):
        from hisparse_onload.resident import ResidentSource

        self.calls = []
        shared = dict(page_rows=64, row_bytes=656, num_pages=9, layout="linear", guard=object(), _mirror_plan=True)
        self.src = ResidentSource(
            SimpleNamespace(**shared, mirror=lambda _, r, s: self.calls.append(("remote", r, s))),
            SimpleNamespace(**shared, mirror=lambda _, r, s: self.calls.append(("local", r, s))),
            local_blocks=[False] + [True] * 4 + [False] * 4,
        )
        self.tensor = SimpleNamespace(shape=(8, 64))

    def test_forward_only_single_layer_complete_spans(self):
        for first, name in ((64, "local"), (320, "remote")):
            for length in (1, 4):
                rows = self.Runs(((0, first, length), (8, first + 64, length)))
                self.src.mirror(self.tensor, rows, 17)
                layer, actual, stream = self.calls.pop()
                self.assertEqual((layer, stream), (name, 17))
                self.assertIs(actual, rows)
        self.src.mirror(self.tensor, self.Runs(((0, 319, 2),)), 13)
        self.assertEqual(self.calls, [("remote", [(1, 320, 1)], 13), ("local", [(0, 319, 1)], 13)])
        self.calls.clear()
        self.src.mirror(self.tensor, self.Runs(((0, 127, 2), (2, 192, 0))))
        self.assertEqual(self.calls, [("local", [(0, 127, 1), (1, 128, 1)], None)])

    def test_vector_guard(self):
        self.src._mirror_vector_min = 1
        self.test_forward_only_single_layer_complete_spans()
        self.calls.clear()
        self.test_check_every_page_before_either_layer_writes()

    def test_check_every_page_before_either_layer_writes(self):
        self.src.shm[3] = 4096
        self.src.cached[5] = 0
        for rows in (((0, 64, 1), (1, 192, 1)), ((0, 64, 1), (1, 384, 1), (2, 320, 1)), ((0, 191, 2),)):
            with self.assertRaisesRegex(ValueError, "immutable"):
                self.src.mirror(self.tensor, self.Runs(rows))
            self.assertFalse(self.calls)
        self.src.mirror(self.tensor, iter(((0, 65, 1),)))
        self.assertEqual(self.calls, [("local", [(0, 65, 1)], None)])
