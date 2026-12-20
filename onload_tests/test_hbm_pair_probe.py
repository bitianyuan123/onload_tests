import ctypes
import json
import os
from contextlib import ExitStack, nullcontext
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

import numpy as np
import torch

from hisparse_onload import RowLayout, ops, packed_reads
from . import hbm_pair_probe as probe
from .test_packed_reads import _Buffer, _HostBuffer


class HBMProbeTests(TestCase):
    def test_disjoint_input_and_holes_and_small_sample_labels(self):
        pairs = probe._rows(64, 4, 8, 43)
        self.assertTrue((pairs[:, 0].reshape(4, 8) // 64 == np.arange(4)[:, None]).all())
        self.assertEqual(len(set(pairs[:, 0])), 32)
        np.testing.assert_array_equal(pairs[:, 1], np.arange(1, 64, 2))
        self.assertNotIn("p99", probe._quantiles([1, 2]))
        self.assertIn("p99", probe._quantiles([1] * 1000))
        for args in ((63, 1, 64), (128, 3, 64), (64, 1, 0)):
            with self.assertRaises(ValueError):
                probe._rows(*args, 0)

    def test_explicit_skip_without_cuda(self):
        with TemporaryDirectory() as root, patch.object(probe, "_capabilities", return_value=dict(cuda=False)):
            path = Path(root) / "result.json"
            self.assertEqual(probe.main(["--output", str(path)]), 77)
            self.assertEqual(json.loads(path.read_text())["status"], "NO_CUDA")

    def test_only_pinned_tensor_owned_byte_ranges_allowed(self):
        host = torch.arange(32, dtype=torch.uint8)
        view = memoryview(host.numpy())[4:15].toreadonly()
        with patch.object(torch.Tensor, "is_pinned", return_value=True):
            self.assertEqual(packed_reads._pinned_view(host[3:6]).tolist(), [3, 4, 5])
            result = packed_reads._pinned_view(view)
            self.assertEqual(result.data_ptr(), host.data_ptr() + 4)
            self.assertEqual(result.tolist(), list(range(4, 15)))
            for plain in (memoryview(b"abc"), memoryview(np.arange(4)), memoryview(bytearray(4))):
                self.assertIsNone(packed_reads._pinned_view(plain))
        with patch.object(torch.Tensor, "is_pinned", return_value=False):
            self.assertIsNone(packed_reads._pinned_view(view))


class UVABatchTests(TestCase):
    def setUp(self):
        self.trace = []
        self.sources = [_HostBuffer(np.arange(8, dtype=np.uint8) + i, self.trace) for i in (10, 20)]
        self.dst = _Buffer(np.full(12, 255, dtype=np.uint8), self.trace)
        self.stream = SimpleNamespace(device=self.dst.device, cuda_stream=77, synchronize=Mock())
        self.layout = RowLayout.linear(8, 1)
        self.items = [(src, self.dst, self.layout, self.layout, [(1, i), (6, i + 6)])
                      for i, src in enumerate(self.sources)]
        self.status = 0
        self.event = Mock()
        self.event.record.side_effect = lambda s: self.trace.append("record")
        self.event.synchronize.side_effect = lambda: self.trace.append("wait")
        self.launch = Mock(side_effect=self._invoke)
        self.lib = SimpleNamespace(hisparse_gather_uva=self.launch)
        self.holds = []
        stack = ExitStack()
        self.addCleanup(stack.close)
        for mock in (patch.dict(os.environ, HISPARSE_UVA_MIN_SPANS="4"),
                     patch.object(ops, "_native", lambda: self.lib),
                     patch.object(ops, "_tensor", lambda x: isinstance(x, _Buffer)),
                     patch.object(ops, "_bytes", lambda x, writable: x),
                     patch.object(ops, "_completion_event", return_value=(self.event, None)),
                     patch.object(ops, "_quarantined", self.holds),
                     patch.object(torch.cuda, "stream", lambda s: nullcontext()),
                     patch.object(torch.cuda, "is_current_stream_capturing", return_value=False)):
            stack.enter_context(mock)

    def _invoke(self, ptr, count, stream):
        self.assertEqual(stream, self.stream.cuda_stream)
        self.assertEqual(count, 4)
        self.trace.append("uva")
        if self.status:
            return self.status
        entries = (ctypes.c_uint64 * (4 * count)).from_address(ptr)
        for i in range(0, len(entries), 4):
            base, offset, destination, length = entries[i:i + 4]
            self.assertIn(base, [s.data_ptr() for s in self.sources])
            self.assertIn(offset, (1, 6))
            self.assertIn(destination - self.dst.data_ptr(), (0, 1, 6, 7))
            self.assertEqual(length, 1)
            ctypes.memmove(destination, base + offset, length)
        return 0

    def test_one_launch_and_fence_for_disjoint_pinned_views(self):
        done = ops.gather_cached_batch(self.items, stream=self.stream)
        self.assertEqual(self.trace, ["uva", "record"])
        self.assertEqual(done.copied_bytes, 4)
        self.assertEqual(done.mapped_stats, dict(read_uva_batches=1, read_uva_spans=4,
                                               read_uva_pages=2, read_uva_selected_bytes=4, read_uva_plan_bytes=96))
        done.wait()
        self.assertEqual(self.trace, ["uva", "record", "wait"])
        self.assertEqual(self.dst.data.tolist(), [11, 21, 255, 255, 255, 255, 16, 26, 255, 255, 255, 255])

    def test_owned_lease_fast_path_never_allocates_scratch(self):
        transfer = SimpleNamespace(profile=True)
        leases = [SimpleNamespace(view=src) for src in self.sources]
        with patch.object(packed_reads, "_pinned_view", side_effect=lambda x: x), \
                patch.object(packed_reads, "_submit", side_effect=AssertionError):
            count, _, counters = packed_reads.gather_packed(transfer, leases, self.items, self.stream, set())
        self.assertEqual(count, 4)
        self.assertEqual(counters["read_uva_batches"], 1)
        self.assertNotIn("read_pack_h2d_bytes", counters)
        self.assertEqual(self.trace, ["uva", "record", "wait"])

    def test_prelaunch_unsupported_and_overlapping_targets_retain_order(self):
        self.status = -1
        done = ops.gather_cached_batch(self.items, stream=self.stream)
        done.wait()
        self.assertEqual(self.trace, ["uva", "h2d", "h2d", "h2d", "h2d", "record", "wait"])
        self.assertEqual(done.mapped_stats, {"read_uva_fallbacks": 1})
        self.trace.clear()
        self.items[1][-1][0] = (1, 0)
        ops.gather_cached_batch(self.items, stream=self.stream).wait()
        self.assertNotIn("uva", self.trace)
        self.assertEqual(self.dst.data[0], 21)
        self.launch.assert_called_once()

    def test_submit_error_never_replays_and_unknown_completion_holds_buffers(self):
        self.status = 5
        with self.assertRaisesRegex(RuntimeError, "mapped gather failed"):
            ops.gather_cached_batch(self.items, stream=self.stream)
        self.stream.synchronize.assert_called_once()
        self.assertEqual(self.trace, ["uva"])
        self.status = 0
        done = ops.gather_cached_batch(self.items, stream=self.stream)
        self.event.synchronize.side_effect = RuntimeError("unknown")
        with self.assertRaises(ops.DrainError):
            done.wait()
        self.assertIs(self.holds[0][0][0][0], self.sources[0])
        self.assertNotIn("h2d", self.trace)

    def test_disabled_threshold_limit_and_capture(self):
        for threshold in ("0", "5"):
            with patch.dict(os.environ, HISPARSE_UVA_MIN_SPANS=threshold):
                ops.gather_cached_batch(self.items, stream=self.stream).wait()
        self.assertIsNone(ops._uva_plan([(None, None, [None] * 129)], 1))
        with patch.dict(os.environ, HISPARSE_UVA_MIN_SPANS="129"), self.assertRaises(ValueError):
            ops.gather_cached_batch(self.items, stream=self.stream)
        with patch.object(torch.cuda, "is_current_stream_capturing", return_value=True), self.assertRaises(RuntimeError):
            ops.gather_cached_batch(self.items, stream=self.stream)
        self.launch.assert_not_called()
