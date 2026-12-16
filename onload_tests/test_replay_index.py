"""Check common attention gather and full-device admission independently of link timing."""

from itertools import product
import os
import sys
from types import ModuleType
import unittest
from unittest.mock import Mock, patch

import torch

from hisparse_onload.ops import DrainError
from . import replay_evidence
from .replay_kv import KVShape, LAYOUTS
from .replay_workload import ReplaySpec, Selection, run_replay
from .resident_kv import DeviceHistory, NativePinnedHistory, TimedReplay
from .test_native_pinned import _CPUPlan


class BatchIndexTests(unittest.TestCase):
    def make(self, cls, layout="linear", device="cpu", **kwargs):
        shape = KVShape(4, 2, 4, "bfloat16", layout)
        opts = dict(HISPARSE_REPLAY_BATCH_INDEX="1", HISPARSE_REPLAY_HBM_UPLOAD_BYTES=str(3 * shape.page_bytes))
        with patch.dict(os.environ, opts):
            kv = cls(shape, context_rows=13, hot_rows=5, layers=2, device=device, measure_cpu=True, **kwargs)
        self.addCleanup(kv.close)
        return kv

    def run_case(self, cls, layout, device="cpu"):
        kv = self.make(cls, layout, device)
        spec = ReplaySpec(requests=3, steps=4, layers=2, context_rows=13, topk=4, hot_rows=5,
                          pattern="controlled", miss_count=1, repeats=1)
        trace = []
        run = run_replay(spec, kv, max_active=2, batch_size=2, layer_trace=trace.append)
        saved = kv.stats()
        self.assertEqual(saved["verified_attention_outputs"], 24)
        self.assertEqual(saved["batch_index_batches"], 16)
        self.assertEqual(saved["batch_index_gather_calls"], 24)
        self.assertEqual(saved.get("batch_index_h2d_calls", 0), 16 if device == "cuda" else 0)
        planes = 2 if cls is DeviceHistory and layout not in ("linear", "padded") else 1
        self.assertEqual(saved["batch_index_scratch_bytes"], planes * 2 * 4 * 8)
        self.assertEqual(saved.get("batch_index_h2d_bytes", 0), planes * 24 * 4 * 8 if device == "cuda" else 0)
        for key in ("attention_index_ns", "attention_wait_ns", "attention_compute_submit_ns"):
            self.assertEqual(saved[key], sum(row[key] for row in trace if row["event"] == "layer_end"))
        if cls is DeviceHistory:
            self.assertEqual(saved["hbm_upload_scratch_bytes"], 3 * kv.shape.page_bytes)
            self.assertEqual(saved["hbm_upload_calls"], 3 * 3)
            self.assertEqual(saved["hbm_upload_bytes"], 3 * kv.shape.request_bytes(13, 2))
            self.assertEqual(saved["selected_onload_bytes"], 0)
        kv.close()
        self.assertIsNone(kv._index_buffers)
        return run["trace_id"], run["batch_schedule_id"]

    def test_short_batches_page_boundaries_planes_duplicates(self):
        traces = set()
        for cls, layout in product((TimedReplay, DeviceHistory), LAYOUTS):
            with self.subTest(cls=cls, layout=layout):
                traces.add(self.run_case(cls, layout))
        self.assertEqual(len(traces), 1)

    @unittest.skipUnless(torch.cuda.is_available(), "requires a CUDA device")
    def test_cuda_batched_indices_and_chunked_upload(self):
        for cls, layout in product((TimedReplay, DeviceHistory), LAYOUTS):
            with self.subTest(cls=cls, layout=layout):
                self.run_case(cls, layout, "cuda")

    def test_native_pinned_hot_pool_uses_one_gather_with_physical_slot_offsets(self):
        kv = self.make(_CPUPlan, max_active=2)
        for rid in (8, 2):
            kv.admit(rid)
        kv.layer(0, [Selection(2, 0, (9, 1, 1), (2, 4, 4), ((9, 2), (1, 4))),
                     Selection(8, 0, (8, 1, 5), (3, 4, 0), ((8, 3), (1, 4), (5, 0)))])
        scratch = kv._index_buffers
        kv.release(8)
        kv.admit(7)
        kv.layer(0, [Selection(7, 0, (1,), (2,), ((1, 2),)), Selection(2, 1, (9,), (2,), ())])
        self.assertIs(kv._index_buffers, scratch)
        self.assertEqual(kv.stats()["batch_index_gather_calls"], 2)
        self.assertEqual(kv.stats()["verified_attention_outputs"], 4)
        with self.assertRaisesRegex(ValueError, "top-k"):
            kv.layer(0, [Selection(7, 1, (1, 1), (2, 2), ()), Selection(2, 2, (9,), (2,), ())])

    def test_hbm_upload_budget_rejects_partial_page_and_keeps_uncertain_storage(self):
        shape = KVShape(4, 2, 4)
        with patch.dict(os.environ, HISPARSE_REPLAY_HBM_UPLOAD_BYTES=str(shape.page_bytes - 1)):
            with self.assertRaisesRegex(ValueError, "complete page"):
                DeviceHistory(shape, layers=1, context_rows=13, hot_rows=5)
        kv = self.make(DeviceHistory)
        kv.device = torch.device("cuda")
        stream, target, source = Mock(), Mock(), Mock()
        stream.synchronize.side_effect = RuntimeError("unknown completion")
        with patch("torch.cuda.current_stream", return_value=stream), patch("onload_tests.resident_kv._quarantined", []) as held:
            with self.assertRaises(DrainError):
                kv._upload_chunk(target, source)
            self.assertEqual(held, [(target, source)])
            self.assertEqual(kv.counts["hbm_upload_calls"], 0)

    def test_native_physical_indices_cannot_cross_request_slots(self):
        kv = self.make(_CPUPlan, max_active=2)
        kv.admit(1)
        kv.admit(2)
        for selection in (Selection(1, 0, (1,), (5,), ()), Selection(2, 0, (1,), (-1,), ()),
                          Selection(1, 0, (1,), (2,), ((16, 2),)), Selection(2, 0, (1,), (2,), ((1, -1),))):
            with self.assertRaisesRegex(IndexError, "request slot"):
                kv.layer(0, [selection])
        self.assertFalse(kv.calls)

    def test_unknown_attention_completion_isolates_reusable_buffers(self):
        kv = self.make(DeviceHistory)
        kv.admit(1)
        selection = Selection(1, 0, (0,), (0,), ((0, 0),))
        kv.layer(0, [selection])
        saved = kv._index_buffers
        selected = saved[-1].view(1, 1, 2, 2, 4)
        kv.device = torch.device("cuda")
        stream = Mock()
        stream.synchronize.side_effect = RuntimeError("device lost")
        with patch.object(kv, "_select_batch", return_value=selected), patch("torch.cuda.current_stream", return_value=stream), \
                patch("onload_tests.replay_kv._quarantined", []) as held:
            with self.assertRaises(DrainError):
                kv.layer(0, [selection])
            self.assertTrue(kv.requests[1].quarantined)
            self.assertIs(held[0], saved)
            self.assertIsNone(kv._index_buffers)
            kv.close()

    def test_cuda_extension_fallback_is_hashed(self):
        pkg = ModuleType("vllm")
        pkg.__path__ = []
        runtime = Mock()
        modules = {"vllm": pkg, "vllm._C_stable_libtorch": ModuleType("vllm._C_stable_libtorch"),
                   "vllm.v1": ModuleType("vllm.v1"), "vllm.v1.hisparse": ModuleType("vllm.v1.hisparse"),
                   "vllm.v1.hisparse.runtime": runtime}
        modules["vllm.v1.hisparse"].runtime = runtime
        kv = NativePinnedHistory.__new__(NativePinnedHistory)
        kv.local_pinned, kv.device = True, torch.device("cuda")
        with patch.dict(sys.modules, modules), patch.object(torch.ops, "_C_cache_ops", Mock()), \
                patch.object(replay_evidence, "_module_sha", side_effect=lambda name: name):
            sys.modules.pop("vllm._C", None)
            kv._load_native()
            code = replay_evidence._runtime_identity(None)["code"]
            self.assertEqual(set(code["vllm_kernel"]), {"vllm._C_stable_libtorch"})
            self.assertEqual(code["vllm_runtime"], "vllm.v1.hisparse.runtime")
            runtime.get_hisparse_backend.return_value.check_available.assert_called_once()
