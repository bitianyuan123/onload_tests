"""The CPU model, native C4 refill and optional CUDA partition must agree."""

from contextlib import nullcontext
import os
from random import Random
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np

from hisparse_onload import ops
from hisparse_onload.lab_gpu_hits import GpuHits, ReferenceIndex

_native = ops._native()
_refill = hasattr(_native, "hisparse_lab_refill")
_fixture = os.getenv("HISPARSE_LAB_ROOT") and os.getenv("HISPARSE_VLLM_ROOT")
_cuda = hasattr(_native, "hisparse_lab_partition")


class DirectoryTest(unittest.TestCase):
    def test_clean_campaign_and_fixed_routes(self):
        from .lab_campaign import _variants, child_env
        from .lab_fair_timing import _native_gap, _weights

        settings = child_env(dict(HISPARSE_LAB_GPU_HITS="1", HISPARSE_LAB_KEEP_NEWEST="1"))
        self.assertNotIn("HISPARSE_LAB_GPU_HITS", settings)
        self.assertNotIn("HISPARSE_LAB_KEEP_NEWEST", settings)
        args = SimpleNamespace(ablate=None, cases=["local", "local-gpu", "pool-read-gpu-keep",
                                                 "pool-read-d256"], policy="exact", sequence="decode")
        group = _variants(args)
        self.assertEqual(group["local"][1], {})
        self.assertEqual(group["local-gpu"][1], {"HISPARSE_LAB_GPU_HITS": "1"})
        self.assertEqual(group["pool-read-gpu-keep"][1]["HISPARSE_LAB_KEEP_NEWEST"], "1")
        args.policy = "adaptive"
        with self.assertRaises(ValueError):
            _variants(args)
        q = {name: {"wall_ns": np.full((8, 3), cost)}
             for name, cost in (("native", 20), ("local", 120), ("local-gpu", 40))}
        gap = _native_gap(q, _weights(8))["local-gpu"]["wall_ns"]["p50"]
        self.assertEqual(gap["fraction_ci95"], [0.8, 0.8])
        q["native"]["wall_ns"][:] = 120
        self.assertNotIn("fraction", _native_gap(q, _weights(8))["local-gpu"]["wall_ns"]["p50"])

    def test_replacement_after_lookup_is_bounded(self):
        rng = Random(64)
        mail = np.empty(1025, np.int32)
        for size in (64, 448, 896):
            cache = ReferenceIndex(size)
            for n in (0, 512, 0, 1, 8, 512, 500, 128, 97, 108, 512):
                pairs = list(zip(rng.sample(range(640), n), rng.sample(range(512), n)))
                previous = dict(cache.index)
                hits = cache.split(pairs, mail)
                self.assertEqual(hits, [(previous[s], d) for s, d in pairs if s in previous])
                cold = [(s, d) for s, d in pairs if s not in previous]
                self.assertEqual(mail[0], len(hits) << 16 | len(cold))
                self.assertLessEqual(len(cache.index), size)
                for k, (s, d) in enumerate(cold):
                    self.assertEqual(mail[1+2*k], s << 16 | d)
                    self.assertEqual(mail[2+2*k], cache.index.get(s, -1))
                self.assertEqual(cache.index, {s: i for i, s in enumerate(cache.owners) if s >= 0})

    def test_invalid_or_mutable_history_rejected(self):
        index = ReferenceIndex(64)
        for pairs in ([(-1, 2)], [(4096, 0)], [(1, 512)], [(2, 1), (2, 3)], [(1, 4), (3, 4)]):
            with self.assertRaises(ValueError):
                index.split(pairs, np.empty(1025, np.int32))
        page = SimpleNamespace(users=1, ref=object(), valid=(1 << 64) - 1)
        source = SimpleNamespace(pages={1: page})
        cache = GpuHits.__new__(GpuHits)
        cache.scope = ((page, page.ref),)
        cache.check_scope(source)
        for field, bad in (("ref", object()), ("users", 0), ("valid", 1)):
            with patch.object(page, field, bad), self.assertRaises(ValueError):
                cache.check_scope(source)

    @unittest.skipUnless(_refill, "build the native host refill library")
    def test_scatter_and_reject_bad_spans(self):
        import ctypes

        fn = _native.hisparse_lab_refill
        fn.argtypes = [ctypes.c_void_p, ctypes.c_size_t] * 4
        src = np.arange(1168, dtype=np.int64).astype(np.uint8)
        dst = np.zeros(37440, dtype=np.uint8)
        ticket = np.array([63, 1, 64, 2], dtype=np.int32)
        valid = np.array([[0, 63*576, 576], [576, 37440, 576], [1152, 36864+63*8, 8],
                          [1160, 37440+36864, 8]], dtype=np.int64)

        def run(spans):
            return fn(src.ctypes.data, src.size, dst.ctypes.data, 64, spans.ctypes.data,
                      len(spans), ticket.ctypes.data, 2)

        self.assertEqual(run(valid), 2)
        np.testing.assert_equal(dst[576:1728], src[:1152])
        np.testing.assert_equal(dst[36872:36888], src[1152:])
        for field, value in ((0, 1290), (1, 37439), (1, 38400), (1, -1), (2, 0)):
            corrupt = valid.copy()
            corrupt[0, field] = value
            self.assertEqual(run(corrupt), -1)
        for bad in (64, -2, 2):
            ticket[1] = bad
            self.assertEqual(run(valid), -1)

    def test_no_reuse_after_failure(self):
        cache = GpuHits.__new__(GpuHits)
        cache.pending, cache.failed = 1, False
        with self.assertRaises(RuntimeError):
            cache.split([], {})
        cache.pending, cache.failed = 0, True
        with self.assertRaises(RuntimeError):
            cache.split([], {})


@unittest.skipUnless(_refill and _fixture, "set the pinned Lab/Worker checkouts and native host library")
class GpuHitWorkerTest(unittest.TestCase):
    def replay(self, keep=False, join=False, budget=262144, broken=False):
        from . import lab_staged as lab

        a = lab.arguments(["--lab-root", os.environ["HISPARSE_LAB_ROOT"], "--vllm-root",
                           os.environ["HISPARSE_VLLM_ROOT"], "--worker", "--arm", "local-direct",
                           "--window-bytes", "2471040", "--sequence", "decode", "--steps", "12",
                           "--out", ".", "--verify-reclaim", "--diagnose"])
        injection = patch.object(GpuHits, "install", side_effect=ValueError("bad C4")) if broken else nullcontext()
        with patch.dict(os.environ, HISPARSE_LAB_GPU_HITS="1", HISPARSE_LAB_GPU_BYTES=str(budget),
                        HISPARSE_LAB_KEEP_NEWEST=str(int(keep)), HISPARSE_LAB_JOIN_NEWEST=str(int(join))), injection:
            return lab.run(a)[:2]

    def test_actual_worker_and_write_only_tail(self):
        from .lab_staged import _check_gpu_submits, ProbeError

        from .lab_phase_samples import _intervals
        control, rows = self.replay()
        _, leaves, _, _ = _intervals(rows)
        self.assertTrue({"gpu_lookup_submit", "gpu_miss_export", "gpu_refill"} <= {r[1] for r in leaves})
        small, _ = self.replay(budget=37440)
        kept, retained = self.replay(keep=True, join=True)
        self.assertEqual(kept["output_sha256"], control["output_sha256"])
        self.assertEqual(small["output_sha256"], control["output_sha256"])
        self.assertGreater(small["totals"]["direct_bytes"], control["totals"]["direct_bytes"])
        self.assertEqual(kept["totals"]["gpu_kept_newest"], 3)
        self.assertEqual(kept["reclaim"]["versions"], 67)
        self.assertEqual(control["totals"]["direct_bytes"] - kept["totals"]["direct_bytes"], 3*584)
        self.assertEqual(kept["direct_final"]["direct_entries"], 64)
        self.assertEqual(control["direct_final"]["direct_entries"], 65)
        self.assertTrue(any(not r["metrics"].get("direct_transfers") for r in retained))
        self.assertTrue(any(r["metrics"]["gpu_miss_rows"] and r["metrics"]["gpu_hit_rows"] for r in rows))
        retained[3]["metrics"]["gpu_kept_newest"] = 0
        with self.assertRaises(ProbeError):
            _check_gpu_submits(kept, retained)

    def test_no_attention_after_failed_cold_batch(self):
        from . import lab_staged

        with patch.object(lab_staged, "_decode", wraps=lab_staged._decode) as decode:
            with self.assertRaisesRegex(ValueError, "bad C4"):
                self.replay(broken=True)
            self.assertTrue(all(call.args[2] for call in decode.call_args_list))

    def test_scratch_shortage_fails_closed(self):
        with self.assertRaisesRegex(ValueError, "non-overlapping"):
            self.replay(budget=1 << 20)


@unittest.skipUnless(_cuda, "requires the CUDA build, host tests do not prove hardware behavior")
class DevicePartitionTest(unittest.TestCase):
    def test_real_device_matches_reference(self):
        import ctypes
        import torch

        if not torch.cuda.is_available():
            self.skipTest("no GPU")
        rng = Random(128)
        stream = torch.cuda.current_stream()
        ptr = ctypes.c_void_p
        alias = ptr()
        buf = torch.empty(1025, dtype=torch.int32, pin_memory=True)
        _native.hisparse_lab_mailbox.argtypes = [ptr, ctypes.POINTER(ptr)]
        self.assertEqual(_native.hisparse_lab_mailbox(buf.data_ptr(), ctypes.byref(alias)), 0)
        launch = _native.hisparse_lab_partition
        launch.argtypes = [ptr] * 7 + [ctypes.c_int, ptr, ptr]
        source, dest, count, hot, targets, hits = tensors = [
            torch.empty(n, dtype=t, device="cuda") for n, t in
            [(512, torch.int64), (512, torch.int32), (1, torch.int32)] * 2]
        for capacity in (64, 448, 896):
            ref = ReferenceIndex(capacity)
            mail = np.empty(1025, np.int32)
            state = torch.full((4097 + capacity,), -1, dtype=torch.int32, device="cuda")
            state[-1].zero_()
            args = [v.data_ptr() for v in tensors] + [state.data_ptr(), capacity, alias, stream.cuda_stream]
            for n in (0, 1, 31, 32, 33, 511, 512, 128, 128, 0, 65, 127, 512):
                pairs = list(zip(rng.sample(range(600), n), rng.sample(range(512), n)))
                expected = ref.split(pairs, mail)
                if n:
                    source[:n].copy_(torch.tensor([s for s, _ in pairs]))
                    dest[:n].copy_(torch.tensor([d for _, d in pairs]))
                count.fill_(n)
                self.assertEqual(launch(*args), 0)
                stream.synchronize()
                self.assertEqual(hits.item(), len(expected))
                self.assertEqual(list(zip(hot[:len(expected)].tolist(), targets[:len(expected)].tolist())), expected)
                k = 1 + 2*(n-len(expected))
                np.testing.assert_equal(buf.numpy()[:k], mail[:k])
                self.assertEqual(state.tolist(), [ref.index.get(i, -1) for i in range(4096)] + ref.owners + [ref.cursor])
            for n in (-1, 513, 1, 2):
                count.fill_(n)
                source[:2].fill_(4096 if n == 1 else 0)
                dest[:2].zero_()
                self.assertEqual(launch(*args), 0)
                stream.synchronize()
                self.assertEqual((int(buf[0]), hits.item()), (-1, 0))
