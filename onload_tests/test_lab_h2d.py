"""Mapped C4 gather, tested with CPU address aliases and optionally with real CUDA."""

import ctypes
import os
from unittest import TestCase, skipUnless
from unittest.mock import patch

import numpy as np
import torch

from hisparse_onload import DrainError, PageTransfer, ReadPolicy, RowLayout, Segment, ops, sparse_reads
from hisparse_onload.testing import load_test_sdk
from . import test_packed_reads as fixture
from .staged_c4_probe import _PackedKV


_C4 = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))


class _Slice(fixture._HostBuffer):
    def __init__(self, slab, start, size, trace):
        super().__init__(slab.data[start:start + size], trace)
        self.slab = slab

    def untyped_storage(self):
        return self.slab


def _oracle(pages, items, shape):
    result = np.full(shape, 0xAD, dtype=np.uint8)
    for page, pairs in zip(pages, items, strict=True):
        for row, target in pairs:
            block, slot = divmod(target, 64)
            for offset, n in ((0, 576), (36864, 8)):
                start = offset + row * n
                dest = block * 37440 + offset + slot * n
                result[dest:dest+n] = page[start:start+n]
    return result


class MappedGather(TestCase):
    def setUp(self):
        f = self.f = fixture.TestStagedPack()
        self.addCleanup(f.doCleanups)
        f.setUp()
        self.alias_status = 0
        self.enterContext(patch.dict(os.environ, HISPARSE_LAB_MAPPED_GATHER="1"))
        self.enterContext(patch.object(sparse_reads, "_bytes", ops._bytes))
        f.native.hisparse_copy_pinned = self.launch

    def launch(self, src, dst, plan, count, stream):
        self.assertEqual(stream, self.f.stream.cuda_stream)
        self.assertEqual(plan % 8, 0)
        self.f.trace.append("mapped")
        if self.alias_status:
            return self.alias_status
        rows = (ctypes.c_uint64 * (3 * count)).from_address(plan)
        for i in range(0, 3 * count, 3):
            offset, target, size = rows[i:i + 3]
            self.assertLessEqual(target + size, len(self.f.buffer))
            self.assertLessEqual(offset + size, self.source_size if hasattr(self, "source_size") else plan - src)
            ctypes.memmove(dst + target, src + offset, size)
        return 0

    def test_packed_reuses_one_pinned_reservation_and_no_device_scratch(self):
        f = self.f
        with patch.dict(os.environ, HISPARSE_PACK_REUSE_BYTES="256"), patch.object(
                torch, "empty_like", side_effect=AssertionError("unexpected device allocation")):
            for _ in range(2):
                f.transfer.gather_batch(f.items((6, 1, 4)), stream=f.stream)
        self.assertEqual(bytes(f.buffer.data), b".F..k.a...")
        self.assertEqual(f.trace, ["mapped", "record", "wait"] * 2)
        stats = f.transfer.stats()
        self.assertEqual(stats["read_lab_mapped_pack_batches"], 2)
        self.assertEqual(stats["read_lab_mapped_payload_bytes"], 6)
        self.assertEqual(stats["read_lab_mapped_descriptor_bytes"], 144)
        self.assertEqual(stats["read_pack_h2d_calls"], 0)
        self.assertEqual(stats["read_pack_h2d_bytes"], 0)
        self.assertEqual(stats["read_pack_scatter_batches"], 0)
        self.assertEqual(stats["read_pack_reuse_hits"], 1)
        self.assertEqual(stats["read_pack_fences"], 2)
        self.assertGreater(stats["read_lab_mapped_launch_ns"], 0)
        self.assertEqual((f.quota.used, f.quota.idle_bytes), (0, 80))

    def test_c4_exact_and_pinned_alias_preserve_padding_and_scales(self):
        f = self.f
        f.quota.limit = 65536
        f.buffer = fixture._Buffer(np.full(37440 * 3, 0xAD, dtype=np.uint8), f.trace)
        pages = np.random.default_rng(7).integers(256, size=(2, 37440), dtype=np.uint8)
        pairs = [[(63, 63), (1, 74)], [(0, 2), (11, 65)]]
        expected = _oracle(pages, pairs, len(f.buffer))
        store = load_test_sdk().HiSparseStore(_PackedKV(), 1 << 20, packed_intervals=True,
                                              integrity_mode="standard", profile=True)
        refs = [store.put(f"p{i}", page.tobytes()) for i, page in enumerate(pages)]
        tx = PageTransfer(store, mapped=False, read_policy=ReadPolicy("exact"), profile=True)
        tx.gather_batch([(ref, f.buffer, _C4, _C4, group) for ref, group in zip(refs, pairs)], stream=f.stream)
        np.testing.assert_array_equal(f.buffer.data, expected)
        self.assertEqual(store.profile_snapshot()["materialized_bytes"], 4 * 584)
        self.assertEqual(f.trace, ["mapped", "record", "wait"])
        self.assertEqual(store.window_used, 0)
        f.trace.clear()
        f.buffer.data.fill(0xAD)
        slab = fixture._HostBuffer(np.pad(pages.reshape(-1), (71, 40)), f.trace)
        self.source_size = len(slab)
        items = [(_Slice(slab, 71 + i * 37440, 37440, f.trace), f.buffer, _C4, _C4, group)
                 for i, group in enumerate(pairs)]
        done = ops.gather_cached_batch(items, stream=f.stream)
        self.assertEqual(f.quota.used, 8 * 24)
        self.assertEqual(done.lab_counters["read_lab_mapped_cache_batches"], 1)
        self.assertEqual(done.lab_counters["read_lab_mapped_payload_bytes"], 4 * 584)
        done.wait()
        self.assertEqual(f.quota.used, 0)
        self.assertEqual(f.trace, ["mapped", "record", "wait"])
        np.testing.assert_array_equal(f.buffer.data, expected)

    def test_pre_dispatch_decline_falls_back_and_keeps_order(self):
        f = self.f
        self.alias_status = -1
        f.transfer.gather_batch(f.items(), stream=f.stream)
        self.assertEqual(bytes(f.buffer.data), b".Fka......")
        self.assertEqual(f.trace, ["mapped", "h2d", "record", "wait"])
        self.assertEqual(f.transfer.stats()["read_lab_mapped_fallback_batches"], 1)
        self.assertEqual(f.quota.used, 0)
        slab = fixture._HostBuffer(np.array([1, 2, 3, 4], dtype=np.uint8), f.trace)
        item = (_Slice(slab, 0, 4, f.trace), f.buffer, f.layout, f.layout)
        f.trace.clear()
        done = ops.gather_cached_batch([(*item, [(0, 1)]), (*item, [(1, 1)])], stream=f.stream)
        done.wait()
        self.assertEqual(f.trace, ["h2d", "h2d", "record", "wait"])
        self.assertEqual(f.buffer.data[1], 2)
        self.assertEqual(done.lab_counters["read_lab_mapped_fallback_batches"], 1)

    def test_unavailable_entry_or_insufficient_descriptor_budget_keeps_existing_copy(self):
        f = self.f
        with patch.dict(os.environ, HISPARSE_STAGING_BYTES="3"):
            f.transfer.gather_batch(f.items(), stream=f.stream)
        del f.native.hisparse_copy_pinned
        f.transfer.gather_batch(f.items(), stream=f.stream)
        self.assertEqual(f.trace, ["h2d", "record", "wait"] * 2)
        self.assertEqual(f.transfer.stats()["read_lab_mapped_fallback_batches"], 2)
        self.assertEqual(f.quota.used, 0)

    def test_launch_error_never_replays(self):
        f = self.f
        self.alias_status = 13
        with self.assertRaisesRegex(RuntimeError, "launch failed"):
            f.transfer.gather_batch(f.items(), stream=f.stream)
        f.stream.synchronize.assert_called_once()
        self.assertEqual(f.trace, ["mapped"])
        self.assertEqual((f.store.window_used, f.quota.used), (0, 0))

    def test_unknown_completion_holds_full_charge_and_sources(self):
        f = self.f
        f.event.synchronize.side_effect = RuntimeError("lost completion")
        with self.assertRaises(DrainError):
            f.transfer.gather_batch(f.items(), stream=f.stream)
        self.assertEqual(f.trace, ["mapped", "record"])
        self.assertEqual((f.store.window_used, f.quota.used), (12, 32))
        self.assertGreaterEqual(len(f.holds), 2)


@skipUnless(torch.cuda.is_available(), "requires CUDA")
class RealPinnedGather(TestCase):
    def test_linear_comparison_with_and_without_vllm(self):
        from .lab_h2d import run

        if not hasattr(ops._native(), "hisparse_copy_pinned"):
            self.skipTest("build the lab CUDA backend and set HISPARSE_OPS_LIBRARY")
        with patch.dict(os.environ, HISPARSE_PACK_REUSE_BYTES="16777216"):
            result = run(device="cuda", warmup=1, iterations=2, diagnostic=True)
        arms = result["results"]
        for name in ("staging", "packed", "mapped", "pinned_copy", "pinned"):
            self.assertEqual(arms[name]["status"], "VERIFIED")
        self.assertIn(arms["vllm"]["status"], ("BLOCKED", "VERIFIED"))
        self.assertEqual(arms["mapped"]["transfer"]["read_lab_mapped_pack_batches"], 2)
        self.assertEqual(arms["mapped"]["transfer"]["read_pack_reuse_hits"], 2)
        self.assertEqual(arms["pinned"]["transfer"]["read_lab_mapped_cache_batches"], 2)

    def test_c4_kernel_on_pinned_storage(self):
        if not hasattr(ops._native(), "hisparse_copy_pinned"):
            self.skipTest("build the lab CUDA backend and set HISPARSE_OPS_LIBRARY")
        stream = torch.cuda.Stream()
        source = torch.arange(2 * 37440 + 32, dtype=torch.int64).to(torch.uint8).pin_memory()
        pages = source[16:-16].view(2, 37440)
        pairs = [[(1, 65), (63, 1)], [(15, 62)]]
        with patch.dict(os.environ, HISPARSE_LAB_MAPPED_GATHER="1"), torch.cuda.stream(stream):
            dst = torch.full((3 * 37440,), 0xAD, dtype=torch.uint8, device=stream.device)
            ticket = ops.gather_cached_batch([(p, dst, _C4, _C4, group) for p, group in zip(pages, pairs)],
                                             stream=stream)
            ticket.wait()
            self.assertEqual(ticket.lab_counters["read_lab_mapped_cache_batches"], 1)
            np.testing.assert_array_equal(dst.cpu().numpy(), _oracle(pages.numpy(), pairs, len(dst)))


class LinearProbe(TestCase):
    def test_cpu_reference_and_plan_identity(self):
        from .lab_h2d import run

        result = run(warmup=0, iterations=2)
        self.assertEqual(result["status"], "VERIFIED")
        self.assertEqual(result["selected_bytes"], 108 * 576)
        self.assertEqual(set(result["results"]), {"host_reference"})
        self.assertNotIn("p99", result["results"]["host_reference"]["wall_ns"])
        other = run(warmup=1, iterations=1)
        self.assertEqual(result["plan_sha256"], other["plan_sha256"])
        self.assertEqual(result["output_sha256"], other["output_sha256"])

    def test_no_linear_c4_alias_or_duplicate_writes(self):
        from .lab_h2d import run

        for opts in (dict(row_bytes=584), dict(misses=513), dict(rows=16), dict(diagnostic=True)):
            with self.assertRaises(ValueError):
                run(**opts)
