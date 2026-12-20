import ctypes
import os
import unittest
from contextlib import ExitStack, nullcontext
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np
import torch

from hisparse_onload import DrainError, PageTransfer, RowLayout, Segment, bridge, ops
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.packed_reads import _plan, _submit
from hisparse_onload.testing import fixture_store


class TestPacking(unittest.TestCase):
    def test_probe_handles_a_host_only_module_without_claiming_cuda(self):
        from onload_tests.pack_probe import cuda_probe

        with (patch.object(ops, "_native", return_value=SimpleNamespace(hisparse_copy_host=Mock())),
              patch.object(torch.cuda, "is_available", return_value=False)):
            code, result = cuda_probe(2, True, 4096)
        self.assertEqual((code, result["status"]), (77, "NO_CUDA"))
        self.assertTrue(result["copy_library_loaded"])
        self.assertFalse(result["scatter_exported"] or result["mapping_exported"])

    @unittest.skipUnless(torch.cuda.is_available(), "CUDA hardware required")
    def test_probe_checks_segmented_and_native_copies_on_the_loaded_module(self):
        from onload_tests.pack_probe import cuda_probe

        code, result = cuda_probe(3, False, 4096)
        self.assertEqual((code, result["status"]), (0, "OK"))
        self.assertEqual(result["segmented"]["counters"]["read_pack_reuse_hits"], 2)
        self.assertEqual(result["native"]["counters"].get("read_pack_scatter_batches", 0),
                         3 * int(result["scatter_exported"]))

    def test_real_cpu_pack_matches_ordered_copy_with_holes_planes_and_duplicates(self):
        rng = np.random.default_rng(45)
        layouts = [
            (RowLayout.linear(4, 7, 32), RowLayout.linear(3, 7, 40)),
            (RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8))),
             RowLayout(2, 1200, (Segment(3, 594, 576), Segment(579, 594, 8)))),
            (RowLayout(8, 1024, (Segment(0, 48, 48), Segment(512, 48, 48))),) * 2,
        ]
        for src, dst in layouts:
            size = 4 * dst.page_bytes
            reference = np.full(size, 197, dtype=np.uint8)
            leases, items = [], []
            for pairs in ([(2, 5), (1, 3), (1, 3)], [(1, 0), (0, 4)], [(3, 2)]):
                view = rng.integers(0, 256, src.page_bytes, dtype=np.uint8).tobytes()
                leases.append(SimpleNamespace(view=memoryview(view)))
                items.append((None, None, src, dst, pairs))
                ops.gather_rows(view, reference, src, dst, pairs).wait()
            plan = _plan(leases, items, size, 1 << 20)
            self.assertEqual(plan.payload, 5 * sum(s.length for s in src.segments))
            self.assertIsNone(_plan(leases, items, size, plan.wire_bytes - 1))
            packed = np.full(plan.wire_bytes, 0xaf, dtype=np.uint8)
            plan.pack(packed)
            self.assertTrue((packed[plan.payload:plan.plan_offset] == 0).all())
            runs = packed[plan.plan_offset:].view(np.int64).reshape(-1, 3)
            np.testing.assert_array_equal(runs, plan.runs)
            actual = np.full(size, 197, dtype=np.uint8)
            ops._host_copy(packed[:plan.payload], actual, runs)
            np.testing.assert_array_equal(actual, reference)

    @unittest.skipUnless(torch.cuda.is_available(), "CUDA hardware required")
    def test_actual_cuda_payload_and_optional_scatter(self):
        store = fixture_store(128)
        refs = [store.put("a", b"abcd"), store.put("b", b"EFGH")]
        layout = RowLayout.linear(4, 1)
        stream = torch.cuda.Stream()
        for last in (2, 5):
            with (patch.dict(os.environ, HISPARSE_PACK_READS="1", HISPARSE_BATCH_ACQUIRE="1",
                             HISPARSE_STAGING_BYTES="4096", HISPARSE_PACK_MAX_COPIES="0",
                             HISPARSE_PACK_REUSE_BYTES="0"), torch.cuda.stream(stream)):
                dst = torch.full((10,), 201, dtype=torch.uint8, device="cuda")
                view = dst[1:9]
                transfer = PageTransfer(store, mapped=False, profile=True)
                transfer.gather_batch([(refs[0], view, layout, layout, [(1, last)]),
                                       (refs[1], view, layout, layout, [(2, 1)])], stream=stream)
                expected = [201] * 10
                expected[last + 1], expected[2] = ord("b"), ord("G")
                self.assertEqual(dst.cpu().tolist(), expected)
                supported = last == 2 or hasattr(ops._native(), "hisparse_copy_device")
                self.assertEqual(transfer.stats().get("read_pack_batches", 0), int(supported))
                self.assertEqual(store.window_used, 0)


class _Buffer:
    is_cuda = True
    device = "cuda:0"

    def __init__(self, data, trace):
        self.data, self.trace = data, trace

    def __len__(self):
        return len(self.data)

    def numel(self):
        return len(self.data)

    def data_ptr(self):
        return self.data.ctypes.data

    def numpy(self):
        return self.data

    def narrow(self, axis, start, length):
        return _Buffer(self.data[start:start + length], self.trace)

    def copy_(self, source, *, non_blocking):
        assert non_blocking
        self.trace.append("h2d")
        self.data[:] = source.data


class _HostBuffer(_Buffer):
    device = torch.device("cpu")
    dtype = torch.uint8
    ndim = 1

    def is_contiguous(self):
        return True

    def is_pinned(self):
        return True


class TestStagedPack(unittest.TestCase):
    def setUp(self):
        self.store = fixture_store(128)
        self.refs = [self.store.put(str(i), data) for i, data in enumerate((b"abcd", b"EFGH", b"ijkl"))]
        self.layout = RowLayout.linear(4, 1)
        self.trace = []
        self.buffer = _Buffer(np.full(10, ord("."), np.uint8), self.trace)
        self.stream = SimpleNamespace(device=self.buffer.device, cuda_stream=17, synchronize=Mock())
        self.event = Mock()
        self.event.record.side_effect = lambda stream: self.trace.append("record")
        self.event.synchronize.side_effect = lambda: self.trace.append("wait")
        self.quota = ops._PinnedBudget(256)
        self.holds = []
        self.scatter_status = 0
        self.native = SimpleNamespace(hisparse_copy_device=self.scatter, hisparse_copy_host=self.copy_host)
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch.dict(os.environ, HISPARSE_PACK_READS="1", HISPARSE_BATCH_ACQUIRE="1",
                                       HISPARSE_STAGING_BYTES="4096", HISPARSE_PACK_MAX_COPIES="0",
                                       HISPARSE_PACK_REUSE_BYTES="0"))
        original = ops._bytes
        stack.enter_context(patch.object(ops, "_tensor", lambda x: isinstance(x, _Buffer)))
        stack.enter_context(patch.object(ops, "_bytes", lambda x, writable:
                                         x if isinstance(x, _Buffer) else original(x, writable)))
        stack.enter_context(patch.object(ops, "_native", lambda: self.native))
        stack.enter_context(patch.object(ops, "_pinned_quota", self.quota))
        stack.enter_context(patch.object(ops, "_quarantined", self.holds))
        stack.enter_context(patch.object(bridge, "_quarantined", self.holds))
        stack.enter_context(patch.object(torch.cuda, "stream", lambda _: nullcontext()))
        stack.enter_context(patch.object(torch.cuda, "device", lambda _: nullcontext()))
        stack.enter_context(patch.object(torch.cuda, "is_current_stream_capturing", return_value=False))
        stack.enter_context(patch.object(torch.cuda, "Event", return_value=self.event))
        stack.enter_context(patch.object(torch, "empty", lambda n, **kw: _Buffer(np.empty(n, np.uint8), self.trace)))
        stack.enter_context(patch.object(torch, "empty_like", lambda x, **kw: _Buffer(np.empty_like(x.data), self.trace)))
        self.scalar = stack.enter_context(patch.object(bridge, "gather_rows", side_effect=self.copy_scalar))
        self.transfer = PageTransfer(self.store, mapped=False, profile=True)

    @staticmethod
    def copy_scalar(src, dst, src_layout, dst_layout, pairs, **kwargs):
        return ops.gather_rows(src, dst.data, src_layout, dst_layout, pairs)

    @staticmethod
    def copy_host(src, src_size, dst, dst_size, plan, count):
        entries = (ctypes.c_int64 * (3 * count)).from_address(plan)
        for i in range(0, 3 * count, 3):
            a, b, length = entries[i:i + 3]
            assert 0 <= a <= src_size - length and 0 <= b <= dst_size - length
            ctypes.memmove(dst + b, src + a, length)
        return 0

    def scatter(self, src, dst, plan, count, stream):
        self.assertEqual(stream, self.stream.cuda_stream)
        self.assertEqual(plan % 8, 0)
        self.assertEqual(plan - src, 8)
        self.assertEqual(count, 3)
        self.trace.append("scatter")
        if self.scatter_status:
            return self.scatter_status
        return self.copy_host(src, plan - src, dst, len(self.buffer), plan, count)

    def items(self, targets=(3, 1, 2)):
        return [(ref, self.buffer, self.layout, self.layout, [(i, t)]) for i, (ref, t)
                in enumerate(zip(self.refs, targets))]

    def test_contiguous_runs_share_one_h2d_and_fence_and_account_once(self):
        self.transfer.gather_batch(self.items(), stream=self.stream)
        self.assertEqual(bytes(self.buffer.data), b".Fka......")
        self.assertEqual(self.trace, ["h2d", "record", "wait"])
        self.assertEqual((self.quota.peak, self.quota.used, self.store.window_used), (3, 0, 0))
        stats = self.transfer.stats()
        for key in ("read_pages", "read_staging_pages", "read_selected_bytes", "read_pack_selected_bytes",
                    "read_pack_pages", "read_pack_h2d_bytes"):
            self.assertEqual(stats[key], 3)
        self.assertEqual(stats["read_object_bytes"], 12)
        for key in ("read_pack_batches", "read_pack_fences"):
            self.assertEqual(stats[key], 1)
        self.assertEqual(stats["read_pack_scatter_batches"], 0)
        for key in ("read_pack_cpu_ns", "read_pack_prepare_ns", "acquire_ns", "gather_submit_ns",
                    "gather_drain_release_ns"):
            self.assertGreater(stats[key], 0)
        self.scalar.assert_not_called()

    def test_sparse_runs_embed_aligned_descriptors_in_one_h2d(self):
        self.transfer.gather_batch(self.items((6, 1, 4)), stream=self.stream)
        self.assertEqual(bytes(self.buffer.data), b".F..k.a...")
        self.assertEqual(self.trace, ["h2d", "scatter", "record", "wait"])
        self.assertEqual((self.quota.peak, self.quota.used, self.store.window_used), (80, 0, 0))
        self.assertEqual(self.transfer.stats()["read_pack_h2d_bytes"], 80)
        self.assertEqual(self.transfer.stats()["read_pack_scatter_batches"], 1)
        self.assertEqual(self.transfer.stats()["read_selected_bytes"], 3)
        self.scalar.assert_not_called()

    def test_fallback_preserves_last_writer_and_original_lease_order(self):
        for case in ("quota", "limit", "overlap", "different", "disabled", "mapped", "missing_scatter"):
            with self.subTest(case=case), ExitStack() as stack:
                self.buffer.data.fill(ord("."))
                items = self.items()
                if case == "quota":
                    self.quota.reserve(255, 0)
                    stack.callback(self.quota.release, 255)
                elif case == "limit":
                    stack.enter_context(patch.dict(os.environ, HISPARSE_STAGING_BYTES="2"))
                elif case == "overlap":
                    items = self.items((2, 2, 2))
                elif case == "different":
                    items[-1] = (items[-1][0], self.buffer.narrow(0, 0, 10), *items[-1][2:])
                elif case == "disabled":
                    stack.enter_context(patch.dict(os.environ, HISPARSE_PACK_READS="0"))
                elif case == "missing_scatter":
                    items = self.items((6, 1, 4))
                    stack.enter_context(patch.object(self, "native", None))
                t = PageTransfer(self.store, mapped=case == "mapped", profile=True)
                self.scalar.reset_mock()
                t.gather_batch(items, stream=self.stream)
                self.assertEqual(self.scalar.call_count, 3)
                self.assertEqual(self.store.window_used, 0)
                self.assertFalse(self.trace)
                self.assertEqual([call.args[4] for call in self.scalar.call_args_list], [item[4] for item in items])
                expected = {"overlap": b"..k.......", "missing_scatter": b".F..k.a..."}.get(case, b".Fka......")
                self.assertEqual(bytes(self.buffer.data), expected)
                stats = t.stats()
                self.assertNotIn("read_pack_batches", stats)
                reason = {"limit": "payload", "different": "destinations", "missing_scatter": "no_scatter"}.get(case, case)
                if case not in ("mapped", "disabled"):
                    self.assertEqual(stats["read_pack_fallback_" + reason], 1)
                    self.assertEqual(stats["read_pack_fallback_batches"], 1)
                    self.assertGreater(stats["read_pack_reject_ns"], 0)

    def test_compact_fallback_preserves_sparse_destinations(self):
        from hisparse_onload import ReadPolicy, sparse_reads
        from hisparse_onload.testing import load_test_sdk
        from .sparse_layouts import _IntervalKV

        self.enterContext(patch.object(sparse_reads, "_bytes", ops._bytes))
        store = load_test_sdk().HiSparseStore(_IntervalKV(), 128, integrity_mode="standard")
        refs = [store.put(str(i), payload) for i, payload in enumerate((b"abcd", b"EFGH", b"ijkl"))]
        for reason in ("descriptors", "overlap", "no_scatter", "quota", "oom"):
            with self.subTest(reason=reason), ExitStack() as stack:
                self.buffer.data.fill(ord("."))
                self.scalar.reset_mock()
                targets = (6, 1, 1) if reason == "overlap" else (6, 1, 4)
                if reason == "descriptors":
                    stack.enter_context(patch.dict(os.environ, HISPARSE_STAGING_BYTES="16"))
                elif reason == "no_scatter":
                    stack.enter_context(patch.object(self, "native", None))
                elif reason == "quota":
                    self.quota.reserve(255, 0)
                    stack.callback(self.quota.release, 255)
                elif reason == "oom":
                    if not hasattr(torch, "OutOfMemoryError"):
                        continue
                    stack.enter_context(patch.object(torch, "empty", side_effect=torch.OutOfMemoryError()))
                tx = PageTransfer(store, mapped=False, profile=True, read_policy=ReadPolicy("exact"))
                items = [(ref, self.buffer, self.layout, self.layout, [(i, targets[i])])
                         for i, ref in enumerate(refs)]
                tx.gather_batch(items, stream=self.stream)
                self.assertEqual(tx.stats()["read_pack_fallback_" + reason], 1)
                self.assertEqual(self.scalar.call_count, 3)
                self.assertEqual(store.window_used, 0)
                self.assertEqual(bytes(self.buffer.data), b".k....a..." if reason == "overlap" else b".F..k.a...")
                self.assertFalse(self.trace)

    def test_cache_admission_in_request_order_drains_after_failure(self):
        def admit(store, ref, source):
            self.trace.append(("admit", bytes(source)))
            if ref == self.refs[1]:
                raise ValueError("admission failed")

        self.transfer.host_cache = SimpleNamespace(admit=admit)
        with self.assertRaisesRegex(ValueError, "admission failed"):
            self.transfer._gather_chunk(self.items(), self.stream, None, admissions=set(self.refs))
        self.assertEqual(self.trace, ["h2d", "record", ("admit", b"abcd"), ("admit", b"EFGH"), "wait"])
        self.assertEqual((self.store.window_used, self.quota.used), (0, 0))
        self.scalar.assert_not_called()

    def test_cold_read_publishes_full_pages_to_actual_host_cache(self):
        cache = HostPageCache(32, pin_memory=False)
        self.addCleanup(cache.close)
        transfer = PageTransfer(self.store, host_cache=cache, admission_hits=1, mapped=False, profile=True)
        transfer.gather_batch(self.items(), stream=self.stream)
        self.assertEqual(self.trace, ["h2d", "record", "wait"])
        for ref, expected in zip(self.refs, (b"abcd", b"EFGH", b"ijkl")):
            lease = cache.try_acquire(self.store, ref)
            try:
                self.assertEqual(bytes(lease.view), expected)
            finally:
                lease.release()
        stats = transfer.stats()
        self.assertGreater(stats["host_cache_admission_ns"], 0)
        self.assertEqual(stats["host_cache_miss_pages"], 3)
        self.assertEqual(self.store.window_used, 0)
        self.scalar.assert_not_called()

    def test_unprofiled_pack_uses_no_counters(self):
        transfer = PageTransfer(self.store, mapped=False, profile=False)
        transfer.gather_batch(self.items(), stream=self.stream)
        self.assertEqual(bytes(self.buffer.data), b".Fka......")
        self.assertEqual(transfer.stats(), {})
        self.assertEqual((self.store.window_used, self.quota.used), (0, 0))

    @unittest.skipUnless(hasattr(torch, "OutOfMemoryError"), "typed allocator errors require recent torch")
    def test_pre_submission_allocator_pressure_can_retry_each_page(self):
        with patch.object(torch, "empty", side_effect=torch.OutOfMemoryError("pinned pressure")):
            self.transfer.gather_batch(self.items(), stream=self.stream)
        self.assertFalse(self.trace)
        self.assertEqual(self.scalar.call_count, 3)
        self.assertEqual(self.transfer.stats()["read_pack_fallback_batches"], 1)
        self.assertEqual(self.transfer.stats()["read_pack_fallback_oom"], 1)
        self.assertEqual((self.store.window_used, self.quota.used), (0, 0))

    def test_bad_plan_or_local_pack_failure_releases_before_dma(self):
        with self.assertRaises(ValueError):
            self.transfer.gather_batch(self.items((1, 2, 10)), stream=self.stream)
        with patch.object(ops, "_host_copy", side_effect=BufferError("pack failed")), self.assertRaises(BufferError):
            self.transfer.gather_batch(self.items(), stream=self.stream)
        self.assertEqual((self.store.window_used, self.quota.used), (0, 0))
        self.assertFalse(self.trace)
        self.scalar.assert_not_called()

    def test_scatter_error_drains_without_second_submission(self):
        self.scatter_status = 8
        with self.assertRaisesRegex(RuntimeError, "scatter launch failed"):
            self.transfer.gather_batch(self.items((6, 1, 4)), stream=self.stream)
        self.assertEqual(self.trace, ["h2d", "scatter"])
        self.stream.synchronize.assert_called_once()
        self.assertEqual((self.store.window_used, self.quota.used), (0, 0))
        self.scalar.assert_not_called()

    def test_unknown_submission_or_completion_holds_every_lease_and_pinned_charge(self):
        for during_submit in (False, True):
            with self.subTest(during_submit=during_submit):
                self.trace.clear()
                self.holds.clear()
                if during_submit:
                    self.event.record.side_effect = RuntimeError("record failed")
                    self.stream.synchronize.side_effect = RuntimeError("stream lost")
                else:
                    self.event.synchronize.side_effect = RuntimeError("event lost")
                with self.assertRaises(DrainError):
                    self.transfer.gather_batch(self.items(), stream=self.stream)
                self.assertEqual(self.trace.count("h2d"), 1)
                self.assertEqual((self.store.window_used, self.quota.used), (12, 3))
                self.assertEqual(len(self.holds), 2)
                self.assertEqual(len(self.holds[-1]), 3)
                self.scalar.assert_not_called()
                for lease in self.holds.pop():
                    lease.release()
                self.quota.release(3)

    def test_unconfirmed_release_status_is_quarantined(self):
        lease = SimpleNamespace(release=Mock(return_value=False))
        with self.assertRaises(DrainError):
            self.transfer._release_read(lease)
        lease.release.assert_called_once_with()
        self.assertEqual(self.holds, [lease])

    def test_release_failure_attempts_every_sibling_once(self):
        leases = [SimpleNamespace(view=memoryview(b"abcd"), release=Mock(return_value=None)) for _ in self.refs]
        leases[1].release.side_effect = RuntimeError("unpin failed")
        with (patch.object(self.store, "acquire_reads", return_value=leases), self.assertRaises(DrainError)):
            self.transfer.gather_batch(self.items(), stream=self.stream)
        for lease in leases:
            lease.release.assert_called_once_with()
        self.assertEqual(self.quota.used, 0)
        self.assertEqual(self.holds, [leases[1]])
        self.scalar.assert_not_called()

    def test_empty_unsupported_and_descriptor_limit_rejections_are_separate(self):
        items = self.items()
        items[1] = (*items[1][:4], [])
        self.transfer.gather_batch(items, stream=self.stream)
        with patch.dict(os.environ, HISPARSE_STAGING_BYTES="3"):
            self.transfer.gather_batch(self.items((6, 1, 4)), stream=self.stream)
        dst = self.buffer.data
        self.transfer.gather_batch([(r, dst, *t) for r, _, *t in self.items()], stream=self.stream)
        stats = self.transfer.stats()
        self.assertEqual(stats["read_pack_fallback_batches"], 3)
        self.assertEqual(stats["read_pack_fallback_non_cuda"], 1)
        self.assertEqual(stats["read_pack_fallback_empty"], 1)
        self.assertEqual(stats["read_pack_fallback_descriptors"], 1)
        self.assertEqual((self.store.window_used, self.quota.used), (0, 0))

    @patch.dict(os.environ, HISPARSE_PACK_MAX_COPIES="3", HISPARSE_STAGING_BYTES="3")
    def test_bounded_segmentation_requires_only_the_payload_and_one_fence(self):
        self.native = None
        self.transfer.gather_batch(self.items((6, 1, 4)), stream=self.stream)
        self.assertEqual(bytes(self.buffer.data), b".F..k.a...")
        self.assertEqual(self.trace, ["h2d", "h2d", "h2d", "record", "wait"])
        stats = self.transfer.stats()
        self.assertEqual(stats["read_pack_scatter_missing_batches"], 1)
        self.assertEqual(stats["read_pack_segmented_batches"], 1)
        self.assertEqual(stats["read_pack_fences"], 1)
        self.assertEqual(stats["read_pack_runs"], 3)
        self.assertEqual(stats["read_pack_runs_3_4_batches"], 1)
        self.assertEqual(stats["read_pack_h2d_calls"], 3)
        self.assertEqual(stats["read_pack_h2d_bytes"], 3)
        self.assertEqual(stats["read_pack_planned_bytes"], 3)
        self.assertGreater(stats["read_pack_wait_ns"], 0)
        self.assertEqual((self.quota.peak, self.quota.used, self.store.window_used), (3, 0, 0))
        self.scalar.assert_not_called()
        with patch.dict(os.environ, HISPARSE_PACK_MAX_COPIES="2", HISPARSE_STAGING_BYTES="256"):
            self.transfer.gather_batch(self.items((6, 1, 4)), stream=self.stream)
        self.assertEqual(self.scalar.call_count, 3)
        self.assertEqual(self.transfer.stats()["read_pack_fallback_no_scatter"], 1)

    @patch.dict(os.environ, HISPARSE_PACK_MAX_COPIES="3", HISPARSE_PACK_REUSE_BYTES="64")
    def test_segment_failure_after_first_copy_never_reissues_or_recycles(self):
        original = _Buffer.copy_

        def fail_second(dst, src, non_blocking):
            if self.trace:
                raise RuntimeError("second copy rejected")
            original(dst, src, non_blocking=non_blocking)

        with patch.object(_Buffer, "copy_", fail_second), self.assertRaisesRegex(RuntimeError, "second copy"):
            self.transfer.gather_batch(self.items((6, 1, 4)), stream=self.stream)
        self.assertEqual(self.trace, ["h2d"])
        self.stream.synchronize.assert_called_once()
        self.assertEqual((self.quota.used, self.quota.idle_bytes, self.store.window_used), (0, 0, 0))
        self.scalar.assert_not_called()

    @patch.dict(os.environ, HISPARSE_PACK_REUSE_BYTES="128")
    def test_scratch_reuses_only_after_fence_and_for_matching_stream_and_target(self):
        for i in range(2):
            self.buffer.data.fill(ord("."))
            self.transfer.gather_batch(self.items((6, 1, 4)), stream=self.stream)
            self.assertEqual(bytes(self.buffer.data), b".F..k.a...")
        other = SimpleNamespace(device=self.buffer.device, cuda_stream=22)
        self.transfer.gather_batch(self.items(), stream=other)
        self.transfer.gather_batch(self.items(), stream=self.stream)
        self.buffer.data.fill(ord("."))
        self.transfer.gather_batch(self.items((1, 2)), stream=self.stream)
        self.assertEqual(bytes(self.buffer.data), b".aF.......")
        self.assertEqual(self.transfer.stats()["read_pack_reuse_hits"], 2)
        self.assertEqual(self.transfer.stats()["read_pack_reuse_misses"], 3)
        self.assertEqual(torch.cuda.Event.call_count, 3)
        self.assertEqual(ops.pinned_budget_stats()["idle_pack_bytes"], 86)
        self.assertEqual(ops.pinned_budget_stats()["reserved_bytes"], 0)
        self.assertEqual(ops.clear_pack_cache(), 3)
        self.assertEqual(ops.pinned_budget_stats()["idle_pack_bytes"], 0)

    @patch.dict(os.environ, HISPARSE_PACK_REUSE_BYTES="128")
    def test_old_path_can_reclaim_every_idle_byte_under_pressure(self):
        self.transfer.gather_batch(self.items((6, 1, 4)), stream=self.stream)
        self.assertEqual(self.quota.idle_bytes, 80)
        charge, mapped = self.quota.reserve(240, 256)
        self.assertTrue(mapped)
        self.assertEqual((charge, self.quota.used, self.quota.idle_bytes), (256, 256, 0))
        self.quota.release(charge)
        self.transfer.gather_batch(self.items((6, 1, 4)), stream=self.stream)
        self.assertEqual(self.transfer.stats()["read_pack_reuse_misses"], 2)
        self.assertEqual(self.quota.peak, 256)

    @patch.dict(os.environ, HISPARSE_PACK_REUSE_BYTES="128")
    def test_failed_event_keeps_reused_slot_quarantined(self):
        self.transfer.gather_batch(self.items(), stream=self.stream)
        self.event.synchronize.side_effect = RuntimeError("lost completion")
        with self.assertRaises(DrainError):
            self.transfer.gather_batch(self.items(), stream=self.stream)
        self.assertEqual((self.quota.used, self.quota.idle_bytes, self.store.window_used), (3, 0, 12))
        self.assertEqual(ops.clear_pack_cache(), 0)
        self.assertEqual(self.quota.used, 3)
        self.assertEqual(len(self.holds), 2)
        for lease in self.holds.pop():
            lease.release()

    def test_outstanding_stream_slots_cannot_alias_and_close_barrier_retires_them(self):
        items = self.items()
        leases = self.store.acquire_reads(self.refs)
        self.addCleanup(lambda: [lease.release() for lease in leases])
        plan = _plan(leases, items, len(self.buffer), 64)
        counters = {}
        first = _submit(plan, self.buffer, self.stream, None, counters, 32)
        second = _submit(plan, self.buffer, self.stream, None, counters, 32)
        self.assertIsNot(first._buffers[-1], second._buffers[-1])
        self.assertEqual((self.quota.used, self.quota.idle_bytes), (6, 0))
        first.wait()
        self.assertEqual((self.quota.used, self.quota.idle_bytes), (3, 3))
        self.assertEqual(ops.clear_pack_cache(), 1)
        second.wait()
        second.wait()
        self.assertEqual((self.quota.used, self.quota.idle_bytes), (0, 0))

    def test_bad_options_fail_before_submission(self):
        for name, value in (("HISPARSE_PACK_REUSE_BYTES", "-1"), ("HISPARSE_PACK_MAX_COPIES", "65")):
            with patch.dict(os.environ, {name: value}), self.assertRaisesRegex(ValueError, "invalid packed"):
                self.transfer.gather_batch(self.items(), stream=self.stream)
        self.assertEqual((self.quota.used, self.quota.idle_bytes, self.store.window_used), (0, 0, 0))
        self.assertFalse(self.trace)

    @patch.dict(os.environ, HISPARSE_REUSE_EVENTS="1")
    def test_cache_hit_batch_prepares_one_view_and_retires_only_confirmed_events(self):
        a = _HostBuffer(np.array([12, 13, 14, 15], np.uint8), self.trace)
        b = _HostBuffer(np.array([62, 63, 64, 65], np.uint8), self.trace)
        items = [(src, self.buffer, self.layout, self.layout, [(i, i + 3)]) for i, src in enumerate((a, b))]
        with patch.object(ops, "_bytes", wraps=ops._bytes) as view:
            first = ops.gather_cached_batch(items, stream=self.stream)
            view.assert_called_once_with(self.buffer, True)
        self.assertEqual(self.buffer.data[3:5].tolist(), [12, 63])
        self.assertEqual(self.trace, ["h2d", "h2d", "record"])
        self.assertEqual(ops.pinned_budget_stats()["idle_event_slots"], 0)
        first.wait()
        self.assertEqual(ops.pinned_budget_stats()["idle_event_slots"], 1)
        second = ops.gather_cached_batch(items, stream=self.stream)
        self.assertIs(first._event, None)
        self.assertIs(second._event, self.event)
        self.assertEqual(ops.pinned_budget_stats()["event_reuse_hits"], 1)
        self.event.synchronize.side_effect = RuntimeError("event lost")
        with self.assertRaises(DrainError):
            second.wait()
        self.assertEqual(ops.pinned_budget_stats()["idle_event_slots"], 0)
        self.assertEqual(len(self.holds), 1)

    @patch.dict(os.environ, HISPARSE_REUSE_EVENTS="1")
    def test_single_span_device_write_publishes_only_after_wait_then_reuses_event_for_read(self):
        dst = np.full(8, 127, np.uint8)
        self.buffer.data[4:6] = (42, 43)
        spans = np.array([[4, 1, 2]], np.int64)
        ticket = ops._cuda_chunk(self.buffer, dst, spans, self.stream, mapped=False, device_src=True)
        self.assertEqual(dst[1:3].tolist(), [127, 127])
        ticket.wait()
        self.assertEqual(dst.tolist(), [127, 42, 43, 127, 127, 127, 127, 127])
        spans[:] = (1, 7, 2)
        ops._cuda_chunk(dst, self.buffer, spans, self.stream, mapped=False, device_src=False).wait()
        self.assertEqual(self.buffer.data[7:9].tolist(), [42, 43])
        self.assertEqual(torch.cuda.Event.call_count, 1)
        self.assertEqual(ops.pinned_budget_stats()["event_reuse_misses"], 1)
        self.assertEqual(ops.pinned_budget_stats()["event_reuse_hits"], 1)

    @patch.dict(os.environ, HISPARSE_REUSE_EVENTS="1")
    def test_event_pool_isolated_by_device_stream_and_inflight_ownership(self):
        def checkout(device="cuda:0", stream=1, cleanup=None):
            event, release = ops._completion_event(SimpleNamespace(device=device, cuda_stream=stream), cleanup)
            return ops.Completion(event, release=release)

        with patch.object(torch.cuda, "Event", side_effect=lambda **kw: Mock()) as factory:
            a, b = checkout(), checkout()
            self.assertIsNot(a._event, b._event)
            first = a._event
            a.wait()
            checkout(device="cuda:1").wait()
            checkout(stream=2).wait()
            c = checkout()
            self.assertIs(c._event, first)
            self.assertEqual(factory.call_count, 4)
            ops.clear_pack_cache()
            b.wait()
            c.wait()
            self.assertEqual(ops.pinned_budget_stats()["idle_event_slots"], 0)
            with self.assertRaisesRegex(DrainError, "unmap failed"):
                checkout(cleanup=Mock(side_effect=DrainError("unmap failed"))).wait()
            self.assertEqual(ops.pinned_budget_stats()["idle_event_slots"], 0)
            for i in range(96):
                checkout(stream=i).wait()
            self.assertEqual(ops.pinned_budget_stats()["idle_event_slots"], 64)
