from collections import Counter
from contextlib import nullcontext
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

import numpy as np
import torch

from hisparse_onload import PageTransfer, ReadPolicy
from hisparse_onload import ops
from hisparse_onload.joined_staging import StagedScatter
from hisparse_onload.layout import RowLayout
from .r9_private_loopback import setup as private_setup
from .r9_pull_loopback import setup, _C4


class JoinedStagingTests(TestCase):
    def test_two_private_scopes_no_grant_churn_and_retirement(self):
        link, reader = private_setup("staged")
        tx = PageTransfer(reader, read_policy=ReadPolicy("exact"), profile=True)
        owners = [reader.private_request() for _ in range(2)]
        link.peers.update(owner.store._source_scope for owner in owners)
        refs = [owner.put("same", payload) for owner, payload in zip(owners, (b"abcdef", b"ghijkl"))]
        tx.pull.prepare_scoped([(owner.store, ref) for owner, ref in zip(owners, refs)])
        scoped = [tx.for_store(owner.store) for owner in owners]
        dst = bytearray(b"!" * 20)
        layout = RowLayout.linear(3, 2)
        reads = [(scope, str(i), (refs[i], memoryview(dst)[i * 10 + 2:i * 10 + 8],
                                   layout, layout, [(2, 0), (1, 1), (0, 2)])) for i, scope in enumerate(scoped)]
        prepare = link.counters.copy()
        for invalid in ([(scoped[0], "bad", reads[1][2])], [reads[0], (scoped[1], "x", reads[0][2])]):
            with self.assertRaises(PermissionError):
                tx.pull.gather_scoped(tx, invalid, dst, None)
        self.assertEqual(link.counters, prepare)
        for _ in range(2):
            tx.pull.gather_scoped(tx, reads, dst, None)
        self.assertEqual(dst, b"!!efcdab!!!!klijgh!!")
        self.assertEqual(link.counters - prepare, Counter(bind_staged=1))
        stats = tx.stats()
        self.assertEqual(stats["pull_joined_scopes"], 4)
        self.assertEqual(stats["pull_joined_calls"], 2)
        self.assertEqual(stats["pull_staged_batches"], 2)
        self.assertEqual(stats["pull_joined_cpu_scatters"], 2)
        self.assertEqual(stats["pull_joined_staged_bytes"], 24)
        self.assertEqual(stats["read_pull_staged_selected_bytes"], 24)
        self.assertEqual(stats["pull_joined_copy_ns"], stats["pull_copy_ns"])
        tx.pull.discard(owners[0].store)
        owners[0].close()
        with self.assertRaises(PermissionError):
            tx.pull.gather_scoped(tx, reads, dst, None)
        tx.pull.gather_scoped(tx, reads[1:], dst, None)
        tx.close_reads()
        owners[1].close()
        self.assertEqual(link.server.stats()["live_scopes"], 0)
        self.assertFalse(link.kv.objects)

    def test_tiles_split_planes_and_duplicate_selection(self):
        link, tx, refs = setup(objects=3)
        self.addCleanup(tx.close_reads)
        self.addCleanup(tx.retain_read_cache(refs))
        # Odd byte count splits a value, the scale and adjacent source runs.
        tx.pull.staging = np.zeros(583, dtype=np.uint8)
        targets = [bytearray([0xA5]) * _C4.page_bytes for _ in refs]
        pairs = [(11, 2), (12, 3), (11, 5), (62, 63), (0, 0)]
        reads = [(tx, str(i), (ref, targets[i], _C4, _C4, pairs)) for i, ref in enumerate(refs)]
        tx.pull.gather_scoped(tx, reads, None, None)
        for ref, target in zip(refs, targets):
            expected = bytearray([0xA5]) * len(target)
            ops.gather_rows(link.kv.objects[ref.key], expected, _C4, _C4, pairs).wait()
            self.assertEqual(target, expected)
        stats = tx.stats()
        self.assertEqual(stats["pull_selected_bytes"], 15 * 584)
        self.assertEqual(stats["pull_staged_bytes"], 12 * 584)
        self.assertEqual(stats["pull_joined_tiles"], 13)
        self.assertEqual(stats["pull_bind_hits"], 12)
        self.assertEqual(stats["pull_binds"], 1)

    def test_no_dma_for_all_hits_invalid_slices_or_live_row_slots(self):
        link, tx, refs = setup(objects=2)
        self.addCleanup(tx.close_reads)
        self.addCleanup(tx.retain_read_cache(refs))
        dst = bytearray(_C4.page_bytes)

        def entry(i, target, pairs=((1, 1),)):
            return tx, str(i), (refs[i], target, _C4, _C4, pairs)

        tx.pull.gather_scoped(tx, [entry(0, dst, []), entry(1, dst, [])], dst, None)
        valid = entry(0, dst)
        for rows, slab in (([valid, entry(1, dst)], dst), ([valid, entry(1, dst, [(64, 1)])], dst),
                           ([entry(1, dst.copy())], dst), ([entry(0, tx.pull.staging)], None)):
            with self.assertRaises(ValueError):
                tx.pull.gather_scoped(tx, rows, slab, None)
        tx.pull.bind_row_slab(tx.pull.staging)
        with self.assertRaises(BufferError):
            tx.pull.gather_scoped(tx, [valid], dst, None)
        self.assertEqual(link.counters["bind_staged"], 0)
        self.assertNotIn("pull_joined_calls", tx.stats())

    def test_inconsistent_completion_quarantines_without_scatter(self):
        link, tx, refs = setup(objects=1)
        tx.prepare_reads(refs)
        dst = bytearray(_C4.page_bytes)
        entry = tx, "1", (refs[0], dst, _C4, _C4, [(1, 1)])
        with patch.object(ops, "_quarantined", []), patch.object(tx.pull.foreground, "read", return_value=[583]):
            with self.assertRaisesRegex(ops.DrainError, "short joined"):
                tx.pull.gather_scoped(tx, [entry], dst, None)
            self.assertIn(tx.pull, ops._quarantined)
            with self.assertRaises(ops.DrainError):
                tx.pull.gather_scoped(tx, [entry], dst, None)
        self.assertFalse(any(dst))
        self.assertEqual(link.counters["retire"], 0)

    def test_cuda_launch_plan_for_separate_targets_and_reuse_barrier(self):
        scatter = StagedScatter()
        event, stream = Mock(), Mock(cuda_stream=7)
        targets = {k: torch.zeros(256, dtype=torch.uint8) for k in (1, 2)}
        slab = torch.arange(256, dtype=torch.uint8)
        grouped = {key: [(i, 255 - i, 1) for i in range(120)] for key in targets}
        host = torch.zeros((240, 3), dtype=torch.int64)
        device = torch.empty_like(host)
        def resolve(source, alias):
            alias._obj.value = source.value
            return 0

        native = SimpleNamespace(hisparse_scatter_pinned=Mock(return_value=0), hisparse_pinned_alias=Mock(side_effect=resolve))
        stats = Counter()
        with (patch.object(torch.cuda, "device", return_value=nullcontext()),
              patch.object(torch.cuda, "stream", return_value=nullcontext()),
              patch.object(torch.cuda, "is_current_stream_capturing", return_value=False),
              patch.object(ops, "_native", return_value=native),
              patch.object(ops, "_completion_event", return_value=(event, None)),
              patch.object(scatter, "_buffers", return_value=(host, device))):
            scatter._scatter(slab, targets, grouped, "cuda", stream, stats)
            self.assertEqual(stats["joined_cuda_kernels"], 1)
            self.assertEqual(stats["joined_descriptor_bytes"], 240 * 24)
            native.hisparse_scatter_pinned.assert_called_once()
            event.synchronize.assert_called_once()
            for i, dst in enumerate(targets.values()):
                self.assertEqual(device[i * 120:(i + 1) * 120].tolist(),
                                 [[j, dst.data_ptr() + 255 - j, 1] for j in range(120)])
            native.hisparse_scatter_pinned.return_value = 999
            with self.assertRaisesRegex(RuntimeError, "scatter failed"):
                scatter._scatter(slab, targets, grouped, "cuda", stream, stats)
            stream.synchronize.assert_called_once()
            native.hisparse_pinned_alias.assert_called_once()

    def test_native_row_descriptors_remain_async_until_cold_read_returns(self):
        from hisparse_onload import row_io
        device = torch.device("cuda:0")
        stream, targets = Mock(device=device), [Mock(device=device) for _ in range(2)]
        slab = Mock(is_cuda=False)
        slab.is_pinned.return_value = slab.is_contiguous.return_value = True
        outputs = row_io.NativeOutputs(Mock())
        outputs.scatter = StagedScatter()
        spans = np.tile(np.array([[0, 0, 7]], np.int64), (130, 1))
        calls = [(slab, dst, spans) for dst in targets]
        event = Mock()
        counts = Counter(row_hit_bytes=1820, host_cache_submit_ns=1)

        def submit(src, dest, moves, dev, st, stats, strict):
            self.assertIs(src, slab)
            self.assertIs(st, stream)
            self.assertEqual(list(dest.values()), targets)
            self.assertIs(moves[0], spans)
            self.assertTrue(strict)
            stats["joined_cuda_kernels"] += 1
            return ops.Completion(event)

        with patch.object(outputs.scatter, "_submit", side_effect=submit):
            done = row_io._submit_hot(calls, stream, outputs, counts)
        self.assertEqual(counts["row_scatter_cuda_kernels"], 1)
        event.synchronize.assert_not_called()
        row_io.HotScatter.finish((done, 0, 1), counts, 2)
        event.synchronize.assert_called_once()
        with self.assertRaisesRegex(ValueError, "invalid pinned"):
            outputs.scatter.submit_rows(calls + [(Mock(), targets[0], spans)], stream, counts)

    def test_real_cuda_scatter_if_available(self):
        if not torch.cuda.is_available() or not hasattr(ops._native(), "hisparse_scatter_pinned"):
            self.skipTest("requires CUDA and a rebuilt native copy library")
        source = torch.arange(256, dtype=torch.uint8, pin_memory=True)
        targets = {k: torch.empty(256, dtype=torch.uint8, device="cuda") for k in (1, 2)}
        moves = {k: [(i, 255 - i, 1) for i in range(256)] for k in targets}
        scatter = StagedScatter()
        stats = Counter()
        for _ in range(2):
            scatter._scatter(source, targets, moves, targets[1].device, None, stats)
            for dst in targets.values():
                self.assertTrue(torch.equal(source.flip(0), dst.cpu()))
        self.assertEqual(stats["joined_cuda_kernels"], 2)
        self.assertEqual(stats["joined_aliases"], 1)
        side = torch.cuda.Stream()
        copies = [(source, dst, np.asarray(moves[k], np.int64)) for k, dst in targets.items()]
        for dst in targets.values():
            dst.zero_()
        side.wait_stream(torch.cuda.current_stream())
        done = scatter.submit_rows(copies, side, stats)
        done.wait()
        self.assertEqual(done.copied_bytes, 512)
        self.assertEqual(stats["row_scatter_cuda_kernels"], 1)
        for dst in targets.values():
            self.assertTrue(torch.equal(source.flip(0), dst.cpu()))


class JoinedPlannerTests(TestCase):
    def setUp(self):
        try:
            from _hisparse_read_plan import joined_plan
        except ImportError:
            self.skipTest("requires the native joined planner")
        self.planner = joined_plan

    def test_c4_native_and_reference_agree(self):
        from random import Random
        from .r9_join_plan_bench import compare

        rng = Random(547)
        for pages, rows in ((1, 64), (2, 32), (8, 2), (64, 1)):
            self.assertTrue(compare(3, pages, rows, rng, 1, self.planner)["verified"])

    def test_native_offsets_deduplication_bounds_and_tile_fallback(self):
        from hisparse_onload.joined_staging import _prepare
        from hisparse_onload.pull_transport import _location
        from .r9_join_plan_bench import _Ref

        ref, layout = _Ref(0, 8), RowLayout.linear(4, 2)
        slab = bytearray(100)

        def plan(rows, budget=16):
            items = [(ref, memoryview(slab)[27:35], layout, layout, rows)]
            return _prepare(self.planner, items, slab, budget, _location)

        result = plan(np.array([(0, 2), (0, 2), (0, 3)], dtype=np.int32))
        self.assertEqual(result[2:4], (4, 2))
        self.assertEqual(result[4][1], [(ref, 0, 0, 2)])
        self.assertEqual(sorted(result[4][2].tolist()), [[0, 31, 2], [0, 33, 2]])
        self.assertIsNone(plan([(0, 2), (1, 3)], budget=3))
        for bad in ([(-1, 0)], [(0, -1)], [(4, 0)], [(0, 4)], [(0, 1), (1, 1)], [(0, 0, 0)],
                    [(True, 1)], [(1 << 63, 1)], [(1, (1 << 63) - 1)]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                plan(bad)
