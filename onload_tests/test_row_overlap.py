from collections import Counter
from contextlib import nullcontext
from time import perf_counter_ns
from types import SimpleNamespace
from unittest import TestCase, skipUnless
from unittest.mock import Mock, patch

import torch

from hisparse_onload import RowLayout, ops, row_io
from .r9_pull_loopback import _C4, direct_mock
from .test_row_cache import cached, check, zeros


class RowOverlapTest(TestCase):
    def setUp(self):
        self.enterContext(direct_mock())
        self.enterContext(patch("hisparse_onload.row_cache.allocate_slab", side_effect=zeros))
        self.enterContext(patch.object(ops, "_quarantined", []))

    def test_opt_in_requires_hybrid_and_known_granule(self):
        for direct, value in ((False, 128), (True, -1), (True, 12), (True, True)):
            with self.subTest(value=value), self.assertRaises(ValueError):
                cached(direct, overlap_granule_bytes=value)
        link, tx, [a, b], release = cached(True, overlap_granule_bytes=128)
        rows = [(a, [(1, 0)])]
        for _ in range(2):
            check(tx, link, rows)
            tx.row_cache.wait_prefetch()
        stats = check(tx, link, rows + [(b, [(2, 1)])])
        self.assertEqual(stats["row_overlap_cpu_skips"], 1)
        self.assertNotIn("row_overlap_batches", stats)
        release()
        tx.close_reads()

    def test_shared_scale_granule_and_aliased_views(self):
        layout = _C4
        target = SimpleNamespace(data_ptr=lambda: 0x400000)
        outputs = [(None, target, layout, None, 584)]
        self.assertFalse(row_io._separate_granules({1}, {1: [(0, 0)], 2: [(0, 2)]}, outputs, 128))
        self.assertTrue(row_io._separate_granules({1}, {1: [(0, 0)], 2: [(0, 16)]}, outputs, 128))
        other = SimpleNamespace(data_ptr=lambda: 0x400000 + 576)
        linear = RowLayout.linear(1, 576)
        outputs = [(None, t, linear, None, 576) for t in (target, other)]
        self.assertFalse(row_io._separate_granules({1}, {1: [(0, 0)], 2: [(1, 0)]}, outputs, 128))
        self.assertTrue(row_io._separate_granules({1}, {1: [(0, 0)], 2: [(1, 0)]}, outputs, 64))

    def test_consumer_fence_reuse_and_capture(self):
        caller = SimpleNamespace(device=1)
        side = Mock(device=1)
        dst = SimpleNamespace(device=1, is_cuda=True, data_ptr=lambda: 0)
        overlap = row_io.HotScatter(128)
        outputs = [(None, dst, _C4, _C4, 584)]
        counts = Counter(row_hit_bytes=584)
        args = (object(), {1: 2}, {1: [(0, 0)], 2: [(0, 16)]}, outputs, caller, counts)
        done = Mock(copied_bytes=584, mapped_stats={})
        with (patch.object(ops, "_tensor", return_value=True),
              patch.object(torch.cuda, "stream", return_value=nullcontext()),
              patch.object(torch.cuda, "is_current_stream_capturing", return_value=False) as capture,
              patch.object(torch.cuda, "Stream", return_value=side) as create,
              patch.object(ops, "gather_cached_batch", return_value=done) as post):
            for _ in range(2):
                ticket = overlap.submit(*args)
                self.assertIs(post.call_args.kwargs["stream"], side)
                self.assertEqual(post.call_args.args[0][0][-1], [(2, 0)])
                overlap.finish(ticket, counts, perf_counter_ns())
            self.assertEqual(done.wait.call_count, 2)
            create.assert_called_once_with(device=1)
            self.assertEqual(side.wait_stream.call_count, 2)
            side.wait_stream.assert_called_with(caller)
            capture.return_value = True
            with self.assertRaisesRegex(RuntimeError, "eager"):
                overlap.submit(*args)
            args[2][2] = [(0, 1)]
            self.assertIsNone(overlap.submit(*args))
            self.assertEqual(counts["row_overlap_conflicts"], 1)
            self.assertEqual(post.call_count, 2)

    def _mixed(self, *, owner=False, cold_error=None, hot_error=None, short=False):
        link, tx, (a, b), release = cached(True, overlap_granule_bytes=128)
        rows = [(a, [(1, 0)])]
        for _ in range(2):
            check(tx, link, rows)
            tx.row_cache.wait_prefetch()
        log = []
        gather = tx.pull.gather

        def cold(items, stream, request_id):
            log.append("cold")
            self.assertEqual(items[0][-1], [(2, 16)])
            if cold_error:
                raise cold_error
            gather(tx, items, stream, request_id)

        def submit(slab, hits, consumers, outputs, stream, counts):
            log.append("hot")
            def wait():
                log.append("wait")
                if hot_error:
                    raise hot_error
                row_io.scatter(slab, hits, consumers, outputs, stream)
            done = SimpleNamespace(wait=wait, copied_bytes=583 if short else 584)
            return done, perf_counter_ns(), perf_counter_ns()

        tx.pull_foreground = not owner
        with (patch.object(tx.row_cache.overlap, "submit", side_effect=submit),
              patch.object(tx, "_owner_gather", side_effect=cold),
              patch.object(tx.pull, "gather", side_effect=lambda _, *args: cold(*args))):
            if short or hot_error or isinstance(cold_error, ops.DrainError):
                with self.assertRaises(ops.DrainError):
                    check(tx, link, rows + [(b, [(2, 16)])])
                self.assertTrue(tx.row_cache.unsafe)
                with self.assertRaises(ops.DrainError):
                    release()
                self.assertFalse(link.counters["retire"])
            else:
                if cold_error:
                    with self.assertRaisesRegex(type(cold_error), str(cold_error)):
                        check(tx, link, rows + [(b, [(2, 16)])])
                else:
                    stats = check(tx, link, rows + [(b, [(2, 16)])])
                    self.assertEqual(stats["row_overlap_batches"], 1)
                    self.assertEqual(stats["pull_gpu_bytes"], 3 * 584)
                    self.assertGreaterEqual(stats["row_overlap_wall_ns"], stats["row_overlap_cold_ns"])
                release()
                tx.close_reads()
        self.assertEqual(log, ["hot", "cold", "wait"])

    def test_read_and_write_join(self):
        self._mixed()
        self._mixed(owner=True)

    def test_always_wait_and_quarantine_unknown_writers(self):
        self._mixed(cold_error=ValueError("refused"))
        self._mixed(cold_error=ops.DrainError("unknown"))
        self._mixed(hot_error=TimeoutError())
        self._mixed(cold_error=ops.DrainError("unknown"), hot_error=TimeoutError())
        self._mixed(short=True)

    @skipUnless(torch.cuda.is_available(), "needs CUDA")
    def test_pinned_gather_side_stream_with_active_nondefault_consumer(self):
        stream = torch.cuda.Stream()
        width = 576
        layout = RowLayout.linear(1, width)
        slab = torch.full((width,), 7, dtype=torch.uint8, pin_memory=True)
        with torch.cuda.stream(stream):
            dst = torch.full((4 * width,), 255, dtype=torch.uint8, device="cuda")
        outputs = [(None, dst, layout, layout, width)]
        counts = Counter(row_hit_bytes=width)
        overlap = row_io.HotScatter(128)
        ticket = overlap.submit(slab, {1: 0}, {1: [(0, 0)], 2: [(0, 2)]}, outputs, stream, counts)
        with torch.cuda.stream(stream):
            dst[2*width:3*width].fill_(9)
        stream.synchronize()
        overlap.finish(ticket, counts, perf_counter_ns())
        self.assertEqual(dst.cpu().tolist(), [7]*width + [255]*width + [9]*width + [255]*width)
