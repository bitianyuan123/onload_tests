"""Batch D2H into a private slab, including non-default stream completion and final seal."""

import os
import unittest
from contextlib import ExitStack
from unittest.mock import patch

import numpy as np

from hisparse_onload import PageTransfer, RowLayout, ops
from hisparse_onload.async_seal import DeferredSeals
from hisparse_onload.tail_batch import write_tail_batch
from hisparse_onload.testing import fixture_store


@patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="1048576", HISPARSE_TAIL_BATCH="1",
            HISPARSE_TAIL_BOUNDARIES="1", HISPARSE_TAIL_SLAB_PAGES="16", HISPARSE_TAIL_PINNED="1",
            HISPARSE_PACK_REUSE_BYTES="4096", HISPARSE_ASYNC_SEAL_DEPTH="16",
            HISPARSE_SEAL_BATCH="4", HISPARSE_SEAL_BORROW="1")
class PinnedTailTest(unittest.TestCase):
    batch, rows, width = 9, 64, 656

    def _exercise(self, tx, stream, pinned):
        n, rows, width = self.batch, self.rows, self.width
        layout, target = RowLayout.linear(n, width), RowLayout.linear(rows, width)
        rng = np.random.default_rng(2027)
        expected = np.empty((n, rows, width), dtype=np.uint8)
        with ExitStack() as stack:
            owners = [tx.store.private_request() for _ in range(n)]
            for owner in owners:
                stack.callback(owner.close)
            writers = [tx.for_store(owner.store) for owner in owners]
            tails = [None] * n
            for step in range(rows):
                data = rng.integers(256, size=(n, width), dtype=np.uint8)
                source = data
                if stream is not None:
                    import torch

                    source = torch.from_numpy(data).to(device=stream.device).flatten()
                order = list(range(n)) if step % 2 == 0 else list(reversed(range(n)))
                src = rng.permutation(n).tolist()
                mask = (1 << step) - 1
                updates = [(tails[i], writers[i], mask, step, src[i]) for i in order]
                if step in (0, rows - 1):
                    self.assertIsNone(write_tail_batch(tx, source, layout, target, updates, stream))
                refs = write_tail_batch(tx, source, layout, target, updates, stream, boundaries=True)
                self.assertIsNotNone(refs)
                for i, tail in zip(order, refs, strict=True):
                    self.assertEqual(tail.slab_page, i)
                    self.assertEqual(tail.mask, (1 << (step + 1)) - 1)
                    self.assertEqual(tail.complete, step == rows - 1)
                    expected[i, step] = data[src[i]]
                    self.assertEqual(bytes(tail.data[step * width:(step + 1) * width]), data[src[i]].tobytes())
                    tails[i] = tail
                if stream is not None:
                    source.zero_()
                if step == 0:
                    overwrites = [(tails[i], writers[i], 1, 0, i) for i in order]
                    self.assertIsNone(write_tail_batch(tx, source, layout, target, overwrites, stream, boundaries=True))
                    self.assertEqual(isinstance(tails[0].data.obj, np.ndarray), pinned)

            receipts = []
            queue = DeferredSeals()
            try:
                queue.submit_many([(tail, str(i), receipts.append) for i, tail in enumerate(tails)])
                queue.drain()
            finally:
                queue.close()
            self.assertEqual((queue.held, queue.pending, len(receipts)), (0, 0, n))
            for ref in receipts:
                i = int(ref.op_id)
                with owners[i].store.acquire_read(ref) as lease:
                    self.assertEqual(bytes(lease.view), expected[i].tobytes())
            self.assertCountEqual([r.op_id for r in receipts], [str(i) for i in range(n)])

    def _run(self, stream=None, *, limited=False):
        quota = ops._PinnedBudget(64 << 10 if limited else 2 << 20)
        pinned = stream is not None and not limited
        with patch.object(ops, "_pinned_quota", quota):
            tx = PageTransfer(fixture_store(4 << 20), profile=True)
            self._exercise(tx, stream, pinned)
            stats = tx.stats()
            self.assertEqual(stats["write_tail_slab_rows"], self.batch * self.rows)
            self.assertEqual(stats["write_tail_pinned_rows"], self.batch * self.rows if pinned else 0)
            self.assertEqual(stats["write_tail_new_pages"], self.batch)
            self.assertEqual(stats["write_tail_full_pages"], self.batch)
            self.assertEqual(stats["seal_confirmed"], self.batch)
            self.assertEqual((tx.tail_pool.used, tx.store.window_used, quota.used), (0, 0, 0))
            ops.clear_pack_cache()
            self.assertEqual(quota.idle_bytes, 0)

    def test_cpu_slab_fallback_and_seal(self):
        self._run()

    def test_cuda_pinned_and_quota_fallback(self):
        try:
            import torch
        except ImportError:
            torch = None
        if torch is None or not torch.cuda.is_available():
            if os.getenv("HISPARSE_REQUIRE_PINNED_TEST") == "1":
                self.fail("requires CUDA and PyTorch")
            self.skipTest("requires CUDA and PyTorch")
        if not callable(getattr(ops._native(), "hisparse_write_pinned", None)):
            if os.getenv("HISPARSE_REQUIRE_PINNED_TEST") == "1":
                self.fail("build with HISPARSE_WITH_CUDA=ON and set HISPARSE_OPS_LIBRARY")
            self.skipTest("requires the pinned D2H kernel")
        stream = torch.cuda.Stream()
        with torch.cuda.stream(stream), torch.inference_mode():
            for limited in (False, True):
                with self.subTest(limited=limited):
                    self._run(stream, limited=limited)


if __name__ == "__main__":
    unittest.main()
