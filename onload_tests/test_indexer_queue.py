from concurrent.futures import ThreadPoolExecutor
from unittest import TestCase, skipUnless

import torch

from hisparse_onload.indexer_queue import IndexerQueue


class IndexerQueueTests(TestCase):
    def exercise(self, device):
        q = IndexerQueue(device, 4, 16)
        src = torch.tensor([[2**35, 19, 33, -1], [97, 6, -1, 7], [4, 9, 3, 7]], device=device)[:, :3]
        dst = torch.tensor([[3, 4, 5], [6, 7, 0], [1, 2, 3]], device=device, dtype=torch.int32)
        count = torch.tensor([2, 0, 1], dtype=torch.int32, device=device)
        slots = torch.tensor([1, -1, 0], device=device)
        states = torch.tensor([10, 21], device=device, dtype=torch.int32)
        for impl in (q.unpack, None):
            q.unpack = impl
            q.submit(src, dst, count, slots=slots, states=states)
            with self.assertRaises(RuntimeError):
                q.submit(src, dst, count)
            self.assertEqual(q.take(), [(21, 2**35, 3), (21, 19, 4), (10, 4, 1)])
            self.assertEqual(q.pairs(src.int(), dst, count), [[(0, 3), (19, 4)], [], [(4, 1)]])
            with self.assertRaises(IndexError):
                q.export(src, dst, count+1, slots=slots, states=states)
            with self.assertRaises(ValueError):
                q.pairs(src, dst, count+2)
            self.assertEqual(q.export(src, dst, count*0), [])
        self.assertEqual(q.counts["miss_rows"], 12)
        self.assertEqual(q.counts["record_bytes"], 16*(12+18))

    def test_cpu_and_slot_lifetime(self):
        self.exercise("cpu")
        q = IndexerQueue("cpu", 2, 3)
        with ThreadPoolExecutor(1) as pool, self.assertRaisesRegex(RuntimeError, "owner"):
            pool.submit(q.take).result()

    @skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_cuda_indexer(self):
        self.exercise("cuda")

    def test_signal_ready_stale_and_invalid_word(self):
        try:
            from _hisparse_indexer import wait_signal
        except ImportError:
            self.skipTest("needs native queue")
        import numpy as np
        word = np.array([0xffffffff], dtype=np.uint32)
        self.assertEqual(wait_signal(word, 0xffffffff, 128, 500), (1, 0))
        with self.assertRaises(TimeoutError):
            wait_signal(word, 1, 8, 100)
        for values in ((word, 0, 128, 500), (b"x", 1, 128, 500), (word, 1, 0, 500)):
            with self.assertRaises(ValueError):
                wait_signal(*values)

    @skipUnless(torch.cuda.is_available(), "requires CUDA stream memory operations")
    def test_cuda_signal(self):
        import os
        from unittest.mock import patch
        with patch.dict(os.environ, HISPARSE_MISS_SIGNAL="2048"):
            self.exercise("cuda")
