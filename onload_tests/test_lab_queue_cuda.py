"""Device protocol tests. CPU success alone is not evidence of PCIe visibility."""

import ctypes as ct
import time
import unittest

import numpy as np

from hisparse_onload import ops


lib = ops._native()
ptr = ct.c_void_p


@unittest.skipUnless(hasattr(lib, "hisparse_lab_queue"), "requires CUDA queue library")
class QueueAbiTest(unittest.TestCase):
    def test_invalid_early_addresses_rejected_before_launch(self):
        for name, types, good, bad in (
            ("queue_post", [ptr, ptr, ct.c_size_t, ptr, ptr],
             [128, 256, 584, 2048, None], ((1, 257), (3, None), (2, 0))),
            ("partition_post", [ptr]*7 + [ct.c_int, ptr, ptr, ptr, ct.c_size_t, ptr],
             [128]*7 + [512, 256, 512, 768, 584, None], ((7, 0), (7, 4097), (9, None), (10, 129), (11, 0))),
            ("queue_finish", [ptr, ptr, ptr, ct.c_size_t, ptr, ptr, ct.c_uint64, ptr],
             [128, 256, 512, 584, 1024, 2048, 100, None], ((1, 129), (2, 1), (4, 2), (6, 0), (0, None))),
        ):
            fn = getattr(lib, "hisparse_lab_" + name)
            fn.argtypes = types
            for index, value in bad:
                args = good.copy()
                args[index] = value
                self.assertEqual(fn(*args), -1)

    def test_invalid_addresses_rejected_before_launch(self):
        queue = lib.hisparse_lab_queue
        queue.argtypes = [ptr, ptr, ptr, ct.c_size_t, ptr, ptr, ct.c_uint64, ptr]
        for index, value in ((1, 129), (2, 1), (4, 2), (6, 0), (0, None), (5, None), (3, 0)):
            args = [128, 256, 512, 584, 1024, 2048, 100, None]
            args[index] = value
            self.assertEqual(queue(*args), -1)


@unittest.skipUnless(hasattr(lib, "hisparse_lab_queue"), "requires CUDA queue library")
class CudaQueueTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import torch

        if not torch.cuda.is_available():
            raise unittest.SkipTest("no GPU")
        cls.torch = torch
        lib.hisparse_lab_mailbox.argtypes = [ptr, ct.POINTER(ptr)]
        lib.hisparse_lab_partition_queued.argtypes = [ptr]*7 + [ct.c_int, ptr, ptr, ptr]
        lib.hisparse_lab_queue.argtypes = [ptr, ptr, ptr, ct.c_size_t, ptr, ptr, ct.c_uint64, ptr]
        lib.hisparse_lab_queue_post.argtypes = [ptr, ptr, ct.c_size_t, ptr, ptr]
        lib.hisparse_lab_partition_post.argtypes = [ptr]*7 + [ct.c_int, ptr, ptr, ptr, ct.c_size_t, ptr]
        lib.hisparse_lab_queue_finish.argtypes = lib.hisparse_lab_queue.argtypes
        lib.hisparse_lab_load.argtypes, lib.hisparse_lab_load.restype = [ptr], ct.c_uint32
        lib.hisparse_lab_ack.argtypes, lib.hisparse_lab_ack.restype = [ptr, ct.c_uint32, ct.c_uint32], None

    def mapped(self, buf):
        alias = ptr()
        self.assertEqual(lib.hisparse_lab_mailbox(buf.data_ptr(), ct.byref(alias)), 0)
        self.assertTrue(alias.value)
        return alias

    def setUp(self):
        torch = self.torch
        self.assertEqual(lib.hisparse_lab_queue_supported(torch.cuda.current_device()), 1)
        raw = torch.zeros(4160 + 31, dtype=torch.int32, pin_memory=True)
        start = (-raw.data_ptr() % 128) // 4
        self.mail = raw[start:start+4160]
        self.words = self.mail.numpy()
        self.scratch = torch.zeros(584*512, dtype=torch.uint8, pin_memory=True)
        self.hot = torch.full((9*37440,), 221, device="cuda", dtype=torch.uint8)
        self.audit = torch.zeros(8, dtype=torch.int32, device="cuda")
        self.plan = torch.empty(1025, dtype=torch.int32, device="cuda")
        self.state = torch.full((4097 + 512,), -1, dtype=torch.int32, device="cuda")
        self.state[-1].zero_()
        self.src, self.dst, self.count, self.slots, self.targets, self.hits = self.io = [
            torch.empty(n, dtype=t, device="cuda") for n, t in
            [(512, torch.int64), (512, torch.int32), (1, torch.int32)] * 2]
        self.src.copy_(torch.arange(512))
        self.dst.copy_(torch.arange(511, -1, -1))
        self.count.fill_(1)
        self.stream = torch.cuda.current_stream()
        self.partition = [v.data_ptr() for v in self.io] + [
            self.state.data_ptr(), 512, self.plan.data_ptr(), self.audit.data_ptr()]
        self.queue = [self.plan.data_ptr(), self.mapped(self.mail), self.mapped(self.scratch),
                      self.scratch.numel(), self.hot.data_ptr(), self.audit.data_ptr()]

    def enqueue(self, timeout=2_000_000_000):
        stream = self.stream.cuda_stream
        self.assertEqual(lib.hisparse_lab_partition_queued(*self.partition, stream), 0)
        self.assertEqual(lib.hisparse_lab_queue(*self.queue, timeout, stream), 0)

    def post(self, fused=True):
        stream = self.stream.cuda_stream
        plan, mail, _, size, _, audit = self.queue
        if fused:
            self.assertEqual(lib.hisparse_lab_partition_post(*self.partition, mail, size, stream), 0)
        else:
            self.assertEqual(lib.hisparse_lab_partition_queued(*self.partition, stream), 0)
            self.assertEqual(lib.hisparse_lab_queue_post(plan, mail, size, audit, stream), 0)

    def finish(self, timeout=2_000_000_000):
        self.assertEqual(lib.hisparse_lab_queue_finish(*self.queue, timeout, self.stream.cuda_stream), 0)

    def wait_word(self, index, seq):
        addr = self.mail.data_ptr() + 4*index
        deadline = time.monotonic() + 4
        while lib.hisparse_lab_load(addr) != seq:
            if time.monotonic() > deadline:
                self.fail(f"no GPU sequence {seq} at {index}")

    def serve(self, seq, n, *, error=0, corrupt=False, early=False):
        addr = self.mail.data_ptr()
        self.wait_word(0, seq)
        if early:
            self.wait_word(2, seq)
        try:
            self.assertEqual(self.words[1], n)
            dst = self.words[64:64+2*n:2] & 65535
            offsets = np.arange(n)*584
            spans = self.words[1088:1088+6*n].reshape(n, 2, 3)
            spans[:, 0, :] = np.column_stack((offsets, dst//64*37440 + dst%64*576, np.full(n, 576)))
            spans[:, 1, :] = np.column_stack((offsets+576, dst//64*37440 + 36864 + dst%64*8, np.full(n, 8)))
            if corrupt:
                spans[-1, 1, 1] = 36864 + 512  # padding
            self.scratch.numpy()[:584*n] = np.arange(n*584, dtype=np.uint8) + seq
        finally:
            lib.hisparse_lab_ack(addr, seq, error)
            self.stream.synchronize()

    def test_graph_cold_hot_mixed(self):
        self.graph_cold_hot_mixed(False)

    def test_early_graph_cold_hot_mixed(self):
        self.graph_cold_hot_mixed(True)

    def graph_cold_hot_mixed(self, early):
        torch = self.torch
        self.count.fill_(512)
        graph = torch.cuda.CUDAGraph()
        self.stream = torch.cuda.Stream()
        with torch.cuda.graph(graph, stream=self.stream):
            if early:
                self.post()
                self.finish()
            else:
                self.enqueue()
        with torch.cuda.stream(self.stream):
            graph.replay()
            self.serve(1, 512, early=early)
            self.assertEqual(self.audit[7].item(), 0)
            self.assertEqual(self.audit[:5].tolist(), [1, 1, 0, 0, 512])
            np.testing.assert_equal(self.words[64:1088:2], np.arange(512)*65536 + np.arange(511, -1, -1))
            np.testing.assert_equal(self.words[65:1088:2], np.arange(512))
            expected = np.full(self.hot.numel(), 221, dtype=np.uint8)
            for src, dst, length in self.words[1088:].reshape(-1, 3):
                expected[dst:dst+length] = self.scratch.numpy()[src:src+length]
            np.testing.assert_equal(self.hot.cpu().numpy(), expected)

            before = self.words.copy()
            graph.replay()
            self.stream.synchronize()
            self.assertEqual(self.audit.tolist(), [1, 1, 0, 512, 0, 0, 0, 0])
            self.assertEqual(self.hits.item(), 512)
            self.assertTrue(torch.equal(self.slots, self.src) and torch.equal(self.targets, self.dst))
            np.testing.assert_equal(self.words, before)

            self.src[0] = 4095
            graph.replay()
            self.serve(2, 1, early=early)
            if early:
                self.assertGreater(self.audit[7].item(), 0)
                self.assertLessEqual(self.audit[7].item(), self.audit[5].item())
            self.assertEqual(self.audit[:5].tolist(), [1, 2, 0, 511, 1])
            self.assertEqual(self.words[64:66].tolist(), [(4095 << 16) | 511, 0])
            self.assertEqual(self.hot[7*37440 + 63*576].item(), 2)

    def mixed_plan(self):
        self.count.fill_(2)
        self.state[0] = self.state[4096] = 0

    def test_credit_after_same_slot_copy(self):
        torch = self.torch
        old = torch.full((584,), 37, dtype=torch.uint8, pin_memory=True)
        taken = torch.empty_like(old, device="cuda")
        self.mixed_plan()
        self.post(fused=False)
        self.stream.synchronize()
        self.assertEqual(self.words[:3].tolist(), [1, 1, 0])
        self.assertEqual(self.words[64:66].tolist(), [(1 << 16) | 510, 0])
        self.assertEqual(self.slots[0].item(), 0)
        taken.copy_(old, non_blocking=True)
        self.finish()
        self.wait_word(2, 1)
        old.numpy().fill(74)
        self.serve(1, 1)
        self.assertTrue((taken == 37).all().item())
        self.assertEqual(self.audit[:5].tolist(), [1, 1, 0, 1, 1])
        self.assertGreater(self.audit[7].item(), 0)

    def test_cold_only_credit_precedes_copy(self):
        self.post()
        self.stream.synchronize()
        self.assertEqual(self.words[:3].tolist(), [1, 1, 1])
        self.serve(1, 1, early=True)
        self.finish()
        self.stream.synchronize()
        self.assertEqual(self.audit[:5].tolist(), [1, 1, 0, 0, 1])
        self.assertEqual(self.audit[7].item(), 0)

    def test_hot_ignores_stale_mailbox(self):
        self.state[0] = self.state[4096] = 0
        self.words[:3] = [29, 72, 3]
        self.words[32] = 17
        before = self.words.copy()
        self.post()
        self.finish()
        self.stream.synchronize()
        self.assertEqual(self.audit.tolist(), [1, 0, 0, 1, 0, 0, 0, 0])
        np.testing.assert_equal(self.words, before)

    def test_mixed_premature_ack_or_read_failure(self):
        for error, code in ((0, 6), (1, 3)):
            with self.subTest(error=error):
                self.state.fill_(-1)
                self.state[-1].zero_()
                self.audit.zero_()
                self.words.fill(0)
                self.mixed_plan()
                self.post()
                self.stream.synchronize()
                self.assertEqual(self.words[2], 0)
                lib.hisparse_lab_ack(self.mail.data_ptr(), 1, error)
                self.finish()
                self.stream.synchronize()
                self.assertEqual(self.audit[:3].tolist(), [0, 1, code])
                self.assertTrue((self.hot == 221).all().item())

    def test_early_timeout_stale_credit_or_double_post(self):
        self.words[2] = 1
        self.post()
        self.finish()
        self.stream.synchronize()
        self.assertEqual(self.audit[:3].tolist(), [0, 0, 6])
        self.assertEqual(self.words[0], 0)
        for duplicate in (True, False):
            with self.subTest(duplicate=duplicate):
                self.state.fill_(-1)
                self.state[-1].zero_()
                self.audit.zero_()
                self.words.fill(0)
                self.mixed_plan()
                self.post()
                self.stream.synchronize()
                if duplicate:
                    self.post()
                self.finish(timeout=1)
                self.stream.synchronize()
                self.assertEqual(self.audit[:3].tolist(), [0, 1, 6 if duplicate else 2])
                lib.hisparse_lab_ack(self.mail.data_ptr(), 1, 0)
                self.post()
                self.finish()
                self.stream.synchronize()
                self.assertEqual(self.audit[:3].tolist(), [0, 1, 6 if duplicate else 2])
                self.assertTrue((self.hot == 221).all().item())

    def test_timeout_poison_prevents_stale_hit(self):
        self.enqueue(timeout=50_000)
        self.stream.synchronize()
        self.assertEqual(self.audit[:3].tolist(), [0, 1, 2])
        lib.hisparse_lab_ack(self.mail.data_ptr(), 1, 0)
        self.enqueue()
        self.stream.synchronize()
        self.assertEqual(self.audit[:3].tolist(), [0, 1, 2])
        self.assertEqual(self.hits.item(), 0)

    def test_unavailable_slot_preserves_tickets(self):
        for req, ack, seq, code in ((0, 1, 0, 6), (1, 0, 0, 6), (0, 0, 0x7fffffff, 5)):
            with self.subTest(code=code, req=req):
                self.state.fill_(-1)
                self.state[-1].zero_()
                self.audit.zero_()
                self.audit[1] = seq
                self.words[0], self.words[32], self.words[64] = req, ack, 1023
                before = self.words.copy()
                self.enqueue()
                self.stream.synchronize()
                self.assertEqual(self.audit[:3].tolist(), [0, seq, code])
                np.testing.assert_equal(self.words, before)

    def test_empty_plan_skips_even_the_occupancy_check(self):
        self.words[32] = 7
        self.count.zero_()
        self.enqueue()
        self.stream.synchronize()
        self.assertEqual(self.audit.tolist(), [1, 0, 0, 0, 0, 0, 0, 0])
        self.assertEqual((self.words[0], self.words[32]), (0, 7))

    def test_invalid_partition_never_publishes(self):
        self.src[0] = 4096
        self.enqueue()
        self.stream.synchronize()
        self.assertEqual(self.audit[:3].tolist(), [0, 0, 1])
        self.assertFalse(self.words.any())

    def test_read_failure_and_bad_scatter_never_write(self):
        for err, code in ((1, 3), (0, 4)):
            with self.subTest(code=code):
                self.state.fill_(-1)
                self.state[-1].zero_()
                self.audit.zero_()
                self.words.fill(0)
                self.enqueue()
                self.serve(1, 1, error=err, corrupt=not err)
                self.assertEqual(self.audit[:3].tolist(), [0, 1, code])
                self.assertTrue((self.hot == 221).all().item())
