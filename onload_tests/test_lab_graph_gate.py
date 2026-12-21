"""CUDA Graph IF checks. Set HISPARSE_OPS_LIBRARY to the CUDA lab build."""
import ctypes as ct
import os
import unittest
from contextlib import ExitStack


def _library():
    path = os.environ.get("HISPARSE_OPS_LIBRARY")
    if not path:
        raise unittest.SkipTest("set HISPARSE_OPS_LIBRARY to a CUDA build")
    lib = ct.CDLL(path)
    if not hasattr(lib, "hisparse_lab_gate_begin"):
        raise unittest.SkipTest("library has no CUDA graph gate")
    ptr = ct.c_void_p
    lib.hisparse_lab_gate_begin.argtypes = [ct.POINTER(ptr), ptr, ptr]
    lib.hisparse_lab_gate_attention.argtypes = [ptr]
    lib.hisparse_lab_gate_end.argtypes = [ptr]
    lib.hisparse_lab_gate_launch.argtypes = [ptr, ptr]
    lib.hisparse_lab_gate_close.argtypes = [ptr]
    return lib


class GateABI(unittest.TestCase):
    def test_invalid_arguments_do_not_start_capture(self):
        lib = _library()
        gate = ct.c_void_p()
        self.assertNotEqual(lib.hisparse_lab_gate_begin(None, None, None), 0)
        for stream, success in ((None, 4), (1, 4), (2, 4), (3, None), (3, 1)):
            self.assertNotEqual(lib.hisparse_lab_gate_begin(ct.byref(gate), stream, success), 0)
            self.assertFalse(gate)
        self.assertNotEqual(lib.hisparse_lab_gate_attention(gate), 0)
        self.assertNotEqual(lib.hisparse_lab_gate_end(gate), 0)
        self.assertNotEqual(lib.hisparse_lab_gate_launch(gate, None), 0)
        self.assertEqual(lib.hisparse_lab_gate_close(gate), 0)


class GateReplay(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = _library()
        try:
            import torch
        except ImportError as exc:
            raise unittest.SkipTest("requires torch with CUDA") from exc
        if not torch.cuda.is_available():
            raise unittest.SkipTest("requires CUDA")
        cls.torch = torch

    def setUp(self):
        self.stream = self.torch.cuda.Stream()
        self.sid = self.stream.cuda_stream
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(self.torch.cuda.stream(self.stream))
        self.success = self.torch.zeros(8, dtype=self.torch.int32, device=self.stream.device)
        self.gate = ct.c_void_p()

    def begin(self):
        rc = self.lib.hisparse_lab_gate_begin(ct.byref(self.gate), self.sid, self.success.data_ptr())
        self.assertEqual(rc, 0)
        self.assertTrue(self.gate)

    def close(self):
        self.assertEqual(self.lib.hisparse_lab_gate_close(self.gate), 0)
        self.gate = ct.c_void_p()
        self.assertFalse(self.torch.cuda.is_current_stream_capturing())

    def replay(self, capture_prefix):
        values = [1, 0, 2, -1, 1, 0, 1]
        step = self.success[:1] if not capture_prefix else self.success[:1].clone()
        flag = self.success[:1]
        self.success[1:].fill_(7)
        counter = self.torch.zeros_like(step)
        snapshots = self.torch.empty(len(values), dtype=counter.dtype, device=counter.device)
        flag.copy_(step)
        counter.add_(1).mul_(2).zero_()
        self.stream.synchronize()
        self.begin()
        try:
            if capture_prefix:
                flag.copy_(step)
            self.assertEqual(self.lib.hisparse_lab_gate_attention(self.gate), 0)
            counter.add_(1).mul_(2)
            self.assertEqual(self.lib.hisparse_lab_gate_end(self.gate), 0)
            self.assertFalse(self.torch.cuda.is_current_stream_capturing())
            for i, value in enumerate(values):
                step.fill_(value)
                self.assertEqual(self.lib.hisparse_lab_gate_launch(self.gate, self.sid), 0)
                snapshots[i:i+1].copy_(counter)
            self.stream.synchronize()
            self.assertEqual(snapshots.tolist(), [2, 2, 2, 2, 6, 6, 14])
            self.assertEqual(self.success.tolist(), [1] + [7] * 7)
        finally:
            self.close()

    def test_replayed_prefix_selects_current_step(self):
        self.replay(capture_prefix=True)

    def test_attention_only_uses_existing_flag(self):
        self.replay(capture_prefix=False)

    def test_queue_timeout_blocks_current_and_subsequent_attention(self):
        if not hasattr(self.lib, "hisparse_lab_queue"):
            self.skipTest("build the CUDA queue and gate together")
        torch = self.torch
        ptr = ct.c_void_p
        self.lib.hisparse_lab_mailbox.argtypes = [ptr, ct.POINTER(ptr)]
        self.lib.hisparse_lab_queue.argtypes = [ptr, ptr, ptr, ct.c_size_t, ptr, ptr, ct.c_uint64, ptr]
        self.assertEqual(self.lib.hisparse_lab_queue_supported(torch.cuda.current_device()), 1)
        mail = torch.zeros(4160 + 31, dtype=torch.int32, pin_memory=True)
        scratch = torch.empty(584, dtype=torch.uint8, pin_memory=True)
        mailbox, staged = ptr(), ptr()
        address = (mail.data_ptr() + 127) & ~127
        self.assertEqual(self.lib.hisparse_lab_mailbox(address, ct.byref(mailbox)), 0)
        self.assertEqual(self.lib.hisparse_lab_mailbox(scratch.data_ptr(), ct.byref(staged)), 0)
        plan = torch.zeros(1025, dtype=torch.int32, device=self.stream.device)
        hot = torch.zeros(8 * 37440, dtype=torch.uint8, device=self.stream.device)
        counter = torch.zeros_like(plan[:1])
        snapshots = torch.empty_like(plan[:3])
        counter.add_(1).zero_()
        self.stream.synchronize()
        self.begin()
        try:
            self.assertEqual(self.lib.hisparse_lab_queue(
                plan.data_ptr(), mailbox, staged, scratch.numel(), hot.data_ptr(),
                self.success.data_ptr(), 100_000, self.sid), 0)
            self.assertEqual(self.lib.hisparse_lab_gate_attention(self.gate), 0)
            counter.add_(1)
            self.assertEqual(self.lib.hisparse_lab_gate_end(self.gate), 0)
            # No issuer. A real miss must time out, even the next hit must stay masked.
            for i, packed in enumerate((1 << 16, 1, 1 << 16)):
                plan[0].fill_(packed)
                self.assertEqual(self.lib.hisparse_lab_gate_launch(self.gate, self.sid), 0)
                snapshots[i:i+1].copy_(counter)
            self.stream.synchronize()
            self.assertEqual(snapshots.tolist(), [1, 1, 1])
            self.assertEqual(self.success[:3].tolist(), [0, 1, 2])
            self.assertEqual(mail[(address - mail.data_ptr()) // 4].item(), 1)
        finally:
            self.close()

    def test_worker_indices_and_sticky_error(self):
        torch = self.torch
        translate = self.lib.hisparse_lab_indices
        translate.argtypes = [ct.c_void_p, ct.c_void_p, ct.c_int, ct.c_void_p, ct.c_void_p, ct.c_uint, ct.c_void_p]
        log = torch.zeros((5, 8), dtype=torch.int32, device="cuda")
        slots = torch.arange(1, 513, dtype=torch.int32, device="cuda")
        physical = torch.zeros_like(slots)
        audit = torch.zeros(8, dtype=torch.int32, device="cuda")
        audit[0] = 1
        args = (audit.data_ptr(), log.data_ptr(), 4, self.sid)
        for base in (0, 64):
            self.assertEqual(translate(slots.data_ptr(), physical.data_ptr(), base, *args), 0)
            self.assertTrue(torch.equal(physical, slots + base))
        saved = physical.clone()
        slots[300] = 513
        self.assertEqual(translate(slots.data_ptr(), physical.data_ptr(), 0, *args), 0)
        self.assertEqual(audit[:3].tolist(), [0, 0, 8])
        self.assertTrue(torch.equal(physical, saved))
        audit[2] = 2
        self.assertEqual(translate(slots.data_ptr(), physical.data_ptr(), 0, *args), 0)
        self.assertEqual(audit[:3].tolist(), [0, 0, 2])
        self.assertEqual(log[:, 0].tolist(), [4, 1, 1, 0, 0])
        self.assertEqual(translate(slots.data_ptr(), physical.data_ptr(), 0, *args), 0)
        self.assertEqual(audit[:3].tolist(), [0, 0, 9])

    def test_close_aborted_capture_and_reuse_stream(self):
        self.begin()
        try:
            self.assertNotEqual(self.lib.hisparse_lab_gate_end(self.gate), 0)
            self.assertNotEqual(self.lib.hisparse_lab_gate_launch(self.gate, self.sid), 0)
        finally:
            self.close()
        self.begin()
        try:
            self.assertEqual(self.lib.hisparse_lab_gate_attention(self.gate), 0)
        finally:
            self.close()
        self.begin()
        try:
            self.assertEqual(self.lib.hisparse_lab_gate_attention(self.gate), 0)
            self.assertNotEqual(self.lib.hisparse_lab_gate_end(self.gate), 0)
            self.assertNotEqual(self.lib.hisparse_lab_gate_launch(self.gate, self.sid), 0)
        finally:
            self.close()
        self.replay(capture_prefix=True)
