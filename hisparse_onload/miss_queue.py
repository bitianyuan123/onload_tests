"""Bounded GPU-to-host miss records, with speculative tags invalidated on any failed fill."""
from collections import Counter
import ctypes as ct
from time import perf_counter_ns

import torch

from . import ops
from .stream_signal import StreamSignal


def _alias(lib, buf):
    get = lib.hisparse_queue_alias
    get.argtypes, get.restype = [ct.c_void_p, ct.POINTER(ct.c_void_p)], ct.c_int
    pointer = ct.c_void_p()
    if get(buf.data_ptr(), ct.byref(pointer)) or not pointer.value:
        raise RuntimeError("CUDA cannot map the miss queue")
    return pointer.value


class MissQueue:
    """One ordered producer/consumer. Call complete only after all destinations are ready."""

    def __init__(self, device, *, slots, layers, hot_rows, width):
        if (any(type(n) is not int or not 0 < n < 2**31 for n in (slots, layers, hot_rows, width))
                or width > 65536):
            raise ValueError("invalid miss queue shape")
        self.device = torch.device(device)
        self.layers, self.slots, self.hot, self.width = layers, slots, hot_rows, width
        self.pitch = ((width + 16) // 16) * 16
        self.pending = self.failed = False
        self.counts = Counter()
        cuda = self.device.type == "cuda"
        self.tags = torch.full((slots, layers, hot_rows), -1, device=device, dtype=torch.int32)
        self.out = torch.empty((slots, self.pitch, 2), dtype=torch.int32, pin_memory=cuda)
        self.bounds = torch.empty((slots, 2), dtype=torch.int32, pin_memory=cuda)
        self.host = self.out.numpy()
        self.stream = None
        if cuda:
            self.device = self.tags.device
            self.stream = torch.cuda.current_stream(self.device)
            self.claims = torch.full((slots, hot_rows), 2**31-1, dtype=torch.int32, device=device)
            lib = ops._native()
            if not hasattr(lib, "hisparse_queue_misses"):
                raise RuntimeError("rebuild the R9 CUDA copy library with the miss queue")
            self.launch = lib.hisparse_queue_misses
            self.launch.argtypes = [ct.c_void_p]*5 + [ct.c_int]*6 + [ct.c_void_p]
            self.launch.restype = ct.c_int
            with torch.cuda.device(self.device):
                self.signal = StreamSignal.configured(_alias, lib)
                self.event = self.signal or torch.cuda.Event()
                self.header, self.mail = _alias(lib, self.bounds), _alias(lib, self.out)

    def _check(self):
        if self.failed or self.pending:
            raise RuntimeError("miss queue failed or previous fill not confirmed")
        if self.stream is not None and torch.cuda.current_stream(self.device) != self.stream:
            raise RuntimeError("miss queue stream changed")

    def reset_slot(self, slot):
        self._check()
        if type(slot) is not int or not 0 <= slot < self.slots:
            raise ValueError("invalid request slot")
        self.tags[slot].fill_(-1)

    def _cpu(self, plan, layer, bindings):
        for i, (request, limit) in enumerate(bindings):
            tags = self.tags[request, layer].numpy()
            seen = {}
            count = 0
            for row, target in plan[i].tolist():
                if not 0 <= row < limit or not 0 <= target < self.hot or seen.setdefault(target, row) != row:
                    raise ValueError("invalid or conflicting device miss plan")
                if tags[target] != row:
                    tags[target] = row
                    count += 1
                    self.host[i, count] = row, target
            self.host[i, 0] = count, 0

    def validate(self, plan, layer, bindings):
        self._check()
        b = len(bindings)
        if (type(layer) is not int or not 0 <= layer < self.layers or not 0 < b <= self.slots
                or plan.dtype != torch.int32 or plan.device != self.device or plan.ndim != 3
                or plan.shape[0] != b or not 0 < plan.shape[1] <= self.width or plan.shape[2] != 2
                or not plan.is_contiguous() or plan.data_ptr() % 8 or plan.is_neg()
                or any(type(i) is not int or type(n) is not int or not 0 <= i < self.slots or not 0 < n < 2**31
                       for i, n in bindings) or len({i for i, _ in bindings}) != b):
            raise ValueError("invalid miss queue plan or duplicate binding")
        protected = (self.tags, self.out, self.bounds) if self.stream is None else (self.tags, self.claims)
        if any(t.data_ptr() < plan.data_ptr()+plan.nbytes and plan.data_ptr() < t.data_ptr()+t.nbytes
               for t in protected):
            raise ValueError("device plan overlaps queue buffers")
        if self.stream is not None:
            with torch.cuda.device(self.device):
                if torch.cuda.is_current_stream_capturing():
                    raise RuntimeError("host miss consumption requires eager execution")

    def produce(self, plan, layer, bindings, *, upload=None, group=None):
        """plan[B,K,2] = logical row, HBM slot. Bindings give request slot and exclusive row limit."""
        self.validate(plan, layer, bindings)
        b = len(bindings)
        self.pending = True
        try:
            if upload is not None:
                submitted = perf_counter_ns()
                plan.copy_(upload, non_blocking=True)
                self.counts.update(replay_input_bytes=plan.nbytes,
                                   replay_submit_ns=perf_counter_ns()-submitted)
            start = perf_counter_ns()
            if self.stream is None:
                self._cpu(plan, layer, bindings)
            else:
                self.bounds.numpy()[:b] = bindings
                with torch.cuda.device(self.device):
                    if self.launch(plan.data_ptr(), self.header, self.tags.data_ptr(), self.claims.data_ptr(),
                                   self.mail, self.layers, layer, self.hot, b, plan.shape[1], self.pitch,
                                   self.stream.cuda_stream):
                        raise RuntimeError("miss compaction launch failed")
                    self.event.record(self.stream)
                    submitted = perf_counter_ns()
                    if self.signal:
                        self.signal.wait(self.counts)
                    else:
                        self.event.synchronize()
                    self.counts["ready_wait_ns"] += perf_counter_ns()-submitted
            ready = perf_counter_ns()
            if group is not None:
                from _hisparse_read_plan import split_batch
                compact, n, empty = split_batch(self.host[:b], self.pitch, plan.shape[1], self.hot, *group)
                self.counts.update(native_batches=1, native_groups=b-empty)
            else:
                compact = []
                for i in range(b):
                    count, error = map(int, self.host[i, 0])
                    if error or not 0 <= count <= min(plan.shape[1], self.hot):
                        raise ValueError("invalid or conflicting device miss plan")
                    compact.append(self.host[i, 1:count+1])
                n = sum(map(len, compact))
                empty = sum(not len(rows) for rows in compact)
            self.counts.update(batches=1, requests=b, input_rows=b * plan.shape[1], miss_rows=n,
                               record_bytes=8*(b+n), empty=empty,
                               produce_ns=ready-start, decode_records_ns=perf_counter_ns()-ready)
            return compact
        except BaseException:
            self.failed = True
            if self.stream is not None:
                try:
                    self.stream.synchronize()
                except BaseException as drain:
                    ops._quarantined.append((self, plan, upload))
                    raise ops.DrainError("miss queue drain failed") from drain
            raise

    def complete(self, ok):
        if not self.pending or self.failed:
            raise RuntimeError("no pending miss plan")
        self.pending, self.failed = False, ok is not True
