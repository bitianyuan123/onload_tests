"""Export only the selected pairs produced by a framework residency resolver."""
from collections import Counter
import ctypes as ct
from threading import get_ident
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


class IndexerQueue:
    def __init__(self, device, max_batch, width):
        if any(type(n) is not int or not 0 < n < 2**31 for n in (max_batch, width)) or width > 65536:
            raise ValueError("invalid indexer capacity")
        self.device = torch.device(device)
        self.width, self.max_batch = width, max_batch
        self.pitch = (width + 8) // 8 * 8
        self.counts = Counter()
        self.pending = None
        self.failed = False
        self.owner = get_ident()
        self.mail = torch.empty((max_batch, self.pitch, 2), dtype=torch.int64,
                                device="cpu", pin_memory=self.device.type == "cuda")
        self.view = self.mail.numpy()
        if self.device.type == "cuda":
            with torch.cuda.device(self.device):
                self.device = torch.device("cuda", torch.cuda.current_device())
                lib = ops._native()
                self.alias = _alias(lib, self.mail)
                self.signal = StreamSignal.configured(_alias, lib)
                self.event = self.signal or torch.cuda.Event()
                self.launch = lib.hisparse_export_index
                self.launch.argtypes = [ct.c_void_p]*6 + [ct.c_int]*5 + [ct.c_longlong]*2 + [ct.c_void_p]
                self.launch.restype = ct.c_int
        elif self.device.type != "cpu":
            raise ValueError("expected CPU reference or CUDA indexer")
        try:
            from _hisparse_indexer import index_rows
            self.unpack = index_rows
        except ImportError:
            self.unpack = None

    def _validate(self, src, dst, counts, slots, states):
        for tensor in (src, dst, counts, slots, states):
            if tensor is not None and (tensor.device != self.device or tensor.layout != torch.strided
                                       or tensor.dtype not in (torch.int32, torch.int64) or tensor.is_neg()):
                raise ValueError("incompatible indexer tensor")
        if (src.ndim != 2 or dst.shape != src.shape or dst.dtype != torch.int32
                or counts.shape != (src.size(0),) or counts.dtype != torch.int32 or not counts.is_contiguous()
                or not 0 < src.size(0) <= self.max_batch or not 0 < src.size(1) <= self.width
                or any(t.stride(1) != 1 or t.size(0) > 1 and t.stride(0) < t.size(1) for t in (src, dst))
                or slots is not None and (slots.ndim != 1 or slots.numel() < src.size(0) or not slots.is_contiguous())
                or states is not None and (slots is None or states.ndim != 1 or not states.is_contiguous()
                                           or not 0 < states.numel() < 2**31)):
            raise ValueError("invalid indexer buffer shape or request mapping")

    def submit(self, src, dst, counts, *, slots=None, states=None):
        if get_ident() != self.owner:
            raise RuntimeError("indexer queue changed owner thread")
        if self.failed or self.pending is not None:
            raise RuntimeError("indexer queue is busy or quarantined")
        self._validate(src, dst, counts, slots, states)
        b, k = src.shape
        start = perf_counter_ns()
        if self.device.type == "cpu":
            for i, n in enumerate(counts.tolist()):
                if not 0 <= n <= k:
                    raise ValueError("invalid indexer count")
                slot = int(slots[i]) if slots is not None and n else i
                if states is not None and n:
                    if not 0 <= slot < len(states):
                        raise IndexError("invalid request index")
                    slot = int(states[slot])
                self.view[i, 0] = n, slot
                self.view[i, 1:n+1, 0] = src[i, :n].numpy()
                self.view[i, 1:n+1, 1] = dst[i, :n].numpy()
        else:
            with torch.cuda.device(self.device):
                if torch.cuda.is_current_stream_capturing():
                    raise RuntimeError("host indexer export requires eager execution")
                stream = torch.cuda.current_stream(self.device)
                fields = src, dst, counts, slots, states
                bits = sum(1 << i for i, t in enumerate((src, slots, states)) if t is not None and t.dtype == torch.int64)
                try:
                    rc = self.launch(*(t.data_ptr() if t is not None else None for t in fields), self.alias,
                                     bits, 0 if states is None else states.numel(), b, k, self.pitch,
                                     max(k, src.stride(0)), max(k, dst.stride(0)), stream.cuda_stream)
                    if rc:
                        raise RuntimeError(f"indexer export launch failed ({rc})")
                    self.event.record(stream)
                except BaseException:
                    self.failed = True
                    try:
                        stream.synchronize()
                    except BaseException as exc:
                        ops._quarantined.append((self, fields, stream))
                        raise ops.DrainError("indexer submission not drained") from exc
                    raise
        self.pending = (b, k, src, dst, counts, slots, states)
        self.counts["submit_ns"] += perf_counter_ns() - start

    def take(self, *, grouped=False):
        if get_ident() != self.owner:
            raise RuntimeError("indexer queue changed owner thread")
        if self.failed or self.pending is None:
            raise RuntimeError("no active indexer export")
        b, k = self.pending[:2]
        start = perf_counter_ns()
        if self.device.type == "cuda":
            try:
                if self.signal:
                    self.signal.wait(self.counts)
                else:
                    self.event.synchronize()
            except BaseException as exc:
                self.failed = True
                ops._quarantined.append(self)
                raise ops.DrainError("indexer completion unknown") from exc
        ready = perf_counter_ns()
        self.pending = None
        if self.unpack:
            result, n = self.unpack(self.view[:b], self.pitch, k, grouped)
            self.counts["native_exports"] += 1
        else:
            result, n = [], 0
            for i in range(b):
                count, slot = map(int, self.view[i, 0])
                if count == -2:
                    raise IndexError("invalid request index")
                if not 0 <= count <= k:
                    raise ValueError("invalid indexer count")
                rows = self.view[i, 1:count+1].tolist()
                if grouped:
                    result.append([(src, dst) for src, dst in rows])
                else:
                    result.extend((slot, src, dst) for src, dst in rows)
                n += count
        self.counts.update(batches=1, requests=b, input_rows=b*k, miss_rows=n, record_bytes=16*(b+n),
                           wait_ns=ready-start, unpack_ns=perf_counter_ns()-ready)
        return result

    def export(self, src, dst, counts, *, slots=None, states=None):
        self.submit(src, dst, counts, slots=slots, states=states)
        return self.take()

    def pairs(self, src, dst, counts):
        self.submit(src, dst, counts)
        return self.take(grouped=True)
