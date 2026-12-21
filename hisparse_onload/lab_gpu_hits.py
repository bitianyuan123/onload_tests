"""Stream-private C4 directory for the Lab single-request, immutable-history replay."""

import ctypes
from time import perf_counter_ns

import numpy as np

from . import ops
from .lab_ranges import C4


class ReferenceIndex:
    """CPU oracle for the GPU partition, never consulted by the CUDA path."""

    def __init__(self, capacity):
        self.owners = [-1] * capacity
        self.index, self.cursor = {}, 0

    def split(self, pairs, mail):
        if (len(pairs) > 512 or any(not 0 <= s < 4096 or not 0 <= d < 512 for s, d in pairs)
                or len({s for s, _ in pairs}) != len(pairs) or len({d for _, d in pairs}) != len(pairs)):
            raise ValueError("invalid or overlapping history plan")
        hits = [(self.index[s], d) for s, d in pairs if s in self.index]
        cold = [(s, d) for s, d in pairs if s not in self.index]
        for i, (s, d) in enumerate(cold):
            slot = -1
            if i >= len(cold) - len(self.owners):
                slot = self.cursor
                self.cursor = (slot + 1) % len(self.owners)
                self.index.pop(self.owners[slot], None)
                self.owners[slot] = s
                self.index[s] = slot
            mail[1 + 2*i], mail[2 + 2*i] = (s << 16) | d, slot
        mail[0] = (len(hits) << 16) | len(cold)
        return hits


class GpuHits:
    def __init__(self, direct, source, work, resolver, budget):
        import torch

        if (direct.pipeline != "sync" or direct.policy != "exact" or direct.row_cache
                or getattr(direct.consumer, "mapped", False) or source.pages.keys() != set(range(1, 65))):
            raise ValueError("GPU directory requires one exact, synchronous C4 session")
        self.scope = tuple((p, p.ref) for p in (source.pages[i] for i in range(1, 65)))
        self.check_scope(source)
        if any(ref not in direct.bindings or p.transfer.store is not direct.bindings[ref][0]
               for p, ref in self.scope):
            raise ValueError("unleased GPU directory")
        slab = direct.session.slab
        pages = budget // C4.page_bytes
        self.scratch = slab.numel() - pages * C4.page_bytes
        if (not 1 <= pages < 64 or self.scratch < 513 * (584 + 48) or self.scratch % 8
                or slab.is_cuda or slab.dtype != torch.uint8 or not slab.is_contiguous()):
            raise ValueError("need whole C4 pages and non-overlapping scatter scratch in one slab")
        self.capacity = 64 * pages
        self.cache = slab[self.scratch:]
        self.work, self.pending, self.failed = work, 0, False
        self.cuda = work.hot.is_cuda
        self.buffer = torch.empty(1025, dtype=torch.int32, pin_memory=self.cuda)
        self.mail = self.buffer.numpy()
        self.ptr = self.cache.data_ptr()
        self.copy = None
        lib = ops._native()
        self.refill = getattr(lib, "hisparse_lab_refill", None)
        ptr, size = ctypes.c_void_p, ctypes.c_size_t
        if not self.refill:
            raise RuntimeError("rebuild HISPARSE_OPS_LIBRARY for C4 cache refill")
        self.refill.argtypes = [ptr, size, ptr, size, ptr, size, ptr, size]
        if self.cuda:
            if not work.bound or not self.cache.is_pinned():
                raise ValueError("CUDA directory requires a pinned slab and native V4 resolver")
            self.partition = lib.hisparse_lab_partition
            self.partition.argtypes = [ptr] * 7 + [ctypes.c_int, ptr, ptr]
            lib.hisparse_lab_mailbox.argtypes = [ptr, ctypes.POINTER(ptr)]
            alias = ptr()
            with torch.cuda.device(work.hot.device):
                if lib.hisparse_lab_mailbox(self.buffer.data_ptr(), ctypes.byref(alias)) or not alias:
                    raise RuntimeError("cannot map CUDA status buffer")
                self.stream = torch.cuda.current_stream()
                self.ready = torch.cuda.Event()
                self.state = torch.full((4096 + self.capacity + 1,), -1, device=work.hot.device, dtype=torch.int32)
                self.state[-1].zero_()
                plan = {k: torch.empty_like(v) for k, v in work.plan.items()}
                self.args = [p[k].data_ptr() for p in (work.plan, plan) for k in ("sources", "targets", "counts")]
                self.args.extend((self.state.data_ptr(), self.capacity, alias, self.stream.cuda_stream))
                self.copy = resolver.native.bind(block_size=960, plan=plan, **dict(work.bound.tensors, host=self.cache))
        else:
            self.oracle = ReferenceIndex(self.capacity)
        direct.gpu_hits = self

    def check_scope(self, source):
        if any(source.pages.get(i) is not p or p.ref is not ref or p.users < 1 or
               p.valid != (1 << 64) - 1 for i, (p, ref) in enumerate(self.scope, 1)):
            raise ValueError("GPU directory outlived its immutable page generation")

    def split(self, pairs, metrics, trace=None):
        if self.pending or self.failed:
            raise RuntimeError("incomplete C4 refill")
        self.failed = True
        start = perf_counter_ns()
        if self.cuda:
            import torch

            if torch.cuda.current_stream(self.work.hot.device) != self.stream or self.partition(*self.args):
                raise RuntimeError("wrong stream or failed C4 partition")
            self.ready.record(self.stream)
            launched = perf_counter_ns()
            self.copy.copy()
            posted = perf_counter_ns()
            self.ready.synchronize()
        else:
            hits = self.oracle.split(pairs, self.mail)
            launched = perf_counter_ns()
            if hits:
                ops.gather_rows(memoryview(self.cache.numpy()), self.work.hot, C4, C4, hits, mapped=False).wait()
            posted = perf_counter_ns()
        ready = perf_counter_ns()
        count, self.pending = divmod(int(self.mail[0]), 65536)
        if count < 0 or count + self.pending > 512:
            raise ValueError("invalid GPU history selection")
        cold = [(x >> 16, x & 65535) for x in self.mail[1:1 + 2*self.pending:2].tolist()] if self.pending else []
        exported = perf_counter_ns()
        if trace is not None:
            trace.extend((("gpu_lookup_submit", start, launched), ("gpu_native_submit", launched, posted),
                          ("gpu_wait_notice", posted, ready), ("gpu_miss_export", ready, exported)))
        metrics.update(gpu_hit_rows=count, gpu_miss_rows=self.pending, gpu_status_calls=1,
                       gpu_notice_calls=int(bool(self.pending)), gpu_plan_bytes=4 + 8*self.pending,
                       gpu_lookup_submit_ns=launched-start, gpu_native_submit_ns=posted-launched,
                       gpu_wait_notice_ns=ready-posted, gpu_miss_export_ns=exported-ready)
        self.failed = False
        return cold

    def install(self, source, plan, counters):
        if not self.pending or self.failed:
            raise RuntimeError("unexpected C4 refill")
        self.failed = True
        start = perf_counter_ns()
        spans = np.ascontiguousarray(plan.scatter, dtype=np.int64)
        if spans.shape != (len(spans), 3) or source.numel() != plan.payload:
            raise ValueError("invalid C4 payload")
        copied = self.refill(source.data_ptr(), plan.payload, self.ptr, self.capacity, spans.ctypes.data,
                             len(spans), self.mail.ctypes.data + 4, self.pending)
        if copied != min(self.capacity, self.pending):
            raise ValueError("incomplete C4 cache fill")
        end = perf_counter_ns()
        counters.update(gpu_refill_rows=copied, gpu_refill_ns=end-start)
        self.pending, self.failed = 0, False
        return start, end

    def close(self):
        if self.cuda:
            try:
                self.stream.synchronize()
            except BaseException as exc:
                ops._quarantined.append(self)
                raise ops.DrainError("native hit consumer still owns pinned rows") from exc
            self.copy.binding.close()
        self.failed = True
        self.scope = ()
