"""CPU side of a single-stream C4 miss queue. No CUDA calls on this thread."""

from threading import Lock, get_ident
from time import perf_counter_ns

import numpy as np

from . import lab_ranges
from .lab_ranges import C4


class ColdService:
    def __init__(self, direct, gpu_hits):
        if (direct.gpu_hits is not gpu_hits or direct.pending or direct.policy != "exact"
                or direct.pipeline != "sync" or direct.row_cache or gpu_hits.pending or gpu_hits.failed
                or len(gpu_hits.scope) != 64):
            raise ValueError("miss queue requires an idle immutable C4 history")
        self.session, self.gpu = direct.session, gpu_hits
        self.bindings = direct.bindings
        self.history = tuple((page, ref, self.bindings[ref]) for page, ref in gpu_hits.scope)
        for block in range(1, 65):
            self._binding(block)
        extension = getattr(lab_ranges, "_extension", None)
        self.miss_plan = getattr(extension, "miss_plan", None)
        if not hasattr(extension, "worker_plan"):
            raise RuntimeError("rebuild HISPARSE_WITH_LAB_PLAN for queued C4 reads")
        self.lock = Lock()
        self.started = self.stopped = self.pending = False
        self.owner = get_ident()
        self.before_fill = None
        self.stages = None
        self.session.detach_read_issuer()

    def start_issuer(self):
        with self.lock:
            if self.started or self.stopped or self.session.thread is not None:
                raise RuntimeError("issuer already assigned or closed")
            self.session.thread = get_ident()
            self.started = True

    def cancel(self):
        with self.lock:
            if self.started or self.stopped:
                raise RuntimeError("cannot cancel an assigned or closed issuer")
            self.session.thread = self.owner
            self.stopped = True

    def _check(self):
        if not self.started or self.stopped or self.session.thread != get_ident():
            raise RuntimeError("not the current cold read issuer")

    def stop_issuer(self):
        with self.lock:
            self._check()
            if self.pending or self.session.active:
                raise RuntimeError("GPU still owns the C4 scratch")
            self.session.thread = self.owner
            self.stopped = True

    def drain(self):
        """The next request on the same stream or a final stream fence proves consumption."""
        self._check()
        if self.pending:
            self.session.release_buffer(0)
            self.pending = False

    def _binding(self, block):
        page, ref, binding = self.history[block-1]
        if (page.ref is not ref or page.users < 1 or page.valid != (1 << 64) - 1
                or binding[0] is not page.transfer.store or self.bindings.get(ref) is not binding):
            raise ValueError("retired or changed C4 history binding")
        return binding[2]

    def _plan(self, tickets, scatter):
        if (tickets.ndim != 2 or tickets.shape[1] != 2 or not 1 <= len(tickets) <= 512
                or tickets.dtype != np.int32 or not tickets.flags.c_contiguous or not tickets.flags.aligned
                or scatter.shape != (1024, 3) or scatter.dtype != np.uint32 or not scatter.flags.c_contiguous
                or not scatter.flags.writeable or not scatter.flags.aligned or np.shares_memory(tickets, scatter)):
            raise ValueError("invalid C4 mailbox views")
        if self.miss_plan:
            required, encoded = self.miss_plan(tickets, self.gpu.capacity)
        else:
            pairs = []
            for word in tickets[:, 0].tolist():
                dst = word & 65535
                if not 0 <= word < (4096 << 16) or dst >= 512:
                    raise ValueError("only immutable C4 history rows may use the queue")
                pairs.append(((word >> 16) + 64, dst + 64))
            required, encoded = lab_ranges._extension.worker_plan(pairs, 9*C4.page_bytes, 0, 0, 0)
        refs = [self._binding(block) for block, _ in required]
        plan = lab_ranges._unpack(refs, encoded, False)
        if (len(plan.scatter) != 2*len(tickets)
                or not plan.payload == plan.selected == plan.useful == 584*len(tickets)):
            raise ValueError("duplicate or incomplete cold selection")
        return self.history[required[0][0]-1][0].transfer, plan

    def read(self, tickets, scatter):
        """Read into scratch immediately, delaying cache replacement until hit COPY retires."""
        self._check()
        if self.pending or self.session.active or self.gpu.failed:
            raise RuntimeError("undrained or failed C4 batch")
        started = perf_counter_ns()
        gpu = self.gpu
        try:
            tx, plan = self._plan(tickets, scatter)
            planned = perf_counter_ns()
            source = self.session.transfer(plan.refs, plan.ranges, capacity=gpu.scratch)
            visible = perf_counter_ns()
            if source.numel() != plan.payload or source.data_ptr() != self.session.slab.data_ptr():
                raise ValueError("invalid C4 transfer buffer")
            spans = plan.scatter
            if self.before_fill:
                self.before_fill()
            allowed = perf_counter_ns() if self.before_fill else visible
            copied = gpu.refill(source.data_ptr(), plan.payload, gpu.ptr, gpu.capacity,
                                spans.ctypes.data, len(spans), tickets.ctypes.data, len(tickets))
            if copied != min(gpu.capacity, len(tickets)):
                raise ValueError("incomplete C4 cache fill")
            filled = perf_counter_ns()
            scatter[:len(spans)] = spans
            counters = dict(read_worker_slot_batches=1, read_submits=1, read_waits=1,
                            read_direct_plan_ns=planned-started, read_direct_visible_ns=visible-planned,
                            read_direct_descriptors_ns=perf_counter_ns()-filled,
                            read_direct_descriptor_bytes=len(spans)*12, read_direct_ranges=len(plan.ranges),
                            read_direct_planned_bytes=plan.payload, read_direct_useful_bytes=plan.useful,
                            read_direct_extra_bytes=0, gpu_refill_rows=copied, gpu_refill_ns=filled-allowed,
                            gpu_credit_wait_ns=allowed-visible if self.before_fill else 0)
            tx._record("read", started, len(plan.refs)*C4.page_bytes, plan.selected,
                       "direct", counters, pages=len(plan.refs))
        except BaseException:
            gpu.failed = True
            if 0 in self.session.active:
                self.session.release_buffer(0)  # No success ACK has been published.
            raise
        self.pending = True
        self.stages = (started, planned, visible, allowed, filled)
        return counters
