"""One pinned payload and CUDA fence per eligible batch of verified staged reads."""

import os
from dataclasses import dataclass
from time import perf_counter_ns

import numpy as np

from . import ops
from .layout import compile_spans


@dataclass
class _PackPlan:
    pages: list
    runs: np.ndarray
    payload: int

    @property
    def plan_offset(self):
        return (self.payload + 7) & ~7

    @property
    def wire_bytes(self):
        return self.payload if len(self.runs) == 1 else self.plan_offset + self.runs.nbytes

    def pack(self, buffer):
        for source, spans in self.pages:
            ops._host_copy(source, buffer[:self.payload], spans)
        if len(self.runs) > 1:
            buffer[self.payload:self.plan_offset] = 0
            buffer[self.plan_offset:] = self.runs.view(np.uint8).reshape(-1)


def _plan(leases, items, destination_bytes, limit):
    pages, ordered = [], []
    payload = 0
    for page, (lease, item) in enumerate(zip(leases, items)):
        _, _, src_layout, dst_layout, pairs = item
        source = ops._bytes(lease.view, False)
        if ops._tensor(source):
            raise ValueError("expected a host buffer on the store side")
        spans = compile_spans(src_layout, dst_layout, pairs, len(source), destination_bytes)
        if not len(spans):
            return None
        pages.append((source, spans))
        for row, (_, dst, size) in enumerate(spans.tolist()):
            payload += size
            if payload > limit:
                return None
            ordered.append((dst, size, page, row))
    dense, end = 0, -1
    runs = []
    for dst, size, page, row in sorted(ordered):
        if dst < end:
            return None
        if dst == end:
            runs[-1][2] += size
        else:
            runs.append([dense, dst, size])
        pages[page][1][row, 1] = dense
        dense += size
        end = dst + size
    plan = _PackPlan(pages, np.asarray(runs, dtype=np.int64), payload)
    return plan if plan.wire_bytes <= limit else None


def _submit(plan, dst, stream, scatter, counters):
    import torch

    quota = ops._pinned_quota
    try:
        charge, _ = quota.reserve(plan.wire_bytes, 0)
    except BufferError:
        return None
    keep = [dst, stream]
    started = False
    try:
        with torch.cuda.device(dst.device), torch.cuda.stream(stream):
            if torch.cuda.is_current_stream_capturing():
                raise RuntimeError("packed reads require eager CUDA execution")
            pinned = torch.empty(charge, dtype=torch.uint8, pin_memory=True)
            keep.append(pinned)
            if scatter is None:
                target = dst.narrow(0, int(plan.runs[0, 1]), plan.payload)
            else:
                target = torch.empty_like(pinned, device=dst.device)
            keep.append(target)
            begin = perf_counter_ns() if counters is not None else 0
            plan.pack(pinned.numpy())
            if counters is not None:
                counters["read_pack_cpu_ns"] = perf_counter_ns() - begin
            event = torch.cuda.Event(blocking=True)
            started = True
            target.copy_(pinned, non_blocking=True)
            if scatter is not None:
                # The aligned ByteSpan array travels with the payload, avoiding a second H2D.
                status = scatter(target.data_ptr(), dst.data_ptr(), target.data_ptr() + plan.plan_offset,
                                 len(plan.runs), stream.cuda_stream)
                if status:
                    raise RuntimeError(f"CUDA packed scatter launch failed ({status})")
            event.record(stream)
        ticket = ops.Completion(event, keep, path="staging")
        ticket.copied_bytes = plan.payload
        ticket._reservation = quota, charge
        return ticket
    except BaseException as error:
        if started:
            try:
                stream.synchronize()
            except BaseException as exc:
                ops._quarantined.append(keep)
                raise ops.DrainError("packed read submission could not be drained") from exc
        quota.release(charge)
        if not started and isinstance(error, getattr(torch, "OutOfMemoryError", ())):
            return None
        raise


def gather_packed(transfer, leases, items, stream, admissions):
    """None permits ordered scalar submission. Every error after submission is terminal."""
    dst = items[0][1]
    if (not ops._tensor(dst) or not dst.is_cuda or any(item[1] is not dst for item in items)):
        return None
    import torch

    started = perf_counter_ns() if transfer.profile else 0
    dst = ops._bytes(dst, True)
    stream = stream if stream is not None else torch.cuda.current_stream(dst.device)
    if stream.device != dst.device:
        raise ValueError("stream belongs to a different device")
    limit = min(int(os.environ.get("HISPARSE_STAGING_BYTES", "4194304")), ops._pinned_quota.limit)
    plan = _plan(leases, items, len(dst), limit)
    if plan is None:
        return None
    scatter = None
    if len(plan.runs) > 1:
        scatter = getattr(ops._native(), "hisparse_copy_device", None)
        if scatter is None:
            return None
    counters = None
    if transfer.profile:
        counters = dict(read_pack_prepare_ns=perf_counter_ns() - started, read_pack_batches=1,
                        read_pack_pages=len(items), read_pack_fences=1, read_pack_h2d_bytes=plan.wire_bytes,
                        read_pack_selected_bytes=plan.payload, read_pack_scatter_batches=int(scatter is not None))
    ticket = _submit(plan, dst, stream, scatter, counters)
    if ticket is None:
        return None
    try:
        submitted = perf_counter_ns() if transfer.profile else 0
        if admissions:
            for lease, item in zip(leases, items):
                if item[0] in admissions:
                    transfer.host_cache.admit(transfer.store, item[0], lease.view)
            if transfer.profile:
                counters["host_cache_admission_ns"] = perf_counter_ns() - submitted
    finally:
        ticket.wait()
    return ticket.copied_bytes, submitted, counters
