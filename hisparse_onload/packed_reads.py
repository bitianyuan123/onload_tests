"""Pack verified staged reads under one bounded host reservation and one stream fence."""

import os
from dataclasses import dataclass
from time import perf_counter_ns

import numpy as np

from . import ops
from .layout import CompactSource, compile_spans


@dataclass
class _PackPlan:
    pages: list
    runs: np.ndarray
    payload: int
    segmented: bool = False

    @property
    def plan_offset(self):
        return (self.payload + 7) & ~7

    @property
    def wire_bytes(self):
        return self.payload if len(self.runs) == 1 or self.segmented else self.plan_offset + self.runs.nbytes

    def pack(self, buffer):
        for source, spans in self.pages:
            ops._host_copy(source, buffer[:self.payload], spans)
        if len(self.runs) > 1 and not self.segmented:
            buffer[self.payload:self.plan_offset] = 0
            buffer[self.plan_offset:] = self.runs.view(np.uint8).reshape(-1)


def _decline(counters, reason):
    if counters is not None:
        counters["read_pack_fallback_" + reason] = 1
    return None


def _plan(leases, items, destination_bytes, limit, max_copies=0, counters=None):
    pages, ordered = [], []
    payload = 0
    for page, (lease, item) in enumerate(zip(leases, items, strict=True)):
        _, _, src_layout, dst_layout, pairs = item
        source = ops._bytes(lease.view, False)
        if ops._tensor(source):
            raise ValueError("expected a host buffer on the store side")
        spans = compile_spans(src_layout, dst_layout, pairs, len(source), destination_bytes)
        if not len(spans):
            return _decline(counters, "empty")
        if type(src_layout) is CompactSource:
            # Scalar fallback still needs the original destination offsets.
            spans = spans.copy()
        pages.append((source, spans))
        for row, (_, dst, size) in enumerate(spans.tolist()):
            payload += size
            if payload > limit:
                return _decline(counters, "payload")
            ordered.append((dst, size, page, row))
    dense, end = 0, -1
    runs = []
    for dst, size, page, row in sorted(ordered):
        if dst < end:
            return _decline(counters, "overlap")
        if dst == end:
            runs[-1][2] += size
        else:
            runs.append([dense, dst, size])
        pages[page][1][row, 1] = dense
        dense += size
        end = dst + size
    count = len(runs)
    if counters is not None:
        bucket = str(count) if count <= 2 else "3_4" if count <= 4 else "5p"
        counters.update(read_pack_runs=count, read_pack_planned_batches=1,
                        read_pack_planned_pages=len(items), read_pack_planned_bytes=payload)
        counters[f"read_pack_runs_{bucket}_batches"] = 1
    plan = _PackPlan(pages, np.asarray(runs, dtype=np.int64), payload, 1 < count <= max_copies)
    return plan if plan.wire_bytes <= limit else _decline(counters, "descriptors")


@dataclass
class _Scratch:
    capacity: int
    host: object
    device: object
    event: object


def _allocate(torch, size, device, scatter):
    with torch.inference_mode(False):
        host = torch.empty(size, dtype=torch.uint8, pin_memory=True)
        target = torch.empty_like(host, device=device) if scatter else None
        return _Scratch(size, host, target, torch.cuda.Event(blocking=True))


def _submit(plan, dst, stream, scatter, counters, reuse_bytes=0):
    import torch

    quota = ops._pinned_quota
    size = plan.wire_bytes
    reuse = size <= reuse_bytes
    slot = None
    try:
        if reuse:
            key = (dst.device, stream.cuda_stream, scatter is not None)
            slot, epoch, evicted = quota.acquire_pack(key, size, reuse_bytes)
            if counters is not None:
                counters.update(read_pack_reuse_hits=int(slot is not None), read_pack_reuse_misses=int(slot is None),
                                read_pack_reuse_evictions=evicted)
        else:
            quota.reserve(size, 0)
    except BufferError:
        return _decline(counters, "quota")
    keep = [dst, stream]
    started = False
    try:
        with torch.cuda.device(dst.device), torch.cuda.stream(stream):
            if torch.cuda.is_current_stream_capturing():
                raise RuntimeError("packed reads require eager CUDA execution")
            if slot is None:
                slot = _allocate(torch, size, dst.device, scatter is not None)
            keep.append(slot)
            pinned = slot.host if size == slot.capacity else slot.host.narrow(0, 0, size)
            begin = perf_counter_ns() if counters is not None else 0
            plan.pack(pinned.numpy())
            if counters is not None:
                counters["read_pack_cpu_ns"] = perf_counter_ns() - begin
            if plan.segmented:
                for src, target, length in plan.runs.tolist():
                    piece = pinned.narrow(0, src, length)
                    output = dst.narrow(0, target, length)
                    started = True
                    output.copy_(piece, non_blocking=True)
            else:
                if scatter is None:
                    output = dst.narrow(0, int(plan.runs[0, 1]), plan.payload)
                else:
                    output = slot.device if size == slot.capacity else slot.device.narrow(0, 0, size)
                started = True
                output.copy_(pinned, non_blocking=True)
                if scatter is not None:
                    # The aligned ByteSpan array travels with the payload, avoiding a second H2D.
                    status = scatter(output.data_ptr(), dst.data_ptr(), output.data_ptr() + plan.plan_offset,
                                     len(plan.runs), stream.cuda_stream)
                    if status:
                        raise RuntimeError(f"CUDA packed scatter launch failed ({status})")
            slot.event.record(stream)
        release = None
        if reuse:
            def release():
                count = quota.retire_pack(key, slot, reuse_bytes, epoch)
                if counters is not None:
                    counters["read_pack_reuse_evictions"] += count
        ticket = ops.Completion(slot.event, keep, release=release, path="staging")
        ticket.copied_bytes = plan.payload
        if not reuse:
            ticket._reservation = quota, size
        return ticket
    except BaseException as error:
        if started:
            try:
                stream.synchronize()
            except BaseException as exc:
                ops._quarantined.append(keep)
                raise ops.DrainError("packed read submission could not be drained") from exc
        quota.release(slot.capacity if slot is not None else size)
        if not started and isinstance(error, getattr(torch, "OutOfMemoryError", ())):
            return _decline(counters, "oom")
        raise


def _reject(transfer, counters, started):
    if counters is not None:
        counters["read_pack_reject_ns"] = perf_counter_ns() - started
        with transfer._lock:
            transfer._counts.update(counters)
    return None


def _pinned_view(view):
    import torch

    # A raw SHM view does not own a CUDA registration. Only borrow tensor-backed storage.
    owner = view if ops._tensor(view) else memoryview(view).obj
    while isinstance(owner, np.ndarray):
        owner = owner.base
    if (not ops._tensor(owner) or owner.device.type != "cpu" or not owner.is_contiguous()
            or not owner.is_pinned()):
        return None
    flat = owner.view(-1).view(torch.uint8)
    if owner is view:
        return flat
    data = np.frombuffer(view, np.uint8)
    offset = data.ctypes.data - owner.data_ptr()
    if offset < 0 or offset + data.nbytes > owner.nbytes:
        return None
    return flat.narrow(0, offset, data.nbytes)


def _lease_gather(leases, items, dst, stream, minimum):
    import torch

    prepared = []
    copied = 0
    for lease, item in zip(leases, items, strict=True):
        source = _pinned_view(lease.view)
        if source is None:
            return None
        _, _, src_layout, dst_layout, pairs = item
        spans = compile_spans(src_layout, dst_layout, pairs, source.numel(), dst.numel())
        if not len(spans):
            return None
        rows = ops.merge_adjacent_spans(spans).tolist()
        prepared.append((source, dst, rows))
        copied += sum(size for _, _, size in rows)
    with torch.cuda.stream(stream):
        if torch.cuda.is_current_stream_capturing():
            raise RuntimeError("mapped host reads require eager CUDA execution")
        return ops._uva_gather(prepared, stream, minimum, copied, path="mapped")


def gather_packed(transfer, leases, items, stream, admissions):
    """None permits ordered scalar submission. Every error after submission is terminal."""
    started = perf_counter_ns() if transfer.profile else 0
    counters = {} if transfer.profile else None
    dst = items[0][1]
    if not ops._tensor(dst) or not dst.is_cuda:
        _decline(counters, "non_cuda")
        return _reject(transfer, counters, started)
    if any(item[1] is not dst for item in items):
        _decline(counters, "destinations")
        return _reject(transfer, counters, started)
    import torch

    dst = ops._bytes(dst, True)
    stream = stream if stream is not None else torch.cuda.current_stream(dst.device)
    if stream.device != dst.device:
        raise ValueError("stream belongs to a different device")
    limit = min(int(os.environ.get("HISPARSE_STAGING_BYTES", "4194304")), ops._pinned_quota.limit)
    max_copies = int(os.environ.get("HISPARSE_PACK_MAX_COPIES", "0"))
    reuse_bytes = int(os.environ.get("HISPARSE_PACK_REUSE_BYTES", "0"))
    if not 0 <= max_copies <= 64 or reuse_bytes < 0:
        raise ValueError("invalid packed copy count or scratch budget")
    minimum = ops._uva_min_spans()
    ticket = _lease_gather(leases, items, dst, stream, minimum) if minimum else None
    if ticket is None:
        if minimum and counters is not None:
            counters["read_uva_fallbacks"] = 1
        plan = _plan(leases, items, len(dst), limit, max_copies, counters)
        if plan is None:
            return _reject(transfer, counters, started)
        scatter = None
        if len(plan.runs) > 1:
            native = getattr(ops._native(), "hisparse_copy_device", None)
            if counters is not None:
                counters["read_pack_scatter_missing_batches" if native is None else "read_pack_scatter_available_batches"] = 1
            if not plan.segmented:
                if native is None:
                    _decline(counters, "no_scatter")
                    return _reject(transfer, counters, started)
                scatter = native
        if counters is not None:
            counters["read_pack_prepare_ns"] = perf_counter_ns() - started
        ticket = _submit(plan, dst, stream, scatter, counters, reuse_bytes)
    if ticket is None:
        return _reject(transfer, counters, started)
    try:
        submitted = perf_counter_ns() if transfer.profile else 0
        if admissions:
            for lease, item in zip(leases, items):
                if item[0] in admissions:
                    transfer.host_cache.admit(transfer.store, item[0], lease.view)
            if transfer.profile:
                counters["host_cache_admission_ns"] = perf_counter_ns() - submitted
    finally:
        begin_wait = perf_counter_ns() if transfer.profile else 0
        ticket.wait()
    if counters is not None and ticket.path == "mapped":
        counters.update(ticket.mapped_stats)
    elif counters is not None:
        counters.update(read_pack_wait_ns=perf_counter_ns() - begin_wait,
                        read_pack_batches=1, read_pack_pages=len(items), read_pack_fences=1,
                        read_pack_h2d_bytes=plan.wire_bytes, read_pack_h2d_calls=len(plan.runs) if plan.segmented else 1,
                        read_pack_selected_bytes=plan.payload, read_pack_scatter_batches=int(scatter is not None),
                        read_pack_segmented_batches=int(plan.segmented))
    return ticket.copied_bytes, submitted, counters
