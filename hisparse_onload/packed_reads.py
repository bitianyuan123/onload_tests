"""Pack verified staged reads under one bounded host reservation and one stream fence."""

import ctypes
import os
from dataclasses import dataclass
from time import perf_counter_ns

import numpy as np

from . import ops
from .layout import CompactSource, compile_spans

_REUSE_ALIAS = os.getenv("HISPARSE_PACK_ALIAS_REUSE", "0") == "1"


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


class _Unmapped(Exception):
    pass


@dataclass
class _MappedPlan:
    runs: np.ndarray
    payload: int
    kernel: object
    packed: _PackPlan | None = None
    source: int = 0
    owners: object = None
    absolute: bool = False

    @property
    def plan_offset(self):
        return self.packed.plan_offset if self.packed is not None else 0

    @property
    def wire_bytes(self):
        return self.plan_offset + self.runs.nbytes

    def pack(self, buffer):
        if self.packed is not None:
            for source, spans in self.packed.pages:
                ops._host_copy(source, buffer[:self.payload], spans)
        buffer[self.plan_offset:] = self.runs.view(np.uint8).reshape(-1)


def _cache_runs(prepared):
    first, dst, _ = prepared[0]
    base = first.untyped_storage().data_ptr()
    spans = []
    for src, target, rows in prepared:
        if target is not dst or src.untyped_storage().data_ptr() != base:
            return None
        offset = src.data_ptr() - base
        spans.extend((lo + offset, out, size) for lo, out, size in rows)
    end = 0
    for _, out, size in sorted(spans, key=lambda row: row[1]):
        if out < end:
            return None
        end = out + size
    return base, np.asarray(spans, dtype=np.int64)


def gather_mapped_cache(prepared, payload, stream):
    start = perf_counter_ns()
    kernel = getattr(ops._native(), "hisparse_copy_pinned", None)
    if kernel is None:
        return None
    limit = min(int(os.environ.get("HISPARSE_STAGING_BYTES", "4194304")), ops._pinned_quota.limit)
    if 24 * sum(len(rows) for _, _, rows in prepared) > limit:
        return None
    plan = _cache_runs(prepared)
    if plan is None:
        return None
    base, runs = plan
    counters = {"read_lab_mapped_prepare_ns": perf_counter_ns() - start}
    reuse = int(os.environ.get("HISPARSE_PACK_REUSE_BYTES", "0"))
    mapped = _MappedPlan(runs, payload, kernel, source=base, owners=prepared)
    ticket = _submit(mapped, prepared[0][1], stream, None, counters, reuse)
    if ticket is not None:
        ticket.path = "host_cache"
        ticket.lab_counters = {k: v for k, v in counters.items() if k.startswith("read_lab_")}
    return ticket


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
    mapped_view: np.ndarray | None = None
    mapped_ptr: int = 0
    mapped_alias: object = None


def _allocate(torch, size, device, scatter):
    with torch.inference_mode(False):
        host = torch.empty(size, dtype=torch.uint8, pin_memory=True)
        target = torch.empty_like(host, device=device) if scatter else None
        return _Scratch(size, host, target, torch.cuda.Event(blocking=True))


def _submit(plan, dst, stream, scatter, counters, reuse_bytes=0, *, stages=None, stage="map"):
    import torch

    begin = perf_counter_ns() if counters is not None else 0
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
    started = packed = False
    try:
        if counters is not None:
            counters["read_pack_reserve_ns"] = perf_counter_ns() - begin
        with torch.cuda.device(dst.device), torch.cuda.stream(stream):
            if torch.cuda.is_current_stream_capturing():
                raise RuntimeError("packed reads require eager CUDA execution")
            if slot is None:
                allocate = perf_counter_ns() if counters is not None else 0
                slot = _allocate(torch, size, dst.device, scatter is not None)
                if counters is not None:
                    counters["read_pack_allocate_ns"] = perf_counter_ns() - allocate
            keep.append(slot)
            begin = perf_counter_ns() if counters is not None else 0
            mapped = isinstance(plan, _MappedPlan)
            if mapped and reuse and ops._READ_VIEWS:
                if slot.mapped_view is None:
                    slot.mapped_ptr = slot.host.data_ptr()
                    slot.mapped_view = slot.host.numpy()
                view = slot.mapped_view if size == slot.capacity else slot.mapped_view[:size]
                ptr = slot.mapped_ptr
            else:
                pinned = slot.host if size == slot.capacity else slot.host.narrow(0, 0, size)
                view = pinned.numpy()
                if mapped:
                    ptr = pinned.data_ptr()
            if stages:
                stages.call(stage + "_pack", plan.pack, view)
            else:
                plan.pack(view)
            packed = True
            if counters is not None:
                counters["read_pack_cpu_ns"] = perf_counter_ns() - begin
            enqueue = perf_counter_ns() if counters is not None else 0
            if mapped:
                if plan.owners is not None:
                    keep.append(plan.owners)
                started = True
                if stages:
                    launch = stages.start()
                if plan.absolute:
                    lib = ops._native() if reuse and _REUSE_ALIAS else None
                    if (lib is not None and plan.kernel is getattr(lib, "hisparse_copy_registered", None)
                            and hasattr(lib, "hisparse_copy_registered_reuse")):
                        if slot.mapped_alias is None:
                            slot.mapped_alias = ctypes.pointer(ctypes.c_void_p())
                        if counters is not None:
                            counters["read_pack_alias_hits" if slot.mapped_alias[0] else "read_pack_alias_misses"] = 1
                        status = lib.hisparse_copy_registered_reuse(
                            dst.data_ptr(), ptr, len(plan.runs), stream.cuda_stream, slot.mapped_alias)
                    else:
                        status = plan.kernel(dst.data_ptr(), ptr, len(plan.runs), stream.cuda_stream)
                else:
                    status = plan.kernel(plan.source or ptr, dst.data_ptr(),
                                         ptr + plan.plan_offset, len(plan.runs), stream.cuda_stream)
                if stages:
                    stages.finish(stage + "_launch", launch)
                if status == -1:
                    started = False
                    raise _Unmapped
                if status:
                    raise RuntimeError(f"CUDA pinned gather launch failed ({status})")
                if counters is not None:
                    counters["read_lab_mapped_launch_ns"] = perf_counter_ns() - enqueue
                    counters["read_lab_mapped_cache_batches" if plan.source else "read_lab_mapped_pack_batches"] = 1
                    counters.update(read_lab_mapped_payload_bytes=plan.payload,
                                    read_lab_mapped_descriptor_bytes=size - plan.plan_offset, read_lab_mapped_launches=1)
            elif plan.segmented:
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
            if counters is not None:
                counters["read_pack_enqueue_ns"] = perf_counter_ns() - enqueue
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
        if isinstance(error, _Unmapped) and not packed and slot is not None and reuse and ops._READ_VIEWS:
            quota.retire_pack(key, slot, reuse_bytes, epoch)
        else:
            quota.release(slot.capacity if slot is not None else size)
        if isinstance(error, _Unmapped):
            return None
        if not started and isinstance(error, getattr(torch, "OutOfMemoryError", ())):
            return _decline(counters, "oom")
        raise


def _reject(transfer, counters, started):
    if counters is not None:
        if os.getenv("HISPARSE_LAB_MAPPED_GATHER") == "1":
            counters["read_lab_mapped_fallback_batches"] = 1
        counters["read_pack_reject_ns"] = perf_counter_ns() - started
        with transfer._lock:
            transfer._counts.update(counters)
    return None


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
    plan = _plan(leases, items, len(dst), limit, max_copies, counters)
    if plan is None:
        return _reject(transfer, counters, started)
    scatter = ticket = None
    if counters is not None:
        counters["read_pack_prepare_ns"] = perf_counter_ns() - started
    if os.getenv("HISPARSE_LAB_MAPPED_GATHER") == "1":
        kernel = getattr(ops._native(), "hisparse_copy_pinned", None)
        if kernel is not None and plan.plan_offset + plan.runs.nbytes <= limit:
            trial = {} if counters is not None else None
            mapped_plan = _MappedPlan(plan.runs, plan.payload, kernel, packed=plan)
            ticket = _submit(mapped_plan, dst, stream, None, trial, reuse_bytes)
            if counters is not None and ticket is not None:
                counters.update(trial)
                counters["read_lab_mapped_prepare_ns"] = counters["read_pack_prepare_ns"]
        if counters is not None and ticket is None:
            counters["read_lab_mapped_fallback_batches"] = 1
    mapped = ticket is not None
    if not mapped:
        if len(plan.runs) > 1:
            native = getattr(ops._native(), "hisparse_copy_device", None)
            if counters is not None:
                key = "read_pack_scatter_missing_batches" if native is None else "read_pack_scatter_available_batches"
                counters[key] = 1
            if not plan.segmented:
                if native is None:
                    _decline(counters, "no_scatter")
                    return _reject(transfer, counters, started)
                scatter = native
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
    if counters is not None:
        counters.update(read_pack_wait_ns=perf_counter_ns() - begin_wait,
                        read_pack_batches=1, read_pack_pages=len(items), read_pack_fences=1,
                        read_pack_h2d_bytes=0 if mapped else plan.wire_bytes,
                        read_pack_h2d_calls=0 if mapped else len(plan.runs) if plan.segmented else 1,
                        read_pack_selected_bytes=plan.payload, read_pack_scatter_batches=int(scatter is not None),
                        read_pack_segmented_batches=int(plan.segmented and not mapped))
    return ticket.copied_bytes, submitted, counters
