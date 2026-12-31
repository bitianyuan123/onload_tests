"""Bounded CUDA registration of DataSystem receive windows and local SHM."""

import ctypes
import os
from collections import Counter, OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass
from mmap import PAGESIZE
from threading import Lock
from time import perf_counter_ns

import numpy as np

from . import cpu_plan, ops
from .layout import CompactSource, compile_spans
from .packed_reads import _MappedPlan, _submit


class _Declined(Exception):
    pass


@dataclass
class _Region:
    guard: object
    alias: int
    charge: int
    size: int
    users: int = 0


class _DirectPlan(_MappedPlan):
    def pack(self, buffer):
        if buffer.nbytes != self.wire_bytes or buffer.ctypes.data % 8:
            raise ValueError("invalid pinned descriptor buffer")
        seen = np.zeros((self.bound // self.width + 63) // 64, dtype=np.uint64)
        if self.convert(self.runs.ctypes.data, len(self.runs), self.width, self.payload,
                        self.bound, self.alias, seen.ctypes.data, buffer.ctypes.data):
            raise ValueError("invalid DS window or overlapping destinations")


class ReadMappings:
    def __init__(self, limit, device, library, quota):
        self.limit, self.device = limit, device
        self.library, self.quota = library, quota
        stride = int(os.getenv("HISPARSE_DS_MAP_STRIDE_BYTES", str(max(65536, PAGESIZE))))
        if stride < PAGESIZE or stride % PAGESIZE or stride > 1 << 30:
            raise ValueError("DS mapping stride must be page-aligned and at most 1 GiB")
        self.stride = min(stride, limit) // PAGESIZE * PAGESIZE or PAGESIZE
        self.cpu_plan = cpu_plan.library()
        self.direct = (os.getenv("HISPARSE_DS_MAP_DIRECT") == "1"
                       and hasattr(self.cpu_plan, "hisparse_direct_window"))
        runs = os.getenv("HISPARSE_DS_MAP_RUNS") == "1" and hasattr(self.cpu_plan, "hisparse_direct_window")
        self._runs = OrderedDict() if runs else None
        self.regions = OrderedDict()
        self.lock = Lock()
        self.used = 0
        self.faulted = False

    def _remove(self, address):
        entry = self.regions[address]
        if entry.users:
            raise BufferError("CUDA registration has active consumers")
        if self.library.hisparse_unmap_host(address):
            self.faulted = True
            ops._quarantined.append(entry)
            raise ops.DrainError("CUDA host unregistration failed")
        if self._runs is not None:
            self._runs.clear()
        del self.regions[address]
        self.used -= entry.charge
        self.quota.release(entry.charge)

    def _evict(self, counters):
        idle = next((addr for addr, entry in self.regions.items() if not entry.users), None)
        if idle is None:
            return False
        self._remove(idle)
        counters["read_ds_map_evictions"] += 1
        return True

    def _acquire(self, address, size, guard, counters):
        region = self.regions.get(address)
        if region is not None:
            if region.size != size:
                raise RuntimeError("DS mapping changed while its guard is live")
            self.regions.move_to_end(address)
            counters["read_ds_map_hits"] += 1
        else:
            charge = (size + PAGESIZE - 1) // PAGESIZE * PAGESIZE
            while self.used + charge > self.limit:
                if not self._evict(counters):
                    raise _Declined("budget")
            while True:
                try:
                    self.quota.reserve(charge, 0)
                    break
                except BufferError as exc:
                    if not self._evict(counters):
                        raise _Declined("quota") from exc
            alias = ctypes.c_void_p()
            start = perf_counter_ns()
            try:
                status = self.library.hisparse_map_host(address, size, 1, ctypes.byref(alias))
            except BaseException as exc:
                self.faulted = True
                ops._quarantined.append(guard)
                raise ops.DrainError("CUDA registration result unknown") from exc
            counters["read_ds_map_register_ns"] += perf_counter_ns() - start
            if status == -2 or (not status and not alias.value):
                self.faulted = True
                ops._quarantined.append(guard)
                raise ops.DrainError("CUDA host registration cleanup unconfirmed")
            if status:
                self.quota.release(charge)
                if status == -1:
                    raise _Declined("unsupported")
                raise RuntimeError(f"CUDA host registration failed ({status})")
            region = self.regions[address] = _Region(guard, alias.value, charge, size)
            self.used += charge
            counters.update(read_ds_map_registrations=1, read_ds_map_registered_bytes=charge)
        region.users += 1
        return region

    def _remember_run(self, key, held, counters):
        address, blocks, last_size = key
        if len(held) != blocks:
            return
        # Every mapping in held stays registered until the consumer completes.
        first = held.get(address)
        if first is None:
            return
        contiguous = True
        for i in range(blocks):
            entry = held.get(address + i * self.stride)
            if entry is None or entry.size != (last_size if i == blocks - 1 else self.stride):
                return
            contiguous &= entry.alias == first.alias + i * self.stride
        aliases = None
        if not contiguous:
            aliases = np.asarray([held[address + i * self.stride].alias for i in range(blocks)], dtype=np.uint64)
            counters["read_ds_map_run_fragmented"] += 1
        with self.lock:
            if self.faulted:
                raise ops.DrainError("DS registration cache quarantined")
            if len(self._runs) >= 64:
                self._runs.popitem(last=False)
            self._runs[key] = (held, aliases)

    def _hold_run(self, key, stages, start):
        with self.lock:
            if stages:
                stages.finish("map_lock", start)
            if self.faulted:
                raise ops.DrainError("DS registration cache quarantined")
            run = self._runs.get(key)
            if run is None:
                return None
            self._runs.move_to_end(key)
            for address, entry in run[0].items():
                self.regions.move_to_end(address)
                entry.users += 1
        return run

    def _window(self, spans, base, size, offset, guard, counters, held):
        starts = spans[:, 0] + offset
        order = spans[:, 1].argsort()
        if np.any(spans[order[:-1], 1] + spans[order[:-1], 2] > spans[order[1:], 1]):
            raise _Declined("overlap")
        counts = (starts + spans[:, 2] - 1) // self.stride - starts // self.stride + 1
        if np.any(counts > 1):
            indices = np.repeat(np.arange(len(spans)), counts)
            distances = np.arange(len(indices)) - np.repeat(np.cumsum(counts) - counts, counts)
            first = starts[indices]
            pos = np.maximum(first, (first // self.stride + distances) * self.stride)
            ranges = spans[indices]
            ranges[:, 1] += pos - first
            ranges[:, 2] = np.minimum(ranges[:, 2] - (pos - first), self.stride - pos % self.stride)
        else:
            pos = starts
            ranges = spans
        blocks, idx = np.unique(pos // self.stride, return_inverse=True)
        aliases = np.empty(len(blocks), dtype=np.uint64)
        for i, number in enumerate(blocks):
            block = int(number) * self.stride
            address = base + block
            with self.lock:
                if self.faulted:
                    raise ops.DrainError("DS registration cache quarantined")
                region = held[address] = self._acquire(address, min(self.stride, size - block), guard, counters)
            if region.size < min(self.stride, size - block):
                raise ValueError("incomplete DS mapping")
            aliases[i] = region.alias
        runs = ranges.astype(np.uint64)
        runs[:, 0] = aliases[idx] + (pos % self.stride).astype(np.uint64)
        counters["read_ds_map_vector_batches"] += 1
        return runs, int(spans[:, 2].sum())

    @contextmanager
    def plan(self, leases, items, bound, counters, *, direct=False, stages=None):
        rows, held = [], {}
        payload = 0
        try:
            for lease, (_, _, source, target, pairs) in zip(leases, items, strict=True):
                if stages:
                    spans = stages.call("map_spans", compile_spans, source, target, pairs, len(lease.view), bound)
                else:
                    spans = compile_spans(source, target, pairs, len(lease.view), bound)
                if not len(spans):
                    continue
                region = getattr(lease, "shm_region", None)
                if not callable(region):
                    raise _Declined("unmapped")
                try:
                    base, size, offset, guard = stages.call("map_region", region) if stages else region()
                except (ValueError, NotImplementedError) as exc:
                    raise _Declined("unmapped") from exc
                if (base <= 0 or offset < 0 or len(lease.view) > size - offset or base + size > 1 << 64
                        or guard is None or ops._bytes(lease.view, False).ctypes.data != base + offset):
                    raise ValueError("invalid DS read mapping")
                if base % PAGESIZE:
                    raise _Declined("alignment")
                run_key = None
                if (direct and (self.direct or self._runs is not None) and len(leases) == len(items) == 1
                        and type(source) is CompactSource and len(target.segments) == 1
                        and spans.dtype == np.int64 and spans.flags.c_contiguous and spans.flags.aligned
                        and spans.shape[1:] == (3,) and len(spans) <= 1 << 20):
                    seg = target.segments[0]
                    width = seg.length
                    block, delta = divmod(offset, self.stride)
                    window_size = len(lease.view)
                    blocks = (delta + window_size + self.stride - 1) // self.stride
                    if (not seg.offset and seg.stride == width and target.page_bytes == target.page_rows * width
                            and 0 < bound // width <= 1 << 24 and len(spans) * width == window_size):
                        address = base + block * self.stride
                        if blocks == 1 and self.direct:
                            mapping = stages.start() if stages else None
                            with self.lock:
                                if stages:
                                    stages.finish("map_lock", mapping)
                                if self.faulted:
                                    raise ops.DrainError("DS registration cache quarantined")
                                held[address] = self._acquire(
                                    address, min(self.stride, size - block * self.stride), guard, counters)
                            if stages:
                                stages.finish("map_blocks", mapping)
                        elif self._runs is not None and 1 < blocks <= 256 and width <= self.stride:
                            last_size = min(self.stride, size - (block + blocks - 1) * self.stride)
                            run_key = address, blocks, last_size
                            mapping = stages.start() if stages else None
                            hit = self._hold_run(run_key, stages, mapping)
                            if hit is None:
                                counters["read_ds_map_run_misses"] += 1
                            else:
                                held, aliases = hit
                                if stages:
                                    stages.finish("map_blocks", mapping)
                                counters["read_ds_map_hits"] += blocks
                                counters["read_ds_map_run_hits"] += 1
                                counters["read_ds_map_run_blocks"] += blocks
                                if aliases is not None:
                                    result = cpu_plan.window(self, spans, base, size, offset, guard, counters, held,
                                                             window_size, bound, stages=stages, aliases=aliases)
                                    if result is None:
                                        raise ValueError("invalid fragmented DS window")
                                    counters.update(read_ds_map_run_batches=1, read_ds_map_run_bytes=window_size,
                                                    read_ds_map_run_fragmented_batches=1)
                                    yield result
                                    return
                    if held:
                        payload = window_size
                        entry = held[address]
                        if entry.alias + delta + payload > (1 << 64) - 1:
                            raise ValueError("invalid DS device alias")
                        plan = _DirectPlan(spans, payload, self.library.hisparse_copy_registered,
                                           owners=leases, absolute=True)
                        plan.width, plan.bound, plan.alias = width, bound, entry.alias + delta
                        plan.convert = self.cpu_plan.hisparse_direct_window
                        counters.update(read_ds_map_linear_batches=1, read_ds_map_vector_batches=1,
                                        read_ds_map_linear_blocks=blocks)
                        if blocks == 1:
                            counters.update(read_ds_map_direct_batches=1, read_ds_map_direct_bytes=payload)
                        else:
                            counters.update(read_ds_map_run_batches=1, read_ds_map_run_bytes=payload)
                        yield plan, payload
                        return
                if len(leases) == len(items) == 1 and (self.cpu_plan is not None or len(spans) >= 32):
                    result = None
                    if self.cpu_plan is not None:
                        result = cpu_plan.window(self, spans, base, size, offset, guard, counters, held,
                                                 len(lease.view), bound, stages=stages)
                    if result is None:
                        if stages:
                            result = stages.call("map_vector", self._window, spans, base, size, offset, guard, counters, held)
                        else:
                            result = self._window(spans, base, size, offset, guard, counters, held)
                    if run_key is not None:
                        self._remember_run(run_key, held, counters)
                    yield result
                    return
                for src, dest, length in spans.tolist():
                    pos = offset + src
                    payload += length
                    while length:
                        block = pos // self.stride * self.stride
                        address = base + block
                        if address not in held:
                            with self.lock:
                                if self.faulted:
                                    raise ops.DrainError("DS registration cache quarantined")
                                held[address] = self._acquire(address, min(self.stride, size - block), guard, counters)
                        entry = held[address]
                        delta = pos - block
                        take = min(entry.size - delta, length)
                        if take <= 0:
                            raise ValueError("DS mapping no longer spans the requested bytes")
                        rows.append((entry.alias + delta, dest, take))
                        pos, dest, length = pos + take, dest + take, length - take
            if not rows:
                raise _Declined("empty")
            end = 0
            for dest, size in sorted((d, n) for _, d, n in rows):
                if dest < end:
                    raise _Declined("overlap")
                end = dest + size
            yield np.asarray(rows, dtype=np.uint64), payload
        except ops.DrainError:
            with self.lock:
                self.faulted = True
            ops._quarantined.append((leases, self))
            held = {}
            raise
        finally:
            if held:
                release = stages.start() if stages else None
                with self.lock:
                    for region in held.values():
                        region.users -= 1
                if stages:
                    stages.finish("map_unhold", release)

    def close(self):
        with self.lock:
            if self.faulted or any(entry.users for entry in self.regions.values()):
                raise ops.DrainError("DS CUDA mappings are still in use or quarantined")
            if self.regions:
                import torch

                with torch.cuda.device(self.device):
                    for address in list(self.regions):
                        self._remove(address)


def gather_registered(transfer, leases, items, stream, *, pending=None):
    import torch

    target = items[0][1]
    counters = Counter()
    stages = getattr(transfer, "read_stages", None)
    preparing = stages.start() if stages else None
    start = perf_counter_ns() if transfer.profile else 0
    try:
        lib = ops._native()
        if not all(hasattr(lib, name) for name in
                   ("hisparse_copy_registered", "hisparse_map_host", "hisparse_unmap_host")):
            raise _Declined("library")
        if any(item[1] is not target for item in items):
            raise _Declined("targets")
        dst = ops._bytes(target, True)
        stream = stream if stream is not None else torch.cuda.current_stream(dst.device)
        if stream.device != dst.device:
            raise ValueError("stream belongs to a different device")
        with torch.cuda.device(dst.device):
            if torch.cuda.is_current_stream_capturing():
                raise RuntimeError("DS host registration requires eager execution")
            cache = transfer.store.read_mapping_cache(
                lambda: ReadMappings(transfer.ds_map_bytes, dst.device, lib, ops._pinned_quota))
            if dst.device != cache.device or transfer.ds_map_bytes != cache.limit:
                raise _Declined("device")
            guard = cache.plan(leases, items, len(dst), counters, direct=True, stages=stages)
            if pending is not None:
                from contextlib import nullcontext
                guard = nullcontext(pending.enter_context(guard))
            with guard as (runs, payload):
                plan = runs if isinstance(runs, _DirectPlan) else _MappedPlan(
                    runs, payload, lib.hisparse_copy_registered, owners=leases, absolute=True)
                reuse = int(os.getenv("HISPARSE_PACK_REUSE_BYTES", "0"))
                if transfer.profile:
                    prepared = perf_counter_ns()
                    counters["read_ds_map_prepare_ns"] = prepared - start
                detail = counters if transfer.profile else None
                if stages:
                    stages.finish("map_prepare", preparing)
                    posting = stages.start()
                ticket = _submit(plan, dst, stream, None, detail, reuse, stages=stages)
                if ticket is None:
                    with cache.lock:
                        freed = cache._evict(counters)
                    if freed:
                        ticket = _submit(plan, dst, stream, None, detail, reuse, stages=stages)
                    if ticket is None:
                        raise _Declined("descriptors")
                submitted = perf_counter_ns() if transfer.profile else 0
                if stages:
                    stages.finish("map_submit", posting)
                if pending is None:
                    if stages:
                        stages.wait(ticket)
                    else:
                        ticket.wait()
                elif stages:
                    pending.callback(stages.wait, ticket, window=getattr(pending, "_read_window", None))
                else:
                    pending.callback(ticket.wait)
                fences = getattr(pending, "_window_fences", None)
                if fences is not None:
                    fences.attach(pending, ticket, stream)
                if transfer.profile:
                    counters["read_ds_map_submit_ns"] = submitted - prepared
                    counters["read_ds_map_wait_ns"] = perf_counter_ns() - submitted
                counters.update(read_ds_map_batches=1, read_ds_map_bytes=payload, read_ds_map_spans=len(plan.runs))
                return payload, submitted
    except _Declined as exc:
        counters["read_ds_map_fallback_" + str(exc)] += 1
        if transfer.ds_map_required:
            raise RuntimeError(f"DS mapped gather required but unavailable ({exc})") from exc
        return None
    finally:
        if transfer.profile:
            with transfer._lock:
                transfer._counts.update(counters)
