import ctypes
import os
import sys
from collections import OrderedDict
from functools import lru_cache
from mmap import PAGESIZE
from threading import Lock

import numpy as np

from .layout import compile_spans, merge_adjacent_spans


def _tensor(x):
    torch = sys.modules.get("torch")
    return torch is not None and isinstance(x, torch.Tensor)


def _bytes(x, writable):
    if _tensor(x):
        import torch

        if x.layout != torch.strided or x.is_conj() or x.is_neg():
            raise ValueError("expected a physical strided tensor")
        size = (
            (1 + sum((n - 1) * s for n, s in zip(x.shape, x.stride())))
            * x.element_size()
            if x.numel()
            else 0
        )
        flat = torch.empty(0, dtype=torch.uint8, device=x.device).set_(
            x.untyped_storage(), x.storage_offset() * x.element_size(), (size,), (1,)
        )
        if flat.is_cuda:
            return flat
        if flat.device.type != "cpu":
            raise ValueError("unsupported device")
        x = flat.numpy()
    view = memoryview(x).cast("B")
    if writable and view.readonly:
        raise ValueError("destination is read-only")
    return np.frombuffer(view, dtype=np.uint8)


@lru_cache(maxsize=1)
def _native():
    path = os.environ.get("HISPARSE_OPS_LIBRARY")
    if not path:
        return None
    lib = ctypes.CDLL(path)
    ptr, size = ctypes.c_void_p, ctypes.c_size_t
    lib.hisparse_copy_host.argtypes = [ptr, size, ptr, size, ptr, size]
    if hasattr(lib, "hisparse_gather_uva"):
        lib.hisparse_gather_uva.argtypes = [ptr, ctypes.c_uint, ptr]
    if hasattr(lib, "hisparse_copy_device"):
        lib.hisparse_copy_device.argtypes = [ptr, ptr, ptr, size, ptr]
    if hasattr(lib, "hisparse_map_host") and hasattr(lib, "hisparse_unmap_host"):
        lib.hisparse_map_host.argtypes = [ptr, size, ctypes.c_int, ctypes.POINTER(ptr)]
        lib.hisparse_unmap_host.argtypes = [ptr]
    return lib


def _contiguous(spans, axis):
    return len(spans) == 1 or np.array_equal(
        spans[:-1, axis] + spans[:-1, 2], spans[1:, axis]
    )


def _host_copy(src, dst, spans):
    lib = _native()
    if lib is not None:
        if lib.hisparse_copy_host(
            src.ctypes.data,
            src.size,
            dst.ctypes.data,
            dst.size,
            spans.ctypes.data,
            len(spans),
        ):
            raise ValueError("invalid host copy")
        return
    if _contiguous(spans, 0) and _contiguous(spans, 1):
        first, last = spans[0], spans[-1]
        dst[first[1] : last[1] + last[2]] = src[first[0] : last[0] + last[2]]
        return
    for start, target, size in spans:
        dst[target : target + size] = src[start : start + size]


class DrainError(RuntimeError):
    """Device accesses may still own the buffers."""

    host_cache_drain_unknown = True


class DrainedWriteError(RuntimeError):
    """All submitted writes drained, but some requested bytes could not be delivered."""


_quarantined = []


class _PinnedBudget:
    def __init__(self, limit):
        if limit < 25:
            raise ValueError(
                "pinned budget must fit one byte and one transfer descriptor"
            )
        self.limit = limit
        self.used = 0
        self.peak = 0
        self.lock = Lock()
        self.idle = OrderedDict()
        self.idle_bytes = 0
        self.events = OrderedDict()
        self.event_hits = self.event_misses = 0
        self.epoch = 0

    def _trim(self, maximum):
        evicted = []
        while self.idle_bytes > maximum or len(self.idle) > 64:
            _, slot = self.idle.popitem(last=False)
            self.idle_bytes -= slot.capacity
            evicted.append(slot)
        return evicted

    def reserve(self, staging, mapping):
        with self.lock:
            free = self.limit - self.used
            mapped = 0 < mapping <= free
            charge = max(staging, mapping) if mapped else staging
            if charge > free:
                raise BufferError("HiSparse process pinned budget exhausted")
            if self.idle_bytes > free - charge:
                # Keep evicted allocations alive until outside the lock.
                _evicted = self._trim(free - charge)
            self.used += charge
            self.peak = max(self.peak, self.used + self.idle_bytes)
        return charge, mapped

    def acquire_pack(self, key, size, maximum):
        with self.lock:
            if self.used + size > self.limit:
                raise BufferError("HiSparse process pinned budget exhausted")
            slot = self.idle.pop(key, None)
            if slot is not None:
                self.idle_bytes -= slot.capacity
            reuse = slot is not None and size <= slot.capacity <= maximum
            self.used += slot.capacity if reuse else size
            evicted = self._trim(min(maximum, self.limit - self.used))
            self.peak = max(self.peak, self.used + self.idle_bytes)
            count = len(evicted) + int(slot is not None and not reuse)
            return slot if reuse else None, self.epoch, count

    def retire_pack(self, key, slot, maximum, epoch):
        with self.lock:
            self.used -= slot.capacity
            if self.epoch != epoch:
                return 0
            old = self.idle.get(key)
            if old is not None:
                if old.capacity >= slot.capacity:
                    return 0
                self.idle_bytes -= old.capacity
            self.idle[key] = slot
            self.idle.move_to_end(key)
            self.idle_bytes += slot.capacity
            evicted = self._trim(maximum)
            return len(evicted) + int(old is not None)

    def clear_packs(self):
        with self.lock:
            self.epoch += 1
            ready, self.idle = self.idle, OrderedDict()
            _events, self.events = self.events, OrderedDict()
            self.idle_bytes = 0
        return len(ready)

    def acquire_event(self, key):
        with self.lock:
            event = self.events.pop(key, None)
            if event is None:
                self.event_misses += 1
            else:
                self.event_hits += 1
            return event, self.epoch

    def retire_event(self, key, event, epoch):
        with self.lock:
            if self.epoch == epoch and key not in self.events:
                self.events[key] = event
                if len(self.events) > 64:
                    _evicted = self.events.popitem(last=False)

    def release(self, charge):
        with self.lock:
            self.used -= charge


_pinned_quota = _PinnedBudget(int(os.getenv("HISPARSE_MAX_PINNED_BYTES", "67108864")))


def clear_pack_cache():
    """Drop idle scratch and events. Outstanding transfers retain their charges."""
    return _pinned_quota.clear_packs()


def _registration_bytes(host):
    end = host.ctypes.data % PAGESIZE + len(host)
    return ((end + PAGESIZE - 1) // PAGESIZE) * PAGESIZE


def pinned_budget_stats():
    with _pinned_quota.lock:
        return {
            "limit_bytes": _pinned_quota.limit,
            "reserved_bytes": _pinned_quota.used,
            "peak_reserved_bytes": _pinned_quota.peak,
            "idle_pack_bytes": _pinned_quota.idle_bytes,
            "idle_pack_slots": len(_pinned_quota.idle),
            "idle_event_slots": len(_pinned_quota.events),
            "event_reuse_hits": _pinned_quota.event_hits,
            "event_reuse_misses": _pinned_quota.event_misses,
        }


def _completion_event(stream, cleanup=None):
    import torch

    if os.getenv("HISPARSE_REUSE_EVENTS") != "1":
        return torch.cuda.Event(blocking=True), cleanup
    quota = _pinned_quota
    key = stream.device, stream.cuda_stream
    event, epoch = quota.acquire_event(key)
    if event is None:
        event = torch.cuda.Event(blocking=True)

    def release():
        if cleanup is not None:
            cleanup()
        quota.retire_event(key, event, epoch)

    return event, release


class Completion:
    def __init__(
        self, event=None, buffers=(), finalize=None, release=None, *, path="empty"
    ):
        self.path = path
        self.copied_bytes = 0
        self._event = event
        self._buffers = buffers
        self._finalize = finalize
        self._release = release
        self._error = None
        self._reservation = None
        self._lock = Lock() if event is not None else None

    def wait(self):
        if self._lock is not None:
            with self._lock:
                self._wait()

    def _wait(self):
        if self._error:
            raise self._error
        if self._event is None:
            return
        try:
            self._event.synchronize()
        except BaseException as exc:
            _quarantined.append(self._buffers)
            self._error = DrainError("device stream did not confirm completion")
            raise self._error from exc
        try:
            if self._finalize:
                self._finalize()
        except BaseException as exc:
            self._error = exc
            raise
        finally:
            try:
                if self._release:
                    self._release()
                if self._reservation:
                    quota, charge = self._reservation
                    quota.release(charge)
                    self._reservation = None
            except BaseException as exc:
                self._error = exc
                raise
            finally:
                self._event = self._release = self._finalize = None
                self._buffers = ()

    def __del__(self):
        if self._event is not None and self._error is None:
            self.wait()


def _device_copy(src, dst, spans, stream, keep):
    import torch

    lib = _native()
    if lib and hasattr(lib, "hisparse_copy_device"):
        host_plan = torch.from_numpy(spans).pin_memory()
        keep.append(host_plan)
        plan = torch.empty_like(host_plan, device=stream.device)
        keep.append(plan)
        plan.copy_(host_plan, non_blocking=True)
        src_ptr = src if isinstance(src, int) else src.data_ptr()
        dst_ptr = dst if isinstance(dst, int) else dst.data_ptr()
        status = lib.hisparse_copy_device(
            src_ptr, dst_ptr, plan.data_ptr(), len(spans), stream.cuda_stream
        )
        if status:
            raise RuntimeError(f"CUDA gather/scatter launch failed ({status})")
    else:
        for start, target, size in spans.tolist():
            dst.narrow(0, target, size).copy_(
                src.narrow(0, start, size), non_blocking=True
            )


def _waves(spans, budget, max_spans=None):
    if budget < 1:
        raise ValueError("staging budget must be positive")
    longest = int(spans[:, 2].max())
    if longest <= budget:
        count = min(budget // longest, max_spans or len(spans))
        for start in range(0, len(spans), count):
            yield spans[start : start + count]
        return
    for src, dst, size in spans:
        for offset in range(0, int(size), budget):
            yield np.array(
                [[src + offset, dst + offset, min(size - offset, budget)]],
                dtype=np.int64,
            )


def _submit(
    source, destination, src_layout, dst_layout, pairs, stream, mapped, writing
):
    src, dst = _bytes(source, False), _bytes(destination, True)
    device_src, device_dst = _tensor(src), _tensor(dst)
    if (writing and device_dst) or (not writing and device_src):
        raise ValueError("expected a host buffer on the store side")
    spans = compile_spans(src_layout, dst_layout, pairs, len(src), len(dst))
    if not len(spans):
        return Completion()
    copied_bytes = (
        len(spans)
        // len(src_layout.segments)
        * sum(s.length for s in src_layout.segments)
    )
    if not device_src and not device_dst:
        if np.shares_memory(src, dst):
            raise ValueError("overlapping buffers")
        _host_copy(src, dst, spans)
        done = Completion(path="host")
        done.copied_bytes = copied_bytes
        return done

    import torch

    device = src.device if device_src else dst.device
    stream = stream if stream is not None else torch.cuda.current_stream(device)
    if stream.device != device:
        raise ValueError("stream belongs to a different device")
    budget = int(os.environ.get("HISPARSE_STAGING_BYTES", "4194304"))
    quota = _pinned_quota
    budget = min(budget, quota.limit - 24)
    longest = min(int(spans[:, 2].max()), budget)
    max_spans = max(1, quota.limit // (max(1, longest) + 24))
    first_path = None
    ticket = None
    registration = _registration_bytes(dst if device_src else src) if mapped else 0
    for wave in _waves(spans, budget, max_spans):
        if ticket is not None:
            ticket.wait()
        plan_bytes = wave.nbytes
        staging_bytes = int(wave[:, 2].sum()) + plan_bytes
        mapping_bytes = registration + plan_bytes if mapped else 0
        charge, attempt_map = quota.reserve(staging_bytes, mapping_bytes)
        try:
            ticket = _cuda_chunk(src, dst, wave, stream, attempt_map, device_src)
        except DrainError:
            raise
        except BaseException:
            quota.release(charge)
            raise
        ticket._reservation = (quota, charge)
        first_path = first_path or ticket.path
        if ticket.path != first_path:
            first_path = "mixed"
    ticket.path = first_path
    ticket.copied_bytes = copied_bytes
    return ticket


def _cuda_chunk(src, dst, spans, stream, mapped, device_src):
    import torch

    device = stream.device
    host = dst if device_src else src
    keep = [src, dst, stream]
    release = finalize = None
    with torch.cuda.device(device), torch.cuda.stream(stream):
        if torch.cuda.is_current_stream_capturing():
            raise RuntimeError("host binding and transfers require eager execution")
        try:
            alias = ctypes.c_void_p()
            lib = _native() if mapped else None
            status = -1
            if (lib and hasattr(lib, "hisparse_copy_device") and hasattr(lib, "hisparse_map_host")
                    and hasattr(lib, "hisparse_unmap_host")):
                status = lib.hisparse_map_host(
                    host.ctypes.data,
                    len(host),
                    int(not host.flags.writeable),
                    ctypes.byref(alias),
                )
                if status == -2:
                    _quarantined.append(keep)
                    raise DrainError(
                        "host region is still registered after a mapping failure"
                    )
                if status > 0:
                    raise RuntimeError(f"CUDA host registration failed ({status})")
            direct = status == 0
            if direct:

                def release():
                    try:
                        with torch.cuda.device(device):
                            if lib.hisparse_unmap_host(host.ctypes.data):
                                raise RuntimeError("CUDA unregister failed")
                    except BaseException as exc:
                        _quarantined.append(keep)
                        raise DrainError(
                            "CUDA did not release the host registration"
                        ) from exc

                _device_copy(
                    src if device_src else alias.value,
                    alias.value if device_src else dst,
                    spans,
                    stream,
                    keep,
                )
            elif len(spans) == 1:
                start, target, size = spans[0].tolist()
                pinned = torch.empty(size, dtype=torch.uint8, pin_memory=True)
                keep.append(pinned)
                local = pinned.numpy()
                if device_src:
                    pinned.copy_(src.narrow(0, start, size), non_blocking=True)

                    def finalize():
                        dst[target:target + size] = local
                else:
                    local[:] = src[start:start + size]
                    dst.narrow(0, target, size).copy_(pinned, non_blocking=True)
            else:
                sizes = spans[:, 2]
                dense = np.cumsum(sizes) - sizes
                total = int(dense[-1] + sizes[-1])
                pinned = torch.empty(total, dtype=torch.uint8, pin_memory=True)
                keep.append(pinned)
                local = pinned.numpy()
                if device_src:
                    if _contiguous(spans, 0):
                        packed = src.narrow(0, int(spans[0, 0]), total)
                    else:
                        packed = torch.empty(total, dtype=torch.uint8, device=device)
                        source_plan = np.column_stack((spans[:, 0], dense, sizes))
                        keep.append(packed)
                        _device_copy(src, packed, source_plan, stream, keep)
                    pinned.copy_(packed, non_blocking=True)
                    target_plan = np.column_stack((dense, spans[:, 1], sizes))

                    def finalize():
                        _host_copy(local, dst, target_plan)
                else:
                    source_plan = np.column_stack((spans[:, 0], dense, sizes))
                    _host_copy(src, local, source_plan)
                    if _contiguous(spans, 1):
                        dst.narrow(0, int(spans[0, 1]), total).copy_(
                            pinned, non_blocking=True
                        )
                    else:
                        packed = torch.empty_like(pinned, device=device)
                        keep.append(packed)
                        packed.copy_(pinned, non_blocking=True)
                        target_plan = np.column_stack((dense, spans[:, 1], sizes))
                        _device_copy(packed, dst, target_plan, stream, keep)
            event, on_complete = _completion_event(stream, release)
            event.record(stream)
        except BaseException:
            try:
                stream.synchronize()
            except BaseException as exc:
                _quarantined.append(keep)
                raise DrainError("CUDA submission could not be drained") from exc
            if release:
                release()
            raise
    return Completion(
        event, keep, finalize, on_complete, path="mapped" if direct else "staging"
    )


def gather_rows(
    src_buffer, dst_tensor, src_layout, dst_layout, pairs, *, stream=None, mapped=False
):
    return _submit(
        src_buffer, dst_tensor, src_layout, dst_layout, pairs, stream, mapped, False
    )


def _uva_min_spans():
    minimum = int(os.getenv("HISPARSE_UVA_MIN_SPANS", "0"))
    if not 0 <= minimum <= 128:
        raise ValueError("HISPARSE_UVA_MIN_SPANS must be between 0 and 128")
    return minimum


def _uva_plan(prepared, minimum):
    count = sum(len(rows) for _, _, rows in prepared)
    if not minimum or not minimum <= count <= 128:
        return None
    descriptors = []
    for source, dest, rows in prepared:
        src = source.data_ptr()
        dst = dest.data_ptr()
        descriptors.extend((src, start, dst + target, size) for start, target, size in rows)
    end = -1
    for address, size in sorted((row[2], row[3]) for row in descriptors):
        if address < end:
            return None
        end = address + size
    return np.asarray(descriptors, dtype=np.uint64)


def _uva_gather(prepared, stream, minimum, copied, *, path):
    lib = _native()
    launch = getattr(lib, "hisparse_gather_uva", None)
    if launch is None:
        return None
    plan = _uva_plan(prepared, minimum)
    if plan is None:
        return None
    event, release = _completion_event(stream)
    try:
        status = launch(plan.ctypes.data, len(plan), stream.cuda_stream)
        if status == -1:
            if release:
                release()
            return None
        if status:
            raise RuntimeError(f"CUDA mapped gather failed ({status})")
        event.record(stream)
    except BaseException:
        try:
            stream.synchronize()
        except BaseException as exc:
            _quarantined.append((prepared, stream))
            raise DrainError("mapped gather did not drain") from exc
        raise
    done = Completion(event, (prepared, stream), release=release, path=path)
    done.copied_bytes = copied
    done.mapped_stats = dict(read_uva_batches=1, read_uva_pages=len(prepared), read_uva_spans=len(plan),
                             read_uva_plan_bytes=24 * len(plan), read_uva_selected_bytes=copied)
    return done


def gather_cached_rows(source, destination, src_layout, dst_layout, pairs, *, stream=None):
    """Copy from an already pinned cache slot, keeping it live through the consumer stream event."""
    if not _tensor(destination) or not destination.is_cuda:
        return gather_rows(source, destination, src_layout, dst_layout, pairs, stream=stream)
    return gather_cached_batch([(source, destination, src_layout, dst_layout, pairs)], stream=stream)


def gather_cached_batch(items, *, stream=None):
    """Validate all pinned sources before issuing one ordered group on a single stream."""
    import torch

    prepared = []
    copied = 0
    previous = object()
    for source, destination, src_layout, dst_layout, pairs in items:
        if (not _tensor(source) or source.device.type != "cpu" or source.dtype != torch.uint8
                or not source.is_contiguous() or not source.is_pinned()):
            raise ValueError("CUDA cache hits require a contiguous pinned byte tensor")
        if destination is not previous:
            if not _tensor(destination) or not destination.is_cuda:
                raise ValueError("a pinned batch requires CUDA destinations")
            dst = _bytes(destination, True)
            if stream is None:
                stream = torch.cuda.current_stream(dst.device)
            if stream.device != dst.device:
                raise ValueError("stream belongs to a different device")
            previous = destination
        src = source if source.ndim == 1 else source.view(-1)
        spans = merge_adjacent_spans(compile_spans(src_layout, dst_layout, pairs, src.numel(), dst.numel()))
        if len(spans):
            rows = spans.tolist()
            prepared.append((src, dst, rows))
            copied += sum(size for _, _, size in rows)
    return _submit_cached(prepared, stream, copied)


def _gather_planned(copies, stream):
    """Submit the slot and target spans checked by the native row planner."""
    import torch

    source = copies[0][0]
    if (not _tensor(source) or source.device.type != "cpu" or source.dtype != torch.uint8
            or source.ndim != 1 or not source.is_contiguous() or not source.is_pinned()):
        raise ValueError("expected pinned row slab")
    if stream is None:
        stream = torch.cuda.current_stream(copies[0][1].device)
    prepared, copied = [], 0
    for src, dst, spans in copies:
        if src is not source or not dst.is_cuda or stream.device != dst.device:
            raise ValueError("invalid row source or destination")
        rows = spans.tolist()
        prepared.append((src, dst, rows))
        copied += sum(size for _, _, size in rows)
    return _submit_cached(prepared, stream, copied)


def write_pinned_rows(source, destination, src_layout, dst_layout, pairs, *, stream=None, allocation=None):
    """Copy CUDA rows directly into an already pinned private tail."""
    import torch

    if (not _tensor(destination) or destination.device.type != "cpu" or destination.dtype != torch.uint8
            or destination.ndim != 1 or not destination.is_contiguous() or not destination.is_pinned()):
        raise ValueError("expected a pinned byte destination")
    if not _tensor(source) or not source.is_cuda:
        raise ValueError("expected a CUDA source")
    src = _bytes(source, False)
    if stream is None:
        stream = torch.cuda.current_stream(src.device)
    if stream.device != src.device:
        raise ValueError("stream belongs to a different device")
    spans = merge_adjacent_spans(compile_spans(src_layout, dst_layout, pairs, src.numel(), destination.numel()))
    if not len(spans):
        return Completion()
    rows = spans.tolist()
    return _submit_cached([(src, destination, rows)], stream, sum(size for _, _, size in rows),
                          writing=True, allocation=allocation)


def _submit_cached(prepared, stream, copied, *, writing=False, allocation=None):
    import torch

    if not prepared:
        return Completion()
    with torch.cuda.stream(stream):
        if torch.cuda.is_current_stream_capturing():
            raise RuntimeError("host-cache copies require eager CUDA execution")
        minimum = 0 if writing else _uva_min_spans()
        if minimum:
            done = _uva_gather(prepared, stream, minimum, copied, path="host_cache")
            if done is not None:
                return done
        event, release = _completion_event(stream)
        keep = (prepared, stream, allocation) if writing else (prepared, stream)
        try:
            for src, dst, rows in prepared:
                for start, target, size in rows:
                    dst.narrow(0, target, size).copy_(src.narrow(0, start, size), non_blocking=True)
            event.record(stream)
        except BaseException:
            try:
                stream.synchronize()
            except BaseException as exc:
                _quarantined.append(keep)
                raise DrainError("host-cache copy could not be drained") from exc
            raise
    done = Completion(event, keep, release=release, path="tail_pinned" if writing else "host_cache")
    if minimum:
        done.mapped_stats = dict(read_uva_fallbacks=1)
    done.copied_bytes = copied
    return done


def write_blocks(
    src_tensor, dst_buffer, src_layout, dst_layout, pairs, *, stream=None, mapped=False
):
    return _submit(
        src_tensor, dst_buffer, src_layout, dst_layout, pairs, stream, mapped, True
    )
