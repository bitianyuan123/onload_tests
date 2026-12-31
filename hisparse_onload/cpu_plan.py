"""Bounded host plans for registered windows and mixed-residency decode."""

import ctypes as ct
import os
from functools import lru_cache

import numpy as np

from . import ops

_MAX_SLOTS = 1 << 24


class _Routes(ct.Structure):
    _fields_ = [(key, ct.c_void_p) for key in ("mapped", "cached", "local", "remote")] + [
        ("counts", ct.c_size_t * 4)
    ]


def library():
    if os.getenv("HISPARSE_CPU_PLANS", "1") != "1":
        return None
    return _configure(ops._native())


@lru_cache(maxsize=2)
def _configure(lib):
    if not isinstance(lib, ct.CDLL) or not all(
        hasattr(lib, name)
        for name in ("hisparse_route_rows", "hisparse_uniform_window", "hisparse_window_alias")
    ):
        return None
    p, s = ct.c_void_p, ct.c_size_t
    lib.hisparse_route_rows.argtypes = [p, s, s, s, s, s, s, p, p, p, p, ct.POINTER(_Routes)]
    lib.hisparse_uniform_window.argtypes = [p, s, s, s, s, s, s, p, p, p]
    lib.hisparse_window_alias.argtypes = [p, s, p, s, s]
    if hasattr(lib, "hisparse_direct_window"):
        lib.hisparse_direct_window.argtypes = [p, s, s, s, s, ct.c_uint64, p, p]
    if hasattr(lib, "hisparse_mapped_pairs"):
        lib.hisparse_mapped_pairs.argtypes = [p, s, s, p, s, s, p, p]
    if hasattr(lib, "hisparse_pack_misses"):
        lib.hisparse_pack_misses.argtypes = [p, p, p, s, s, p, s]
    if hasattr(lib, "hisparse_disjoint_slots"):
        lib.hisparse_disjoint_slots.argtypes = [p, s, s, s, s, p]
    return lib


def disjoint(rows, slots):
    if (
        not 128 <= len(rows) <= 1 << 20
        or not 0 < slots <= _MAX_SLOTS
        or rows.dtype not in (np.int32, np.int64)
        or not rows.flags.c_contiguous
        or not rows.flags.aligned
    ):
        return False
    lib = library()
    if not hasattr(lib, "hisparse_disjoint_slots"):
        return False
    seen = np.zeros((slots + 63) // 64, dtype=np.uint64)
    if lib.hisparse_disjoint_slots(
        rows.ctypes.data, len(rows), rows.itemsize, rows.shape[1], slots, seen.ctypes.data
    ):
        raise ValueError("indexed windows require disjoint destinations")
    return True


def route(source, rows, slots, *, scratch=None):
    n = len(rows)
    if (
        n < 128
        or not 0 < slots <= _MAX_SLOTS
        or rows.dtype not in (np.int32, np.int64)
        or not rows.flags.c_contiguous
        or not rows.flags.aligned
        or n > 1 << 20
    ):
        return None
    if n > slots:
        raise ValueError("duplicate hot slot")
    words = (slots + 63) // 64
    buffers = scratch.get("buffers") if scratch is not None else None
    if (buffers is None or buffers[0].shape[1] < n or len(buffers[2]) < words or buffers[1].dtype != rows.dtype):
        buffers = (np.empty((2, n, 3), np.int64), np.empty((2, n, 2), rows.dtype), np.empty(words, np.uint64))
        if scratch is not None:
            scratch["buffers"] = buffers
            source.counters["route_allocations"] += 1
    elif scratch is not None:
        source.counters["route_reuses"] += 1
    (direct, cached), (local, remote), seen = buffers
    seen[:words].fill(0)
    out = _Routes(direct.ctypes.data, cached.ctypes.data, local.ctypes.data, remote.ctypes.data)
    status = source.cpu_plan.hisparse_route_rows(
        rows.ctypes.data,
        n,
        rows.itemsize,
        slots,
        len(source.shm),
        source.page_rows,
        source.width,
        source.shm.ctypes.data,
        source.cached.ctypes.data,
        source.local_blocks.ctypes.data,
        seen.ctypes.data,
        ct.byref(out),
    )
    if status:
        raise ValueError("invalid resident plan or duplicate hot slot")
    a, b, c, d = out.counts
    source.counters["native_route_batches"] += 1
    return direct[:a] if a else None, cached[:b] if b else None, local[:c], remote[:d]


def window(cache, spans, base, size, offset, guard, counters, held, payload, bound, *, stages=None, aliases=None):
    from .mapped_read import _Declined

    if (
        spans.dtype != np.int64
        or not spans.flags.c_contiguous
        or not spans.flags.aligned
        or spans.shape[1:] != (3,)
        or not 0 < len(spans) <= 1 << 20
    ):
        return None
    stride = cache.stride
    first, delta = divmod(offset, stride)
    blocks = (delta + payload + stride - 1) // stride
    width = int(spans[0, 2])
    if not 0 < width <= stride or not 0 < blocks <= 65536 or not 0 < bound // width <= _MAX_SLOTS:
        return None
    start = stages.start() if stages else None
    seen = np.zeros((bound // width + 63) // 64, dtype=np.uint64)
    touched = np.zeros(blocks, dtype=np.uint8)
    runs = np.empty((2 * len(spans), 3), dtype=np.uint64)
    n = cache.cpu_plan.hisparse_uniform_window(
        spans.ctypes.data,
        len(spans),
        payload,
        bound,
        delta,
        stride,
        width,
        seen.ctypes.data,
        touched.ctypes.data,
        runs.ctypes.data,
    )
    if stages:
        stages.finish("map_split", start)
    if n == 0:
        return None
    if n == -2:
        raise _Declined("overlap")
    if n < 0:
        raise ValueError("span outside registered window")
    if aliases is None:
        start = stages.start() if stages else None
        aliases = np.zeros(blocks, dtype=np.uint64)
        indices = np.flatnonzero(touched).tolist()
        locking = stages.start() if stages else None
        with cache.lock:
            if stages:
                stages.finish("map_lock", locking)
            if cache.faulted:
                raise ops.DrainError("DS registration cache quarantined")
            for i in indices:
                block = (first + i) * stride
                address = base + block
                entry = held[address] = cache._acquire(address, min(stride, size - block), guard, counters)
                aliases[i] = entry.alias
        if stages:
            stages.finish("map_blocks", start)
        mapped = len(indices)
    else:
        if aliases.shape != (blocks,) or aliases.dtype != np.uint64 or not aliases.flags.c_contiguous:
            raise ValueError("invalid registered alias table")
        mapped = blocks
    start = stages.start() if stages else None
    if cache.cpu_plan.hisparse_window_alias(runs.ctypes.data, n, aliases.ctypes.data, blocks, stride):
        raise ValueError("invalid registered alias")
    if stages:
        stages.finish("map_alias", start)
    counters["read_ds_map_vector_batches"] += 1
    counters["read_ds_map_linear_batches"] += 1
    counters["read_ds_map_linear_blocks"] += mapped
    counters["read_ds_map_split_rows"] += n - len(spans)
    return runs[:n], width * len(spans)


def pack_misses(source, destination, counts, size):
    if not 0 < size <= 1 << 22 or any(
        a.dtype != np.int32 or not a.flags.c_contiguous or not a.flags.aligned for a in (source, destination, counts)
    ):
        return None
    if source.ndim != 2 or source.shape != destination.shape or counts.shape != (len(source),):
        raise ValueError("invalid miss plan")
    pack = getattr(library(), "hisparse_pack_misses", None)
    if pack is None:
        return None
    out = np.empty((size, 2), dtype=np.int32)
    n = pack(source.ctypes.data, destination.ctypes.data, counts.ctypes.data, *source.shape, out.ctypes.data, size)
    if n < 0:
        raise ValueError("invalid miss count or output capacity")
    return out[:n]
