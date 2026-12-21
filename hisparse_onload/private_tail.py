"""Unpublished, append-only decode pages, scoped to a single eager worker."""

import ctypes
import os
from bisect import bisect_left
from operator import index
from threading import Lock
from time import perf_counter_ns
from weakref import finalize

from . import ops
from .ops import DrainError, _quarantined, gather_cached_rows, gather_rows, write_blocks, write_pinned_rows


class _Storage(bytearray):
    pass


class TailPool:
    def __init__(self, capacity):
        if capacity < 0:
            raise ValueError("private tail budget cannot be negative")
        self.capacity = capacity
        self.used = self.peak = 0
        self._lock = Lock()
        mode = os.getenv("HISPARSE_TAIL_ARENA", "off")
        mode = {"0": "off", "1": "host", "2": "pinned"}.get(mode, mode)
        self._arena = self._pinned = None
        if mode not in ("off", "host", "pinned"):
            raise ValueError("invalid private tail arena")
        if mode == "off" or not capacity:
            return
        self._free = [(0, capacity)]
        self._allocations = self._reuses = self._fragmented = self._touched = 0
        if mode == "host":
            self._arena = bytearray(capacity)
            return
        import torch

        quota = ops._pinned_quota
        charge, _ = quota.reserve(capacity, 0)
        try:
            self._pinned = torch.empty(capacity, device="cpu", dtype=torch.uint8, pin_memory=True)
            if not self._pinned.is_pinned():
                raise RuntimeError("tail arena requires pinned CPU memory")
            self._arena = self._pinned.numpy()
            finalize(self, quota.release, charge)
        except BaseException:
            quota.release(charge)
            raise

    def stats(self):
        with self._lock:
            counts = dict(tail_capacity_bytes=self.capacity, tail_used_bytes=self.used, tail_peak_bytes=self.peak)
            if self._arena is not None:
                counts.update(tail_arena_bytes=self.capacity,
                              tail_arena_pinned_bytes=self.capacity if self._pinned is not None else 0,
                              tail_arena_allocations=self._allocations, tail_arena_reuses=self._reuses,
                              tail_arena_fragmented=self._fragmented)
            return counts

    def reserve(self, size):
        if size < 1:
            raise ValueError("private tail size must be positive")
        offset = None
        with self._lock:
            if size > self.capacity - self.used:
                return None
            if self._arena is not None:
                for i, (start, end) in enumerate(self._free):
                    if end - start >= size:
                        offset = start
                        if start + size == end:
                            self._free.pop(i)
                        else:
                            self._free[i] = start + size, end
                        self._allocations += 1
                        reused = start < self._touched
                        self._reuses += reused
                        self._touched = max(self._touched, start + size)
                        break
                else:
                    self._fragmented += 1
                    return None
            self.used += size
            self.peak = max(self.peak, self.used)
        try:
            if offset is None:
                root = data = _Storage(size)
            else:
                # Descendant views retain the exporter, even after the original view is released.
                root = (ctypes.c_ubyte * size).from_buffer(self._arena, offset)
                if reused or self._pinned is not None:
                    ctypes.memset(ctypes.addressof(root), 0, size)
                if self._pinned is not None:
                    root._pinned_slot = self._pinned.narrow(0, offset, size)
                data = memoryview(root).cast("B")
            finalize(root, self._release, size, offset)
            return data
        except BaseException:
            self._release(size, offset)
            raise

    def _release(self, size, offset):
        with self._lock:
            self.used -= size
            if offset is None:
                return
            end = offset + size
            i = bisect_left(self._free, (offset,))
            if i < len(self._free) and self._free[i][0] == end:
                end = self._free.pop(i)[1]
            if i and self._free[i - 1][1] == offset:
                i -= 1
                offset = self._free.pop(i)[0]
            self._free.insert(i, (offset, end))


class PrivateTail:
    """A worker-local reader. The adapter owns the valid mask and serializes mutations."""

    group_lookahead = False

    def __init__(self, transfer, data, mask):
        self.transfer = transfer
        self.data = data
        self.size = len(data)
        self._pinned = getattr(data.obj, "_pinned_slot", None) if isinstance(data, memoryview) else None
        self.mask = mask
        self.complete = False

    def gather_batch(self, items, *, stream=None, request_id=None):
        self.transfer.store.check_local_access()
        for ref, dst, source, target, pairs in items:
            if ref is not self or any(not (self.mask >> index(row)) & 1 for row, _ in pairs):
                raise ValueError("invalid or unwritten private tail row")
            start = perf_counter_ns() if self.transfer.profile else 0
            try:
                if self._pinned is not None and ops._tensor(dst) and dst.is_cuda:
                    done = gather_cached_rows(self._pinned, dst, source, target, pairs, stream=stream)
                else:
                    done = gather_rows(self.data, dst, source, target, pairs, stream=stream)
                done.wait()
            except DrainError:
                _quarantined.append(self)
                raise
            if self.transfer.profile:
                counts = dict(read_sealing_pages=1, read_sealing_bytes=done.copied_bytes) if self.complete else {}
                counts["read_tail_selected_bytes"] = done.copied_bytes
                if done.path == "host_cache":
                    counts["read_tail_pinned_bytes"] = done.copied_bytes
                self.transfer._record("read", start, self.size, done.copied_bytes, "tail", counts)


def _finish(tail, done, start, base_bytes, base_ns, fork_bytes):
    try:
        done.wait()
    except DrainError:
        _quarantined.append(tail)
        raise
    tx = tail.transfer
    if tx.profile:
        counts = dict(write_base_read_bytes=base_bytes, write_base_read_ns=base_ns, write_tail_fork_bytes=fork_bytes)
        if done.path == "tail_pinned":
            counts["write_tail_pinned_bytes"] = done.copied_bytes
        tx._record("write", start, 0, done.copied_bytes, "tail", counts)
    return tail


def append_tail(tx, src, source, target, pairs, size, mask, exclusive, base, reader, stream, executor, start, defer_seal=False):
    if (tx.rh2d_mode == "auto" or getattr(tx.store, "durable", True)
            or not callable(getattr(tx.store, "check_local_access", None))):
        return None
    if tx.rh2d_mode == "required" and base is not None and not isinstance(base, PrivateTail):
        return None
    tx.store.check_local_access()
    mask = index(mask)
    full = (1 << target.page_rows) - 1
    if defer_seal and (mask != full or not isinstance(base, PrivateTail) or base.complete
                       or tx.rh2d_mode not in ("staged", "required") or not exclusive):
        raise ValueError("deferred seal requires an exclusive incomplete private base")
    if size != target.page_bytes or not 0 < mask <= full - int(not defer_seal):
        raise ValueError("expected one incomplete private page")
    written = 0
    for _, row in pairs:
        if not 0 <= row < target.page_rows:
            raise ValueError("private tail offset outside page")
        written |= 1 << index(row)
    local = isinstance(base, PrivateTail)
    if base is not None and base.size != size:
        raise ValueError("copy-on-write page size changed")
    if local and (base.mask | written != mask or base.transfer.tail_pool is not tx.tail_pool
                  or base.transfer.store is not reader):
        raise ValueError("inconsistent tail mask or owner")
    if local and reader is not tx.store:
        reader.check_local_access()
    if not written or written & ~mask or (base is None and written != mask):
        raise ValueError("unwritten private tail rows")
    reuse = local and exclusive and not base.mask & written
    if defer_seal and not reuse:
        raise ValueError("cannot defer an overwrite")
    data = base.data if reuse else tx.tail_pool.reserve(size)
    if data is None:
        if tx.profile:
            with tx._lock:
                tx._counts["write_tail_budget_bypasses"] += 1
        return None
    base_bytes = base_ns = fork_bytes = 0
    if local and not reuse:
        data[:] = base.data
        fork_bytes = size
    elif base is not None and not local:
        with reader.acquire_read(base) as lease:
            memoryview(data)[:] = lease.view
        base_bytes = size
        if tx.profile:
            base_ns = perf_counter_ns() - start
    tail = PrivateTail(tx, data, mask)
    tail.complete = defer_seal
    try:
        if tail._pinned is not None and ops._tensor(src) and src.is_cuda:
            done = write_pinned_rows(src, tail._pinned, source, target, pairs, stream=stream, allocation=data.obj)
        else:
            done = write_blocks(src, data, source, target, pairs, stream=stream)
    except DrainError:
        _quarantined.append(tail)
        raise
    args = (tail, done, start, base_bytes, base_ns, fork_bytes)
    if executor is None:
        return _finish(*args)
    try:
        return executor.submit(_finish, *args)
    except BaseException as exc:
        _quarantined.append((tail, done))
        raise DrainError("tail writer did not confirm ownership") from exc
