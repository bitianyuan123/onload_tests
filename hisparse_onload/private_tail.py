"""Unpublished, append-only decode pages, scoped to a single eager worker."""

import os
from operator import index
from threading import Lock
from time import perf_counter_ns
from weakref import finalize

from .ops import DrainError, _quarantined, gather_rows, write_blocks


class _Storage(bytearray):
    pass


class TailPool:
    def __init__(self, capacity):
        if capacity < 0:
            raise ValueError("private tail budget cannot be negative")
        self.reuse = int(os.getenv("HISPARSE_PACK_REUSE_BYTES", "0"))
        self.pinned = os.getenv("HISPARSE_TAIL_PINNED") == "1"
        self.batch_boundaries = os.getenv("HISPARSE_TAIL_BOUNDARIES") == "1"
        self.slab_pages = int(os.getenv("HISPARSE_TAIL_SLAB_PAGES", "0"))
        if not 0 <= self.slab_pages <= 4096:
            raise ValueError("expected 0 to 4096 pages per private tail slab")
        self.capacity = capacity
        self.used = self.peak = 0
        self._lock = Lock()

    def reserve(self, size, *, pinned=False):
        with self._lock:
            if size > self.capacity - self.used:
                return None
            self.used += size
            self.peak = max(self.peak, self.used)
        try:
            if pinned:
                import torch
                from .ops import _pinned_quota

                try:
                    charge, _ = _pinned_quota.reserve(size, 0)
                except BufferError:
                    data = _Storage(size)
                else:
                    try:
                        with torch.inference_mode(False):
                            data = torch.empty(size, dtype=torch.uint8, pin_memory=True).numpy()
                        finalize(data, _pinned_quota.release, charge)
                    except BaseException:
                        _pinned_quota.release(charge)
                        raise
            else:
                data = _Storage(size)
            finalize(data, self._release, size)
            return data
        except BaseException:
            self._release(size)
            raise

    def _release(self, size):
        with self._lock:
            self.used -= size


class PrivateTail:
    """A worker-local reader. The adapter owns the valid mask and serializes mutations."""

    group_lookahead = False

    def __init__(self, transfer, data, mask, *, slab_page=None):
        self.transfer = transfer
        self.data = data
        self.size = len(data)
        self.mask = mask
        self.slab_page = slab_page
        self.complete = False

    def gather_batch(self, items, *, stream=None, request_id=None):
        self.transfer.store.check_local_access()
        for ref, dst, source, target, pairs in items:
            if ref is not self or any(not (self.mask >> index(row)) & 1 for row, _ in pairs):
                raise ValueError("invalid or unwritten private tail row")
            start = perf_counter_ns() if self.transfer.profile else 0
            try:
                done = gather_rows(self.data, dst, source, target, pairs, stream=stream)
                done.wait()
            except DrainError:
                _quarantined.append(self)
                raise
            if self.transfer.profile:
                counts = dict(read_sealing_pages=1, read_sealing_bytes=done.copied_bytes) if self.complete else {}
                self.transfer._record("read", start, self.size, done.copied_bytes, "tail", counts)


def _finish(tail, done, start, base_bytes, base_ns, fork_bytes):
    try:
        done.wait()
    except DrainError:
        _quarantined.append(tail)
        raise
    tx = tail.transfer
    if tx.profile:
        tx._record("write", start, 0, done.copied_bytes, "tail",
                   dict(write_base_read_bytes=base_bytes, write_base_read_ns=base_ns,
                        write_tail_fork_bytes=fork_bytes))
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
    tail = PrivateTail(tx, data, mask, slab_page=base.slab_page if reuse else None)
    tail.complete = defer_seal
    try:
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
