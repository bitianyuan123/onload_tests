"""Shared-memory C4 reads with bounded, version-specific DataSystem leases."""

from collections import Counter, OrderedDict
import os
import ctypes
from threading import get_ident
from time import perf_counter_ns

import numpy as np

from . import ops
from .lab_ranges import C4


class HostConsumer:
    def copy(self, source, destination, plan, stream):
        start = perf_counter_ns()
        spans = np.ascontiguousarray(plan.scatter, dtype=np.uint64)
        ops._host_copy(source.numpy(), destination.numpy(), spans)
        return dict(gather_submit_ns=perf_counter_ns() - start, gather_drain_release_ns=0)


class LocalSession:
    """Keep the SDK's views, never an unleased pointer or a second full history."""

    def __init__(self, store, device, slab_bytes=1 << 20):
        import torch

        self.thread = get_ident()
        self.store = store
        self.limit = int(os.getenv("HISPARSE_LAB_LOCAL_BINDINGS", "0"))
        if not 0 <= self.limit <= 64:
            raise ValueError("expected 0..64 local binding entries")
        self.batches = OrderedDict()
        self.config = dict(binding_cache_entries=self.limit, source="local-lease", max_pages=store.window_bytes // C4.page_bytes,
                           slab_bytes=slab_bytes)
        self.slab = torch.empty(slab_bytes, dtype=torch.uint8, pin_memory=device.type == "cuda")
        self.dst = memoryview(self.slab.numpy())
        self.counts = Counter()
        self.active, self.table = {}, {}
        self.closed = False
        self.pack = getattr(ops._native(), "hisparse_pack_pages", None)
        if self.pack:
            ptr, size = ctypes.c_void_p, ctypes.c_size_t
            self.pack.argtypes = [ptr, size, size, ptr, size, ptr, size]
        elif device.type == "cuda":
            raise NotImplementedError("rebuild HISPARSE_OPS_LIBRARY with hisparse_pack_pages")

    def _check(self, idle=True):
        if self.thread != get_ident() or self.closed or (idle and self.active):
            raise RuntimeError("local session is busy, closed or owned by another issuer")

    def detach_read_issuer(self):
        self._check()
        self.thread = None

    def prepare_scoped(self, items):
        self._check()
        if len(items) + len(self.table) > self.config["max_pages"]:
            raise BufferError("local working set exceeds the lease window")
        if len({ref for _, ref in items}) != len(items) or any(
                ref in self.table or ref.size != C4.page_bytes or ref.durable for _, ref in items):
            raise ValueError("invalid local version set")
        begin = perf_counter_ns()
        leases = self.store.acquire_scoped_reads(items)
        try:
            if len(leases) != len(items) or any(
                    not lease.view.readonly or lease.view.nbytes != C4.page_bytes for lease in leases):
                raise ValueError("incomplete local read leases")
            additions = {ref: (lease, np.frombuffer(lease.view, dtype=np.uint8).ctypes.data)
                         for (_, ref), lease in zip(items, leases, strict=True)}
            self.table.update(additions)
        except BaseException:
            for lease in leases:
                lease.release()
            raise
        self.counts.update(prepare_calls=1, prepared_pages=len(items), local_acquire_ns=perf_counter_ns()-begin)

    def _capacity(self, offset, capacity):
        self._check(idle=False)
        capacity = len(self.dst) - offset if capacity is None else capacity
        if not (0 <= offset < offset + capacity <= len(self.dst)) or any(
                offset < end and base < offset + capacity for base, end in self.active.items()):
            raise BufferError("local slot overlap or out of bounds")
        return capacity

    def reserve_buffer(self, offset, capacity):
        self.active[offset] = offset + self._capacity(offset, capacity)

    def transfer(self, refs, ranges, *, offset=0, capacity=None):
        begin = perf_counter_ns()
        capacity = self._capacity(offset, capacity)
        key = tuple(refs)
        if self.pack:
            table = self.batches.get(key) if self.limit else None
            if table is None:
                table = np.fromiter((self.table[ref][1] for ref in key), dtype=np.uintp, count=len(key))
                self.counts["binding_cache_misses"] += 1
                if self.limit:
                    self.batches[key] = table
                    if len(self.batches) > self.limit:
                        self.batches.popitem(last=False)
                        self.counts["binding_cache_evictions"] += 1
            else:
                self.batches.move_to_end(key)
                self.counts["binding_cache_hits"] += 1
        else:
            sources = [self.table[ref] for ref in key]
        ready = perf_counter_ns()
        if self.pack:
            matrix = np.asarray(ranges)
            if matrix.ndim != 2 or matrix.shape[1] != 4 or matrix.dtype.kind not in "ui":
                raise ValueError("invalid local spans")
            if matrix.dtype != np.uint32 and (matrix.min() < 0 or matrix.max() > 0xffffffff):
                raise ValueError("local span overflow")
            matrix = np.ascontiguousarray(matrix, dtype=np.uint32)
            size = self.pack(table.ctypes.data, len(table), C4.page_bytes, self.slab.data_ptr() + offset,
                             capacity, matrix.ctypes.data, len(matrix))
            if size <= 0:
                raise ValueError("invalid local C4 ranges")
        else:
            size = 0
            for page, start, pos, length in ranges:
                page, start, pos, length = map(int, (page, start, pos, length))
                if not (0 <= page < len(sources) and 0 < length <= capacity - size
                        and pos == size and 0 <= start <= C4.page_bytes - length):
                    raise ValueError("invalid local C4 ranges")
                self.dst[offset+pos:offset+pos+length] = sources[page][0].view[start:start+length]
                size += length
            if not size:
                raise ValueError("empty local ranges")
        self.active[offset] = offset + capacity
        self.counts.update(transfers=1, bytes=size, local_copy_bytes=size, metadata_hits=len(refs),
                           lookup_ns=ready-begin, local_copy_ns=perf_counter_ns()-ready,
                           transfer_ns=perf_counter_ns()-begin)
        return self.slab[offset:offset+size]

    def release_buffer(self, offset=0):
        self._check(idle=False)
        del self.active[offset]

    def retire(self, ref):
        self._check()
        for key in tuple(self.batches):
            if ref in key:
                del self.batches[key]
                self.counts["binding_cache_invalidations"] += 1
        self.table[ref][0].release()
        del self.table[ref]
        self.counts["retire_calls"] += 1

    def close(self):
        if not self.closed:
            self._check()
            for ref in tuple(self.table):
                self.retire(ref)
            self.dst.release()
            self.slab = None
            self.closed = True

    def stats(self):
        counts = self.counts if self.thread == get_ident() else self.counts.copy()
        return dict(direct_entries=len(self.table), direct_closed=int(self.closed),
                    direct_local_lease_bytes=len(self.table) * C4.page_bytes,
                    direct_slab_capacity_bytes=self.config["slab_bytes"],
                    **{"direct_" + k: v for k, v in counts.items()})
