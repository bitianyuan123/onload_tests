"""Pin one immutable C4 history and hand its READ bindings to a native issuer."""

import ctypes as ct
from threading import get_ident

import numpy as np

from . import ops
from .lab_direct import DirectSession, PITCH, _pool_plan
from .lab_fabric import NATIVE_COUNTERS, _Slice, _Split, _source_vector
from .lab_local import LocalSession


_ptr, _u32, _u64 = ct.c_void_p, ct.c_uint32, ct.c_uint64


class _ReadTable(ct.Structure):
    _fields_ = [("lane", _ptr), ("sources", _ptr), ("destination", _ptr), ("split", _ptr),
                ("split_pages", _u64), ("source_count", _u32), ("depth", _u32), ("chain", _u32),
                ("cq_batch", _u32), ("max_sge", _u32), ("timeout_ms", _u32), ("acquire", _ptr)]


def _lib():
    lib = ops._native()
    lib.hisparse_lab_io_create.argtypes = [_ptr, _ptr, _u32, _ptr, _ptr]
    lib.hisparse_lab_io_create.restype = _ptr
    lib.hisparse_lab_io_read.argtypes = [_ptr, _ptr, _u32, _u32]
    lib.hisparse_lab_io_snapshot.argtypes = [_ptr, _ptr, ct.POINTER(_u32)]
    lib.hisparse_lab_io_destroy.argtypes = [_ptr]
    lib.hisparse_lab_io_destroy.restype = None
    return lib


class IssuerIO:
    """No allocator, RPC, Python callback or lookup by ObjectRef on the native READ path."""

    def __init__(self, direct, gpu_hits):
        if (direct.gpu_hits is not gpu_hits or direct.pending or direct.policy != "exact"
                or direct.pipeline != "sync" or direct.row_cache or gpu_hits.pending or gpu_hits.failed
                or len(gpu_hits.scope) != 64):
            raise ValueError("native READ requires an idle immutable C4 directory")
        self.direct, self.gpu, self.session = direct, gpu_hits, direct.session
        session = self.session
        self.owner, self.seen = get_ident(), 0
        self.stats, self.seq = (_u64 * 19)(), _u32()
        self.lib = _lib()
        self.bindings = tuple(direct.bindings[ref] for _, ref in gpu_hits.scope)
        self.sources = tuple(session.table[ref] for _, ref in gpu_hits.scope)
        self._check()
        self.local = isinstance(session, LocalSession)
        if self.local:
            if any(not lease.view.readonly or lease.view.nbytes != PITCH or not address
                   for lease, address in self.sources):
                raise ValueError("invalid local history lease")
            self.pages = (_ptr * 64)(*(addr for _, addr in self.sources))
            table, submit = None, None
        elif isinstance(session, DirectSession):
            self.pages = None
            table, submit = self._remote(gpu_hits.scratch)
        else:
            raise TypeError("unsupported native issuer transport")
        self.ptr = self.lib.hisparse_lab_io_create(self.pages, session.slab.data_ptr(), gpu_hits.scratch, table, submit)
        if not self.ptr:
            raise RuntimeError("cannot create native READ handle")
        try:
            session.detach_read_issuer()
        except BaseException:
            self.lib.hisparse_lab_io_destroy(self.ptr)
            self.ptr = None
            raise
        session.active[0] = gpu_hits.scratch

    def _check(self):
        for (page, ref), binding, source in zip(self.gpu.scope, self.bindings, self.sources, strict=True):
            if (page.ref is not ref or page.users < 1 or page.valid != (1 << 64)-1
                    or binding[0] is not page.transfer.store or self.direct.bindings.get(ref) is not binding
                    or self.session.table.get(ref) is not source or ref.size != PITCH):
                raise ValueError("invalidated native READ scope")

    def _remote(self, capacity):
        session = self.session
        endpoint = session.endpoint
        if (not session.read or not endpoint.compact or not endpoint.lane or not session.destination.handle
                or not hasattr(endpoint.lib, "hso_lab_issuer_read")):
            raise ValueError("native issuer requires a rebuilt compact READ endpoint")
        physical = self.sources
        split, mask = None, 0
        plan = _pool_plan(physical)
        if plan:
            physical, cuts = plan
            if not session.pool or not session.pool.split:
                raise ValueError("unexpected segmented source")
            mask = sum(1 << idx for idx in cuts)
            self.tails = physical.tails
            self.workspace = np.empty((2048, 4), dtype=np.uint32)
            self.split = _Split(self.tails.ctypes.data, self.workspace.ctypes.data, 64, len(self.workspace), 0, 0)
            split = ct.addressof(self.split)
        if any(not b.region.imported or not b.region.handle or b.region.endpoint is not endpoint
               for b in physical):
            raise ValueError("unregistered or foreign native READ source")
        self.slices = _source_vector(physical)
        self.dst = _Slice(session.destination.handle, 0, capacity)
        self.table = _ReadTable(endpoint.lane, ct.addressof(self.slices), ct.addressof(self.dst), split, mask,
                                len(physical), **endpoint.options,
                                acquire=ct.cast(endpoint.lib.hso_urma_coherent_cpu_acquire, _ptr))
        return ct.byref(self.table), ct.cast(endpoint.lib.hso_lab_issuer_read, _ptr)

    def _snapshot(self):
        if not self.ptr or get_ident() != self.owner:
            raise RuntimeError("inactive or foreign native READ issuer")
        return self.lib.hisparse_lab_io_snapshot(self.ptr, self.stats, ct.byref(self.seq))

    def observe(self):
        rc = self._snapshot()
        if rc > 0:
            raise ops.DrainError(f"native READ completion uncertain ({rc})")
        if rc < 0:
            raise OSError(-rc, "native READ failed")
        if self.seq.value != self.seen + 1:
            raise RuntimeError("missing or duplicated native READ completion")
        self.seen = self.seq.value
        validate, split, extra, plan, pages, elapsed, lookup = self.stats[12:]
        counts = self.session.counts
        data = dict(transfers=1, issuer_batches=1, metadata_hits=pages, lookup_ns=lookup, transfer_ns=elapsed)
        if self.local:
            data.update(bytes=self.stats[7], local_copy_bytes=self.stats[7], local_copy_ns=elapsed-lookup)
        else:
            data.update(zip(NATIVE_COUNTERS, self.stats))
            data.update(native_validate_ns=validate, native_ns=elapsed-lookup)
            counts["peak_inflight"] = max(counts["peak_inflight"], data.pop("peak_inflight"))
            counts["peak_slots"] = max(counts["peak_slots"], 1)
            if split:
                data.update(pool_split_transfers=1, pool_split_ranges=extra, pool_native_plans=1,
                            pool_native_plan_ns=plan)
        counts.update(data)
        return data

    def close(self, *, isolate=False):
        if not self.ptr:
            return
        if isolate or self._snapshot() > 0:
            if not self.local:
                self.session._poison()
            ops._quarantined.append(self)
            raise ops.DrainError("unconfirmed native READ ownership")
        self.lib.hisparse_lab_io_destroy(self.ptr)
        self.ptr = None
        del self.session.active[0]
        self.session.thread = self.owner
        self._check()
