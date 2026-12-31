"""Immutable DS history beside a page-backed vLLM source. Worker-serialized, eager only."""

import os
from collections import Counter
from contextlib import ExitStack
from time import perf_counter_ns as now

import numpy as np

from . import cpu_plan, ops
from .packed_reads import _MappedPlan, _Unmapped, _submit


class _HistoryPlan(_MappedPlan):
    @property
    def wire_bytes(self):
        return len(self.runs) * 24

    def pack(self, buffer):
        src = self.owners
        if buffer.nbytes != self.wire_bytes or buffer.ctypes.data % 8:
            raise ValueError("misaligned mapped history descriptors")
        status = src.cpu_plan.hisparse_mapped_pairs(
            self.runs.ctypes.data, len(self.runs), self.slots, src.shm.ctypes.data,
            len(src.shm), src.width, src._seen.ctypes.data, buffer.ctypes.data)
        if status < 0:
            raise ValueError("invalid mapped rows or duplicate destinations")
        if not status:
            raise _Unmapped



class ResidentSource:
    """One physical block namespace. Frozen blocks must be retired before reuse."""

    def __init__(self, primary, local=None, *, local_blocks=None, cache=None, overlap=True):
        self.primary, self.local = primary, local
        self._read_stages = getattr(getattr(primary, "public", None), "read_stages", None)
        self.page_rows, self.width = primary.page_rows, primary.row_bytes
        n = primary.num_pages
        self.shm = np.zeros(n, dtype=np.int64)
        self.cached = np.full(n, -1, dtype=np.int64)
        self.local_blocks = (
            np.zeros(n, dtype=bool) if local_blocks is None else np.array(local_blocks, dtype=bool)
        )
        if self.local_blocks.shape != (n,) or (self.local_blocks.any() and local is None):
            raise ValueError("missing local placement")
        if local is not None and (
            local.layout != primary.layout or local.num_pages != n or local.guard is not primary.guard
        ):
            raise ValueError("incompatible sources or transfer guards")
        self.overlap = overlap
        self.cache = cache
        self.counters = Counter()
        self.reuse = int(os.getenv("HISPARSE_PACK_REUSE_BYTES", "0"))
        self._closed = False
        self._bindings = []
        self._defer = int(os.getenv("HISPARSE_RESIDENT_DEFER", "0"))
        if self._defer not in (0, 1, 2, 4):
            raise ValueError("invalid resident completion depth")
        self._pending = []
        self._mirror_vector_min = int(os.getenv("HISPARSE_RESIDENT_VECTOR_MIN", "0"))
        if self._mirror_vector_min < 0:
            raise ValueError("invalid resident mirror vector threshold")
        self._scratch = {} if os.getenv("HISPARSE_ROUTE_REUSE") == "1" else None
        self.cpu_plan = cpu_plan.library()
        self._direct = (os.getenv("HISPARSE_RESIDENT_DIRECT") == "1" and primary is local
                        and self.page_rows == 64 and hasattr(self.cpu_plan, "hisparse_mapped_pairs")
                        and hasattr(self.cpu_plan, "hisparse_copy_registered"))
        self._seen = np.empty(0, dtype=np.uint64)

    def __getattr__(self, name):
        return getattr(self.primary, name)

    def bind(self, first, refs, binding):
        """Caller holds binding through close, using one alias per complete immutable extent."""
        if self._closed or binding.closed or first < 1 or not refs or first + len(refs) > len(self.shm):
            raise ValueError("invalid binding")
        parents = tuple(dict.fromkeys(r.parent for r in refs))
        if binding.refs != parents:
            raise ValueError("binding does not cover the selected parents in order")
        bases = dict(zip(binding.refs, binding.addresses, strict=True))
        page_size = self.page_rows * self.width
        offsets = []
        for i, ref in enumerate(refs, first):
            if (
                self.shm[i]
                or self.cached[i] >= 0
                or not self.local_blocks[i]
                or ref.size != page_size
                or ref.offset < 0
                or ref.offset + ref.size > ref.parent.size
            ):
                raise ValueError("invalid or duplicate local page")
            offsets.append(bases[ref.parent] + ref.offset)
        self._bindings.append(binding)
        self.shm[first : first + len(refs)] = offsets

    def bind_cache(self, first, offset, count):
        last = first + count
        if (
            self._closed
            or first <= 0
            or count <= 0
            or last > len(self.shm)
            or self.local_blocks[first:last].any()
            or np.any(self.cached[first:last] >= 0)
            or offset < 0
            or offset + count * self.page_rows * self.width > self.cache.nbytes
        ):
            raise ValueError("invalid cache selection")
        self.cached[first:last] = offset + np.arange(count) * self.page_rows * self.width

    def prepare_misses(self, rows, *, req_id_per_token, state_indices):
        if self._closed:
            raise RuntimeError("inactive source")
        if self._read_stages:
            return self._read_stages.call("local_plan", self.guard.exporter.decode, rows, array_min=1, native_pairs=True)
        return self.guard.exporter.decode(rows, array_min=1, native_pairs=True)

    def gather_layers(self, destination, pairs, followers):
        return False

    def split(self, rows, slots, *, scratch=None):
        a = np.asarray(rows)
        if self.cpu_plan is not None and a.ndim == 2 and a.shape[1] == 2:
            result = cpu_plan.route(self, a, slots, scratch=scratch)
            if result is not None:
                return result
        if (
            a.ndim != 2
            or a.shape[1] != 2
            or a.dtype.kind != "i"
            or a.min() < 0
            or a[:, 1].max() >= slots
            or a[:, 0].max() >= len(self.shm) * self.page_rows
        ):
            raise ValueError("invalid resident plan")
        src, dst = a.T
        if (
            slots <= 4 * len(a)
            and np.bincount(dst).max() > 1
            or slots > 4 * len(a)
            and len(np.unique(dst)) != len(a)
        ):
            raise ValueError("duplicate hot slot")
        block, off = np.divmod(src, self.page_rows)
        addresses = self.shm[block]
        caches = self.cached[block]
        direct, copied = addresses != 0, caches >= 0
        local = self.local_blocks[block]

        def runs(which, base):
            if not which.any():
                return None
            output = np.empty((np.count_nonzero(which), 3), dtype=np.int64)
            output[:, 0] = base[which] + off[which].astype(np.int64) * self.width
            output[:, 1] = dst[which].astype(np.int64) * self.width
            output[:, 2] = self.width
            return output

        return runs(direct, addresses), runs(copied, caches), a[local & ~direct], a[~local & ~copied]

    def _wait_local(self, ticket):
        if self._read_stages:
            self._read_stages.wait(ticket, "local_ticket")
        else:
            ticket.wait()

    def _retire(self, limit):
        while len(self._pending) > limit:
            ticket = self._pending[0]
            start = now()
            with self.guard:
                self._wait_local(ticket)
            self._pending.pop(0)
            self.counters["local_retire_ns"] += now() - start

    def _history(self, rows, slots, raw, stream):
        if (not isinstance(rows, np.ndarray) or rows.dtype != np.int32 or rows.shape != (len(rows), 2)
                or not rows.flags.aligned or not rows.flags.c_contiguous or slots > 1 << 24):
            return False
        words = (slots + 63) // 64
        if len(self._seen) < words:
            self._seen = np.empty(words, dtype=np.uint64)
        key = (raw.device, stream.cuda_stream)
        defer = self._defer if self.overlap else 0
        self._retire(defer - 1 if defer and getattr(self, "_stream", None) == key else 0)
        self._stream = key
        start = now()
        plan = _HistoryPlan(rows, self.width * len(rows), self.cpu_plan.hisparse_copy_registered,
                            owners=self, absolute=True)
        plan.slots = slots
        with self.guard:
            detail = Counter() if self.primary.public.profile else None
            ticket = _submit(plan, raw, stream, None, detail, self.reuse, stages=self._read_stages, stage="local")
            if ticket is None:
                self.counters["local_direct_declines"] += 1
                return False
            if defer:
                self._pending.append(ticket)
                self.counters["local_deferred_batches"] += 1
            else:
                self._wait_local(ticket)
            if detail is not None:
                self.counters.update(detail)
        self.counters.update(shm_rows=len(rows), routed_rows=len(rows), local_direct_rows=len(rows),
                             local_direct_batches=1, local_submit_ns=now() - start)
        return True

    def gather(self, destination, pairs, stream=None):
        import torch

        if self._closed:
            raise RuntimeError("inactive source")
        self.guard.check()
        if not len(pairs):
            return
        if (
            not destination.is_cuda
            or not destination.is_contiguous()
            or destination.ndim != 3
            or destination.shape[2] * destination.element_size() != self.width
        ):
            raise ValueError("expected contiguous CUDA hot cache")
        start = now()
        raw = self.primary._raw(destination)
        stream = torch.cuda.current_stream(raw.device) if stream is None else stream
        if stream.device != raw.device or torch.cuda.is_current_stream_capturing():
            raise RuntimeError("eager gather requires the destination stream")
        slots = destination.shape[0] * destination.shape[1]
        if self._direct and self._history(pairs, slots, raw, stream):
            return
        if self._read_stages:
            mapped, cached, local, remote = self._read_stages.call(
                "local_route", self.split, pairs, slots, scratch=self._scratch)
        else:
            mapped, cached, local, remote = self.split(pairs, slots, scratch=self._scratch)
        self.counters.update(
            route_ns=now() - start,
            routed_rows=len(pairs),
            local_dynamic=len(local),
            remote_dynamic=len(remote),
        )
        defer = self._defer and self.overlap and mapped is not None and cached is None and not len(local) and not len(remote)
        # Only immutable mapped history can outlive this call. A stream change requires a fence.
        key = (raw.device, stream.cuda_stream)
        if self._pending or defer:
            self._retire(self._defer - 1 if defer and getattr(self, "_stream", None) == key else 0)
            self._stream = key
        with self.guard, torch.cuda.device(raw.device), ExitStack() as done:
            for spans, absolute in ((mapped, True), (cached, False)):
                if spans is None:
                    continue
                lib = ops._native()
                kernel = lib.hisparse_copy_registered if absolute else lib.hisparse_copy_pinned
                size = len(spans) * self.width
                plan = _MappedPlan(
                    spans,
                    size,
                    kernel,
                    source=0 if absolute else self.cache.data_ptr(),
                    owners=self,
                    absolute=absolute,
                )
                begin = now()
                detail = Counter() if self.primary.public.profile else None
                ticket = _submit(plan, raw, stream, None, detail, self.reuse, stages=self._read_stages, stage="local")
                if detail is not None:
                    self.counters.update(detail)
                if ticket is None and self._pending:
                    self._retire(0)
                    ticket = _submit(plan, raw, stream, None, detail, self.reuse, stages=self._read_stages, stage="local")
                if ticket is None:
                    raise BufferError("insufficient pinned descriptor budget")
                if defer:
                    self._pending.append(ticket)
                    self.counters["local_deferred_batches"] += 1
                elif self.overlap:
                    done.callback(self._wait_local, ticket)
                else:
                    self._wait_local(ticket)
                self.counters["shm_rows" if absolute else "cache_rows"] += len(spans)
                self.counters["local_submit_ns"] += now() - begin
            if len(remote):
                self.primary.gather(destination, remote, stream)
            if len(local):
                self.local.gather(destination, local, stream)

    def _mirror_layer(self, singles):
        if self._mirror_vector_min and len(singles) >= self._mirror_vector_min:
            pages = np.fromiter(singles, np.intp, count=len(singles))
            if self.shm[pages].any() or (self.cached[pages] >= 0).any():
                raise ValueError("cannot overwrite immutable history")
            if self.local is self.primary:
                return self.primary
            here = self.local_blocks[pages]
            if here.all():
                return self.local
            return None if here.any() else self.primary
        target = None
        for page in singles:
            if self.shm[page] or self.cached[page] >= 0:
                raise ValueError("cannot overwrite immutable history")
            layer = self.local if self.local_blocks[page] else self.primary
            if target is not None and target is not layer:
                return None
            target = layer
        return target

    def mirror(self, source, runs, stream=None):
        if self._closed:
            raise RuntimeError("inactive source")
        replayable = getattr(runs, "replayable_mirrors", False) is True
        if replayable and getattr(self.primary, "_mirror_plan", False):
            singles = runs.single_rows(source.shape[0] * source.shape[1], len(self.shm), self.page_rows)
            target = self._mirror_layer(singles) if singles else None
            if target is not None:
                target.mirror(source, runs, stream)
                return
        groups = ([], [])
        for src, dst, length in runs:
            if dst < 0 or length < 0:
                raise ValueError("invalid mirror span")
            if not length:
                replayable = False
            while length:
                page, off = divmod(dst, self.page_rows)
                if page == 0 or self.shm[page] or self.cached[page] >= 0:
                    raise ValueError("cannot overwrite immutable history")
                n = min(length, self.page_rows - off)
                if n != length:
                    replayable = False
                groups[int(self.local_blocks[page])].append((src, dst, n))
                src, dst, length = src + n, dst + n, length - n
        for target, writes in zip((self.primary, self.local), groups, strict=False):
            if writes:
                target.mirror(source, runs if replayable and (not groups[0] or not groups[1]) else writes, stream)

    def drain_resident(self):
        self._retire(0)

    def close(self):
        self.guard.check()
        self._retire(0)
        self._closed = True
        self.shm.fill(0)
        self.cached.fill(-1)
        self.cache = None
        self._bindings.clear()
        self._scratch = None
