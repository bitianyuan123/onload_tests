"""Read-only local DS history. One lease per object, one registration per aligned run."""

import ctypes
import os
from bisect import bisect_right
from collections import Counter
from dataclasses import dataclass
from mmap import PAGESIZE
from operator import index
from threading import Lock
from time import perf_counter_ns

import numpy as np
import torch

from .layout import RowLayout
from .ops import DrainError, _native, _quarantined


def _charge(size):
    return (size + PAGESIZE - 1) // PAGESIZE * PAGESIZE


def _mapping(lease, size):
    base, length, offset, guard = lease.shm_region()
    view = lease.view
    if (any(type(x) is not int for x in (base, length, offset))
            or base <= 0 or base % PAGESIZE or not 0 <= offset <= length - size
            or base + length >= 1 << 64 or guard.base != base or guard.size != length
            or not view.readonly or not view.c_contiguous or view.nbytes != size
            or np.frombuffer(view, dtype=np.uint8).ctypes.data != base + offset):
        raise ValueError("READ source must be an entire immutable SHM-backed payload")
    return base, length, offset, guard


@dataclass(eq=False, slots=True)
class _Region:
    start: int
    stop: int
    guard: object
    alias: int = 0
    users: int = 0

    @property
    def charge(self):
        return _charge(self.stop - self.start)


def _runs(payloads):
    grouped = []
    for address, size, guard in sorted(payloads, key=lambda x: x[0]):
        start, stop = address - address % PAGESIZE, _charge(address + size)
        if guard is not None:
            stop = min(stop, guard.base + guard.size)
        if grouped and start <= grouped[-1].stop and _same_mapping(grouped[-1].guard, guard):
            grouped[-1].stop = max(grouped[-1].stop, stop)
        elif grouped and start < grouped[-1].stop:
            raise ValueError("overlapping SHM mappings")
        else:
            grouped.append(_Region(start, stop, guard))
    return grouped


def _same_mapping(a, b):
    return a is b or (a is not None and b is not None and a.base == b.base and a.size == b.size)


def _intersect(existing, wanted):
    starts = [region.start for region in existing]
    reused, fresh = set(), []
    for run in wanted:
        pos = run.start
        i = max(0, bisect_right(starts, pos) - 1)
        while i < len(existing) and existing[i].start < run.stop:
            old = existing[i]
            i += 1
            if old.stop <= pos:
                continue
            if not _same_mapping(run.guard, old.guard):
                raise ValueError("registered address belongs to another SHM mapping")
            if pos < old.start:
                fresh.append(_Region(pos, old.start, run.guard))
            reused.add(old)
            pos = old.stop
        if pos < run.stop:
            fresh.append(_Region(pos, run.stop, run.guard))
    return reused, fresh


def _aliases(regions, payloads):
    ordered = sorted(regions, key=lambda r: r.start)
    starts = [r.start for r in ordered]
    result = []
    for address, size, _ in payloads:
        i = bisect_right(starts, address) - 1
        run = ordered[i]
        alias = run.alias + address - run.start
        if i < 0 or address >= run.stop or not 0 < alias <= (1 << 63) - size:
            raise ValueError("invalid host alias")
        while run.stop < address + size:
            i += 1
            if (i == len(ordered) or run.stop != ordered[i].start
                    or run.alias + run.stop - run.start != ordered[i].alias):
                raise RuntimeError("CUDA aliases do not span this object contiguously")
            run = ordered[i]
        result.append(alias)
    return result


class MappedHistoryPool:
    """For isolated, trusted SHM only. The CPU reference never registers real memory."""

    def __init__(self, *, layouts=None, device, budget_bytes):
        if type(budget_bytes) is not int or not 0 < budget_bytes < 1 << 63:
            raise ValueError("positive mapped history budget required")
        self.device = torch.device(device)
        self.cuda = self.device.type == "cuda"
        if self.cuda:
            self.device = torch.device("cuda", torch.cuda.current_device() if self.device.index is None
                                       else self.device.index)
            self._lib = _native()
            if not all(hasattr(self._lib, name) for name in ("hisparse_map_host", "hisparse_unmap_host")):
                raise RuntimeError("mapped history needs the CUDA copy library with host registration")
        elif self.device.type != "cpu":
            raise ValueError("only CPU reference and CUDA supported")
        self.layouts = ()
        if layouts is not None:
            self._configure_layouts(layouts)
        self.timing = self.cuda and os.getenv("HISPARSE_READ_TIMING") == "1"
        self.budget = budget_bytes
        self._regions = []
        self._lock = Lock()
        self._counts = Counter(dict.fromkeys((
            "registered_bytes", "peak_registered_bytes", "lease_bytes", "peak_lease_bytes",
            "table_bytes", "peak_table_bytes", "leases", "registrations", "unregistrations",
            "shm_leases", "acquire_ns", "register_ns", "table_ns", "gather_calls", "gather_rows",
            "gather_bytes", "gather_submit_ns", "release_ns", "quarantined",
            "timed_calls", "device_ns", "fence_ns", "plan_waits", "plan_wait_ns", "plan_bytes_per_side", "peak_plan_bytes_per_side",
        ), 0))

    def _configure_layouts(self, layouts):
        self.layouts = tuple(layouts)
        if not self.layouts:
            raise ValueError("mapped history layouts required")
        src, dst = self.layouts[0]
        self.page_rows, self.slots, self.hot_bytes = src.page_rows, dst.page_rows, dst.page_bytes
        self.segments, targets = [], []
        for part, (source, target) in enumerate(self.layouts):
            if (source.page_rows != self.page_rows or target.page_rows != self.slots
                    or target.page_bytes != self.hot_bytes):
                raise ValueError("inconsistent mapped history shape")
            for a, b in zip(source.segments, target.segments, strict=True):
                if a.length != b.length:
                    raise ValueError("inconsistent mapped history segment")
                self.segments.append((part, a.offset, a.stride, b.offset, b.stride, b.length))
                targets.append(b)
        RowLayout(self.slots, self.hot_bytes, tuple(targets))
        self.width = max(seg[-1] for seg in self.segments)
        self.row_bytes = sum(seg[-1] for seg in self.segments)
        if max(self.slots, self.page_rows) >= 1 << 31 or self.width > 65535 * 1024 or len(targets) > 65535:
            raise ValueError("mapped history layout exceeds launch bounds")

    def _charge(self, name, amount):
        self._counts[name] += amount
        peak = "peak_" + name
        self._counts[peak] = max(self._counts[peak], self._counts[name])

    def _map(self, region):
        if not self.cuda:
            return region.start
        alias = ctypes.c_void_p()
        with torch.cuda.device(self.device):
            rc = self._lib.hisparse_map_host(region.start, region.stop - region.start, 1, ctypes.byref(alias))
        if rc == -2:
            raise DrainError("CUDA registration cleanup failed")
        if rc:
            raise RuntimeError(f"read-only SHM registration failed ({rc})")
        return alias.value

    def _unmap(self, region):
        if self.cuda:
            with torch.cuda.device(self.device):
                if self._lib.hisparse_unmap_host(region.start):
                    raise DrainError("CUDA host unregister failed")

    def _attach(self, binding, payloads):
        reused, fresh = _intersect(self._regions, _runs(payloads))
        if self._counts["registered_bytes"] + sum(r.charge for r in fresh) > self.budget:
            raise BufferError("mapped history registration budget exceeded")
        for region in reused:
            region.users += 1
            binding.regions.append(region)
        for region in fresh:
            try:
                region.alias = self._map(region)
            except DrainError:
                binding.regions.append(region)
                raise
            region.users = 1
            self._regions.append(region)
            binding.regions.append(region)
            self._counts["registrations"] += 1
            self._charge("registered_bytes", region.charge)
        return _aliases(binding.regions, payloads)

    def _detach(self, binding):
        for region in binding.regions:
            if region.users == 1:
                self._unmap(region)
                self._counts["unregistrations"] += 1
                self._charge("registered_bytes", -region.charge)
            region.users -= 1
        self._regions = [r for r in self._regions if r.users]
        binding.regions.clear()

    def _payload(self, lease, size):
        if self.cuda or hasattr(lease.view.obj, "_ShmRegion"):
            base, _, offset, guard = _mapping(lease, size)
            return base + offset, size, guard
        if not lease.view.readonly or lease.view.nbytes != size:
            raise ValueError("CPU reference needs the entire immutable payload")
        return np.frombuffer(lease.view, dtype=np.uint8).ctypes.data, size, None

    def bind(self, store, pages):
        """Bind immutable (layer, page, shard) refs only. Keep mutable tails outside the table."""
        if not self.layouts:
            raise ValueError("bind requires page layouts")
        keys = sorted(pages)
        parts = len(self.layouts)
        if (not keys or len(keys) >= 1 << 31 or any(len(k) != 3 or any(type(x) is not int or x < 0 for x in k)
                                                      for k in keys)):
            raise ValueError("expected nonempty immutable page keys")
        index_map = {key[:2]: i for i, key in enumerate(keys) if key[2] == 0}
        if keys != [(*pair, shard) for pair in index_map for shard in range(parts)]:
            raise ValueError("incomplete mapped history shards")
        refs = [pages[key] for key in keys]
        if any(r.size != self.layouts[key[2]][0].page_bytes for key, r in zip(keys, refs)):
            raise ValueError("invalid mapped object size")
        return self._bind_refs(store, refs, index_map)

    def bind_addresses(self, store, refs):
        """Return ordered lease-backed aliases. Drain all consumer streams before close()."""
        refs = tuple(refs)
        if not refs or any(type(r.size) is not int or r.size <= 0 for r in refs):
            raise ValueError("expected nonempty immutable objects")
        binding = self._bind_refs(store, refs, None)
        binding.refs = refs
        return binding

    def _bind_refs(self, store, refs, index_map):
        total = sum(r.size for r in refs)
        if total > self.budget:
            raise BufferError("history payload exceeds mapping budget")
        if total > store.window_bytes:
            raise BufferError("immutable history exceeds the SDK window")
        binding = _History(self, index_map)
        started = perf_counter_ns()
        binding.leases = list(store.acquire_reads(refs))
        with self._lock:
            self._counts["acquire_ns"] += perf_counter_ns() - started
            self._charge("lease_bytes", total)
            self._counts["leases"] += len(binding.leases)
            binding.lease_bytes = total
        try:
            payloads = [self._payload(lease, ref.size) for lease, ref in zip(binding.leases, refs, strict=True)]
            with self._lock:
                if self._counts["quarantined"]:
                    raise RuntimeError("mapped history pool quarantined")
                if self._counts["lease_bytes"] > self.budget:
                    raise BufferError("leased history exceeds mapping budget")
                started = perf_counter_ns()
                try:
                    aliases = self._attach(binding, payloads)
                finally:
                    self._regions.sort(key=lambda r: r.start)
                self._counts["register_ns"] += perf_counter_ns() - started
                self._counts["shm_leases"] += sum(g is not None for _, _, g in payloads)
            if index_map is None:
                binding.addresses = tuple(aliases)
                return binding
            started = perf_counter_ns()
            binding.initialize(aliases)
            with self._lock:
                self._counts["table_ns"] += perf_counter_ns() - started
                self._charge("table_bytes", binding.table_bytes)
                self._charge("plan_bytes_per_side", binding.plan_bytes)
            return binding
        except DrainError:
            binding.quarantine()
            raise
        except BaseException:
            binding.close()
            raise

    def stats(self):
        with self._lock:
            result = dict(self._counts, budget_bytes=self.budget, mode="cuda-shm" if self.cuda else "cpu-reference")
            return {"mapped_history_" + key: value for key, value in result.items()}


class _History:
    def __init__(self, pool, index_map):
        self.pool, self.index_map = pool, index_map
        self.regions, self.leases = [], []
        self.table_bytes = self.lease_bytes = 0
        self.streams = set()
        self.lock = Lock()
        self.closed = self.failed = self.unsafe = False
        self.ring = []
        self.sequence = self.plan_bytes = 0
        self.begin = None
        self.addresses = ()

    def initialize(self, aliases):
        pool = self.pool
        self.pages = torch.tensor(aliases, device=pool.device, dtype=torch.int64)
        self.layout = torch.tensor(pool.segments, device=pool.device, dtype=torch.int64)
        if pool.cuda:
            with torch.cuda.device(pool.device):
                if pool.timing:
                    self.begin = torch.cuda.Event(enable_timing=True)
                for _ in range(2):
                    host = torch.empty((pool.slots, 3), dtype=torch.int32, device="cpu", pin_memory=True)
                    self.ring.append((host, host.numpy(), torch.empty_like(host, device=pool.device),
                                      torch.cuda.Event(enable_timing=pool.timing)))
        self.plan_bytes = sum(slot[0].nbytes for slot in self.ring)
        self.table_bytes = self.pages.nbytes + self.layout.nbytes

    def contains(self, layer, page):
        return not self.closed and (layer, page) in self.index_map

    def _rows(self, layer, pages):
        rows, owners = [], {}
        for page, pairs in pages.items():
            base = self.index_map[layer, index(page)]
            for source, target in pairs:
                source, target = index(source), index(target)
                if not 0 <= source < self.pool.page_rows or not 0 <= target < self.pool.slots:
                    raise ValueError("mapped row outside source or hot slots")
                if target in owners:
                    if owners[target] != (base, source):
                        raise ValueError("distinct mapped rows write the same slot")
                else:
                    owners[target] = base, source
                    rows.append((base, source, target))
        return rows

    def _cpu(self, rows, dest):
        target = dest.detach().view(torch.uint8).reshape(-1).numpy()
        for base, source, slot in rows:
            for shard, start, stride, offset, pitch, size in self.pool.segments:
                view = self.leases[base + shard].view
                src, dst = start + source * stride, offset + slot * pitch
                target[dst:dst+size] = np.frombuffer(view, dtype=np.uint8, count=size, offset=src)

    def _cuda(self, rows, dest, stream):
        from .mapped_history_kernels import gather

        if stream is None:
            stream = torch.cuda.current_stream(self.pool.device)
        if stream.device != self.pool.device:
            raise ValueError("foreign mapped history stream")
        with torch.cuda.device(self.pool.device), torch.cuda.stream(stream):
            if torch.cuda.is_current_stream_capturing():
                raise RuntimeError("host-authored mapped selections require eager replay")
            self.streams.add(stream)
            host, array, plan, done = self.ring[self.sequence % len(self.ring)]
            if self.sequence >= len(self.ring) and not done.query():
                start = perf_counter_ns()
                done.synchronize()
                with self.pool._lock:
                    self.pool._counts["plan_waits"] += 1
                    self.pool._counts["plan_wait_ns"] += perf_counter_ns() - start
            count = len(rows)
            array[:count] = rows
            if self.begin is not None:
                self.begin.record(stream)
            plan[:count].copy_(host[:count], non_blocking=True)
            dest.record_stream(stream)
            gather(self.pages, self.layout, plan[:count], dest.view(torch.uint8), self.pool.width)
            done.record(stream)
            self.sequence += 1
            return done

    def gather(self, layer, pages, dest, stream=None):
        started = perf_counter_ns()
        pool = self.pool
        with self.lock:
            if self.closed or self.failed:
                raise RuntimeError("mapped history is closed or failed")
            if (dest.device != pool.device or not dest.is_contiguous() or dest.nbytes != pool.hot_bytes
                    or dest.is_neg() or dest.is_conj()):
                raise ValueError("invalid mapped history destination")
            rows = self._rows(layer, pages)
            if not rows:
                return
            fence = device_ns = 0
            if pool.cuda:
                try:
                    done = self._cuda(rows, dest, stream)
                    submitted = perf_counter_ns()
                    if self.begin is not None:
                        done.synchronize()
                        fence = perf_counter_ns() - submitted
                        device_ns = round(self.begin.elapsed_time(done) * 1e6)
                except BaseException:
                    self.failed = True
                    raise
            else:
                self._cpu(rows, dest)
                submitted = perf_counter_ns()
            with pool._lock:
                pool._counts["gather_calls"] += 1
                pool._counts["gather_rows"] += len(rows)
                pool._counts["gather_bytes"] += len(rows) * pool.row_bytes
                pool._counts["gather_submit_ns"] += submitted - started
                if self.begin is not None:
                    pool._counts["timed_calls"] += 1
                    pool._counts["device_ns"] += device_ns
                    pool._counts["fence_ns"] += fence

    def quarantine(self):
        self.closed = self.unsafe = True
        with self.pool._lock:
            self.pool._counts["quarantined"] += 1
        _quarantined.append(self)

    def close(self):
        started = perf_counter_ns()
        pool = self.pool
        with self.lock:
            if self.unsafe:
                raise DrainError("mapped history remains quarantined")
            if self.closed:
                return
            try:
                for stream in self.streams:
                    stream.synchronize()
                with pool._lock:
                    pool._detach(self)
                for lease in self.leases:
                    lease.release()
            except BaseException as exc:
                self.quarantine()
                raise DrainError("mapped history drain or release failed") from exc
            self.closed = True
            with pool._lock:
                pool._counts["leases"] -= len(self.leases)
                pool._charge("lease_bytes", -self.lease_bytes)
                pool._charge("table_bytes", -self.table_bytes)
                pool._charge("plan_bytes_per_side", -self.plan_bytes)
                pool._counts["release_ns"] += perf_counter_ns() - started
            self.leases.clear()
            self.addresses = self.refs = ()
            self.ring.clear()
            self.pages = self.layout = None
