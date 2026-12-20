"""Opt-in staged byte reuse and diagnostic tracing for the HiSparse lab."""

from collections import Counter, deque
from contextlib import ExitStack
from dataclasses import dataclass
from threading import Lock, get_native_id, local
from time import perf_counter_ns, thread_time_ns
import weakref

from .sparse_reads import RangeMap
from .staged_cache import SelectionCache, _Entry

_MAX_RANGES = 256


def _subtract(wanted, available):
    """Subtract two normalized sets of (offset, length) pairs in one forward pass."""
    result = []
    i = 0
    for start, size in wanted:
        end = start + size
        while i < len(available):
            at, n = available[i]
            if at >= end:
                break
            if at > start:
                result.append((start, at - start))
            start = max(start, at + n)
            if start >= end:
                break
            i += 1
        if start < end:
            result.append((start, end - start))
    return tuple(result)


@dataclass(slots=True)
class _Coverage(_Entry):
    ranges: tuple = ()
    mapping: RangeMap | None = None


@dataclass(slots=True)
class _Plan:
    key: tuple
    known: object
    output: object
    cold: tuple
    generation: int
    loaded: bool = False


class _Lease:
    def __init__(self, cache, guard):
        self.cache, self.guard = cache, guard
        self.src = self.view = self.page = None

    def release(self):
        if self.view is not None:
            self.view.release()
            self.view = None
        if self.src is not None:
            self.src.release()
            self.src = None
        if self.page is not None:
            self.cache.unpin(self.page)
            self.page = None
        if self.guard is not None:
            self.guard.release()
            self.guard = None


class RangeCache(SelectionCache):
    """Retain the compact union of demanded bytes, never unrequested gaps."""

    def __init__(self, budget, entries, profile):
        if not 0 < budget < 1 << 63:
            raise ValueError("invalid range cache capacity")
        super().__init__(budget, entries, profile, 1)

    @staticmethod
    def check(scope):
        SelectionCache.check(scope)
        if (getattr(scope, "integrity_mode", None) != "standard"
                or getattr(scope, "rh2d_mode", None) != "staged"
                or getattr(scope, "packed_intervals", None) is not True):
            raise ValueError("lab byte reuse requires standard staged packed reads")

    def _reserve(self, size):
        if size > self.budget:
            return None
        while self.used + size > self.budget or len(self.pages) + self.retired >= self.limit:
            victim = next((key for key, entry in self.pages.items() if not entry.users), None)
            if victim is None:
                return None
            self.used -= len(self.pages.pop(victim).data)
            if self.profile:
                self.counts["evictions"] += 1
        entry = _Coverage(bytearray(size), 1, True)
        self.retired += 1
        self.used += size
        self.peak = max(self.peak, self.used)
        return entry

    def _plan(self, key, ranges, held):
        with self.lock:
            generation = self.generation
            if ranges == ((0, key[2].size),) or len(ranges) > _MAX_RANGES:
                return _Plan(key, None, None, ranges, generation)
            known = self.pages.get(key)
            if known is not None:
                self.pages.move_to_end(key)
                known.users += 1
                held.callback(self.unpin, known)
        missing = ranges
        if known is not None:
            missing = () if known.ranges == ranges else _subtract(ranges, known.ranges)
        if not missing:
            return _Plan(key, known, known, (), generation)
        pinned = len(known.data) if known is not None else 0
        size = sum(n for _, n in missing) + pinned
        if known is not None and (size + pinned > self.budget or self.limit < 2
                                  or len(known.ranges) + len(missing) > _MAX_RANGES):
            return _Plan(key, known, None, ranges, generation)
        with self.lock:
            new = self._reserve(size)
            if new is None:
                return _Plan(key, known, None, ranges, generation)
            held.callback(self.unpin, new)
            return _Plan(key, known, new, missing, generation)

    @staticmethod
    def _assemble(plan, fresh):
        output, known = plan.output, plan.known
        if known is None:
            output.data[:] = fresh
            output.ranges = plan.cold
            return
        parts, i, j, end = [], 0, 0, 0
        with memoryview(known.data) as hot, memoryview(output.data) as target:
            old_pos = new_pos = 0
            while i < len(known.ranges) or j < len(plan.cold):
                if j == len(plan.cold) or (i < len(known.ranges) and known.ranges[i][0] < plan.cold[j][0]):
                    at, size = known.ranges[i]
                    target[end:end+size] = hot[old_pos:old_pos+size]
                    old_pos += size
                    i += 1
                else:
                    at, size = plan.cold[j]
                    target[end:end+size] = fresh[new_pos:new_pos+size]
                    new_pos += size
                    j += 1
                if parts and parts[-1][0] + parts[-1][1] == at:
                    parts[-1] = (parts[-1][0], parts[-1][1] + size)
                else:
                    parts.append((at, size))
                end += size
        if end != len(output.data):
            raise ValueError("incorrect assembled interval length")
        output.ranges = tuple(parts)

    def _publish(self, plan):
        new = plan.output
        if (not plan.cold or new is None or self.generation != plan.generation
                or self.pages.get(plan.key) is not plan.known):
            return
        if plan.known is not None:
            plan.known.retired = True
            self.retired += 1
        new.retired = False
        self.retired -= 1
        self.pages[plan.key] = new

    def acquire_intervals(self, requests, scopes, load, release):
        start = perf_counter_ns() if self.profile else 0
        leases, plans, groups, cold, positions = [], [], {}, [], []
        counts = Counter()
        with ExitStack() as failure, ExitStack() as held:
            for i, ((ref, ranges), scope) in enumerate(zip(requests, scopes, strict=True)):
                lease = _Lease(self, scope.acquire_cached_read_guard(ref))
                failure.callback(release, lease)
                leases.append(lease)
                if ref.durable or ref.chunk_bytes or ".m.data3." not in ref.key:
                    raise ValueError("lab byte reuse requires unindexed data3 memory objects")
                key = (id(scope), weakref.ref(scope), ref, scope.cached_read_version(ref))
                plan = groups.get(key)
                if plan is None:
                    plan = groups[key] = self._plan(key, ranges, held)
                plans.append(plan)
                if plan.cold:
                    positions.append(i)
                    cold.append((ref, plan.cold))
                if self.profile:
                    needed = sum(n for _, n in plan.cold)
                    reused = sum(n for _, n in ranges) - needed
                    counts["hits" if not needed else "misses"] += 1
                    counts["map_hits"] += int(plan.output is not None and not needed)
                    counts["partial_hits"] += int(bool(reused and needed))
                    counts["bypass_pages"] += int(plan.output is None)
                    counts["hit_bytes"] += reused
                    counts["cold_bytes"] += needed
            if self.profile:
                counts["lookup_ns"] += perf_counter_ns() - start
            stats = {}
            if cold:
                fresh, stats = load(positions, cold)
                if len(fresh) != len(positions):
                    with ExitStack() as cleanup:
                        for item in fresh:
                            cleanup.callback(release, item)
                    raise ValueError("incomplete range cache read")
                for i, item in zip(positions, fresh):
                    leases[i].src = item
                before = perf_counter_ns() if self.profile else 0
                for i, item in zip(positions, fresh):
                    plan = plans[i]
                    if tuple(item.ranges) != plan.cold or len(item.view) != sum(n for _, n in plan.cold):
                        raise ValueError("unexpected range cache coverage")
                    if plan.output is not None and not plan.loaded:
                        self._assemble(plan, item.view)
                        page = plan.output
                        page.mapping = RangeMap(page.ranges, len(page.data), plan.key[2].size)
                        plan.loaded = True
                        if self.profile:
                            counts["fill_bytes"] += len(plan.output.data)
                if self.profile:
                    counts["assemble_ns"] = counts["copy_ns"] = perf_counter_ns() - before
            with self.lock:
                for lease, plan in zip(leases, plans):
                    if plan.output is None:
                        lease.ranges = plan.cold
                        lease.view = lease.src.view[:].toreadonly()
                    else:
                        page = plan.output
                        page.users += 1
                        lease.page, lease.ranges = page, page.ranges
                        lease.view = memoryview(page.data).toreadonly()
                for plan in groups.values():
                    self._publish(plan)
                if self.profile:
                    self.counts["batches"] += int(bool(leases))
                    self.counts["full_hit_batches"] += int(bool(leases) and not cold)
                    self.counts.update(counts)
            failure.pop_all()
        return leases, stats, cold


class _NativeTimer:
    def __init__(self, client, frame):
        self._target = client
        self._frame = frame

    def __getattr__(self, name):
        method = getattr(self._target, name)
        if name not in ("ReadIntervals", "ReadPackedIntervals", "GetReadOnlyBuffers"):
            return method

        def call(*args, **kwargs):
            frame = getattr(self._frame, "active", None)
            if frame is None:
                return method(*args, **kwargs)
            cpu, start = thread_time_ns(), perf_counter_ns()
            try:
                return method(*args, **kwargs)
            finally:
                frame["binding_ns"] += perf_counter_ns() - start
                frame["binding_cpu_ns"] += thread_time_ns() - cpu
                frame["binding_calls"] += 1
                frame["binding"] = name
        return call


class ClientTrace:
    """Bounded, key-free diagnostic samples; attach to an otherwise idle lab reader."""

    def __init__(self, store, limit=16384):
        if type(limit) is not int or not 1 <= limit <= 1_000_000:
            raise ValueError("invalid trace capacity")
        self.reader = store._reader
        self.lock = Lock()
        self.samples = deque(maxlen=limit)
        self.dropped = 0
        self._frame = local()
        self._restore = None

    def snapshot(self):
        with self.lock:
            return [sample.copy() for sample in self.samples]

    def _measure(self, operation, target):
        def wrapped(*args, **kwargs):
            items = args[0] if args else kwargs.get("intervals" if operation == "interval" else "keys")
            detailed = isinstance(items, (list, tuple))
            sample = dict(kind=operation, tid=get_native_id(), ok=False, keys=None, ranges=None, bytes=None, native_calls=None,
                          binding=None, binding_calls=0, binding_ns=0, binding_cpu_ns=0)
            previous = getattr(self._frame, "active", None)
            self._frame.active = sample
            cpu, start = thread_time_ns(), perf_counter_ns()
            result = None
            try:
                result = target(*args, **kwargs)
                sample["ok"] = True
                return result
            finally:
                elapsed, used = perf_counter_ns() - start, thread_time_ns() - cpu
                self._frame.active = previous
                sample.update(start_ns=start, wall_ns=elapsed, thread_cpu_ns=used)
                if operation == "interval" and detailed and sample["ok"]:
                    sample.update(keys=len({k for k, _, _ in items}), ranges=len(items),
                                  bytes=sum(n for _, _, n in items))
                elif operation == "page" and detailed:
                    sample["keys"] = len(items)
                if sample["binding_calls"]:
                    sample["native_calls"] = sample["binding_calls"]
                else:
                    sample.update(binding_calls=None, binding_ns=None, binding_cpu_ns=None,
                                  native_calls=getattr(result, "native_calls", None))
                with self.lock:
                    self.dropped += int(len(self.samples) == self.samples.maxlen)
                    self.samples.append(sample)
        return wrapped

    def __enter__(self):
        reader = self.reader
        if self._restore is not None or getattr(reader, "_lab_trace_attached", False):
            raise RuntimeError("an SDK trace is already active on this reader")
        with ExitStack() as stack:
            def install(name, value):
                had = name in vars(reader)
                previous = vars(reader).get(name)
                setattr(reader, name, value)
                if had:
                    stack.callback(setattr, reader, name, previous)
                else:
                    stack.callback(delattr, reader, name)

            install("_lab_trace_attached", True)
            if hasattr(reader, "_client"):
                install("_client", _NativeTimer(reader._client, self._frame))
            for name, kind in (("read_intervals", "interval"), ("get_read_only_buffers", "page")):
                target = getattr(reader, name, None)
                if callable(target):
                    install(name, self._measure(kind, target))
            self._restore = stack.pop_all()
        return self

    def __exit__(self, *_):
        self._restore.close()
        self._restore = None
