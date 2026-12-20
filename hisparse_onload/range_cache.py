"""Reuse covered bytes and batch outstanding intervals of immutable staged pages."""

from collections import Counter
from contextlib import ExitStack
from dataclasses import dataclass
from time import perf_counter_ns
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
    requested: tuple
    generation: int
    output: object = None
    cold: tuple = ()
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
            raise ValueError("range reuse requires standard staged packed reads")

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

    def _pin(self, key, ranges, held):
        with self.lock:
            generation = self.generation
            known = self.pages.get(key)
            if known is not None:
                self.pages.move_to_end(key)
                known.users += 1
                held.callback(self.unpin, known)
        return _Plan(key, known, ranges, generation)

    def _plan(self, plan, held):
        known, ranges = plan.known, plan.requested
        missing = ranges
        if known is not None:
            missing = () if known.ranges == ranges else _subtract(ranges, known.ranges)
        if not missing:
            plan.output = known
            return
        plan.cold = ranges
        pinned = len(known.data) if known is not None else 0
        size = sum(n for _, n in missing) + pinned
        parts = len(missing) + (len(known.ranges) if known is not None else 0)
        if parts > _MAX_RANGES or (known is not None and (size + pinned > self.budget or self.limit < 2)):
            return
        with self.lock:
            new = self._reserve(size)
            if new is not None:
                held.callback(self.unpin, new)
                plan.output, plan.cold = new, missing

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
            for (ref, ranges), scope in zip(requests, scopes, strict=True):
                lease = _Lease(self, scope.acquire_cached_read_guard(ref))
                failure.callback(release, lease)
                leases.append(lease)
                if ref.durable or ref.chunk_bytes or ".m.data3." not in ref.key:
                    raise ValueError("range reuse requires unindexed data3 memory objects")
                key = (id(scope), weakref.ref(scope), ref, scope.cached_read_version(ref))
                plan = groups.get(key)
                if plan is None:
                    plan = groups[key] = self._pin(key, ranges, held)
                plans.append(plan)
            # Reserve cold storage only after every hit in this batch is protected from eviction.
            for plan in groups.values():
                self._plan(plan, held)
            for i, plan in enumerate(plans):
                if plan.cold:
                    positions.append(i)
                    cold.append((plan.key[2], plan.cold))
                if self.profile:
                    needed = sum(n for _, n in plan.cold)
                    reused = sum(n for _, n in plan.requested) - needed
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
                for i in positions:
                    if plans[i].output is not None:
                        detached, leases[i].src = leases[i].src, None
                        release(detached)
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
