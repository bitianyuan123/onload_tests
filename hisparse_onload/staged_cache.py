"""Choose a single staged cache policy and retain detached copies of immutable selections."""

import os
import weakref
from collections import Counter, OrderedDict
from contextlib import ExitStack
from dataclasses import dataclass
from threading import Lock
from time import perf_counter_ns


def tuning(transfer):
    lease_bytes = int(os.getenv("HISPARSE_STAGED_LEASE_BYTES", "0"))
    reserve = int(os.getenv("HISPARSE_STAGED_LEASE_RESERVE_BYTES", "0"))
    ranges = int(os.getenv("HISPARSE_STAGED_RANGE_CACHE_BYTES", "0"))
    acquire = int(os.getenv("HISPARSE_STAGED_ACQUIRE_PAGES", "0"))
    submit = int(os.getenv("HISPARSE_STAGED_SUBMIT_PAGES", "0"))
    budget = int(os.getenv("HISPARSE_STAGED_CACHE_BYTES", "0"))
    entries = int(os.getenv("HISPARSE_STAGED_CACHE_ENTRIES", "512"))
    threshold = int(os.getenv("HISPARSE_STAGED_CACHE_ADMISSION_HITS", "1"))
    if threshold not in (1, 2) or (threshold == 2 and not (budget or lease_bytes)):
        raise ValueError("second-touch admission requires a staged selection cache")
    if not (0 <= acquire <= 10000 and 0 <= submit <= (acquire or 10000)):
        raise ValueError("invalid staged acquire/submit widths")
    if not (0 <= budget < 1 << 63 and 1 <= entries <= 1 << 20):
        raise ValueError("invalid staged selection cache limits")
    if reserve and not lease_bytes:
        raise ValueError("lease reserve requires retained SDK reads")
    if sum(bool(n) for n in (budget, lease_bytes, ranges)) > 1:
        raise ValueError("choose one staged cache strategy")
    if (acquire or submit or lease_bytes or ranges) and not transfer.batch_acquire:
        raise ValueError("staged widths, leases and range reuse require batch acquire")
    if (acquire or submit or budget or lease_bytes or ranges) and (
            transfer.rh2d_mode != "staged" or transfer.host_cache is not None or transfer.range_history is not None):
        raise ValueError("staged tuning requires staged reads without host cache or worker promotion")
    cache = None
    if lease_bytes:
        from .lease_cache import LeaseCache

        if transfer.read_policy.mode != "page":
            raise ValueError("retained SDK leases require staged whole pages")
        cache = LeaseCache(transfer.store, lease_bytes, entries, reserve, threshold, transfer.profile,
                           transfer._release_read)
    elif ranges:
        from .range_cache import RangeCache

        if transfer.read_policy.mode != "exact":
            raise ValueError("range reuse requires exact reads")
        cache = RangeCache(ranges, entries, transfer.profile)
    elif budget:
        cache = SelectionCache(budget, entries, transfer.profile, threshold)
    if cache is not None:
        cache.check(transfer.store)
    return acquire, submit, cache


@dataclass(slots=True)
class _Entry:
    data: bytes
    users: int = 0
    retired: bool = False


class _Hit:
    def __init__(self, cache, entry, guard, ranges):
        self.cache, self.entry, self.guard = cache, entry, guard
        self.view = memoryview(entry.data)
        self.ranges = ranges

    def release(self):
        if self.entry is not None:
            self.view.release()
            self.cache.unpin(self.entry)
            self.entry = None
            self.guard.release()


class SelectionCache:
    """LRU keyed by session, live version and normalized byte coverage."""

    def __init__(self, budget, entries, profile, threshold):
        self.budget, self.limit, self.profile = budget, entries, profile
        self.lock = Lock()
        self.pages = OrderedDict()
        self.recent = OrderedDict() if threshold == 2 else None
        self.used = self.peak = self.retired = self.generation = 0
        self.counts = Counter()

    @staticmethod
    def check(scope):
        if not all(callable(getattr(scope, name, None)) for name in
                   ("acquire_cached_read_guard", "cached_read_version")):
            raise ValueError("staged selection cache requires versioned read guards")
        weakref.ref(scope)

    def stats(self):
        with self.lock:
            counts = dict(self.counts, used_bytes=self.used, peak_bytes=self.peak,
                          entries=len(self.pages) + self.retired, capacity_bytes=self.budget)
        return {"read_staged_cache_" + k: v for k, v in counts.items()}

    def clear(self, scope=None, ref=None):
        with self.lock:
            self.generation += 1
            if self.recent is not None:
                for key in tuple(self.recent):
                    if scope is None or (key[1]() is scope and (ref is None or ref == key[2])):
                        del self.recent[key]
            for key in tuple(self.pages):
                if scope is not None and (key[1]() is not scope or (ref is not None and ref != key[2])):
                    continue
                entry = self.pages.pop(key)
                if entry.users:
                    entry.retired = True
                    self.retired += 1
                else:
                    self.used -= len(entry.data)

    def unpin(self, entry):
        with self.lock:
            entry.users -= 1
            if not entry.users and entry.retired:
                self.used -= len(entry.data)
                self.retired -= 1

    def _lookup(self, scope, ref, ranges):
        guard = scope.acquire_cached_read_guard(ref)
        try:
            key = (id(scope), weakref.ref(scope), ref, scope.cached_read_version(ref), ranges)
            with self.lock:
                entry = self.pages.get(key)
                if entry is None:
                    return None, key, self.generation
                self.pages.move_to_end(key)
                hit = _Hit(self, entry, guard, ranges)
                entry.users += 1
                guard = None
                return hit, key, self.generation
        finally:
            if guard is not None:
                guard.release()

    def _admit(self, key, generation, view):
        size = len(view)
        if size > self.budget:
            return
        with self.lock:
            if generation != self.generation or key in self.pages:
                return
            if self.recent is not None:
                if key not in self.recent:
                    self.recent[key] = None
                    if len(self.recent) > self.limit:
                        self.recent.popitem(last=False)
                    if self.profile:
                        self.counts["deferred_bytes"] += size
                    return
                del self.recent[key]
            while self.used + size > self.budget or len(self.pages) + self.retired >= self.limit:
                victim = next((k for k, page in self.pages.items() if not page.users), None)
                if victim is None:
                    return
                self.used -= len(self.pages.pop(victim).data)
                if self.profile:
                    self.counts["evictions"] += 1
            start = perf_counter_ns() if self.profile else 0
            self.pages[key] = _Entry(bytes(view))
            self.used += size
            self.peak = max(self.peak, self.used)
            if self.profile:
                self.counts["fill_bytes"] += size
                self.counts["copy_ns"] += perf_counter_ns() - start

    def acquire(self, requests, scopes, load, release):
        start = perf_counter_ns() if self.profile else 0
        leases, missing, tickets = [], [], []
        with ExitStack() as cleanup:
            for index, ((ref, ranges), scope) in enumerate(zip(requests, scopes, strict=True)):
                hit, key, generation = self._lookup(scope, ref, ranges)
                if hit is not None:
                    cleanup.callback(release, hit)
                else:
                    missing.append(index)
                    tickets.append((key, generation))
                leases.append(hit)
            if self.profile:
                lookup_ns = perf_counter_ns() - start
                hit_bytes = sum(len(lease.view) for lease in leases if lease is not None)
            stats = {}
            if missing:
                fresh, stats = load(missing)
                for lease in fresh:
                    cleanup.callback(release, lease)
                for i, lease in zip(missing, fresh, strict=True):
                    leases[i] = lease
                    ref, ranges = requests[i]
                    actual = tuple(getattr(lease, "ranges", ((0, ref.size),)))
                    if actual != ranges or len(lease.view) != sum(n for _, n in ranges):
                        raise ValueError("unexpected staged cache coverage")
                seen = set() if self.recent is not None else None
                for ticket, lease in zip(tickets, fresh, strict=True):
                    if seen is not None:
                        if ticket in seen:
                            continue
                        seen.add(ticket)
                    self._admit(*ticket, lease.view)
            if self.profile:
                with self.lock:
                    self.counts["batches"] += int(bool(leases))
                    self.counts["full_hit_batches"] += int(bool(leases) and not missing)
                    self.counts["lookup_ns"] += lookup_ns
                    self.counts["hits"] += len(leases) - len(missing)
                    self.counts["misses"] += len(missing)
                    self.counts["hit_bytes"] += hit_bytes
            cleanup.pop_all()
        return leases, stats, missing
