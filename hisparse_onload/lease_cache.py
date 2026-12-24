"""Bounded retention of verified SDK read leases for staged whole-page consumers."""

from collections import Counter, OrderedDict
from contextlib import ExitStack
from dataclasses import dataclass
from threading import Lock
from time import perf_counter_ns
from weakref import ref as weakref

from .staged_cache import SelectionCache


@dataclass(slots=True)
class _Pin:
    lease: object
    size: int
    version: object
    users: int = 0
    retired: bool = False


class _Borrow:
    __slots__ = ("view", "cache", "entry", "guard")

    def __init__(self, cache, entry, guard):
        self.cache, self.entry, self.guard = cache, entry, guard
        self.view = entry.lease.view[:]

    def shm_region(self):
        if self.view is None:
            raise RuntimeError("retained view was released")
        return self.entry.lease.shm_region()

    def release(self):
        if self.view is not None:
            self.view.release()
            self.view = None
            try:
                self.cache.unpin(self.entry)
            finally:
                if self.guard is not None:
                    self.guard.release()


class LeaseCache:
    """Retain each verified ReadLease with its SDK window charge through final release."""

    def __init__(self, store, budget, limit, reserve, threshold, profile, release):
        if not 0 < budget < 1 << 63 or not 0 <= reserve < store.window_bytes:
            raise ValueError("invalid retained byte limit or working reserve")
        self.store, self.budget, self.limit = store, budget, limit
        self.profile, self.release = profile, release
        self.lock = Lock()
        self.pages = OrderedDict()
        self.recent = OrderedDict() if threshold == 2 else None
        self.reserve = reserve
        self.used = self.peak = self.retired = self.generation = 0
        self.counts = Counter()
        self.check(store)

    def check(self, scope):
        SelectionCache.check(scope)
        if (getattr(scope, "rh2d_mode", None) != "staged"
                or not callable(getattr(self.store, "shares_read_session", None))
                or self.store.shares_read_session(scope) is not True):
            raise ValueError("lease reuse requires one staged SDK window")

    def stats(self):
        with self.lock:
            values = dict(self.counts, used_bytes=self.used, peak_bytes=self.peak,
                          capacity_bytes=self.budget, entries=len(self.pages) + self.retired,
                          retired_entries=self.retired, reserve_bytes=self.reserve)
        return {"read_staged_cache_" + k: v for k, v in values.items()}

    def _drop(self, entry, cleanup):
        if entry.users:
            entry.retired = True
            self.retired += 1
        else:
            self.used -= entry.size
            cleanup.callback(self.release, entry.lease)

    def unpin(self, entry):
        with self.lock:
            entry.users -= 1
            if not entry.retired or entry.users:
                return
            self.used -= entry.size
            self.retired -= 1
        self.release(entry.lease)

    def clear(self, scope=None, ref=None):
        with ExitStack() as cleanup, self.lock:
            self.generation += 1
            for table in (self.pages, self.recent):
                if table:
                    for key in tuple(table):
                        if scope is None or (key[1]() is scope and (ref is None or key[2] == ref)):
                            entry = table.pop(key)
                            if table is self.pages:
                                self._drop(entry, cleanup)

    def _trim(self, target, slots, cleanup):
        while self.used > target or len(self.pages) + self.retired > slots:
            victim = next((key for key, pin in self.pages.items() if not pin.users), None)
            if victim is None:
                break
            self._drop(self.pages.pop(victim), cleanup)
            if self.profile:
                self.counts["evictions"] += 1

    def trim(self, target_bytes):
        if type(target_bytes) is not int or target_bytes < 0:
            raise ValueError("lease target must be nonnegative")
        with ExitStack() as cleanup, self.lock:
            self.generation += 1
            self._trim(target_bytes, self.limit, cleanup)
            return self.used

    def make_space(self, needed):
        deficit = min(needed, self.store.window_bytes) + self.store.window_used - self.store.window_bytes
        if deficit > 0:
            with ExitStack() as cleanup, self.lock:
                self._trim(max(0, self.used - deficit), self.limit, cleanup)
                if self.profile:
                    self.counts["pressure_events"] += 1

    def _lookup(self, scope, ref):
        guard = scope.acquire_cached_read_guard(ref)
        try:
            key = (id(scope), weakref(scope), ref, scope.cached_read_version(ref))
            identity = key[:3]
            with ExitStack() as cleanup, self.lock:
                entry = self.pages.get(identity)
                if entry is None:
                    return key, None
                if entry.version != key[3]:
                    if entry.users:
                        raise BufferError("cannot replace a live lease across a namespace reset")
                    self._drop(self.pages.pop(identity), cleanup)
                    return key, None
                loan = _Borrow(self, entry, guard)
                entry.users += 1
                self.pages.move_to_end(identity)
                guard = None
                return key, loan
        finally:
            if guard is not None:
                guard.release()

    def _admit(self, key, generation, lease, cleanup):
        size = key[2].size
        with self.lock:
            cap = min(self.budget, self.store.window_bytes - self.reserve)
            if generation != self.generation or key[:3] in self.pages or size > cap:
                return None
            if self.recent is not None:
                if key not in self.recent:
                    self.recent[key] = None
                    if len(self.recent) > self.limit:
                        self.recent.popitem(last=False)
                    if self.profile:
                        self.counts["deferred_bytes"] += size
                    return None
                del self.recent[key]
            self._trim(cap - size, self.limit - 1, cleanup)
            if self.used + size > cap or len(self.pages) + self.retired >= self.limit:
                return None
            entry = _Pin(lease, size, key[3], users=1)
            loan = _Borrow(self, entry, None)
            self.pages[key[:3]] = entry
            self.used += size
            self.peak = max(self.peak, self.used)
            if self.profile:
                self.counts["admissions"] += 1
                self.counts["admitted_bytes"] += size
            return loan

    def acquire(self, requests, scopes, load, release):
        started = perf_counter_ns() if self.profile else 0
        loans, missing, keys = [], [], []
        max_size = max((ref.size for ref, _ in requests), default=0)
        with ExitStack() as cleanup, self.lock:
            if max_size > self.reserve:
                self.reserve = min(max_size, self.store.window_bytes)
                self._trim(self.store.window_bytes - self.reserve, self.limit, cleanup)
            generation = self.generation
        with ExitStack() as failure:
            for i, ((ref, ranges), scope) in enumerate(zip(requests, scopes, strict=True)):
                if ranges != ((0, ref.size),):
                    raise ValueError("only complete objects can be retained")
                key, hit = self._lookup(scope, ref)
                loans.append(hit)
                if hit is None:
                    missing.append(i)
                    keys.append(key)
                else:
                    failure.callback(release, hit)
            if self.profile:
                elapsed = perf_counter_ns() - started
                hit_bytes = sum(len(loan.view) for loan in loans if loan is not None)
            if missing:
                self.make_space(sum(ref.size for ref in {key[2] for key in keys}))
                fresh, _ = load(missing)

                def unwind():
                    with ExitStack() as stack:
                        for item in fresh:
                            stack.callback(release, item)

                fresh = list(fresh)
                failure.callback(unwind)
                for key, lease in zip(keys, fresh, strict=True):
                    if len(lease.view) != key[2].size or not lease.view.readonly:
                        raise ValueError("invalid read-only page")
                seen = set()
                with ExitStack() as evicted:
                    for pos, (i, key, lease) in enumerate(zip(missing, keys, fresh)):
                        loan = None if key in seen else self._admit(key, generation, lease, evicted)
                        seen.add(key)
                        fresh[pos] = loans[i] = loan or lease
            if self.profile:
                with self.lock:
                    self.counts["batches"] += int(bool(loans))
                    self.counts["full_hit_batches"] += int(bool(loans) and not missing)
                    self.counts.update(hits=len(loans)-len(missing), misses=len(missing),
                                       hit_bytes=hit_bytes, lookup_ns=elapsed)
            failure.pop_all()
        return loans, {}, missing
