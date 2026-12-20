"""Retain verified local source views inside an authenticated owner session."""

from collections import Counter, OrderedDict
from contextlib import ExitStack
from dataclasses import dataclass
from threading import Lock

from .ops import DrainError, _quarantined
from .owner_metadata import OwnerMetadata


@dataclass(slots=True, eq=False)
class _Pin:
    lease: object
    mapping: object
    size: int
    users: int = 0

    def covers(self, spans):
        if self.mapping is None:
            return True
        try:
            for offset, length in spans:
                self.mapping.offset(offset, length)
            return True
        except ValueError:
            return False


class _Borrow:
    def __init__(self, cache, pin):
        self.cache, self.pin = cache, pin
        self.view = pin.lease.view[:]

    def release(self):
        with self.cache.lock:
            if self.pin is not None:
                self.view.release()
                self.pin.users -= 1
                self.pin = None


class _Return:
    """Transfer one cold lease to the cache only after the registration has drained."""

    def __init__(self, cache, entry, lease, mapping, generation):
        self.cache, self.entry, self.generation = cache, entry, generation
        self.view = lease.view
        self.pin = _Pin(lease, mapping, len(self.view))

    def release(self):
        if self.pin is not None:
            pin, self.pin = self.pin, None
            retained = False
            try:
                retained = self.cache.admit(self.entry, pin, self.generation)
            finally:
                if not retained:
                    self.cache._release(self.entry, pin)


class OwnerLeaseCache:
    """Bounded source views indexed by live grant. Permits and destinations never enter the cache."""

    _MAX_PLANS = 4

    def __init__(self, metadata, budget, *, entries=512, reserve_bytes=0, admission_hits=1):
        if (not isinstance(metadata, OwnerMetadata) or type(budget) is not int or not 0 < budget < 1 << 63
                or type(entries) is not int or not 1 <= entries <= 1 << 20
                or type(reserve_bytes) is not int or not 0 <= reserve_bytes < 1 << 63
                or type(admission_hits) is not int or admission_hits not in (1, 2)):
            raise ValueError("owner leases require authenticated metadata and bounded capacity")
        self.metadata, self.budget, self.limit = metadata, budget, entries
        self.reserve = reserve_bytes
        self.pages = OrderedDict()
        self.plans = {}
        self.recent = OrderedDict() if admission_hits == 2 else None
        self.lock = Lock()
        self._drain = Lock()
        self.used = self.peak = self.generation = 0
        self.closed = False
        self._uncertain = set()
        self._releasing = self._quarantined_bytes = 0
        self.counts = Counter(batches=0, full_hit_batches=0, hits=0, misses=0, hit_bytes=0,
                              admissions=0, evictions=0, pressure_events=0)
        metadata.attach_cache(self)

    def stats(self):
        with self.lock:
            return dict(self.counts, used_bytes=self.used + self._releasing + self._quarantined_bytes,
                        releasing_bytes=self._releasing, quarantined_bytes=self._quarantined_bytes,
                        peak_bytes=self.peak, entries=len(self.pages),
                        capacity_bytes=self.budget, reserve_bytes=self.reserve,
                        active_borrows=sum(p.users for p in self.pages))

    def _check_drain(self):
        if self._uncertain:
            raise DrainError("owner SDK leases still quarantined")

    def begin(self, metadata):
        with self.lock:
            self._check_drain()
            if self.closed or metadata is not self.metadata:
                raise PermissionError("closed or foreign owner lease session")
            return self.generation

    def record(self, n, hits, hit_bytes):
        if n:
            with self.lock:
                self.counts.update(batches=1, full_hit_batches=int(n == hits), hits=hits,
                                   misses=n-hits, hit_bytes=hit_bytes)

    def find(self, entry, spans):
        with self.lock:
            self._check_drain()
            if self.closed:
                raise PermissionError("closed owner lease session")
            plans = self.plans.get(entry, ())
            for pin in reversed(plans):
                if pin.covers(spans):
                    loan = _Borrow(self, pin)
                    pin.users += 1
                    self.pages.move_to_end(pin)
                    if plans[-1] is not pin:
                        plans.remove(pin)
                        plans.append(pin)
                    return loan
            return None

    def _release(self, entry, pin, removing=False):
        try:
            if pin.lease.release() is not None:
                raise DrainError("owner SDK lease did not confirm release")
        except BaseException:
            with self.lock:
                self._uncertain.add(entry)
                self._quarantined_bytes += pin.size
                if removing:
                    self._releasing -= pin.size
                self.peak = max(self.peak, self.used + self._releasing + self._quarantined_bytes)
                _quarantined.append(pin.lease)
            raise
        if removing:
            with self.lock:
                self._releasing -= pin.size

    def _remove(self, pin, cleanup):
        entry = self.pages.pop(pin)
        plans = self.plans[entry]
        plans.remove(pin)
        if not plans:
            del self.plans[entry]
        self.used -= pin.size
        self._releasing += pin.size
        cleanup.callback(self._release, entry, pin, True)

    def _shrink(self, target, limit, cleanup, session=None):
        if self.used <= target and len(self.pages) <= limit:
            return
        victims = []
        remaining = self.used
        for pin, entry in self.pages.items():
            if pin.users or (session is not None and not session.shares_read_session(entry.scope.store)):
                continue
            victims.append(pin)
            remaining -= pin.size
            if remaining <= target and len(self.pages) - len(victims) <= limit:
                break
        for pin in victims:
            self._remove(pin, cleanup)
        self.counts["evictions"] += len(victims)

    def make_space(self, store, needed):
        if (not callable(getattr(store, "shares_read_session", None)) or not store.shares_read_session(store)
                or self.reserve >= store.window_bytes):
            raise ValueError("owner leases need a local staged SDK window with working space")
        deficit = needed + store.window_used - store.window_bytes
        if deficit > 0:
            with self._drain, ExitStack() as cleanup, self.lock:
                self._check_drain()
                self._shrink(self.used - deficit, self.limit, cleanup, store)
                self.counts["pressure_events"] += 1

    def offer(self, entry, lease, mapping, generation):
        return _Return(self, entry, lease, mapping, generation)

    def _defer(self, entry):
        if self.recent is None or entry in self.recent:
            return False
        self.recent[entry] = None
        if len(self.recent) > self.limit:
            self.recent.popitem(last=False)
        return True

    def _retain(self, entry, pin):
        if self.recent is not None:
            self.recent.pop(entry, None)
        self.pages[pin] = entry
        self.plans.setdefault(entry, []).append(pin)
        self.used += pin.size
        self.peak = max(self.peak, self.used)
        self.counts["admissions"] += 1

    def prime(self, permits, generation, max_source_bytes):
        """Spend only idle capacity. The first of two touches does not fetch an object."""
        entries = dict.fromkeys(p.identity for p in permits)
        store = permits[0].identity.scope.store
        if (not callable(getattr(store, "shares_read_session", None)) or not store.shares_read_session(store)
                or any(entry.scope.store is not store for entry in entries)
                or not callable(getattr(store, "acquire_reads_with_stats", None))):
            raise ValueError("owner priming requires one measured local SDK reader")
        stats = dict(requested=len(permits), unique=len(entries), hits=0, deferred=0, skipped=0,
                     admitted=0, admitted_bytes=0, native_calls=0, native_keys=0, materialized_bytes=0,
                     verified_bytes=0, native_ns=0, checksum_ns=0)
        selected = []
        available = store.window_bytes - store.window_used
        with self.lock:
            self._check_drain()
            budget = min(max_source_bytes, self.budget - self.used - self._releasing)
            reserve = self.reserve
            for entry in entries:
                plans = self.plans.get(entry, ())
                if any(pin.mapping is None for pin in plans):
                    stats["hits"] += 1
                    continue
                size = entry.ref.size
                if (self.closed or generation != self.generation or len(plans) >= self._MAX_PLANS
                        or len(selected) + len(self.pages) >= self.limit
                        or size > budget or size + max(reserve, size) > available):
                    continue
                if not plans and self._defer(entry):
                    stats["deferred"] += 1
                    continue
                selected.append(entry)
                reserve = max(reserve, size)
                budget -= size
                available -= size
        if selected:
            self._prime_batch(store, selected, permits, generation, reserve, stats)
        stats["skipped"] = len(entries) - stats["hits"] - stats["deferred"] - stats["admitted"]
        return stats

    def _prime_batch(self, store, selected, permits, generation, reserve, stats):
        try:
            leases, measured = store.acquire_reads_with_stats([entry.ref for entry in selected])
        except BufferError as exc:
            if getattr(exc, "window_reservation_failed", False) is True:
                return
            raise
        pins = []
        try:
            for i, lease in enumerate(leases):
                entry = selected[min(i, len(selected) - 1)]
                pins.append((entry, _Pin(lease, None, entry.ref.size)))
            if len(pins) != len(selected) or any(
                not pin.lease.view.readonly or not pin.lease.view.c_contiguous or pin.lease.view.nbytes != pin.size
                for _, pin in pins
            ):
                raise ValueError("invalid owner prime batch")
            for key in ("native_calls", "native_keys", "materialized_bytes", "verified_bytes", "native_ns", "checksum_ns"):
                stats[key] = measured[key]
            if measured["verified_bytes"] != measured["materialized_bytes"] or measured["exact_bytes"]:
                raise ValueError("incomplete owner prime verification")
            for permit in permits:
                permit.check()
            with self._drain, self.lock:
                self._check_drain()
                if self.closed or generation != self.generation or store.window_used + reserve > store.window_bytes:
                    return
                for i, (entry, pin) in enumerate(pins):
                    plans = self.plans.get(entry, ())
                    if (entry.revoked or entry.scope.revoked or len(plans) >= self._MAX_PLANS
                            or any(p.mapping is None for p in plans) or len(self.pages) >= self.limit
                            or self.used + pin.size > self.budget):
                        continue
                    self._retain(entry, pin)
                    pins[i] = (entry, None)
                    stats["admitted"] += 1
                    stats["admitted_bytes"] += pin.size
        finally:
            with ExitStack() as cleanup:
                for entry, pin in pins:
                    if pin is not None:
                        cleanup.callback(self._release, entry, pin)

    def admit(self, entry, pin, generation):
        store = entry.scope.store
        cap = min(self.budget, store.window_bytes - max(self.reserve, pin.size))
        if pin.size > cap or not pin.lease.view.readonly:
            return False
        with self._drain:
            with ExitStack() as cleanup, self.lock:
                if self.closed or self._uncertain or self.generation != generation or entry.revoked or entry.scope.revoked:
                    return False
                plans = self.plans.get(entry, ())
                if plans:
                    spans = getattr(pin.lease, "ranges", ((0, entry.ref.size),))
                    if any(prior.covers(spans) for prior in plans):
                        return False
                    if len(plans) >= self._MAX_PLANS:
                        victim = next((p for p in plans if not p.users), None)
                        if victim is None:
                            return False
                        self._remove(victim, cleanup)
                        self.counts["evictions"] += 1
                elif self._defer(entry):
                    return False
                self._shrink(cap - pin.size, self.limit - 1, cleanup)
                if self.used + pin.size > cap or len(self.pages) >= self.limit:
                    return False
            with self.lock:
                if self._uncertain:
                    return False
                self._retain(entry, pin)
                return True

    def trim(self, target_bytes=0):
        if type(target_bytes) is not int or target_bytes < 0:
            raise ValueError("invalid owner trim target")
        with self._drain, ExitStack() as cleanup, self.lock:
            self.generation += 1
            self._shrink(target_bytes, self.limit, cleanup)
            self._check_drain()
            return self.used

    def retire(self, entries):
        with self._drain, ExitStack() as cleanup, self.lock:
            for entry in entries:
                if entry in self._uncertain:
                    raise DrainError("retired owner lease still quarantined")
                if self.recent is not None:
                    self.recent.pop(entry, None)
                for pin in tuple(self.plans.get(entry, ())):
                    if pin.users:
                        raise BufferError("owner grant still borrowed")
                    self._remove(pin, cleanup)

    def close(self):
        with self._drain, ExitStack() as cleanup, self.lock:
            self.closed = True
            self.generation += 1
            if self.recent is not None:
                self.recent.clear()
            self._shrink(0, 0, cleanup)
            self._check_drain()
            if self.pages:
                raise BufferError("owner leases still in use")
        self.metadata.detach_cache(self)
