"""Optional A-side H2H fills. All queue and token updates use the host cache condition."""

from collections import OrderedDict
from contextlib import contextmanager
from threading import local
from time import monotonic_ns


class BackgroundRead:
    def __init__(self, cache, *, rate_bytes_per_sec, burst_bytes, max_pending_bytes, min_observations=2):
        if any(type(n) is not int or not 0 < n < 1 << 63
               for n in (rate_bytes_per_sec, burst_bytes, max_pending_bytes)):
            raise ValueError("background READ budgets must be positive byte counts")
        if type(min_observations) is not int or min_observations < 2:
            raise ValueError("background READ needs at least two distinct demands")
        self.minimum = min_observations
        self.cache = cache
        self.rate = rate_bytes_per_sec
        self.burst = burst_bytes
        self.limit = max_pending_bytes
        self._credit = burst_bytes * 1_000_000_000
        self._last = monotonic_ns()
        self._queued = OrderedDict()
        self._caller = local()
        self._foreground = 0
        self._running = False

    @contextmanager
    def foreground(self):
        cache = self.cache
        with cache._changed:
            cache._check_health()
            self._foreground += 1
            if cache._active_fills:
                cache._counts["background_foreground_overlaps"] += 1
        prior = getattr(self._caller, "group", None)
        self._caller.group = set(), []
        try:
            yield
        except BaseException:
            with cache._changed:
                self.cancel_pages(self._caller.group[1])
            raise
        finally:
            self._caller.group = prior
            with cache._changed:
                self._foreground -= 1
                self._kick()

    @property
    def in_foreground(self):
        return getattr(self._caller, "group", None) is not None

    def repeated(self, key):
        if not self.in_foreground:
            return False
        seen = self._caller.group[0]
        if key in seen:
            return True
        seen.add(key)
        return False

    def offer(self, page):
        cache = self.cache
        cache._counts["background_offered"] += 1
        if page.key in self._queued or page.key in cache._pages:
            cache._counts["background_coalesced"] += 1
            return False
        if page.size > cache.capacity_bytes:
            cache._counts["capacity_bypasses"] += 1
            return False
        if page.size > self.burst or page.size + cache._prefetch_bytes > min(self.limit, cache.capacity_bytes):
            cache._counts["background_budget_bypasses"] += 1
            return False
        if cache._pending >= cache._pending_limit:
            cache._counts["prefetch_queue_bypasses"] += 1
            return False
        if self.in_foreground:
            self._caller.group[1].append(page)
        self._queued[page.key] = page, monotonic_ns()
        cache._pending += 1
        cache._prefetch_bytes += page.size
        cache._prefetches.add(page)
        cache._counts["prefetch_submitted"] += 1
        if self._foreground:
            cache._counts["background_foreground_deferrals"] += 1
        self._kick()
        return page in cache._prefetches

    def _drop(self, page):
        cache = self.cache
        cache._pending -= 1
        cache._prefetch_bytes -= page.size
        cache._prefetches.remove(page)
        cache._counts["prefetch_cancelled"] += 1
        cache._changed.notify_all()

    def cancel_pages(self, pages):
        for page in pages:
            queued = self._queued.get(page.key)
            if queued is not None and queued[0] is page:
                self._drop(self._queued.pop(page.key)[0])

    def cancel(self, *, scope=None, identity=None):
        for key in tuple(self._queued):
            if (scope is None or key[0] == id(scope)) and (identity is None or key[:-1] == identity):
                self._drop(self._queued.pop(key)[0])

    def _kick(self):
        if self._running or self._foreground or not self._queued:
            return
        self._running = True
        try:
            self.cache._executor.submit(self._drain)
        except BaseException as exc:
            self._running = False
            self.cache._counts["background_submit_failures"] += 1
            self.cancel()
            if not isinstance(exc, Exception):
                raise

    def _dispatch(self, page):
        cache = self.cache
        if not cache.should_admit(page.scope, page.ref, self.minimum):
            cache._counts["background_stale_bypasses"] += 1
            return False
        now = monotonic_ns()
        self._credit = min(self.burst * 1_000_000_000, self._credit + (now - self._last) * self.rate)
        self._last = now
        charge = page.size * 1_000_000_000
        if self._credit < charge:
            cache._counts["background_rate_bypasses"] += 1
            return False
        if cache._reserve(page.scope, page.ref, True, candidate=page) is None:
            return False
        self._credit -= charge
        cache._active_fills.add(page)
        cache._counts["pipeline_peak_active"] = 1
        cache._counts["background_dispatched"] += 1
        cache._counts["background_requested_bytes"] += page.size
        return True

    def _drain(self):
        cache = self.cache
        try:
            while True:
                with cache._changed:
                    if cache._closed or cache._fatal is not None:
                        self.cancel()
                        return
                    if self._foreground or not self._queued:
                        return
                    _, (page, queued) = self._queued.popitem(last=False)
                    try:
                        selected = self._dispatch(page)
                    except BaseException as exc:
                        self._drop(page)
                        if not isinstance(exc, Exception):
                            raise
                        cache._counts["background_dispatch_failures"] += 1
                        continue
                    if not selected:
                        self._drop(page)
                        continue
                    page.background_started = monotonic_ns()
                    cache._counts["background_queue_ns"] += page.background_started - queued
                try:
                    cache._execute_registered_fill(page, take_lease=False)
                except Exception:
                    # _finish accounts drained failures and poisons an uncertain registration.
                    pass
        finally:
            with cache._changed:
                self._running = False
                self._kick()

    def complete(self, page):
        self.cache._counts["background_service_ns"] += monotonic_ns() - page.background_started

    def stats(self):
        fields = ("offered", "coalesced", "foreground_overlaps", "foreground_deferrals", "budget_bypasses",
                  "stale_bypasses", "rate_bypasses", "submit_failures", "dispatch_failures", "dispatched",
                  "requested_bytes", "queue_ns", "service_ns")
        return {"background_" + field: self.cache._counts["background_" + field] for field in fields}
