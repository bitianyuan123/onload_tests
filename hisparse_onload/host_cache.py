"""Bounded, scope-local copies of verified immutable host pages."""

from bisect import bisect_left
from collections import Counter, OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Condition
from weakref import WeakValueDictionary


class _Page:
    def __init__(self, scope, ref, key, offset, prefetched):
        self.scope = scope
        self.key = key
        self.offset = offset
        self.ref = ref
        self.size = ref.size
        self.loading = True
        self.retired = False
        self.readers = 0
        self.unused_prefetch = prefetched


class _Lease:
    def __init__(self, cache, page):
        self._cache = cache
        self._page = page
        lo, hi = page.offset, page.offset + page.size
        self.view = cache._arena[lo:hi].toreadonly()
        self.tensor = None if cache._tensor is None else cache._tensor[lo:hi]

    def release(self):
        cache = self._cache
        if cache is None:
            return
        with cache._changed:
            page = self._page
            if page is None:
                return
            self.view.release()
            self._cache = self._page = self.tensor = self.view = None
            page.readers -= 1
            cache._readers -= 1
            if not page.readers:
                if page.retired:
                    cache._free(page)
                else:
                    cache._evictable[page.key] = page
                    cache._evictable_bytes += page.size

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.release()


class HostPageCache:
    """One fixed byte slab per cache. Hold each lease until device access has drained."""

    def __init__(self, capacity_bytes, *, pin_memory=True, prefetch_workers=1, max_pending=1, history_entries=4096):
        if any(type(n) is not int or n <= 0 for n in (capacity_bytes, prefetch_workers, max_pending, history_entries)):
            raise ValueError("expected positive byte capacity, prefetch limits and history limit")
        if type(pin_memory) is not bool:
            raise ValueError("pin_memory must be boolean")
        self.capacity_bytes = capacity_bytes
        self.pin_memory = pin_memory
        if pin_memory:
            import torch
            self._tensor = torch.empty(capacity_bytes, dtype=torch.uint8, device="cpu", pin_memory=True)
            self._arena = memoryview(self._tensor.numpy())
        else:
            self._tensor = None
            self._arena = memoryview(bytearray(capacity_bytes))
        self._changed = Condition()
        self._closed = False
        self._retired_scopes = WeakValueDictionary()
        self._pages = {}
        self._scope_keys = defaultdict(set)
        self._object_versions = defaultdict(set)
        self._retiring = set()
        self._fills_by_object = Counter()
        self._evictable = OrderedDict()
        self._holes = [(0, capacity_bytes)]
        self._history = OrderedDict()
        self._history_limit = history_entries
        self._pending_limit = max_pending
        self._executor = ThreadPoolExecutor(max_workers=prefetch_workers, thread_name_prefix="kv-prefetch")
        self._fills_by_scope = Counter()
        self._prefetches = set()
        self._prefetch_bytes = self._evictable_bytes = 0
        self._pending = self._used = self._peak = self._resident = self._readers = 0
        self._counts = Counter()

    @staticmethod
    def _version(scope, ref):
        version = getattr(scope, "cached_read_version", None)
        return version(ref) if callable(version) else getattr(scope, "cached_read_epoch", 0)

    @staticmethod
    def _identity(scope, ref):
        if type(ref.size) is not int or ref.size < 1 or not ref.key or not ref.digest:
            raise ValueError("expected an immutable object key, positive byte size and digest")
        return id(scope), ref.key, ref.size, ref.digest

    def _unavailable(self, scope, identity):
        return self._closed or self._retired_scopes.get(id(scope)) is scope or identity in self._retiring

    def _track(self, key):
        identity = key[:-1]
        self._scope_keys[key[0]].add(identity)
        self._object_versions[identity].add(key)

    def _hold(self, page):
        lease = _Lease(self, page)
        if self._evictable.pop(page.key, None) is not None:
            self._evictable_bytes -= page.size
        self._readers += 1
        page.readers += 1
        if page.unused_prefetch:
            self._counts["prefetch_useful_hits"] += 1
            self._counts["prefetch_useful_bytes"] += page.size
            page.unused_prefetch = False
        return lease

    def try_acquire(self, scope, ref):
        with self._changed:
            identity = self._identity(scope, ref)
            if self._unavailable(scope, identity):
                return None
            key = identity + (self._version(scope, ref),)
            self._counts["lookups"] += 1
            page = self._pages.get(key)
            if page is not None and not page.loading:
                self._counts["hits"] += 1
                return self._hold(page)
            self._counts["misses"] += 1
            _, count = self._history.pop(key, (None, 0))
            self._history[key] = (scope, count + 1)
            self._track(key)
            if len(self._history) > self._history_limit:
                forgotten, _ = self._history.popitem(last=False)
                self._untrack(forgotten)
            return None

    def should_admit(self, scope, ref, threshold):
        if type(threshold) is not int or threshold < 1:
            raise ValueError("admission threshold must be a positive number of observations")
        with self._changed:
            identity = self._identity(scope, ref)
            if self._unavailable(scope, identity):
                return False
            key = identity + (self._version(scope, ref),)
            return self._history.get(key, (None, 0))[1] >= threshold

    def acquire_pending(self, scope, ref):
        with self._changed:
            identity = self._identity(scope, ref)
            if self._unavailable(scope, identity):
                return None
            key = identity + (self._version(scope, ref),)
            page = self._pages.get(key)
            if page is None:
                return None
            if page.loading:
                self._counts["pending_joins"] += 1
                self._changed.wait_for(lambda: not page.loading or page.retired)
            if self._pages.get(key) is not page or page.retired or key[-1] != self._version(scope, ref):
                return None
            self._counts["join_hits"] += 1
            return self._hold(page)

    def _free(self, page):
        lo, hi = page.offset, page.offset + page.size
        i = bisect_left(self._holes, (lo,))
        if i and self._holes[i - 1][1] == lo:
            lo, _ = self._holes.pop(i - 1)
            i -= 1
        if i < len(self._holes) and self._holes[i][0] == hi:
            _, hi = self._holes.pop(i)
        self._holes.insert(i, (lo, hi))
        self._used -= page.size
        if self._closed and self._used == 0:
            self._arena = self._tensor = None
        self._changed.notify_all()

    def _untrack(self, key):
        if key not in self._pages and key not in self._history:
            identity = key[:-1]
            versions = self._object_versions.get(identity)
            if versions is not None:
                versions.discard(key)
                if not versions:
                    del self._object_versions[identity]
                    self._scope_keys[key[0]].discard(identity)
                    if not self._scope_keys[key[0]]:
                        del self._scope_keys[key[0]]

    def _retire(self, page):
        self._pages.pop(page.key)
        self._untrack(page.key)
        if self._evictable.pop(page.key, None) is not None:
            self._evictable_bytes -= page.size
        page.retired = True
        if not page.loading:
            self._resident -= page.size
            if page.unused_prefetch:
                self._counts["prefetch_wasted_pages"] += 1
                self._counts["prefetch_wasted_bytes"] += page.size
            if not page.readers:
                self._free(page)

    def _reserve(self, scope, ref, prefetched):
        identity = self._identity(scope, ref)
        if self._unavailable(scope, identity):
            return None
        key = identity + (self._version(scope, ref),)
        if key in self._pages:
            return None
        if ref.size > self.capacity_bytes - self._used + self._evictable_bytes:
            self._counts["capacity_bypasses"] += 1
            return None
        while True:
            for i, (lo, hi) in enumerate(self._holes):
                if hi - lo >= ref.size:
                    if hi - lo == ref.size:
                        self._holes.pop(i)
                    else:
                        self._holes[i] = (lo + ref.size, hi)
                    page = _Page(scope, ref, key, lo, prefetched)
                    self._pages[key] = page
                    self._track(key)
                    self._used += ref.size
                    self._peak = max(self._peak, self._used)
                    self._fills_by_scope[id(scope)] += 1
                    self._fills_by_object[identity] += 1
                    return page
            if not self._evictable:
                self._counts["capacity_bypasses"] += 1
                return None
            victim = next(iter(self._evictable.values()))
            self._counts["evictions"] += 1
            self._counts["evicted_bytes"] += victim.size
            self._retire(victim)

    def _copy(self, page, data):
        source = memoryview(data).cast("B")
        if len(source) != page.size:
            raise ValueError("verified page length does not match its immutable reference")
        self._arena[page.offset:page.offset + page.size] = source

    def _finish(self, page, success):
        try:
            current = success and self._version(page.scope, page.ref) == page.key[-1]
        except Exception:
            current = False
        with self._changed:
            identity = page.key[:-1]
            self._fills_by_object[identity] -= 1
            if not self._fills_by_object[identity]:
                del self._fills_by_object[identity]
            scope_id = page.key[0]
            self._fills_by_scope[scope_id] -= 1
            if not self._fills_by_scope[scope_id]:
                del self._fills_by_scope[scope_id]
            if success and not current and not page.retired:
                self._retire(page)
                self._counts["invalidated_fills"] += 1
            if page.unused_prefetch:
                self._pending -= 1
                self._prefetch_bytes -= page.size
                self._prefetches.remove(page)
                if success:
                    self._counts["prefetch_completed"] += 1
                    self._counts["prefetch_fill_bytes"] += page.size
                    if page.retired:
                        self._counts["prefetch_wasted_pages"] += 1
                        self._counts["prefetch_wasted_bytes"] += page.size
                else:
                    self._counts["prefetch_failures"] += 1
            page.loading = False
            if success and not page.retired:
                self._evictable[page.key] = page
                if page.unused_prefetch:
                    self._evictable.move_to_end(page.key, last=False)
                self._evictable_bytes += page.size
                self._resident += page.size
                self._counts["admissions"] += 1
                self._counts["admission_bytes"] += page.size
                self._history.pop(page.key, None)
            else:
                self._pages.pop(page.key, None)
                self._untrack(page.key)
                self._free(page)
            self._changed.notify_all()
            return success and not page.retired

    def admit(self, scope, ref, view):
        """Copy a verified full SDK read lease; the caller keeps its lease during this call."""
        with self._changed:
            page = self._reserve(scope, ref, False)
        if page is None:
            return False
        try:
            self._copy(page, view)
        except BaseException:
            self._finish(page, False)
            raise
        return self._finish(page, True)

    def prefetch(self, scope, ref, *, validate=None):
        """Reserve before queuing. Hints may be dropped under pressure."""
        def load():
            success = False
            try:
                with scope.acquire_read(ref) as lease:
                    self._copy(page, lease.view)
                success = True
            finally:
                self._finish(page, success)

        with self._changed:
            if self._unavailable(scope, self._identity(scope, ref)):
                return False
            if validate is not None:
                validate()
            window = getattr(scope, "window_bytes", None)
            if window is not None and self._prefetch_bytes + ref.size > window // 2:
                self._counts["prefetch_window_bypasses"] += 1
                return False
            if self._pending >= self._pending_limit:
                self._counts["prefetch_queue_bypasses"] += 1
                return False
            page = self._reserve(scope, ref, True)
            if page is None:
                return False
            self._pending += 1
            self._prefetch_bytes += ref.size
            self._prefetches.add(page)
            try:
                self._executor.submit(load)
            except BaseException:
                self._finish(page, False)
                raise
            self._counts["prefetch_submitted"] += 1
            return True

    def wait_prefetch(self):
        with self._changed:
            accepted = set(self._prefetches)
            self._changed.wait_for(lambda: accepted.isdisjoint(self._prefetches))
            return bool(accepted)

    def _forget(self, identity):
        for key in tuple(self._object_versions.get(identity, ())):
            self._history.pop(key, None)
            if key in self._pages:
                self._retire(self._pages[key])
            else:
                self._untrack(key)

    @contextmanager
    def retire_ref(self, scope, ref):
        """Drain accepted fills before a writer discards this object. SDK guards protect live readers."""
        identity = self._identity(scope, ref)
        with self._changed:
            self._changed.wait_for(lambda: identity not in self._retiring)
            self._retiring.add(identity)
        try:
            with self._changed:
                self._forget(identity)
                self._changed.notify_all()
                self._changed.wait_for(lambda: identity not in self._fills_by_object)
            yield
        finally:
            with self._changed:
                self._retiring.remove(identity)
                self._changed.notify_all()

    def discard_scope(self, scope):
        """Call before closing this SDK read authority; older leases retain their slots."""
        with self._changed:
            self._retired_scopes[id(scope)] = scope
            for identity in tuple(self._scope_keys.get(id(scope), ())):
                self._forget(identity)
            self._changed.notify_all()
            self._changed.wait_for(lambda: id(scope) not in self._fills_by_scope)

    def close(self):
        with self._changed:
            self._closed = True
            for page in list(self._pages.values()):
                self._retire(page)
            self._history.clear()
            self._scope_keys.clear()
            self._object_versions.clear()
            self._changed.notify_all()
            self._changed.wait_for(lambda: not self._fills_by_scope)
            if not self._used:
                self._arena = self._tensor = None
        self._executor.shutdown(wait=True)

    def stats(self):
        with self._changed:
            fields = ("lookups", "hits", "misses", "admissions", "admission_bytes", "evictions", "evicted_bytes",
                      "prefetch_submitted", "prefetch_completed", "prefetch_fill_bytes", "prefetch_useful_hits",
                      "prefetch_wasted_pages", "prefetch_wasted_bytes", "prefetch_useful_bytes", "prefetch_failures",
                      "prefetch_queue_bypasses", "prefetch_window_bypasses",
                      "capacity_bypasses", "pending_joins", "join_hits", "invalidated_fills")
            counts = {k: self._counts[k] for k in fields}
            allocated = 0 if self._arena is None else self.capacity_bytes
            return dict(counts, capacity_bytes=self.capacity_bytes, allocated_bytes=allocated, used_bytes=self._used, peak_used_bytes=self._peak,
                        resident_bytes=self._resident, active_leases=self._readers, pending_prefetch=self._pending,
                        pending_prefetch_bytes=self._prefetch_bytes, history_entries=len(self._history))
