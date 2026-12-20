"""Bounded, scope-local copies of verified immutable host pages."""

from bisect import bisect_left
from collections import Counter, OrderedDict, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from mmap import PAGESIZE
from threading import Condition, Lock
from weakref import WeakValueDictionary

from .ops import DrainError, _quarantined


class _Page:
    def __init__(self, scope, ref, key, offset, prefetched):
        self.scope = scope
        self.key = key
        self.offset = offset
        self.ref = ref
        self.size = ref.size
        self.loading = True
        self.failure = None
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

    def __init__(self, capacity_bytes, *, pin_memory=True, prefetch_workers=1, max_pending=1, history_entries=4096,
                 register_with=None, fill_workers=1, fill_cq_mode="serial", reuse_window_bytes=None, background_read=None):
        if any(type(n) is not int or n <= 0 for n in (capacity_bytes, prefetch_workers, max_pending, history_entries)):
            raise ValueError("expected positive byte capacity, prefetch limits and history limit")
        if type(pin_memory) is not bool:
            raise ValueError("pin_memory must be boolean")
        if type(fill_workers) is not int or fill_workers < 1:
            raise ValueError("fill_workers must be a positive integer")
        if fill_cq_mode not in ("serial", "per_group", "exclusive"):
            raise ValueError("fill_cq_mode must be serial, per_group or exclusive")
        if register_with is None and (fill_workers != 1 or fill_cq_mode != "serial"):
            raise ValueError("fill concurrency requires a dualreg cache")
        if fill_workers > 1 and fill_cq_mode == "serial":
            raise ValueError("concurrent fills require per_group CQ or exclusive post-to-drain ownership")
        if reuse_window_bytes is None:
            reuse_window_bytes = 0 if background_read is None else capacity_bytes
        if type(reuse_window_bytes) is not int or reuse_window_bytes < 0:
            raise ValueError("reuse_window_bytes must be nonnegative")
        self.background_read = None
        if background_read is not None:
            from .background_read import BackgroundRead
            if (not isinstance(background_read, dict) or register_with is None or fill_workers != 1
                    or prefetch_workers != 1 or fill_cq_mode != "serial"):
                raise ValueError("background READ requires a registered cache with one serial fill and prefetch worker")
            self.background_read = BackgroundRead(self, **background_read)
        self.reuse_window_bytes = reuse_window_bytes
        self.fill_workers = fill_workers
        self.fill_cq_mode = fill_cq_mode
        self.capacity_bytes = capacity_bytes
        self.pin_memory = pin_memory
        registered_capacity = capacity_bytes if register_with is not None else 0
        backing_bytes = capacity_bytes
        if pin_memory:
            import torch
            if register_with is not None:
                registered_capacity = (capacity_bytes + PAGESIZE - 1) // PAGESIZE * PAGESIZE
                backing_bytes = registered_capacity
            backing = torch.empty(backing_bytes, dtype=torch.uint8, device="cpu", pin_memory=True)
            if register_with is not None and backing.data_ptr() % PAGESIZE:
                backing_bytes += PAGESIZE - 1
                del backing
                backing = torch.empty(backing_bytes, dtype=torch.uint8, device="cpu", pin_memory=True)
                backing = backing.narrow(0, -backing.data_ptr() % PAGESIZE, registered_capacity)
            self._tensor = backing[:capacity_bytes]
            self._arena = memoryview(self._tensor.numpy())
        else:
            self._tensor = None
            self._arena = memoryview(bytearray(capacity_bytes))
        self.fill_path = "copy" if register_with is None else "dualreg"
        self._registration = None
        self._registration_stats = {}
        self._fatal = None
        self._close_lock = Lock()
        self._registered_capacity = registered_capacity
        self._backing_bytes = backing_bytes
        if register_with is not None:
            slab = backing if pin_memory else self._arena
            self._registration = register_with.register_host_cache(slab)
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
        self._demand_bytes = 0
        self._history_limit = history_entries
        self._pending_limit = max_pending
        self._executor = ThreadPoolExecutor(max_workers=prefetch_workers, thread_name_prefix="kv-prefetch")
        self._fill_pool = (ThreadPoolExecutor(max_workers=fill_workers, thread_name_prefix="kv-fill")
                           if fill_workers > 1 else None)
        self._pipeline = set()
        self._pipeline_bytes = self._waiting_demands = 0
        self._active_fills = set()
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
        self._check_health()
        return self._closed or self._retired_scopes.get(id(scope)) is scope or identity in self._retiring

    def _check_health(self):
        if self._fatal is not None:
            raise DrainError("registered host cache requires drain reconciliation") from self._fatal

    def _poison(self, error):
        if self._fatal is None:
            self._fatal = error
            _quarantined.append(self)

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

    def foreground(self):
        return self.background_read.foreground() if self.background_read is not None else nullcontext()

    def try_acquire(self, scope, ref):
        return self.observe(scope, ref, 1)[0]

    def observe(self, scope, ref, threshold):
        """Return a read lease or the admission decision for this exact miss and version."""
        if type(threshold) is not int or threshold < 1:
            raise ValueError("admission threshold must be a positive number of observations")
        with self._changed:
            identity = self._identity(scope, ref)
            if self._unavailable(scope, identity):
                return None, False
            key = identity + (self._version(scope, ref),)
            self._counts["lookups"] += 1
            repeated = self.background_read is not None and self.background_read.repeated(key)
            if self.reuse_window_bytes and not repeated:
                self._demand_bytes += ref.size
            page = self._pages.get(key)
            if page is not None and not page.loading:
                self._counts["hits"] += 1
                return self._hold(page), False
            self._counts["misses"] += 1
            if repeated:
                return None, False
            _, count, last = self._history.pop(key, (None, 0, 0))
            if count and self.reuse_window_bytes and self._demand_bytes - last > self.reuse_window_bytes:
                self._counts["stale_observations"] += 1
                count = 0
            self._history[key] = (scope, count + 1, self._demand_bytes)
            self._track(key)
            if len(self._history) > self._history_limit:
                forgotten, _ = self._history.popitem(last=False)
                self._untrack(forgotten)
            return None, count + 1 >= threshold

    def should_admit(self, scope, ref, threshold):
        if type(threshold) is not int or threshold < 1:
            raise ValueError("admission threshold must be a positive number of observations")
        with self._changed:
            identity = self._identity(scope, ref)
            if self._unavailable(scope, identity):
                return False
            key = identity + (self._version(scope, ref),)
            _, count, last = self._history.get(key, (None, 0, 0))
            return count >= threshold and (not self.reuse_window_bytes
                                           or self._demand_bytes - last <= self.reuse_window_bytes)

    def acquire_pending(self, scope, ref):
        with self._changed:
            identity = self._identity(scope, ref)
            if self._unavailable(scope, identity):
                return None
            key = identity + (self._version(scope, ref),)
            page = self._pages.get(key)
            if page is None:
                return None
            if page.loading and self.background_read is not None:
                return None
            if page.loading:
                self._counts["pending_joins"] += 1
                self._changed.wait_for(lambda: not page.loading or page.retired)
                self._check_health()
                if page.failure is not None:
                    raise page.failure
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
        if self._closed and self._used == 0 and self._registration is None:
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

    def _reserve(self, scope, ref, prefetched, *, candidate=None):
        identity = self._identity(scope, ref)
        if self._unavailable(scope, identity):
            return None
        key = identity + (self._version(scope, ref),)
        if key in self._pages or (candidate is not None and candidate.key != key):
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
                    if candidate is not None:
                        page = candidate
                        page.offset = lo
                    else:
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

    def _finish(self, page, success, *, take_lease=False, unknown=None, cancelled=False):
        try:
            current = success and self._version(page.scope, page.ref) == page.key[-1]
        except Exception:
            current = False
        with self._changed:
            self._active_fills.discard(page)
            if self.background_read is not None:
                self.background_read.complete(page)
            if page in self._pipeline:
                self._pipeline.remove(page)
                self._pipeline_bytes -= page.size
                if not success:
                    self._counts["pipeline_failures"] += 1
            identity = page.key[:-1]
            self._fills_by_object[identity] -= 1
            if not self._fills_by_object[identity]:
                del self._fills_by_object[identity]
            scope_id = page.key[0]
            self._fills_by_scope[scope_id] -= 1
            if not self._fills_by_scope[scope_id]:
                del self._fills_by_scope[scope_id]
            if success and (not current or self._fatal is not None) and not page.retired:
                self._retire(page)
                self._counts["invalidated_fills"] += 1
            if unknown is not None:
                self._poison(unknown)
                self._counts["quarantined_bytes"] += page.size
                if not page.retired:
                    self._retire(page)
            if success:
                if self.fill_path == "dualreg":
                    self._counts["registered_fill_pages"] += 1
                    self._counts["registered_fill_bytes"] += page.size
                else:
                    self._counts["cpu_copy_bytes"] += page.size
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
                elif cancelled:
                    self._counts["prefetch_cancelled"] += 1
                else:
                    self._counts["prefetch_failures"] += 1
            page.loading = False
            published = success and not page.retired
            if published:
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
                if unknown is None:
                    self._free(page)
            self._changed.notify_all()
            if take_lease:
                self._check_health()
                return self._hold(page) if published else None
            return published

    def admit(self, scope, ref, view):
        """Copy a verified full SDK read lease; the caller keeps its lease during this call."""
        if self.fill_path != "copy":
            raise RuntimeError("registered slots must be filled by their owner transport")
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

    def _registered_fill(self, page, *, take_lease):
        # All demand callers and hint workers share the same CQ concurrency limit.
        with self._changed:
            if not page.loading:
                return None
            if take_lease:
                self._waiting_demands += 1
            try:
                self._changed.wait_for(lambda: self._fatal is not None or page.retired or (
                    len(self._active_fills) < self.fill_workers and (take_lease or not self._waiting_demands)))
            except BaseException:
                self._finish(page, False, cancelled=True)
                raise
            finally:
                if take_lease:
                    self._waiting_demands -= 1
            if page.retired or self._fatal is not None:
                self._finish(page, False, cancelled=True)
                self._check_health()
                return None
            self._active_fills.add(page)
            self._counts["pipeline_peak_active"] = max(self._counts["pipeline_peak_active"], len(self._active_fills))
        return self._execute_registered_fill(page, take_lease=take_lease)

    def _execute_registered_fill(self, page, *, take_lease):
        try:
            visible = page.scope.read_into_host_cache(page.ref, self._registration, page.offset)
            if type(visible) is not int or visible != page.size:
                raise ValueError("SDK did not confirm a complete registered page")
        except BaseException as exc:
            unknown = exc if getattr(exc, "host_cache_drain_unknown", False) is True or not isinstance(exc, Exception) else None
            if take_lease:
                page.failure = exc
            self._finish(page, False, unknown=unknown)
            if unknown is not None:
                raise DrainError("registered slot fill has no confirmed terminal state") from exc
            raise
        return self._finish(page, True, take_lease=take_lease)

    def fill_for_read(self, scope, ref):
        """Fill an admitted cold page in place and hold it through its first H2D."""
        if self.fill_path != "dualreg" or self.background_read is not None:
            raise RuntimeError("in-place demand fill requires a foreground registered cache")
        with self._changed:
            page = self._reserve(scope, ref, False)
            if page is None:
                return self.acquire_pending(scope, ref)
        return self._registered_fill(page, take_lease=True)

    def start_fill(self, scope, ref):
        """Submit a demand fill. Its future owns the first read lease until the caller consumes or drains it."""
        def rollback_unstarted(ticket):
            if ticket.cancelled() or ticket.exception() is not None:
                with self._changed:
                    if page.loading and page not in self._active_fills:
                        self._finish(page, False)

        with self._changed:
            if self._fill_pool is None or len(self._pipeline) >= self.fill_workers:
                return None
            if self._pipeline_bytes + ref.size > scope.window_bytes // 2:
                self._counts["pipeline_window_bypasses"] += 1
                return None
            page = self._reserve(scope, ref, False)
            if page is None:
                return None
            self._pipeline.add(page)
            self._pipeline_bytes += page.size
            try:
                future = self._fill_pool.submit(self._registered_fill, page, take_lease=True)
            except BaseException:
                self._finish(page, False)
                raise
            future.add_done_callback(rollback_unstarted)
            self._counts["pipeline_submitted"] += 1
            return future

    def take_fill(self, future):
        lease = future.result()
        with self._changed:
            self._check_health()
            if lease is None or lease._page.retired:
                raise RuntimeError("registered page retired before demand delivery")
            page = lease._page
            if self._version(page.scope, page.ref) != page.key[-1]:
                raise RuntimeError("registered page changed before demand delivery")
            return lease

    def prefetch(self, scope, ref, *, validate=None):
        """Reserve before queuing. Hints may be dropped under pressure."""
        def load():
            if self.fill_path == "dualreg":
                return self._registered_fill(page, take_lease=False)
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
            minimum = self.background_read.minimum if self.background_read is not None else int(bool(self.reuse_window_bytes))
            if minimum and not self.should_admit(scope, ref, minimum):
                self._counts["cold_hint_bypasses"] += 1
                return False
            if validate is not None:
                validate()
            window = getattr(scope, "window_bytes", None)
            if window is not None and self._prefetch_bytes + ref.size > window // 2:
                self._counts["prefetch_window_bypasses"] += 1
                return False
            if self.background_read is not None:
                key = self._identity(scope, ref) + (self._version(scope, ref),)
                return self.background_read.offer(_Page(scope, ref, key, None, True))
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

    def drain_background(self, scope, refs):
        """Before releasing READ grants, cancel only their queued hints and drain accepted DMA."""
        if self.background_read is None:
            return
        with self._changed:
            self._check_health()
            pending = {page for page in self._prefetches if page.scope is scope}
        if not pending:
            return
        keys = {page.key[:-1] for page in pending}
        for ref in refs:
            keys.discard(self._identity(scope, ref))
            if not keys:
                break
        affected = {page for page in pending if page.key[:-1] not in keys}
        with self._changed:
            self.background_read.cancel_pages(affected)
            self._changed.wait_for(lambda: affected.isdisjoint(self._prefetches))
            self._check_health()

    def wait_prefetch(self):
        if self.background_read is not None and self.background_read.in_foreground:
            raise RuntimeError("cannot drain background READs inside a foreground gather")
        with self._changed:
            accepted = self._prefetches | self._pipeline
            self._changed.wait_for(lambda: accepted.isdisjoint(self._prefetches) and accepted.isdisjoint(self._pipeline))
            self._check_health()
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
                if self.background_read is not None:
                    self.background_read.cancel(identity=identity)
                self._forget(identity)
                self._changed.notify_all()
                self._changed.wait_for(lambda: identity not in self._fills_by_object)
                self._check_health()
            yield
        finally:
            with self._changed:
                self._retiring.remove(identity)
                self._changed.notify_all()

    def discard_scope(self, scope):
        """Call before closing this SDK read authority; older leases retain their slots."""
        with self._changed:
            self._retired_scopes[id(scope)] = scope
            if self.background_read is not None:
                self.background_read.cancel(scope=scope)
            for identity in tuple(self._scope_keys.get(id(scope), ())):
                self._forget(identity)
            self._changed.notify_all()
            self._changed.wait_for(lambda: id(scope) not in self._fills_by_scope)
            self._check_health()

    def close(self):
        with self._close_lock:
            self._close()

    def _close(self):
        with self._changed:
            self._closed = True
            if self.background_read is not None:
                self.background_read.cancel()
            for page in list(self._pages.values()):
                self._retire(page)
            self._history.clear()
            self._scope_keys.clear()
            self._object_versions.clear()
            self._changed.notify_all()
            self._changed.wait_for(lambda: not self._fills_by_scope)
            if not self._used and self._registration is None:
                self._arena = self._tensor = None
        self._executor.shutdown(wait=True)
        if self._fill_pool is not None:
            self._fill_pool.shutdown(wait=True)
        self._check_health()
        if self._registration is not None:
            with self._changed:
                if self._readers:
                    raise BufferError("registered host cache still has active consumers")
            try:
                if self._registration.close() is not None:
                    raise DrainError("host cache unregister was not confirmed")
            except BaseException as exc:
                with self._changed:
                    self._poison(exc)
                raise DrainError("registered slab could not be released") from exc
            with self._changed:
                self._registration_stats = self._registration.stats()
                self._registration = self._arena = self._tensor = None

    def stats(self):
        with self._changed:
            fields = ("stale_observations", "cold_hint_bypasses", "lookups", "hits", "misses", "admissions", "admission_bytes", "evictions", "evicted_bytes",
                      "prefetch_submitted", "prefetch_completed", "prefetch_fill_bytes", "prefetch_useful_hits",
                      "prefetch_wasted_pages", "prefetch_wasted_bytes", "prefetch_useful_bytes", "prefetch_failures",
                      "prefetch_queue_bypasses", "prefetch_window_bypasses", "prefetch_cancelled",
                      "capacity_bypasses", "pending_joins", "join_hits", "invalidated_fills",
                      "registered_fill_pages", "registered_fill_bytes", "cpu_copy_bytes", "quarantined_bytes",
                      "pipeline_submitted", "pipeline_failures", "pipeline_peak_active", "pipeline_window_bypasses")
            counts = {k: self._counts[k] for k in fields}
            if self.background_read is not None:
                counts.update(self.background_read.stats())
            allocated = 0 if self._arena is None else self.capacity_bytes
            reg = self._registration.stats() if self._registration is not None else self._registration_stats
            return dict(counts, reuse_window_bytes=self.reuse_window_bytes, fill_path=self.fill_path, slab_registrations=int(self.fill_path == "dualreg"), registration=reg,
                        fill_workers=self.fill_workers, fill_cq_mode=self.fill_cq_mode, pipeline_pending=len(self._pipeline),
                        registered_capacity_bytes=self._registered_capacity, backing_allocation_bytes=self._backing_bytes,
                        capacity_bytes=self.capacity_bytes, allocated_bytes=allocated, used_bytes=self._used, peak_used_bytes=self._peak,
                        resident_bytes=self._resident, active_leases=self._readers, pending_prefetch=self._pending,
                        pending_prefetch_bytes=self._prefetch_bytes, history_entries=len(self._history))
