import gc
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from threading import Event
from types import SimpleNamespace
import unittest
import weakref

from hisparse_onload.host_cache import HostPageCache


@dataclass(frozen=True)
class Ref:
    key: str
    size: int = 4
    digest: str = "d1"


class Scope:
    def __init__(self):
        self.cached_read_epoch = 0
        self.window_bytes = 32
        self.entered = Event()
        self.resume = Event()
        self.reads = self.releases = 0

    @contextmanager
    def acquire_read(self, ref):
        self.reads += 1
        self.entered.set()
        if not self.resume.wait(3):
            raise AssertionError("test read timed out")
        try:
            yield SimpleNamespace(view=b"x" * ref.size)
        finally:
            self.releases += 1


class TestHostPageCache(unittest.TestCase):
    def make(self, capacity=8, **options):
        cache = HostPageCache(capacity, pin_memory=False, **options)
        self.addCleanup(cache.close)
        return cache

    def test_reuse_window_counts_demand_bytes_including_hits(self):
        cache = self.make(reuse_window_bytes=8)
        scope, a, b = Scope(), Ref("a"), Ref("b")
        self.assertFalse(cache.prefetch(scope, a))
        self.assertTrue(cache.admit(scope, b, b"abcd"))
        self.assertIsNone(cache.try_acquire(scope, a))
        cache.try_acquire(scope, b).release()
        self.assertIsNone(cache.try_acquire(scope, a))
        self.assertTrue(cache.should_admit(scope, a, 2))
        for _ in range(3):
            cache.try_acquire(scope, b).release()
        self.assertFalse(cache.should_admit(scope, a, 1))
        self.assertIsNone(cache.try_acquire(scope, a))
        self.assertFalse(cache.should_admit(scope, a, 2))
        self.assertEqual(cache.stats()["stale_observations"], 1)
        self.assertEqual(cache.stats()["cold_hint_bypasses"], 1)
        self.assertEqual(scope.reads, 0)

    def test_digestless_identity_requires_an_immutable_parent_and_valid_bounds(self):
        cache, scope = self.make(), Scope()
        ordinary = Ref("a", digest=None)
        for ref in (ordinary, SimpleNamespace(size=4, offset=0, parent=ordinary, digest=None),
                    SimpleNamespace(size=4, offset=8, parent=Ref("extent", size=8), digest=None)):
            with self.assertRaises(ValueError):
                cache.try_acquire(scope, ref)

    def test_immutable_page_identity_and_held_slots(self):
        cache = self.make()
        owner, other = Scope(), Scope()
        a, b, c = (Ref(key) for key in "abc")
        self.assertTrue(cache.admit(owner, a, b"abcd"))
        self.assertIsNone(cache.try_acquire(other, a))
        self.assertIsNone(cache.try_acquire(owner, Ref("a", digest="d2")))
        held = cache.try_acquire(owner, a)
        self.assertTrue(held.view.readonly)
        self.assertTrue(cache.admit(owner, b, b"BBBB"))
        self.assertTrue(cache.admit(other, c, b"CCCC"))
        self.assertIsNone(cache.try_acquire(owner, b))
        self.assertFalse(cache.admit(other, Ref("large", size=7), b"X" * 7))
        self.assertEqual(cache.stats()["evictions"], 1)
        self.assertEqual(held.view, b"abcd")
        cache.discard_scope(owner)
        self.assertIsNone(cache.try_acquire(owner, a))
        self.assertFalse(cache.admit(owner, a, b"abcd"))
        self.assertEqual(cache.stats()["used_bytes"], 8)
        self.assertEqual(held.view, b"abcd")
        cache.close()
        self.assertEqual(cache.stats()["used_bytes"], 4)
        self.assertEqual(cache.stats()["allocated_bytes"], 8)
        held.release()
        held.release()
        self.assertEqual(cache.stats()["allocated_bytes"], 0)
        self.assertEqual(cache.stats()["used_bytes"], 0)

    def test_lru_merges_free_ranges_for_new_sizes(self):
        cache, scope = self.make(12), Scope()
        a, b, c = (Ref(k) for k in "abc")
        for ref in (a, b, c):
            self.assertTrue(cache.admit(scope, ref, ref.key.encode() * ref.size))
        with cache.try_acquire(scope, a) as lease:
            self.assertEqual(lease.view, b"aaaa")
        self.assertTrue(cache.admit(scope, Ref("big", size=7), b"1234567"))
        with cache.try_acquire(scope, a) as lease:
            self.assertEqual(lease.view, b"aaaa")
        self.assertEqual(cache.stats()["evicted_bytes"], 8)
        self.assertEqual(cache.stats()["peak_used_bytes"], 12)
        with self.assertRaises(ValueError):
            cache.admit(scope, Ref("bad", size=1), b"wrong")
        self.assertEqual(cache.stats()["used_bytes"], 11)

    def test_prefetch_duplicate_join_and_actual_credit(self):
        cache, scope = self.make(max_pending=1), Scope()
        a = Ref("a")
        self.assertTrue(cache.prefetch(scope, a))
        self.assertTrue(scope.entered.wait(2))
        self.assertIsNone(cache.try_acquire(scope, a))
        self.assertFalse(cache.prefetch(scope, a))
        self.assertFalse(cache.prefetch(scope, Ref("b")))
        self.assertFalse(cache.admit(scope, a, b"copy"))
        with ThreadPoolExecutor() as executor:
            waiting = executor.submit(cache.acquire_pending, scope, a)
            observed = executor.submit(cache.wait_prefetch)
            scope.resume.set()
            with waiting.result(timeout=3) as lease:
                self.assertEqual(lease.view, b"xxxx")
            observed.result(timeout=3)
        with cache.try_acquire(scope, a) as lease:
            self.assertEqual(lease.view, b"xxxx")
        s = cache.stats()
        self.assertEqual((scope.reads, scope.releases), (1, 1))
        self.assertEqual((s["prefetch_submitted"], s["prefetch_useful_hits"], s["prefetch_fill_bytes"]), (1, 1, 4))
        self.assertEqual((s["hits"], s["misses"], s["join_hits"], s["pending_prefetch"]), (1, 1, 1, 0))

    def test_reserve_sdk_window_and_reject_stale_publication(self):
        cache, scope = self.make(32, max_pending=4), Scope()
        other = Scope()
        scope.window_bytes = other.window_bytes = 8
        a = Ref("a")
        self.assertTrue(cache.prefetch(scope, a))
        self.assertTrue(scope.entered.wait(2))
        self.assertFalse(cache.prefetch(other, Ref("b")))
        self.assertEqual(cache.stats()["prefetch_window_bypasses"], 1)
        scope.cached_read_epoch += 1
        self.assertIsNone(cache.acquire_pending(scope, a))
        scope.resume.set()
        cache.wait_prefetch()
        self.assertIsNone(cache.try_acquire(scope, a))
        self.assertEqual(cache.stats()["invalidated_fills"], 1)
        self.assertEqual(cache.stats()["used_bytes"], 0)
        self.assertTrue(cache.admit(scope, a, b"new!"))
        scope.cached_read_epoch += 1
        self.assertIsNone(cache.try_acquire(scope, a))

    def test_ghost_bound_and_releasing_scope_after_prefetch(self):
        cache, scope = self.make(history_entries=2), Scope()
        a = Ref("a")
        for ref in (a, a, Ref("b"), Ref("c")):
            cache.try_acquire(scope, ref)
            if ref == a and cache.stats()["lookups"] == 2:
                self.assertTrue(cache.should_admit(scope, a, 2))
        self.assertFalse(cache.should_admit(scope, a, 1))
        self.assertTrue(cache.prefetch(scope, a))
        self.assertTrue(scope.entered.wait(2))
        weak = weakref.ref(scope)
        with ThreadPoolExecutor() as executor:
            discarded = executor.submit(cache.discard_scope, scope)
            scope.resume.set()
            discarded.result(timeout=3)
        self.assertEqual(scope.releases, 1)
        self.assertEqual(cache.stats()["used_bytes"], 0)
        self.assertEqual(cache.stats()["history_entries"], 0)
        self.assertEqual(cache.stats()["prefetch_wasted_pages"], 1)
        del scope
        gc.collect()
        self.assertIsNone(weak())

    def test_tail_retirement_drains_only_its_own_fills_and_blocks_validation(self):
        cache, scope = self.make(16, prefetch_workers=2, max_pending=2), Scope()
        history, tail = Ref("history"), Ref("tail")
        self.assertTrue(cache.admit(scope, history, b"hist"))
        self.assertTrue(cache.prefetch(scope, tail, validate=lambda: None))
        self.assertTrue(scope.entered.wait(2))
        with cache.retire_ref(scope, Ref("unrelated")):
            self.assertEqual(scope.releases, 0)

        with ThreadPoolExecutor() as executor:
            def discard():
                with cache.retire_ref(scope, tail):
                    self.assertEqual(scope.releases, 1)
                    self.assertIsNone(cache.try_acquire(scope, tail))
                    self.assertFalse(cache.prefetch(scope, tail, validate=lambda: self.fail("retiring")))
                    self.assertFalse(cache.admit(scope, tail, b"miss"))
                    with cache.try_acquire(scope, history) as lease:
                        self.assertEqual(lease.view, b"hist")
            waiter = executor.submit(discard)
            scope.resume.set()
            waiter.result(timeout=3)
        self.assertFalse(cache.should_admit(scope, tail, 1))
        self.assertTrue(cache.admit(scope, tail, b"new!"))

    def test_retirement_preserves_held_slot_and_releases_barrier_on_exception(self):
        cache, scope = self.make(4), Scope()
        a = Ref("a")
        cache.admit(scope, a, b"busy")
        with cache.try_acquire(scope, a) as lease:
            with self.assertRaises(BufferError), cache.retire_ref(scope, a):
                self.assertIsNone(cache.try_acquire(scope, a))
                raise BufferError("SDK guard is still active")
            self.assertEqual(lease.view, b"busy")
            self.assertFalse(cache.admit(scope, a, b"new!"))
        self.assertTrue(cache.admit(scope, a, b"new!"))

    def test_tail_page_retirement_keeps_unrelated_history_hit(self):
        class Versioned(Scope):
            def __init__(self):
                super().__init__()
                self.versions = {}

            def cached_read_version(self, ref):
                return self.cached_read_epoch, self.versions.setdefault(ref.key, object())

        cache, scope = self.make(), Versioned()
        a, tail = Ref("history"), Ref("tail")
        cache.admit(scope, a, b"keep")
        cache.admit(scope, tail, b"old!")
        del scope.versions[tail.key]
        self.assertIsNone(cache.try_acquire(scope, tail))
        with cache.try_acquire(scope, a) as lease:
            self.assertEqual(lease.view, b"keep")
        scope.cached_read_epoch += 1
        self.assertIsNone(cache.try_acquire(scope, a))

    def test_unconsumed_prefetch_is_evicted_before_a_used_page(self):
        cache, scope = self.make(), Scope()
        scope.resume.set()
        a = Ref("a")
        cache.admit(scope, a, b"keep")
        for name in ("unused", "likely"):
            self.assertTrue(cache.prefetch(scope, Ref(name)))
            cache.wait_prefetch()
        self.assertIsNone(cache.try_acquire(scope, Ref("unused")))
        with cache.try_acquire(scope, a) as lease:
            self.assertEqual(lease.view, b"keep")
        with cache.try_acquire(scope, Ref("likely")) as lease:
            self.assertEqual(lease.view, b"xxxx")
        self.assertEqual(cache.stats()["prefetch_wasted_bytes"], 4)
        self.assertEqual(cache.stats()["prefetch_useful_bytes"], 4)

    def test_prefetch_failure_returns_capacity_for_retry(self):
        class Broken(Scope):
            def acquire_read(self, ref):
                raise OSError("object unavailable")
        cache, scope = self.make(), Broken()
        self.assertTrue(cache.prefetch(scope, Ref("a")))
        cache.wait_prefetch()
        self.assertIsNone(cache.try_acquire(scope, Ref("a")))
        self.assertEqual(cache.stats()["prefetch_failures"], 1)
        self.assertEqual(cache.stats()["used_bytes"], 0)
        self.assertTrue(cache.admit(scope, Ref("a"), b"data"))
