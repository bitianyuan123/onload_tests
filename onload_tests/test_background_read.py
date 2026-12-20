import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload import DrainError, PageTransfer, ReadPolicy, RowLayout
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.ops import _quarantined
from hisparse_onload.testing import NativeKVFixture, load_test_sdk

from .test_dualreg_cache import OwnerWrite


class BackgroundReadTests(unittest.TestCase):
    def setUp(self):
        self.kv = NativeKVFixture()
        self.provider = OwnerWrite(self.kv)
        self.store = load_test_sdk().HiSparseStore(self.kv, 32, profile=True, host_cache_provider=self.provider)
        self.a, self.b, self.c = [self.store.put(k, k.encode() * 4) for k in "abc"]

    def make(self, capacity=16, count=3, pending=16, rate=1000000, burst=16, *, close=True, minimum=2, **extra):
        policy = dict(rate_bytes_per_sec=rate, burst_bytes=burst, max_pending_bytes=pending, min_observations=minimum)
        cache = HostPageCache(capacity, pin_memory=False, register_with=self.store, max_pending=count,
                              background_read=policy, **extra)
        if close:
            self.addCleanup(cache.close)
        return cache

    def warm(self, cache, *refs):
        for _ in range(2):
            with cache.foreground():
                for ref in refs:
                    self.assertIsNone(cache.observe(self.store, ref, 2)[0])

    def test_configuration_checks_before_register(self):
        for settings in (dict(prefetch_workers=2), dict(fill_cq_mode="exclusive"), dict(burst=0),
                         dict(rate=True), dict(pending=-1), dict(minimum=1)):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                self.make(**settings)
        self.assertEqual(self.provider.registrations, 0)

    def test_fanout_in_one_demand_does_not_establish_reuse(self):
        cache = self.make()
        with cache.foreground():
            for _ in range(8):
                self.assertEqual(cache.observe(self.store, self.a, 2), (None, False))
            self.assertFalse(cache.prefetch(self.store, self.a))
        with cache.foreground(), patch.object(self.kv, "get_read_only_buffers", side_effect=AssertionError):
            self.assertEqual(cache.observe(self.store, self.a, 2), (None, True))
            self.assertTrue(cache.prefetch(self.store, self.a))
            self.assertFalse(cache.prefetch(self.store, self.a))
            self.assertFalse(self.provider.fills)
            self.assertEqual(cache.stats()["used_bytes"], 0)
        cache.wait_prefetch()
        with cache.try_acquire(self.store, self.a) as lease:
            self.assertEqual(lease.view, b"aaaa")
        s = cache.stats()
        self.assertEqual(len(self.provider.fills), 1)
        self.assertEqual((s["cpu_copy_bytes"], s["registered_fill_bytes"], s["background_requested_bytes"]), (0, 4, 4))
        self.assertEqual((s["background_coalesced"], s["prefetch_useful_hits"]), (1, 1))
        self.assertEqual(self.store.window_used, 0)
        with self.assertRaises(RuntimeError):
            cache.fill_for_read(self.store, self.b)

    def test_counterfactual_traffic_and_reuse_cutoff(self):
        from .r9_background_probe import run

        small, long = run(16, 1), run(128, 1)
        self.assertEqual((small["combined_model_bytes"], long["combined_model_bytes"]), (38608, 38608))
        self.assertGreater(small["combined_model_bytes"], small["no_cache_payload"])
        self.assertLess(long["combined_model_bytes"], long["no_cache_payload"])
        self.assertEqual(run(128, 8, window_pages=2)["fills"], 0)

    def test_mixed_cold_items_use_one_pull_and_one_observation(self):
        batches = []

        def read(tx, items, stream, route):
            batches.append([ref.key for ref, *_ in items])
            for ref, dst, _, _, pairs in items:
                for source, target in pairs:
                    dst[target] = self.kv.objects[ref.key][source]

        provider = SimpleNamespace(staging=None, gather=read, stats=dict)
        self.store.rh2d_mode = "required"
        self.store.integrity_mode = "standard"
        self.store._hisparse_pull = provider
        self.store._hisparse_pull_foreground = True
        cache = self.make()
        tx = PageTransfer(self.store, host_cache=cache, profile=True, admission_hits=2, allow_required_hits=True,
                          group_lookahead=False, read_policy=ReadPolicy("exact"))
        self.warm(cache, self.b)
        cache.prefetch(self.store, self.b)
        cache.wait_prefetch()
        layout = RowLayout.linear(4, 1)
        dst = bytearray(b"....")
        entries = [(ref, dst, layout, layout, [(0, i)]) for i, ref in enumerate((self.a, self.b, self.c))]
        tx.cache_overlap = True
        with patch.object(self.store, "acquire_read", side_effect=AssertionError):
            tx.gather_batch(entries, request_id="one")
        cache.wait_prefetch()
        self.assertEqual(dst, b"abc.")
        self.assertEqual(batches, [[self.a.key, self.c.key]])
        self.assertEqual(cache.stats()["lookups"], 5)
        self.assertEqual(len(self.provider.fills), 1)
        self.assertEqual(tx.stats()["cache_mixed_groups"], 1)

    def test_default_cache_distance_skips_cyclic_scans(self):
        cache = self.make(capacity=8)
        self.assertEqual(cache.reuse_window_bytes, 8)
        self.warm(cache, self.a, self.b, self.c)
        self.assertFalse(cache.prefetch(self.store, self.a))
        self.assertEqual(cache.stats()["stale_observations"], 3)

    def test_pending_count_bytes_and_fixed_rate(self):
        with patch("hisparse_onload.background_read.monotonic_ns", return_value=0) as clock:
            cache = self.make(pending=8, rate=4, burst=4)
            self.warm(cache, self.a, self.b, self.c)
            with cache.foreground():
                self.assertTrue(cache.prefetch(self.store, self.a))
                self.assertTrue(cache.prefetch(self.store, self.b))
                self.assertFalse(cache.prefetch(self.store, self.c))
            cache.wait_prefetch()
            s = cache.stats()
            self.assertEqual((s["background_budget_bypasses"], s["background_rate_bypasses"]), (1, 1))
            self.assertEqual((s["prefetch_cancelled"], s["prefetch_completed"]), (1, 1))
            clock.return_value = 1_000_000_000
            self.assertTrue(cache.prefetch(self.store, self.b))
            cache.wait_prefetch()
            self.assertEqual([k for k, _, _ in self.provider.fills], [self.a.key, self.b.key])

    def test_preempt_between_pages_without_joining_active_fill(self):
        cache = self.make(count=2)
        self.warm(cache, self.a, self.b, self.c)
        self.provider.resume.clear()
        self.addCleanup(self.provider.resume.set)
        with cache.foreground():
            self.assertTrue(cache.prefetch(self.store, self.a))
            self.assertTrue(cache.prefetch(self.store, self.b))
            self.assertFalse(cache.prefetch(self.store, self.c))
        self.assertTrue(self.provider.entered.wait(2))
        with cache.foreground():
            self.assertIsNone(cache.try_acquire(self.store, self.a))
            self.assertIsNone(cache.acquire_pending(self.store, self.a))
            self.assertFalse(cache.prefetch(self.store, self.a))
            self.provider.resume.set()
            with cache._changed:
                self.assertTrue(cache._changed.wait_for(lambda: cache.stats()["prefetch_completed"] == 1, timeout=2))
                self.assertEqual([k for k, _, _ in self.provider.fills], [self.a.key])
            self.assertEqual(cache.stats()["pending_prefetch"], 1)
        cache.wait_prefetch()
        s = cache.stats()
        self.assertEqual((s["pipeline_peak_active"], s["background_foreground_overlaps"]), (1, 1))
        self.assertEqual((s["prefetch_queue_bypasses"], s["pending_joins"]), (1, 0))
        self.assertEqual(s["background_foreground_deferrals"], 2)
        self.assertEqual(len(self.provider.fills), 2)

    def test_concurrent_demands_share_priority(self):
        cache = self.make()
        self.warm(cache, self.a)
        entered, leave = Event(), Event()

        def other_request():
            with cache.foreground():
                entered.set()
                self.assertTrue(leave.wait(3))

        with ThreadPoolExecutor(1) as executor:
            call = executor.submit(other_request)
            self.assertTrue(entered.wait(2))
            with cache.foreground():
                self.assertTrue(cache.prefetch(self.store, self.a))
            self.assertFalse(self.provider.fills)
            leave.set()
            call.result(timeout=3)
        cache.wait_prefetch()
        self.assertEqual(cache.stats()["prefetch_completed"], 1)

    def test_retire_scope_and_version_change_drop_unissued_hints(self):
        cache = self.make()
        self.warm(cache, self.a, self.b, self.c)
        with cache.foreground():
            for ref in (self.a, self.b, self.c):
                self.assertTrue(cache.prefetch(self.store, ref))
            with cache.retire_ref(self.store, self.b):
                self.assertEqual(cache.stats()["pending_prefetch"], 2)
            self.store._cached_read_epoch += 1
        cache.wait_prefetch()
        self.assertFalse(self.provider.fills)
        self.assertEqual(cache.stats()["prefetch_cancelled"], 3)
        self.warm(cache, self.a)
        with cache.foreground():
            self.assertTrue(cache.prefetch(self.store, self.a))
            cache.discard_scope(self.store)
        self.assertEqual(cache.stats()["pending_prefetch"], 0)
        self.assertFalse(self.provider.fills)

    def test_foreground_order_and_queue_pressure_do_not_evict_before_dispatch(self):
        cache = self.make(capacity=4, reuse_window_bytes=0)
        self.warm(cache, self.a, self.b)
        self.assertTrue(cache.prefetch(self.store, self.a))
        cache.wait_prefetch()
        with cache.foreground():
            self.assertTrue(cache.prefetch(self.store, self.b))
            with cache.try_acquire(self.store, self.a) as lease:
                self.assertEqual(lease.view, b"aaaa")
        cache.wait_prefetch()
        with cache.try_acquire(self.store, self.b) as lease:
            self.assertEqual(lease.view, b"bbbb")
        self.assertEqual(cache.stats()["evictions"], 1)

    def test_cancellation_pressure_and_failed_demand_remove_hints(self):
        cache = self.make(minimum=3)
        self.warm(cache, self.a, self.b)
        self.assertFalse(cache.prefetch(self.store, self.a))
        with self.assertRaisesRegex(ValueError, "layer failed"):
            with cache.foreground():
                self.assertEqual(cache.observe(self.store, self.a, 3), (None, True))
                self.assertTrue(cache.prefetch(self.store, self.a))
                with self.assertRaisesRegex(RuntimeError, "inside a foreground"):
                    cache.wait_prefetch()
                raise ValueError("layer failed")
        self.assertFalse(cache.wait_prefetch())
        self.assertFalse(self.provider.fills)
        self.assertEqual(cache.stats()["prefetch_cancelled"], 1)
        with patch.object(cache._executor, "submit", side_effect=RuntimeError("unavailable")):
            self.assertFalse(cache.prefetch(self.store, self.a))
        self.assertEqual(cache.stats()["background_submit_failures"], 1)
        self.assertEqual(cache.stats()["pending_prefetch_bytes"], 0)

    def test_private_request_drain_during_inflight_page(self):
        cache = self.make()
        req = self.store.private_request()
        ref = req.put("private", b"secr")
        self.provider.resume.clear()
        self.addCleanup(self.provider.resume.set)
        for _ in range(2):
            with cache.foreground():
                self.assertIsNone(cache.observe(req.store, ref, 2)[0])
        self.assertTrue(cache.prefetch(req.store, ref))
        self.assertTrue(self.provider.entered.wait(2))
        with ThreadPoolExecutor(1) as executor:
            retirement = executor.submit(cache.discard_scope, req.store)
            with cache._changed:
                self.assertTrue(cache._changed.wait_for(lambda: not cache._pages, timeout=2))
            self.assertFalse(retirement.done())
            self.provider.resume.set()
            retirement.result(timeout=2)
        self.assertIsNone(cache.try_acquire(req.store, ref))
        self.assertEqual(cache.stats()["used_bytes"], 0)
        self.assertEqual(self.store.window_used, 0)
        req.close()

    def test_grant_drain_ignores_unrelated_queued_and_active_reads(self):
        cache = self.make()
        self.warm(cache, self.a, self.b, self.c)
        self.provider.resume.clear()
        self.addCleanup(self.provider.resume.set)
        with cache.foreground():
            for ref in (self.a, self.b, self.c):
                self.assertTrue(cache.prefetch(self.store, ref))
            cache.drain_background(self.store, [self.b])
            self.assertEqual(cache.stats()["pending_prefetch"], 2)
        self.assertTrue(self.provider.entered.wait(2))
        with ThreadPoolExecutor(1) as pool:
            pool.submit(cache.drain_background, self.store, [self.c]).result(timeout=2)
            self.assertEqual(cache.stats()["pending_prefetch"], 1)
            ready = Event()

            def selected():
                ready.set()
                yield self.a

            draining = pool.submit(cache.drain_background, self.store, selected())
            self.assertTrue(ready.wait(2))
            self.assertFalse(draining.done())
            self.provider.resume.set()
            draining.result(timeout=2)
        self.assertEqual([key for key, _, _ in self.provider.fills], [self.a.key])
        with cache.try_acquire(self.store, self.a) as lease:
            self.assertEqual(lease.view, b"aaaa")

    def test_failed_checksum_does_not_publish_and_can_recover(self):
        cache = self.make()
        self.warm(cache, self.a)
        self.kv.objects[self.a.key] = b"BROK"
        self.assertTrue(cache.prefetch(self.store, self.a))
        cache.wait_prefetch()
        self.assertEqual(cache.stats()["prefetch_failures"], 1)
        self.assertIsNone(cache.try_acquire(self.store, self.a))
        self.assertEqual(self.store.window_used, 0)
        self.kv.objects[self.a.key] = b"aaaa"
        self.assertTrue(cache.prefetch(self.store, self.a))
        cache.wait_prefetch()
        with cache.try_acquire(self.store, self.a) as lease:
            self.assertEqual(lease.view, b"aaaa")

    def test_uncertain_completion_cancels_waiting_and_quarantines(self):
        cache = self.make(close=False)
        self.warm(cache, self.a, self.b)
        self.provider.error = DrainError("injected lost completion")
        with cache.foreground():
            self.assertTrue(cache.prefetch(self.store, self.a))
            self.assertTrue(cache.prefetch(self.store, self.b))
        with self.assertRaises(DrainError):
            cache.wait_prefetch()
        s = cache.stats()
        self.assertEqual((s["quarantined_bytes"], s["prefetch_cancelled"], s["pending_prefetch"]), (4, 1, 0))
        self.assertEqual(self.store.window_used, 4)
        self.assertEqual(len(self.provider.fills), 1)
        with self.assertRaises(DrainError):
            cache.close()
        self.assertEqual(self.provider.closes, 0)
        self.assertIs(_quarantined.pop(), cache)
