from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload.ops import DrainError
from hisparse_onload.owner_leases import OwnerLeaseCache
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.registered_transport import DataSystemPoolEndpoint
from hisparse_onload.testing import NativeKVFixture, fixture_store


class OwnerLeaseTests(TestCase):
    def setUp(self):
        self.kv = NativeKVFixture()
        self.store = fixture_store(96, client=self.kv)
        self.table = OwnerMetadata()
        self.endpoint = DataSystemPoolEndpoint({}, resolve_object=self.table, bind_registered_group=None)
        self.owners = [self.store.private_request() for _ in range(5)]
        self.refs = [owner.put("p", bytes([i]) * 32) for i, owner in enumerate(self.owners)]
        self.scopes = [self.table.install(str(i), 1, owner.store, [ref], is_live=lambda _: True)
                       for i, (owner, ref) in enumerate(zip(self.owners, self.refs))]
        self.cache = OwnerLeaseCache(self.table, 96)
        self.grant = SimpleNamespace(owner_scopes=self.scopes)

    def tearDown(self):
        self.table.close()
        for owner in self.owners:
            owner.close()
        self.assertEqual(self.store.window_used, 0)
        self.assertFalse(self.kv.objects)

    def get(self, *indices, **opts):
        refs = [self.refs[i] for i in indices]
        return self.endpoint.acquire_verified_sources([(r.key, r.size, r.digest) for r in refs],
                                                      owner_grant=self.grant, lease_cache=self.cache, **opts)

    def read(self, *indices, **opts):
        sources, stats = self.get(*indices, **opts)
        try:
            for i, source in zip(indices, sources, strict=True):
                self.assertEqual(bytes(source._read.view), bytes([i])*32)
        finally:
            for source in sources:
                source.release()
        return stats

    def test_cross_scope_cold_reads_and_pressure(self):
        self.assertEqual(self.read(1, 0)["owner_native_calls"], 1)
        self.assertEqual(self.read(1, 0)["owner_lease_full_hit_batches"], 1)
        stats = self.read(3, 0, 2)
        self.assertEqual(stats["owner_coalesced_groups"], 1)
        self.assertEqual(stats["owner_native_calls"], 1)
        self.assertEqual(stats["owner_native_keys"], 2)
        self.assertEqual(stats["owner_lease_hits"], 1)
        self.assertEqual(self.store.peak_window_bytes, 96)
        self.assertEqual(self.cache.stats()["peak_bytes"], 64)
        self.assertGreater(self.cache.stats()["pressure_events"], 0)
        self.assertEqual(self.cache.trim(), 0)
        self.assertEqual(self.read(0, 1, coalesce_scopes=False)["owner_native_calls"], 2)

    def test_revocation_blocks_new_borrow_until_drain_and_rejects_old_grant(self):
        self.read(0)
        sources, _ = self.get(0)
        with self.assertRaises(TimeoutError):
            self.table.discard(self.scopes[0], [self.refs[0]])
        with self.assertRaises(PermissionError):
            self.get(0)
        self.assertEqual(self.cache.trim(), 32)
        with self.assertRaises(BufferError):
            self.owners[0].discard(self.refs[0])
        with ThreadPoolExecutor(1) as pool:
            waiting = pool.submit(self.table.discard, self.scopes[0], [self.refs[0]], timeout_s=5)
            sources[0].release()
            waiting.result(5)
        self.assertEqual(self.store.window_used, 0)
        self.owners[0].discard(self.refs[0])
        self.assertEqual(self.owners[0].put("p", bytes(32)), self.refs[0])
        with self.assertRaises(PermissionError):
            self.get(0)
        self.table.revoke(self.scopes[0])
        self.scopes[0] = self.table.install("0", 2, self.owners[0].store, [self.refs[0]], is_live=lambda _: True)
        self.assertEqual(self.read(0)["owner_native_calls"], 1)

    def test_eviction_failure_does_not_publish_or_release_a_live_pin_twice(self):
        self.cache.close()
        self.cache = OwnerLeaseCache(self.table, 32)
        self.read(0)
        old = next(iter(self.cache.pages)).lease
        sources, _ = self.get(1)
        with patch("hisparse_onload.registered_transport._quarantined", []), patch(
                "hisparse_onload.owner_leases._quarantined", []) as held, patch.object(old, "release", side_effect=RuntimeError("unconfirmed")):
            with self.assertRaises(RuntimeError):
                sources[0].release()
            self.assertEqual(held, [old])
            self.assertFalse(self.cache.stats()["entries"])
            self.assertEqual(self.cache.stats()["used_bytes"], 32)
            self.assertEqual(self.cache.stats()["quarantined_bytes"], 32)
            self.assertEqual(self.store.window_used, 32)
            with self.assertRaises(DrainError):
                self.get(1)
            with self.assertRaises(DrainError):
                self.cache.trim()
        # Only the fixture can confirm the injected failure happened before the SDK release.
        old.release()
        sources[0]._permit.release()
        self.table.detach_cache(self.cache)
        self.assertEqual(self.store.window_used, 0)

    def test_unconfirmed_idle_release_blocks_revoke_retry_and_close(self):
        self.read(0, 1)
        pin = next(iter(self.cache.pages))
        entry = self.cache.pages[pin]
        started, done = Event(), Event()

        def no_confirmation():
            started.set()
            self.assertTrue(done.wait(5))
            return False

        with patch("hisparse_onload.owner_leases._quarantined", []) as held, patch.object(
                pin.lease, "release", side_effect=no_confirmation) as release, ThreadPoolExecutor(1) as pool:
            pending = pool.submit(self.table.revoke, self.scopes[0])
            try:
                self.assertTrue(started.wait(5))
                self.assertEqual(self.cache.stats()["releasing_bytes"], 32)
                self.assertEqual(self.cache.stats()["used_bytes"], 64)
            finally:
                done.set()
            with self.assertRaises(DrainError):
                pending.result(5)
            self.assertEqual(self.cache.stats()["quarantined_bytes"], 32)
            self.assertEqual(self.cache.stats()["releasing_bytes"], 0)
            with self.assertRaises(DrainError):
                self.table.revoke(self.scopes[0])
            with self.assertRaises(DrainError):
                self.cache.find(entry, ((0, 32),))
            with self.assertRaises(DrainError):
                self.get(1)
            for retry in (self.cache.trim, self.cache.close, self.table.close, self.table.close):
                with self.assertRaises(DrainError):
                    retry()
            self.assertEqual(self.cache.stats()["used_bytes"], 32)
            self.assertEqual(self.store.window_used, 32)
            self.assertEqual(held, [pin.lease])
            release.assert_called_once_with()
        pin.lease.release()
        self.table.detach_cache(self.cache)

    def test_trim_while_cold_source_in_flight_never_repopulates(self):
        sources, _ = self.get(0, 1)
        self.assertEqual(self.cache.trim(), 0)
        for src in sources:
            src.release()
        self.assertFalse(self.store.window_used)
        self.read(0, 1)
        self.table.revoke(self.scopes.pop(0))
        self.assertEqual(self.store.window_used, 32)
        self.assertEqual(self.read(1)["owner_lease_hits"], 1)
        self.assertEqual(self.cache.trim(0), 0)

    def test_foreign_metadata_rejected_and_unrelated_readers_stay_separate(self):
        other = OwnerMetadata()
        alt = OwnerLeaseCache(other, 64)
        with self.assertRaises(PermissionError):
            self.endpoint.acquire_verified_sources([], owner_grant=self.grant, lease_cache=alt)
        other.close()
        store = fixture_store(96, client=self.kv)
        with closing(store.private_request()) as separate:
            ref = separate.put("another", bytes([5])*32)
            self.refs.append(ref)
            self.scopes.append(self.table.install("foreign", 1, separate.store, [ref], is_live=lambda _: True))
            try:
                stats = self.read(0, 5)
                self.assertEqual(stats["owner_read_groups"], 2)
                self.assertEqual(stats["owner_native_calls"], 2)
                self.assertEqual(self.store.window_used, 32)
                self.assertEqual(store.window_used, 32)
            finally:
                self.table.revoke(self.scopes[-1])
        self.assertEqual(store.window_used, 0)

    def test_two_touches_duplicate_entries_and_failed_lookup(self):
        self.cache.close()
        self.cache = OwnerLeaseCache(self.table, 96, admission_hits=2)
        self.read(0, 0)
        self.assertEqual(self.cache.stats()["entries"], 0)
        self.read(0)
        self.assertEqual(self.cache.stats()["entries"], 1)
        self.kv.objects[self.refs[1].key] = bytes(32)
        with self.assertRaises(ValueError):
            self.get(0, 1, 2)
        self.assertEqual(self.store.window_used, 32)
        self.assertEqual(self.cache.stats()["active_borrows"], 0)
        self.assertEqual(self.read(0)["owner_native_calls"], 0)
