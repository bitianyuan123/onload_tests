from dataclasses import replace
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload.ops import DrainError
from hisparse_onload.owner_leases import OwnerLeaseCache
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.registered_transport import DataSystemPoolEndpoint, RegisteredRailTransport
from hisparse_onload.sparse_reads import ReadPolicy
from hisparse_onload.testing import load_test_sdk
from .staged_c4_probe import _PackedKV


class OwnerPrimingTests(TestCase):
    def setUp(self):
        self.kv = _PackedKV()
        self.store = load_test_sdk().HiSparseStore(self.kv, 128, namespace="prime", packed_intervals=True,
                                                   integrity_mode="standard")
        self.private = self.store.private_request()
        self.refs = [self.private.put(str(i), bytes(range(i * 32, (i+1) * 32))) for i in range(4)]
        self.allowed = set(self.refs)
        self.table = OwnerMetadata()
        self.scope = self.table.install("session", 1, self.private.store, self.refs, is_live=self.allowed.__contains__)
        self.endpoint = DataSystemPoolEndpoint({}, resolve_object=self.table, bind_registered_group=None)
        self.cache = OwnerLeaseCache(self.table, 96)

    def tearDown(self):
        self.table.close()
        self.private.close()
        self.assertEqual(self.store.window_used, 0)
        self.assertFalse(self.kv.objects)

    def prime(self, *refs, limit=96):
        return self.endpoint.prime_read_leases(self.cache, self.scope, refs, max_source_bytes=limit)

    def read(self, refs, ranges, limit=96, handles=None):
        sources, stats = self.endpoint.acquire_verified_sources(
            [(r.key, r.size, r.digest) for r in refs], source_ranges=ranges, read_policy=ReadPolicy("exact"),
            owner_grant=SimpleNamespace(owner_scopes=(self.scope,)), lease_cache=self.cache,
            max_source_bytes=limit, owner_handles=handles)
        try:
            for ref, source, spans in zip(refs, sources, ranges, strict=True):
                for start, length in spans:
                    offset = source.mapping.offset(start, length) if source.mapping else start
                    self.assertEqual(bytes(source._read.view[offset:offset+length]),
                                     self.kv.objects[ref.key][start:start+length])
        finally:
            for source in sources:
                source.release()
        return stats

    def test_changed_exact_rows_borrow_one_verified_page_without_packing(self):
        a, b = self.refs[:2]
        result = self.prime(a, a, b)
        self.assertEqual((result["requested"], result["unique"], result["admitted"]), (3, 2, 2))
        self.assertEqual((result["native_calls"], result["native_keys"], result["verified_bytes"]), (1, 2, 64))
        self.assertEqual(self.prime(a, b)["hits"], 2)
        self.assertEqual(self.cache.stats()["batches"], 0)
        handles = self.table.describe(self.scope, [a, b])
        with patch.object(self.kv, "read_intervals", side_effect=AssertionError("unexpected packed read")):
            for i in range(10):
                stats = self.read([a, b], [((i, 3), (i+12, 4)), ((i+6, 6),)], handles=handles)
                self.assertEqual(stats["owner_lease_full_hit_batches"], 1)
                self.assertEqual(stats["owner_native_calls"], 0)
                self.assertEqual(stats["owner_materialized_bytes"], 0)
        self.assertEqual(self.cache.stats()["batches"], 10)
        with self.assertRaises(PermissionError):
            self.read([a, b], [((0, 4),)] * 2, handles=handles[::-1])
        self.table.discard(self.scope, [a])
        self.assertEqual(self.store.window_used, 32)
        self.private.discard(a)
        with self.assertRaises(PermissionError):
            self.read([a], [((0, 4),)], handles=handles[:1])

    def test_prime_does_not_evict_or_override_exact_budget(self):
        a, b, c, d = self.refs
        self.assertEqual(self.prime(a, limit=31)["native_calls"], 0)
        self.assertEqual(self.prime(a, b, c, d)["skipped"], 1)
        self.assertEqual(self.prime(d)["native_calls"], 0)
        self.assertEqual(self.cache.stats()["evictions"], 0)
        self.assertEqual(self.store.window_used, 96)
        stats = self.read([a], [((1, 4), (12, 2))], limit=6)
        self.assertEqual(stats["owner_materialized_bytes"], 6)
        self.assertEqual(stats["owner_lease_hits"], 0)
        self.assertEqual(self.cache.stats()["active_borrows"], 0)

    def test_pressure_drops_only_the_largest_superset(self):
        a, b, c = self.refs[:3]
        self.prime(a, b)
        demand = [((0, 12),), ((0, 4),), ((0, 2),)]
        stats = self.read([a, b, c], demand, limit=38)
        self.assertEqual(stats["owner_lease_hits"], 1)
        self.assertEqual(stats["owner_native_keys"], 2)
        self.assertEqual(stats["owner_materialized_bytes"], 6)
        self.assertEqual(stats["owner_lease_hit_bytes"], 32)
        self.assertEqual(self.cache.stats()["active_borrows"], 0)

    def test_second_touch_dedup_and_skip_window_pressure(self):
        self.cache.close()
        self.cache = OwnerLeaseCache(self.table, 128, entries=2, reserve_bytes=64, admission_hits=2)
        a, b, c = self.refs[:3]
        result = self.prime(a, a, b)
        self.assertEqual((result["deferred"], result["native_calls"]), (2, 0))
        with self.private.store.acquire_read(c):
            result = self.prime(a, b)
            self.assertEqual((result["admitted"], result["skipped"]), (1, 1))
            self.assertEqual(self.store.window_used, 64)
        self.assertEqual(self.prime(b)["admitted"], 1)
        self.assertEqual(self.prime(c)["skipped"], 1)
        self.assertEqual(self.cache.stats()["used_bytes"], 64)

    def test_unauthorized_or_corrupt_ref_never_publishes(self):
        a, b = self.refs[:2]
        for ref in (replace(b, op_id="wrong"), replace(b, digest=a.digest)):
            with self.assertRaises(PermissionError):
                self.prime(a, ref)
        self.allowed.remove(b)
        with self.assertRaises(PermissionError):
            self.prime(a, b)
        self.allowed.add(b)
        self.kv.objects[b.key] = bytes(b.size)
        with self.assertRaises(ValueError):
            self.prime(a, b)
        self.assertEqual(self.cache.stats()["admissions"], 0)
        self.assertEqual(self.store.window_used, 0)

    def test_trim_or_expire_during_prime_does_not_publish(self):
        a, b = self.refs[:2]
        read = self.private.store.acquire_reads_with_stats

        def change(refs):
            result = read(refs)
            if len(refs) == 1:
                self.cache.trim()
            else:
                self.allowed.remove(b)
            return result

        with patch.object(self.private.store, "acquire_reads_with_stats", side_effect=change):
            self.assertEqual(self.prime(a)["admitted"], 0)
            with self.assertRaises(PermissionError):
                self.prime(a, b)
        self.assertEqual(self.cache.stats()["admissions"], 0)
        self.assertEqual(self.store.window_used, 0)

    def test_rejected_prime_release_failure_is_quarantined_once(self):
        a = self.refs[0]
        read = self.private.store.acquire_reads_with_stats
        held = []

        def change(refs):
            leases, stats = read(refs)
            held.append(leases[0].release)
            leases[0].release = lambda: False
            self.cache.trim()
            return leases, stats

        with patch.object(self.private.store, "acquire_reads_with_stats", side_effect=change), patch(
                "hisparse_onload.owner_leases._quarantined", []) as quarantined:
            with self.assertRaises(DrainError):
                self.prime(a)
            with self.assertRaises(DrainError):
                self.prime(a)
            self.assertEqual(len(quarantined), 1)
            self.assertEqual(self.cache.stats()["quarantined_bytes"], 32)
        held[0]()
        self.table.detach_cache(self.cache)

    def test_legacy_untrusted_and_bad_limits(self):
        a = self.refs[0]
        legacy = DataSystemPoolEndpoint({}, resolve_object=lambda _: self.fail("untrusted"), bind_registered_group=None)
        with self.assertRaises(PermissionError):
            legacy.prime_read_leases(self.cache, self.scope, [a], max_source_bytes=32)
        with self.assertRaises(PermissionError):
            legacy.acquire_verified_sources([(a.key, a.size, a.digest)], owner_handles=[1])
        handles = object()
        self.assertIs(RegisteredRailTransport(legacy, object(), owner_handles=handles).owner_handles, handles)
        for refs in ([], [a] * 65):
            with self.assertRaises(ValueError):
                self.prime(*refs)
        for limit in (0, -1, False):
            with self.assertRaises(ValueError):
                self.prime(a, limit=limit)
        with self.assertRaises(PermissionError):
            self.endpoint.prime_read_leases(self.cache, object(), [a], max_source_bytes=32)
