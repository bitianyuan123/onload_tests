import os
import random
import unittest
from unittest.mock import patch

from hisparse_onload import DrainError, PageTransfer, ReadPolicy, RowLayout, bridge
from hisparse_onload.batch_groups import gather_scoped
from . import residency_counters
from .test_exact_reads import Packed, sdk


class RangeReuse(unittest.TestCase):
    def setUp(self):
        self.env = patch.dict(os.environ, HISPARSE_PACKED_INTERVALS="1", HISPARSE_SCOPED_READS="1",
                              HISPARSE_STAGED_CACHE_BYTES="0", HISPARSE_STAGED_RANGE_CACHE_BYTES="4096")
        self.env.start()
        self.addCleanup(self.env.stop)
        self.kv = Packed()
        self.store = sdk.HiSparseStore(self.kv, 1024, packed_intervals=True, integrity_mode="standard", profile=True)
        self.rows = RowLayout.linear(256, 1)
        self.dst = bytearray(256)
        self.tx = self.transfer()
        self.ref = self.store.put("c4", bytes(range(256)))

    def transfer(self, store=None, mode="exact"):
        return PageTransfer(store or self.store, profile=True, read_policy=ReadPolicy(mode))

    def item(self, rows, ref=None):
        return ref or self.ref, self.dst, self.rows, self.rows, [(value, i) for i, value in enumerate(rows)]

    def read(self, rows, tx=None):
        self.dst[:] = bytes([255]) * len(self.dst)
        (tx or self.tx).gather(*self.item(rows))
        self.assertEqual(self.dst[:len(rows)], bytes(rows))
        self.assertEqual(self.dst[len(rows):], bytes([255]) * (len(self.dst) - len(rows)))
        self.assertEqual(self.store.window_used, 0)

    def test_changed_overlap_and_complete_subset_only_fetch_holes(self):
        self.read([3, 4, 9, 10])
        self.read([1, 2, 3, 4, 5, 8, 9, 10, 11])
        self.assertEqual([e[1:] for e in self.kv.requests[1]], [(1, 2), (5, 1), (8, 1), (11, 1)])
        self.read([10, 9, 8, 1])
        self.assertEqual(len(self.kv.requests), 2)
        stats = self.tx.stats()
        self.assertEqual(stats["read_staged_cache_hits"], 1)
        self.assertEqual(stats["read_staged_cache_partial_hits"], 1)
        self.assertEqual(stats["read_staged_cache_hit_bytes"], 8)
        self.assertEqual(stats["read_staged_cache_cold_bytes"], 9)
        self.assertEqual(stats["read_sparse_raw_cold_bytes"], 9)
        self.assertEqual(stats["read_sparse_planned_bytes"], 9)
        self.assertEqual(stats["read_staged_cache_used_bytes"], 9)

    def test_whole_demand_loads_only_remaining_intervals(self):
        self.read([0, 2, 4, 255])
        self.read(range(256))
        self.assertEqual([i[1:] for i in self.kv.requests[1]], [(1, 1), (3, 1), (5, 250)])
        self.read(range(256))
        self.assertEqual(len(self.kv.requests), 2)
        self.assertEqual(self.tx.stats()["read_staged_cache_batches"], 3)
        self.assertEqual(self.tx.stats()["read_staged_cache_full_hit_batches"], 1)
        self.assertEqual(self.store.profile_snapshot()["materialized_bytes"], 256)

    def test_mixed_batch_pins_later_hits_before_reserving_cold_bytes(self):
        refs = [self.store.put(name, bytes([i + 1]) * 256) for i, name in enumerate(("a", "b", "c"))]
        for order in ((2, 0), (0, 2)):
            with self.subTest(order=order), patch.dict(os.environ, HISPARSE_STAGED_RANGE_CACHE_BYTES="2"):
                tx = self.transfer()

                def gather(indices):
                    reads = [(tx, None, (refs[i], self.dst, self.rows, self.rows, [(3, j)]))
                             for j, i in enumerate(indices)]
                    gather_scoped(reads)
                    self.assertEqual(self.dst[:2], bytes(i + 1 for i in indices))

                gather((0, 1))
                before = self.store.profile_snapshot()["materialized_bytes"]
                gather(order)
                self.assertEqual(self.store.profile_snapshot()["materialized_bytes"] - before, 1)
                self.assertEqual(tx.stats()["read_staged_cache_hits"], 1)
                self.assertEqual(tx.stats()["read_staged_cache_peak_bytes"], 2)
                gather(order)
                self.assertEqual(tx.stats()["read_staged_cache_full_hit_batches"], 1)
                tx.clear_staged_cache()
                self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 0)

    def test_detached_interval_returns_sdk_window_before_device_drain(self):
        from hisparse_onload.sparse_reads import acquire_staged

        owner = self.store.private_request()
        self.addCleanup(owner.close)
        tx = self.tx.for_store(owner.store)
        ref = owner.put("volatile", bytes(range(256)))
        leases, _ = acquire_staged(tx, [self.item([2, 8], ref)], ())
        try:
            self.assertEqual(tx.store.window_used, 0)
            tx.discard_host_cache()
            with self.assertRaises(BufferError):
                owner.discard(ref)
            self.assertEqual(bytes(leases[0].view), bytes([2, 8]))
            self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 2)
        finally:
            leases[0].release()
        self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 0)
        owner.discard(ref)

    def test_mapping_is_reused_only_for_the_same_representation(self):
        self.read([2, 9, 13])
        first = next(iter(self.tx.staged_cache.pages.values())).mapping
        self.read([9])
        self.assertIs(next(iter(self.tx.staged_cache.pages.values())).mapping, first)
        self.assertEqual(self.tx.stats()["read_staged_cache_map_hits"], 1)
        self.read([3, 9])
        second = next(iter(self.tx.staged_cache.pages.values())).mapping
        self.assertIsNot(first, second)
        self.assertEqual(second.offset(9, 1), 2)

    def test_partial_hit_can_leave_single_ranges_without_proving_packed_delivery(self):
        self.read([3])
        self.read([3, 8])
        data = dict(transfer=self.tx.stats(), sdk=self.store.profile_snapshot())
        env = dict(HISPARSE_STAGED_RANGE_CACHE_BYTES=4096, HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1,
                   HISPARSE_PACKED_INTERVALS=1)
        stats = residency_counters.metrics(data, env)
        self.assertEqual(stats["read_staged_cache_hits"], 0)
        self.assertEqual(stats["read_staged_cache_partial_hits"], 1)
        self.assertEqual(stats["sparse_contiguous_bytes"], 0)
        self.assertEqual(stats["planned_read_amplification"], 1)
        for key in ("read_staged_cache_partial_hits", "read_staged_cache_capacity_bytes",
                    "read_staged_cache_hit_bytes"):
            reason = "batch coverage" if key.endswith("_capacity_bytes") else "compact delivery"
            with patch.dict(data["transfer"], {key: 0}), self.assertRaisesRegex(ValueError, reason):
                residency_counters.metrics(data, env)
        with patch.dict(data["sdk"], sparse_ranges=3), self.assertRaisesRegex(ValueError, "compact delivery"):
            residency_counters.metrics(data, env)

    def test_randomized_to_full_including_sparse_covered_by_full_page(self):
        rng = random.Random(8617)
        known = set()
        for _ in range(46):
            rows = rng.sample(range(256), rng.randint(2, 96))
            known.update(rows)
            self.read(rows)
            self.assertEqual(self.tx.stats()["read_staged_cache_used_bytes"], len(known))
            self.assertEqual(self.store.profile_snapshot()["materialized_bytes"], len(known))
        self.read([123, 129])
        self.assertEqual(self.tx.stats()["read_staged_cache_used_bytes"], 256)
        self.assertEqual(self.tx.stats()["read_sparse_raw_cold_bytes"], 256)
        self.read(range(256))
        self.assertEqual(self.tx.stats().get("read_staged_cache_bypass_pages", 0), 0)
        self.assertEqual(self.tx.stats()["read_sparse_raw_cold_bytes"], 256)

    def test_indexed_ref_rejected_without_leaking_a_guard(self):
        indexed = sdk.HiSparseStore(self.kv, 1024, sparse_chunk_bytes=4, packed_intervals=True)
        ref = indexed.put("indexed", bytes(range(256)))
        with self.assertRaisesRegex(ValueError, "data3"):
            self.tx.gather(*self.item([1, 3], ref))
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.tx.stats()["read_staged_cache_used_bytes"], 0)

    def test_alias_fanout_one_payload_and_wrong_scope_rejected(self):
        reqs = [self.store.private_request() for _ in range(2)]
        for req in reqs:
            self.addCleanup(req.close)
        refs = [r.put("k", bytes(range(256))) for r in reqs]
        txs = [self.tx.for_store(r.store) for r in reqs]
        reads = [(txs[j], str(j), self.item([2, 4], refs[j])) for j in (0, 1, 0)]
        gather_scoped(reads)
        self.assertEqual(self.store.profile_snapshot()["materialized_bytes"], 4)
        self.assertEqual(self.tx.stats()["read_staged_cache_used_bytes"], 4)
        gather_scoped(reads)
        self.assertEqual(self.tx.stats()["read_staged_cache_hits"], 3)
        with self.assertRaises(ValueError):
            gather_scoped([reads[0], (txs[1], "1", self.item([2], refs[0]))])
        reqs[0].discard(refs[0])
        self.assertEqual(reqs[0].put("k", bytes(range(256))), refs[0])
        gather_scoped(reads)
        self.assertEqual(self.store.profile_snapshot()["materialized_bytes"], 6)
        txs[1].discard_host_cache()
        self.tx.clear_staged_cache()
        self.assertEqual(self.tx.stats()["read_staged_cache_used_bytes"], 0)

    def test_failed_fill_leaves_prior_coverage_and_no_temporary_charge(self):
        self.read([2, 10])
        self.store._reader.bad_call = 2
        with self.assertRaises((ValueError, RuntimeError)):
            self.tx.gather(*self.item([2, 4, 5]))
        self.assertEqual(self.tx.stats()["read_staged_cache_used_bytes"], 2)
        self.assertEqual(self.store.window_used, 0)
        self.read([10])
        self.assertEqual(len(self.kv.requests), 2)
        self.read([2, 4, 5])
        self.assertEqual(len(self.kv.requests), 3)

    def test_inflight_clear_and_unknown_completion_hold_capacity(self):
        original = self.store._reader.read_intervals

        def clear(items):
            self.tx.clear_staged_cache()
            return original(items)

        self.read([5])
        with patch.object(self.store._reader, "read_intervals", side_effect=clear):
            self.read([5, 12])
        self.assertEqual(self.tx.stats()["read_staged_cache_used_bytes"], 0)
        self.read([5, 12])
        with patch.object(bridge, "_quarantined", []) as held, patch.object(
                bridge, "gather_rows", side_effect=DrainError("completion unknown")):
            with self.assertRaises(DrainError):
                self.tx.gather(*self.item([5]))
            self.tx.clear_staged_cache()
            self.assertEqual(self.tx.stats()["read_staged_cache_used_bytes"], 2)
            held[0].release()
        self.assertEqual(self.tx.stats()["read_staged_cache_used_bytes"], 0)

    def test_no_room_for_repacking_uses_uncached_original_and_respects_bound(self):
        with patch.dict(os.environ, HISPARSE_STAGED_RANGE_CACHE_BYTES="5"):
            tx = self.transfer()
        self.read([5, 14], tx)
        self.read([5, 7, 8, 9], tx)
        self.assertEqual(tx.stats()["read_staged_cache_bypass_pages"], 1)
        self.assertEqual(tx.stats()["read_staged_cache_peak_bytes"], 2)
        self.assertEqual(self.store.profile_snapshot()["materialized_bytes"], 6)

    def test_range_reuse_requires_one_explicit_contract(self):
        with self.assertRaises(ValueError):
            self.transfer(mode="page")
        with patch.dict(os.environ, HISPARSE_STAGED_CACHE_BYTES="90"), self.assertRaises(ValueError):
            self.transfer()
        strict = sdk.HiSparseStore(self.kv, 1024, packed_intervals=True)
        with self.assertRaises(ValueError):
            self.transfer(strict)
