"""Trusted volatile ranges, legacy contracts and bounded split reads."""
from dataclasses import replace
import os
import random
import unittest
from unittest.mock import patch

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout
from hisparse_onload.testing import load_test_sdk
from . import residency_counters, residency_matched
from .test_packed_interval_probe import _PackedClient

sdk = load_test_sdk()


class Packed(_PackedClient):
    def __init__(self):
        super().__init__()
        self.requests = []
        self.bad_call = None

    def supports_exact_packed_intervals(self):
        return True

    def read_intervals(self, items):
        self.requests.append(items)
        response = super().read_intervals(items)
        if self.bad_call == len(self.requests):
            response[0].data = response[0].data[1:]
        return response


class ExactReads(unittest.TestCase):
    def setUp(self):
        self.kv = Packed()
        self.payload = bytes(range(256)) * 4
        self.layout = RowLayout.linear(256, 4)
        self.store = self.open()
        self.ref = self.store.put("rows", self.payload)
        self.kv.pages.clear()

    def open(self, mode="standard", **options):
        return sdk.HiSparseStore(self.kv, options.pop("window", 4096), integrity_mode=mode,
                                 profile=True, packed_intervals=True, **options)

    def transfer(self, store=None):
        return PageTransfer(store or self.store, profile=True, read_policy=ReadPolicy("exact"))

    def test_no_index_no_holes_and_original_destinations(self):
        self.assertIn(".m.data3.", self.ref.key)
        self.assertFalse(self.ref.chunk_digests)
        tx, dst = self.transfer(), bytearray([255]) * 128
        rows = [(2*i, 20-i) for i in range(17)]
        tx.gather(self.ref, dst, self.layout, self.layout, rows)
        self.assertEqual(len(self.kv.requests), 1)
        self.assertEqual([i[1:] for i in self.kv.requests[0]], [(8*i, 4) for i in range(17)])
        self.assertFalse(self.kv.pages)
        for i, j in rows:
            self.assertEqual(dst[4*j:4*j+4], self.payload[i*4:i*4+4])
        stats = self.store.profile_snapshot()
        self.assertEqual(stats["write_confirm_bytes"], len(self.payload))
        self.assertEqual(stats["read_exact_bytes"], 68)
        self.assertEqual(stats["read_verified_bytes"], 0)
        data = dict(transfer=tx.stats(), sdk=stats)
        settings = dict(HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1, HISPARSE_PACKED_INTERVALS=1)
        self.assertEqual(residency_counters.metrics(data, settings)["planned_read_amplification"], 1)
        data["transfer"]["read_sparse_planned_bytes"] += 1
        with self.assertRaisesRegex(ValueError, "coverage"):
            residency_counters.metrics(data, settings)

    def test_deduplicated_union_fanout_and_tiny_window(self):
        other = self.store.put("other", self.payload[::-1])
        tx = self.transfer(self.open(window=16))
        dst = bytearray(24)
        sources = [(self.ref, [(9, 0), (9, 1)]), (other, [(22, 2)]), (self.ref, [(3, 3), (9, 4)])]
        tx.gather_batch((r, dst, self.layout, self.layout, pairs) for r, pairs in sources)
        self.assertEqual(len(self.kv.requests), 1)
        self.assertEqual(tx.stats()["read_sparse_raw_cold_bytes"], 12)
        self.assertEqual(tx.store.peak_window_bytes, 12)
        self.assertEqual(tx.store.window_used, 0)
        for ref, pairs in sources:
            for row, slot in pairs:
                self.assertEqual(dst[slot*4:slot*4+4], self.kv.objects[ref.key][row*4:row*4+4])

    def test_shared_plan_with_independent_leases_and_mapping(self):
        from hisparse_onload.sparse_reads import acquire_staged

        tx, dst = self.transfer(), bytearray(256)
        layout = RowLayout.linear(1024, 1)
        batch = [(self.ref, dst, layout, layout, [(2*i, i)]) for i in range(256)]
        with patch.object(self.store, "_read_plan", wraps=self.store._read_plan) as plans:
            leases, mapped = acquire_staged(tx, batch, ())
        self.assertEqual(plans.call_count, 1)
        self.assertEqual(len({id(lease) for lease in leases}), 256)
        self.assertEqual(len({id(lease.ranges) for lease in leases}), 1)
        self.assertEqual(len({id(m[2].mapping) for m in mapped}), 1)
        for lease in leases[:-1]:
            lease.release()
        self.assertEqual(self.store.window_used, 256)
        with leases[-1] as last:
            self.assertEqual(bytes(last.view), self.payload[:512:2])
        self.assertEqual(self.store.window_used, 0)

    def test_exact_does_not_prefetch_a_full_page_at_request_boundaries(self):
        from hisparse_onload.batch_groups import gather_scoped
        from hisparse_onload.host_cache import HostPageCache

        other = self.store.put("other", self.payload[::-1])
        cache = HostPageCache(2048, pin_memory=False)
        self.addCleanup(cache.close)
        tx = PageTransfer(self.store, host_cache=cache, admission_hits=1, profile=True,
                          read_policy=ReadPolicy("exact"))
        self.kv.pages.clear()
        dst = bytearray(8)
        gather_scoped((tx, str(i), (ref, dst, self.layout, self.layout, [(1, i)]))
                      for i, ref in enumerate((self.ref, other)))
        self.assertEqual(tx.prefetch([self.ref]), 0)
        cache.wait_prefetch()
        self.assertEqual(dst, self.payload[4:8] + self.payload[::-1][4:8])
        self.assertFalse(self.kv.pages)
        self.assertEqual(self.store.profile_snapshot()["materialized_bytes"], 8)

    def test_confirmation_groups_respect_the_owner_window(self):
        refs = [self.store.put("batch" + str(i), self.payload) for i in range(5)]
        reader = self.open(window=2048)
        reader._verify_memory_commit(refs)
        counts = reader.profile_snapshot()
        self.assertEqual(counts["write_confirm_calls"], 3)
        self.assertEqual(counts["write_confirm_bytes"], 5120)

    def test_one_byte_object(self):
        ref = self.store.put("one", b"x")
        dst, layout = bytearray(1), RowLayout.linear(1, 1)
        self.transfer().gather(ref, dst, layout, layout, [(0, 0)])
        self.assertEqual(dst, b"x")

    def test_split_no_duplicate_charge_or_partial_release(self):
        parts = [(i*2, 1) for i in range(512)]
        store = self.open(window=768)
        leases, stats = store.acquire_sparse_reads([(self.ref, parts)])
        with leases[0] as loan:
            self.assertEqual(loan.view, self.payload[::2])
            self.assertEqual(store.window_used, 512)
            self.assertEqual(loan.ranges, tuple(parts))
        self.assertEqual(store.window_used, 0)
        self.assertEqual(stats["native_calls"], 2)
        self.assertEqual(stats["sparse_contiguous_bytes"], 0)
        self.assertEqual(stats["sparse_split_bytes"], 512)
        self.assertEqual(stats["exact_bytes"], 512)
        store._reader.bad_call = 4
        with self.assertRaises(ValueError):
            store.acquire_sparse_reads([(self.ref, parts)])
        self.assertEqual(store.window_used, 0)
        self.assertEqual(len(self.kv.requests), 4)
        with self.assertRaises(BufferError):
            self.open(window=767).acquire_sparse_reads([(self.ref, parts)])
        self.assertEqual(len(self.kv.requests), 4)

    def test_validated_plan_is_scoped_to_one_copy_and_destination_bound(self):
        from hisparse_onload.layout import compile_spans
        from hisparse_onload.sparse_reads import acquire_staged

        pairs = [(1, 2), (3, 0)]
        item = (self.ref, bytearray(12), self.layout, self.layout, pairs)
        leases, mapped = acquire_staged(self.transfer(), [item], ())
        with leases[0]:
            src = mapped[0][2]
            self.assertEqual(compile_spans(src, self.layout, pairs, 8, 12).tolist(), [[0, 8, 4], [4, 0, 4]])
            with self.assertRaises(ValueError):
                compile_spans(src, self.layout, pairs, 8, 4)
            with self.assertRaises(ValueError):
                compile_spans(src, self.layout, [(2, 0)], 8, 12)

    def test_auto_accounts_for_peak_compaction_scratch(self):
        from hisparse_onload.sparse_reads import choose_ranges

        store = self.open(window=900)
        ref = store.put("auto", self.payload[:900])
        parts = tuple((3*i, 2) for i in range(300))
        self.assertEqual(store.sparse_read_scratch(parts), 512)
        policy = ReadPolicy("auto", max_ranges=512, max_percent=70)
        self.assertEqual(choose_ranges(store, ref, parts, policy), ((0, 900),))
        self.assertEqual(choose_ranges(store, ref, parts, ReadPolicy("exact")), parts)

    def test_legacy_objects_do_not_change_protection(self):
        new = self.open("strict")
        old = new.put("old", self.payload)
        indexed = self.open("strict", sparse_chunk_bytes=8).put("old-index", self.payload)
        self.assertEqual(self.store.sparse_read_granularity(old), 0)
        self.assertEqual(self.store.sparse_read_granularity(indexed), 8)
        self.assertEqual(new.sparse_read_granularity(self.ref), 0)
        for r, store in ((old, self.store), (self.ref, new)):
            with self.assertRaises(NotImplementedError):
                self.transfer(store).gather(r, bytearray(4), self.layout, self.layout, [(1, 0)])
            leases, stats = store.acquire_sparse_reads([(r, [(1, 3)])])
            with leases[0] as loan:
                self.assertEqual(loan.view, self.payload)
                self.assertEqual(stats["verified_bytes"], 1024)
        self.kv.objects[indexed.key] = bytes(len(self.payload))
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.store.acquire_sparse_reads([(indexed, [(1, 1)])])
        self.assertEqual(self.store.window_used, 0)

    def test_sampled_full_validation_and_conflicting_nx(self):
        sampler = self.open("sample", integrity_sample_bps=10000)
        self.assertTrue(sampler.is_sampled(self.ref))
        self.assertEqual(sampler.sparse_read_granularity(self.ref), 0)
        dst = bytearray(4)
        self.transfer(sampler).gather(self.ref, dst, self.layout, self.layout, [(1, 0)])
        self.assertEqual(dst, self.payload[4:8])
        self.assertFalse(self.kv.requests)
        self.kv.objects[self.ref.key] = self.payload[:-1]+b"x"
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.transfer(sampler).gather(self.ref, dst, self.layout, self.layout, [(1, 0)])
        self.assertEqual(sampler.window_used, 0)
        ref = self.store._payload_ref("new", memoryview(self.payload))
        self.kv.objects[ref.key] = bytes(len(self.payload))
        with self.assertRaises(sdk.CommitConflict):
            self.store.put("new", self.payload)
        self.assertIsNone(self.store.query_commit("new"))
        self.assertEqual(self.store.window_used, 0)

    def test_bounds_capability_scope_and_invalid_policy(self):
        for opts in (dict(durable=True), dict(sparse_chunk_bytes=2), dict(sparse_index_max_bps=1),
                     dict(integrity_sample_bps=0), dict(integrity_sample_bps=True)):
            with self.assertRaises(ValueError):
                self.open(**opts)
        with self.assertRaises(ValueError):
            self.open("off")
        with patch.object(Packed, "supports_exact_packed_intervals", return_value=False):
            with self.assertRaises(NotImplementedError):
                self.open()
        for ref in (replace(self.ref, digest="a"*64), replace(self.ref, size=1023),
                    replace(self.ref, key=self.ref.key.replace("data3.", "data4."))):
            with self.assertRaises(ValueError):
                self.store.acquire_sparse_reads([(ref, [(1, 1)])])
        for start, n in ((0, 0), (-1, 8), (1024, 1), (1, 1024)):
            with self.assertRaises(ValueError):
                self.store.acquire_sparse_reads([(self.ref, [(start, n)])])
        self.assertFalse(self.kv.requests)

    def test_seeded_unaligned_intervals(self):
        rng = random.Random(487)
        for _ in range(48):
            coords = [(rng.randrange(980), rng.randrange(1, 42)) for _ in range(rng.randrange(1, 40))]
            offsets = sorted({i for start, n in coords for i in range(start, start+n)})
            leases, stats = self.store.acquire_sparse_reads([(self.ref, coords)])
            with leases[0] as lease:
                self.assertEqual(lease.view, bytes(self.payload[i] for i in offsets))
                self.assertEqual(stats["materialized_bytes"], len(offsets))
        self.assertEqual(self.store.window_used, 0)

    def test_policy_selection_and_plan(self):
        with patch.dict(os.environ, HISPARSE_READ_POLICY="3", HISPARSE_INTEGRITY_MODE="1"):
            self.assertEqual(ReadPolicy.from_env().mode, "exact")
            self.assertEqual(sdk.HiSparseStore(self.kv, 1024).integrity_mode, "standard")
        opts = dict(HISPARSE_INTEGRITY_MODE=1, HISPARSE_READ_POLICY=3, HISPARSE_PACKED_INTERVALS=1)
        residency_matched.plan("smoke", shared_policy=dict(env=opts))
        for override in (dict(HISPARSE_SPARSE_CHUNK_BYTES=512), dict(HISPARSE_INTEGRITY_MODE=0),
                         dict(HISPARSE_INTEGRITY_SAMPLE_BPS=100)):
            with self.assertRaises(ValueError):
                residency_matched.plan("smoke", shared_policy=dict(env=opts | override))
