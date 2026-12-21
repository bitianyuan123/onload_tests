from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch
import os
import sys

import numpy as np

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout, ops
from hisparse_onload.testing import load_test_sdk
from hisparse_onload.row_directory import RowDirectory, Page
from . import portable_onload_probe as probe
from .r9_pull_compare import review
from .r9_pull_loopback import setup, direct_mock, Loopback, PoolKV, _C4
from .staged_c4_probe import _PackedKV


def zeros(nbytes):
    return np.zeros(nbytes, np.uint8)


def settings(direct, slots=8, width=584, **options):
    config = dict(capacity_bytes=slots*width, slot_bytes=width)
    if direct:
        config["background_read"] = dict(rate_bytes_per_sec=1 << 30, burst_bytes=65536, max_pending_bytes=65536)
    return dict(config, **options)


def cached(direct=False, objects=2, **options):
    channel, tx, refs = setup("required" if direct else "staged", objects=objects)
    tx = PageTransfer(tx.store, read_policy=ReadPolicy("exact"), profile=True, row_cache=settings(direct, **options))
    release = tx.retain_read_cache(refs)
    return channel, tx, refs, release


def check(tx, channel, rows):
    dst = bytearray(b"\xa5" * _C4.page_bytes)
    expected = dst.copy()
    items = []
    for ref, pairs in rows:
        items.append((ref, dst, _C4, _C4, pairs))
        for source, target in pairs:
            for segment in _C4.segments:
                a = source * segment.stride + segment.offset
                b = target * segment.stride + segment.offset
                expected[b:b+segment.length] = channel.kv.objects[ref.key][a:a+segment.length].tobytes()
    tx.gather_batch(iter(items))
    if dst != expected:
        raise AssertionError("row or guard mismatch")
    return tx.stats()


class RowCacheTest(TestCase):
    def setUp(self):
        self.enterContext(direct_mock())
        self.enterContext(patch("hisparse_onload.row_cache.allocate_slab", side_effect=zeros))
        self.enterContext(patch.object(ops, "_quarantined", []))

    def test_segmented_partial_dedup_and_evict(self):
        link, tx, (a, b), release = cached(slots=3)
        batch = [(a, [(7, 1), (42, 3)]), (a, [(7, 2)])]
        stats = check(tx, link, batch)
        self.assertEqual(stats["pull_staged_bytes"], 1168)
        self.assertEqual(stats["row_requests"], 3)
        self.assertEqual(stats["row_unique"], 2)
        stats = check(tx, link, [(a, [(7, 5), (9, 0)]), (b, [(4, 7)])])
        self.assertEqual(stats["pull_staged_bytes"], 2336)
        self.assertEqual(stats["row_hits"], 1)
        self.assertEqual(stats["row_resident"], 3)
        self.assertEqual(stats["row_evictions"], 1)
        self.assertEqual(stats["row_partial_batches"], 1)
        stats = check(tx, link, [(a, [(7, 15)]), (b, [(4, 9)])])
        self.assertEqual(stats["row_full_hit_batches"], 1)
        self.assertEqual(stats["pull_staged_bytes"], 2336)
        self.assertEqual(stats["row_protected"], 2)
        self.assertEqual(link.counters["prepare"], 1)
        release()
        self.assertEqual(tx.stats()["row_resident"], 0)
        with self.assertRaises(PermissionError):
            check(tx, link, batch)
        tx.close_reads()

    def test_small_pool_tiles_and_delayed_admission(self):
        for hits in (1, 2):
            link, tx, (a, _), release = cached(slots=3, admission_hits=hits, reuse_window_bytes=0)
            batch = [(a, [(i, 8-i) for i in range(8)])]
            first = check(tx, link, batch)
            self.assertEqual(first["row_resident"], 3 if hits == 1 else 0)
            second = check(tx, link, batch)
            self.assertLessEqual(second["row_resident_slot_bytes"], 3*584)
            self.assertEqual(second["pull_staged_bytes"], (16-first["row_resident"]) * 584)
            release()
            tx.close_reads()

    def test_shared_scope_and_cancellation(self):
        link, tx, refs, release = cached(True)
        other = tx.retain_read_cache(refs[:1])
        rows = [(refs[0], [(5, 1)]), (refs[0], [(5, 3)])]
        check(tx, link, rows)
        tx.row_cache.wait_prefetch()
        self.assertNotIn("pull_fill_bytes", tx.stats())
        check(tx, link, rows)
        tx.row_cache.wait_prefetch()
        self.assertEqual(tx.stats()["pull_fill_bytes"], 584)
        release()
        self.assertEqual(tx.stats()["row_resident"], 1)
        counts = check(tx, link, [(refs[0], [(5, 1), (6, 7)])])
        self.assertEqual(counts["row_hits"], 1)
        self.assertEqual(counts["pull_gpu_bytes"], 5*584)
        self.assertEqual(counts["read_selected_bytes"], 6*584)
        other()
        self.assertEqual(tx.stats()["row_resident"], 0)
        tx.close_reads()

    def test_background_never_blocks_demand_and_release_waits(self):
        link, tx, refs, release = cached(True)
        begin, allow = Event(), Event()
        original = link.tx.read_rows

        def block(*args, **kwargs):
            begin.set()
            if not allow.wait(5):
                raise TimeoutError()
            return original(*args, **kwargs)

        rows = [(refs[0], [(1, 0)])]
        with patch.object(link.tx, "read_rows", side_effect=block), ThreadPoolExecutor(2) as pool:
            check(tx, link, rows)
            check(tx, link, rows)
            try:
                self.assertTrue(begin.wait(2))
                counts = pool.submit(check, tx, link, rows).result(timeout=2)
                self.assertEqual(counts["pull_gpu_bytes"], 3 * 584)
                pending = pool.submit(release)
                self.assertFalse(pending.done())
            finally:
                allow.set()
            pending.result(timeout=2)
        self.assertEqual(tx.stats()["row_resident"], 0)
        tx.close_reads()

    def test_unsafe_completion_quarantined(self):
        link, tx, refs, release = cached()
        link.fail = 1
        with self.assertRaises(ops.DrainError):
            check(tx, link, [(refs[0], [(1, 3)])])
        self.assertEqual(tx.stats()["row_resident"], 0)
        for fn in (release, tx.close_reads):
            with self.assertRaises(ops.DrainError):
                fn()
        self.assertFalse(link.counters["retire"])

    def test_no_transfer_on_bad_layout_or_destination(self):
        link, tx, refs, release = cached()
        with self.assertRaises(ValueError):
            check(tx, link, [(r, [(1, 3)]) for r in refs])
        with self.assertRaises(ValueError):
            src = RowLayout.linear(1, _C4.page_bytes)
            tx.gather_batch([(refs[0], bytearray(src.page_bytes), src, src, [(0, 0)])])
        self.assertNotIn("pull_staged_bytes", tx.stats())
        release()
        tx.close_reads()

    def test_hit_still_validates_local_authority_and_slab_exclusivity(self):
        link, tx, refs, release = cached()
        rows = [(refs[0], [(0, 1)])]
        check(tx, link, rows)
        with self.assertRaises(BufferError):
            PageTransfer(tx.store, read_policy=ReadPolicy("exact"), row_cache=settings(False))
        with self.assertRaises(BufferError):
            PageTransfer(tx.store, read_policy=ReadPolicy("exact")).gather_batch(
                [(refs[0], bytearray(_C4.page_bytes), _C4, _C4, [(2, 0)])])
        link.live = False
        with self.assertRaises(PermissionError):
            check(tx, link, rows)
        self.assertEqual(tx.stats()["pull_staged_bytes"], 584)
        release()
        tx.close_reads()

    def test_background_completion_while_second_miss_is_served(self):
        link, tx, refs, release = cached(True)
        rows = [(refs[0], [(1, 0)])]
        check(tx, link, rows)
        begin, proceed = Event(), Event()
        original = link.tx.read_rows
        def pause(*args, **kwargs):
            begin.set()
            if not proceed.wait(5):
                raise TimeoutError()
            return original(*args, **kwargs)
        with patch.object(link.tx, "read_rows", side_effect=pause):
            check(tx, link, rows)
            self.assertTrue(begin.wait(2))
            gather = link.tx.gather
            def finish_then_gather(*args, **kwargs):
                proceed.set()
                tx.row_cache.wait_prefetch()
                return gather(*args, **kwargs)
            with patch.object(link.tx, "gather", side_effect=finish_then_gather):
                check(tx, link, rows)
        tx.row_cache.wait_prefetch()
        self.assertEqual(tx.stats()["pull_fill_bytes"], 584)
        self.assertEqual(tx.stats()["row_resident"], 1)
        release()
        tx.close_reads()

    def test_owner_write_with_background_pull(self):
        from .test_owner_gather import DeviceGatherTests

        provider = DeviceGatherTests()
        self.addCleanup(provider.doCleanups)
        provider.setUp()
        provider.kv = PoolKV()
        ref = provider.exact(packed=True)
        link = Loopback(provider.kv, provider.owner, staging=None)
        provider.consumer._hisparse_pull = link.tx
        provider.consumer._hisparse_pull_foreground = False
        tx = PageTransfer(provider.consumer, read_policy=ReadPolicy("exact"), profile=True,
                          row_cache=settings(True, width=16))
        release = tx.retain_read_cache([ref])
        for _ in range(2):
            tx.gather_batch([provider.sparse_item(ref, [(2, 0), (9, 1)])])
            tx.row_cache.wait_prefetch()
        self.assertEqual(tx.stats()["pull_fill_bytes"], 32)
        self.assertEqual(provider.log.count("rpc"), 2)
        provider.dst.fill_(255)
        tx.gather_batch([provider.sparse_item(ref, [(9, 1), (5, 2)])])
        self.assertEqual(provider.log.count("rpc"), 3)
        self.assertEqual(provider.intervals[-1], (ref.key, 80, 16))
        self.assertEqual(bytes(provider.dst[16:48]), provider.payload[144:160] + provider.payload[80:96])
        tx.gather_batch([provider.sparse_item(ref, [(9, 0)])])
        self.assertEqual(provider.log.count("rpc"), 3)
        self.assertEqual(tx.stats()["row_full_hit_batches"], 1)
        release()
        tx.close_reads()

    def test_public_probe(self):
        for pattern in ("sticky", "burst", "spread"):
            with self.subTest(pattern=pattern):
                self._public_probe(pattern)

    def _public_probe(self, pattern):
        c4 = pattern != "sticky"
        trace = (dict(steps=40, warmup=20, objects=8, fanout=1, ranges=4, layout="c4", row_bytes=584)
                 if c4 else dict(steps=16, warmup=0, fanout=2, ranges=3))
        sdk = load_test_sdk()

        def provider(*, reader, owner, mode, profile, namespace, options):
            ds = sdk.HiSparseStore(owner, 4 << 20, namespace=namespace, integrity_mode="standard", profile=True)
            return Loopback(owner, ds, staging=zeros(65536) if mode == "staged" else None).tx

        def cpu_buffer(*args, **kwargs):
            return replace(probe.negotiate(*args, **kwargs), device="cpu")

        dest = probe._destination
        reports = {}
        for arm in ("packed-rows", "pull-host-rows", "pull-gpu-rows"):
            direct = arm == "pull-gpu-rows"
            kv = _PackedKV() if arm == "packed-rows" else PoolKV()
            kv.init = Mock()
            config = dict(window_bytes=4 << 20, local=dict(host="test", port=1), integrity_mode="standard",
                          row_cache=settings(direct, slots=96), packed_intervals=arm == "packed-rows")
            if c4:
                config["row_cache"]["slot_segments"] = [576, 8]
            if arm != "packed-rows":
                config.update(read_transport=dict(provider="test"))
            with patch.dict(sys.modules, {"yr.datasystem.hisparse": sdk,
                                          "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: kv)}), \
                    patch("hisparse_onload.providers._installed_factory", return_value=provider), \
                    patch.dict(os.environ, HISPARSE_READ_POLICY="3", HISPARSE_INTEGRITY_MODE="1"), \
                    patch("hisparse_onload.session.negotiate", side_effect=cpu_buffer), \
                    patch.object(probe, "_destination", side_effect=lambda _, size: dest("cpu", size)):
                reports[arm] = probe.run(config, mode="required" if direct else "staged", device="cuda",
                                         hybrid=direct, pattern=pattern, seed=917, **trace)
            self.assertFalse(kv.objects)
        summary = review(reports)
        self.assertEqual(len(summary["arms"]), 3)
        for name, report in reports.items():
            data = report["evidence"]["transfer"]
            if c4:
                self.assertEqual(data["row_planar_batches"], 40)
                if name != "pull-gpu-rows":
                    self.assertEqual(data["row_unique_hits"], 1216)
                    self.assertEqual(data["row_full_hit_batches"], 38 if pattern == "burst" else 0)
            else:
                self.assertGreater(data["row_hits"], 0, name)
                self.assertGreater(data["row_partial_batches"], 0, name)
