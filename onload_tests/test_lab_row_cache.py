from collections import OrderedDict
import random
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import torch

from hisparse_onload import PageTransfer
from hisparse_onload.lab_local import HostConsumer
from hisparse_onload.lab_ranges import C4, DirectGather
from hisparse_onload.lab_row_cache import C4RowCache
from .lab_staged import _check_direct, _options, arguments, ProbeError
from .test_lab_pipeline import Delayed
from .test_lab_ranges import _local_session, _store


class _Mapped(HostConsumer):
    mapped = True


class _MappedDelayed(Delayed):
    mapped = True


class RowCacheTests(TestCase):
    def _new(self, slots=4, *, mode="read", hits=1, mapped=False, pipeline="sync", direct=False,
             policy="segmented", count=2):
        store = _store()
        self.tx = PageTransfer(store, profile=True)
        self.session = _local_session(None, store, mode)
        self.pages, self.raw = [], {}
        for i in range(count):
            owner = store.private_request()
            self.addCleanup(owner.close)
            payload = random.Random(i).randbytes(C4.page_bytes)
            ref = owner.store.put("c4", payload)
            self.pages.append(SimpleNamespace(owner=owner, transfer=self.tx.for_store(owner.store), ref=ref, users=1))
            self.raw[ref] = torch.tensor(list(payload), dtype=torch.uint8)
        if pipeline != "sync":
            first, second = _MappedDelayed(), _MappedDelayed()
        else:
            first, second = (_Mapped() if mapped else HostConsumer()), None
        self.gather = DirectGather(store, self.session, first, "exact", pipeline=pipeline, second=second, tile_pages=1,
                                   row_cache_bytes=slots * 584, admission_hits=hits,
                                   row_cache_policy=policy, direct_fill=direct)
        self.addCleanup(self.gather.close)
        self.gather.prepare(self.pages)
        self.dst = torch.zeros(2 * C4.page_bytes, dtype=torch.uint8)
        self.cache = self.gather.row_cache

    def _read(self, actions, drain=True):
        self.dst.fill_(253)
        expected = self.dst.clone()
        reads = []
        for i, pairs in actions:
            page = self.pages[i]
            for row, target in pairs:
                block, slot = divmod(target, 64)
                for start, n in ((0, 576), (36864, 8)):
                    src = start + n * row
                    dst = block * C4.page_bytes + start + n * slot
                    expected[dst:dst+n] = self.raw[page.ref][src:src+n]
            reads.append((page.transfer, None, (page.ref, self.dst, C4, C4, pairs)))
        self.gather.gather(reads, stream=None)
        if drain:
            self.gather.drain()
            self.assertTrue(torch.equal(self.dst, expected))
        return expected

    def test_fanout_partial_and_all_hits(self):
        for mode in ("read", "write"):
            with self.subTest(mode=mode):
                self._new(6, mode=mode)
                self._read([(0, [(63, 1), (0, 7), (0, 8)]), (1, [(0, 12)])])
                self.assertEqual(self.session.stats()["direct_bytes"], 3 * 584)
                self._read([(0, [(0, 5), (2, 25), (63, 66)]), (1, [(0, 8)])])
                after = self.session.stats()
                self.assertEqual(after["direct_bytes"], 4 * 584)
                for i in range(3):
                    self._read([(0, [(0, 2+i), (2, 56+i), (63, 66+i)]), (1, [(0, 8)])])
                self.assertEqual(self.session.stats(), after)
                self.assertEqual(self.tx.stats()["row_cache_hits"], 15)
                self.assertEqual(self.tx.stats()["row_cache_full_batches"], 3)
                self.assertEqual(self.tx.stats()["read_selected_bytes"], 20 * 584)
                self.assertEqual(self.cache.snapshot()["rows"], 4)

    def test_retire_and_refuse_invalid(self):
        self._new(2)
        self._read([(0, [(1, 1)])])
        first = self.pages[0]
        first.users = 2
        self.gather.retire(first)
        self._read([(0, [(1, 2)])])
        self.assertEqual(self.session.stats()["direct_transfers"], 1)
        with self.assertRaises(ValueError):
            self._read([(0, [(1, 3)]), (1, [(2, 3)])])
        first.users = 1
        self.gather.retire(first)
        self.assertEqual(self.cache.snapshot()["rows"], 0)
        with self.assertRaises(ValueError):
            self._read([(0, [(1, 3)])])
        self._read([(1, [(1, 3)])])
        self.assertEqual(self.session.stats()["direct_transfers"], 2)

    def test_admission_and_scan_resistance(self):
        self._new(4, hits=2)
        self._read([(0, [(0, 2), (0, 4)])])
        self.assertEqual(self.cache.snapshot()["rows"], 0)
        self._read([(0, [(0, 2)])])
        self._read([(0, [(0, 2)])])
        for _ in range(2):
            self._read([(1, [(i, i) for i in range(7)])])
        n = self.session.stats()["direct_bytes"]
        self._read([(0, [(0, 3)])])
        self.assertEqual(self.session.stats()["direct_bytes"], n)
        self.assertEqual(self.cache.snapshot()["peak_rows"], 4)

    def test_mapped_direct_fill_and_fragmentation(self):
        self._new(4, mapped=True, direct=True)
        self._read([(0, [(1, 1), (2, 2), (9, 77)])])
        self.assertEqual(self.tx.stats()["row_cache_direct_rows"], 3)
        self._read([(0, [(9, 0), (1, 28)])])
        self._read([(1, [(1, 2), (2, 13)])])
        self.assertEqual(self.tx.stats()["row_cache_hit_copy_bytes"], 0)
        self.assertEqual(self.tx.stats()["row_cache_fill_copy_bytes"], 2 * 584)
        self._read([(1, [(1, 2), (2, 13)])])
        self.assertEqual(self.session.stats()["direct_bytes"], 5 * 584)

    def test_cached_plan_rechecks_destinations_and_evicted_rows(self):
        self._new(2, mapped=True, direct=True, policy="lru")
        for i in range(4):
            self._read([(0, [(0, i), (63, 64+i)])])
        self._read([(1, [(1, 1), (2, 7)])])
        self._read([(0, [(0, 0), (63, 63)])])
        self.assertEqual(self.session.stats()["direct_bytes"], 6 * 584)
        if isinstance(self.cache, C4RowCache):
            self.assertFalse(self.cache.templates)

    def test_inflight_holds_prevent_eviction(self):
        self._new(1, mapped=True, direct=True, pipeline="tiled")
        expected = self._read([(0, [(1, 3)]), (1, [(2, 5)])], drain=False)
        self.assertEqual(self.cache.snapshot()["held_rows"], 1)
        self.assertEqual(self.cache.snapshot()["inserted"], 1)
        self.gather.drain()
        self.assertTrue(torch.equal(self.dst, expected))
        self.assertFalse(self.cache.snapshot()["held_rows"])
        self._read([(0, [(1, 3)])])
        self.assertEqual(self.session.stats()["direct_transfers"], 2)

    def test_failed_fill_does_not_publish_rows_or_expose_evicted_bytes(self):
        self._new(1, mapped=True, direct=True)
        self._read([(0, [(1, 1)])])
        with patch.object(self.session, "transfer", side_effect=OSError("rejected")):
            with self.assertRaises(OSError):
                self._read([(1, [(1, 2)])])
        self.assertEqual(self.cache.snapshot()["rows"], 0)
        self._read([(0, [(1, 1)])])
        self._read([(1, [(1, 2)])])
        self.assertEqual(self.session.stats()["direct_transfers"], 3)

    @patch.dict("os.environ", HISPARSE_LAB_ROW_ENGINE="python")
    def test_partial_publication_blocks_reuse_until_close(self):
        class FailSecondInsert(OrderedDict):
            def __setitem__(self, key, value):
                if len(self) == 1:
                    raise MemoryError("queue insertion failed")
                super().__setitem__(key, value)

        for mapped in (False, True):
            with self.subTest(mapped=mapped):
                self._new(2, mapped=mapped, direct=mapped, policy="lru")
                self.cache.queues = FailSecondInsert(), self.cache.queues[1]
                with self.assertRaises(MemoryError):
                    self._read([(0, [(0, 0), (1, 1)])])
                self.assertFalse(self.session.active)
                self.assertFalse(self.cache.free)
                before = self.session.stats()
                for page, row in ((1, 2), (0, 0)):
                    with self.assertRaisesRegex(RuntimeError, "incomplete row cache publication"):
                        self._read([(page, [(row, 0)])])
                self.assertEqual(self.session.stats(), before)
                self.gather.close()
                state = self.cache.snapshot()
                self.assertEqual((state["rows"], state["pages"], state["held_rows"]), (0, 0, 0))

    def test_options_and_all_hot_evidence(self):
        with self.assertRaises(ValueError):
            C4RowCache(4096, 3504, 2, mapped=False)
        with self.assertRaises(ValueError):
            C4RowCache(4096, 584, 1, mapped=False, direct_fill=True)
        flags = ["--lab-root", ".", "--vllm-root", ".", "--out", ".", "--row-cache-bytes", "584"]
        with self.assertRaises(ProbeError):
            _options(arguments(flags + ["--arm", "exact"]))
        with self.assertRaises(ProbeError):
            _options(arguments(flags + ["--arm", "local-direct", "--window-bytes", "4194304",
                                       "--direct-policy", "adaptive"]))
        record = dict(row_cache_hits=2, read_selected_bytes=1168, row_cache_tiles=1, row_cache_full_tiles=1)
        _check_direct("urma-read", record, "exact")
        for name in ("direct_bytes", "direct_metadata_hits", "direct_control_calls", "direct_wr_count",
                     "direct_cqe_count", "read_native_calls", "row_cache_misses"):
            with self.assertRaises(ProbeError):
                _check_direct("urma-read", dict(record, **{name: 1}), "exact")

    def test_cold_and_hot_match_random_destinations(self):
        for mapped in (True, False):
            self._new(9, mapped=mapped, direct=mapped)
            rng = random.Random(42)
            for i in range(48):
                keys = rng.choices(range(10), k=6)
                dest = rng.sample(range(128), 6)
                self._read([(i % 2, list(zip(keys, dest)))])
                self.assertLessEqual(self.cache.snapshot()["rows"], 9)
