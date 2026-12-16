import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload import PageTransfer, RowLayout, DrainError, ops
from hisparse_onload.batch_groups import gather_scoped
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.testing import NativeKVFixture, fixture_store


class CacheOverlapTests(unittest.TestCase):
    def setUp(self):
        self.client = NativeKVFixture()
        self.store = fixture_store(64, client=self.client)
        self.cache = HostPageCache(64, pin_memory=False)
        self.addCleanup(self.cache.close)
        with patch.dict(os.environ, HISPARSE_SCOPED_READS="1", HISPARSE_CACHE_OVERLAP="1"):
            self.tx = PageTransfer(self.store, host_cache=self.cache, group_lookahead=False, admission_hits=1, profile=True)
        self.owners = [self.store.private_request() for _ in range(4)]
        self.refs = [owner.put("op", bytes([i + 1]) * 4) for i, owner in enumerate(self.owners)]
        for owner in self.owners:
            self.addCleanup(owner.close)
            self.addCleanup(self.cache.discard_scope, owner.store)
        self.layout = RowLayout.linear(4, 1)
        self.dst = bytearray([0] * 4)

    def reads(self):
        return [(self.tx.for_store(owner.store), str(i), (self.refs[i], self.dst, self.layout,
                self.layout, [(0, i)])) for i, owner in enumerate(self.owners)]

    def warm(self):
        for i in (1, 3):
            self.assertTrue(self.cache.admit(self.owners[i].store, self.refs[i], memoryview(bytes([i+1]) * 4)))

    def test_coalesces_interleaved_cold_pages_and_admits_in_original_scope(self):
        self.warm()
        with patch.object(self.client, "get_read_only_buffers", wraps=self.client.get_read_only_buffers) as get:
            gather_scoped(self.reads())
            self.assertEqual(self.dst, b"\x01\x02\x03\x04")
            self.dst[:] = bytes(4)
            gather_scoped(self.reads())
            get.assert_called_once_with([self.refs[0].key, self.refs[2].key])
        self.assertEqual(self.tx.stats()["cache_mixed_groups"], 1)
        self.assertEqual(self.tx.stats()["read_host_cache_pages"], 6)
        self.assertEqual(self.tx.stats()["read_pages"], 8)
        self.assertEqual(self.dst, b"\x01\x02\x03\x04")
        self.assertEqual(self.cache.stats()["active_leases"], 0)

    def test_overlapping_views_keep_last_writer(self):
        self.warm()
        reads = self.reads()
        reads[-1] = (*reads[-1][:2], (self.refs[-1], memoryview(self.dst)[1:], self.layout, self.layout, [(0, 1)]))
        gather_scoped(reads)
        self.assertEqual(self.dst, b"\x01\x02\x04\x00")
        self.assertEqual(self.tx.stats()["cache_ordered_groups"], 1)
        self.assertEqual(self.cache.stats()["active_leases"], 0)

    def test_corrupt_cold_read_releases_hit_guards(self):
        self.warm()
        self.client.objects[self.refs[2].key] = b"bad!"
        with self.assertRaisesRegex(ValueError, "checksum"):
            gather_scoped(self.reads())
        self.assertFalse(self.store.window_used)
        self.assertFalse(self.cache.stats()["active_leases"])

    def test_deferred_fence_drained_even_on_cold_error(self):
        for unknown in (True, False):
            with self.subTest(unknown=unknown):
                self._fence(unknown)

    def _fence(self, unknown):
        from hisparse_onload import cache_overlap

        timeline = []
        class FakeLoan:
            lease = SimpleNamespace(tensor=object())
            def release(self):
                timeline.append("release")
        class Ticket:
            copied_bytes = 2
            def wait(self):
                timeline.append("wait")
                if unknown:
                    raise DrainError("unknown")
        def submit(*args, **opts):
            timeline.append("hot")
            return Ticket()
        def fetch(*args):
            timeline.append("cold")
            raise ValueError("cold failed")
        fake = SimpleNamespace(is_cuda=True)
        reads = [(self.tx, rid, (ref, fake, src, target, pairs)) for _, rid, (ref, _, src, target, pairs) in self.reads()]
        found = [(None, False), (FakeLoan(), False)] * 2
        with patch.object(cache_overlap, "_independent", return_value=True), patch.object(ops, "_tensor", return_value=True), \
                patch.object(ops, "_quarantined", []) as held, patch.object(ops, "gather_cached_batch", side_effect=submit), \
                patch.object(self.tx, "_observe_cache", side_effect=found), patch.object(cache_overlap, "_fetch_cold", fetch):
            with self.assertRaises(DrainError if unknown else ValueError):
                gather_scoped(reads)
            self.assertEqual(timeline, ["hot", "cold", "wait"] + ([] if unknown else ["release", "release"]))
            self.assertEqual(bool(held), unknown)

    def test_replay_parallel_cache_and_scopes(self):
        from .replay_kv import ReplayKV, KVShape
        from .replay_workload import ReplaySpec, run_replay

        spec = ReplaySpec(requests=4, steps=6, context_rows=24, layers=2, topk=3, hot_rows=4,
                          pattern="controlled", miss_count=2)
        signatures = set()
        for enabled in ("0", "1"):
            with patch.dict(os.environ, HISPARSE_SCOPED_READS=enabled, HISPARSE_CACHE_OVERLAP=enabled,
                            HISPARSE_PROFILE="1"):
                store = fixture_store(65536)
                backend = ReplayKV(KVShape(4, 1, 2), context_rows=24, layers=2, hot_rows=4, store=store,
                                   io_workers=2, cache_bytes=65536, group_lookahead=False, admission_hits=1)
            try:
                report = run_replay(spec, backend, max_active=4, batch_size=4)
            finally:
                backend.close()
            stats = backend.stats()
            self.assertEqual(stats["verified_attention_outputs"], 48)
            self.assertEqual(stats["sdk_current_window_bytes"], 0)
            signatures.add((report["trace_id"], report["batch_schedule_id"], stats["selected_onload_bytes"]))
            if enabled == "1":
                self.assertGreater(stats["transfer"]["read_scoped_batches"], 0)
        self.assertEqual(len(signatures), 1)
