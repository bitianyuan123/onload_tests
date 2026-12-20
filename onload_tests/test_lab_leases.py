import os
from threading import Event, Thread
import unittest
from unittest.mock import patch

from hisparse_onload import DrainError, PageTransfer, ReadPolicy, RowLayout, bridge
from hisparse_onload.batch_groups import gather_scoped
from hisparse_onload.sparse_reads import acquire_staged

from . import residency_matrix
from .test_exact_reads import Packed, sdk


class LeaseTests(unittest.TestCase):
    def setUp(self):
        self.kv = Packed()
        self.store = sdk.HiSparseStore(self.kv, 128, profile=True)
        self.owners = [self.store.private_request() for _ in range(6)]
        self.refs = [req.put("page", bytes(range(32*i, 32*i+32))) for i, req in enumerate(self.owners)]
        for owner in self.owners:
            self.addCleanup(owner.close)
        self.rows = RowLayout.linear(32, 1)
        self.dst = bytearray(16)
        self.tx = self.transfer()

    def transfer(self, cap=96, reserve=32, mode="page", **args):
        flags = dict(HISPARSE_LAB_LEASE_BYTES=str(cap), HISPARSE_LAB_LEASE_RESERVE_BYTES=str(reserve),
                     HISPARSE_STAGED_ACQUIRE_PAGES="6", HISPARSE_STAGED_SUBMIT_PAGES="2",
                     HISPARSE_SCOPED_READS="1", HISPARSE_STAGED_CACHE_BYTES="0",
                     HISPARSE_LAB_RANGE_CACHE_BYTES="0", HISPARSE_BATCH_ACQUIRE="1")
        flags.update(args)
        with patch.dict(os.environ, flags):
            tx = PageTransfer(self.store, read_policy=ReadPolicy(mode), profile=True)
        self.addCleanup(tx.clear_staged_cache)
        return tx

    def read(self, index, row=1, tx=None):
        owner = self.owners[index]
        transfer = (tx or self.tx).for_store(owner.store)
        item = (self.refs[index], self.dst, self.rows, self.rows, [(row, index)])
        return transfer, None, item

    def gather(self, indices, row=1, tx=None):
        gather_scoped([self.read(i, row, tx) for i in indices])
        for i in indices:
            self.assertEqual(self.dst[i], i * 32 + row)

    def test_new_rows_share_verified_source_and_cold_pages_batch_across_hits(self):
        with patch.object(self.store._reader, "get_read_only_buffers",
                          wraps=self.store._reader.get_read_only_buffers) as get:
            self.gather([0])
            self.gather([1, 0, 2], 7)
            self.gather([0, 2, 1], 31)
            self.assertEqual(get.call_count, 2)
            self.assertEqual(get.call_args.args[0], [self.refs[i].key for i in (1, 2)])
        stats = self.tx.stats()
        self.assertEqual(stats["read_staged_cache_hits"], 4)
        self.assertEqual(stats["read_staged_cache_batches"], 3)
        self.assertEqual(stats["read_staged_cache_full_hit_batches"], 1)
        self.assertEqual(self.store.window_used, 96)
        self.assertEqual(self.store.profile_snapshot()["read_verified_bytes"], 96)
        self.assertEqual(self.tx.trim_read_leases(32), 32)
        self.assertEqual(self.store.window_used, 32)
        self.tx.clear_staged_cache()
        self.assertEqual(self.store.window_used, 0)

    def test_eviction_reserve_and_window_splits(self):
        self.gather([0, 1, 2])
        self.gather([3, 4, 5])
        self.assertGreater(self.tx.stats()["read_staged_cache_pressure_events"], 0)
        self.gather([0, 1, 2, 3, 4, 5])
        self.assertGreater(self.tx.stats()["read_scoped_window_splits"], 0)
        self.assertLessEqual(self.store.window_used, 96)
        self.assertLessEqual(self.store.peak_window_bytes, 128)
        self.tx.clear_staged_cache()
        transfer = self.transfer(cap=2**20, reserve=64)
        self.gather([0, 1, 2], tx=transfer)
        self.assertEqual(self.store.window_used, 64)
        self.assertEqual(transfer.stats()["read_staged_cache_peak_bytes"], 64)
        self.gather([0, 1, 2], tx=transfer)

    def test_admission_requires_distinct_batches_and_entries_are_bounded(self):
        tx = self.transfer(HISPARSE_STAGED_CACHE_ADMISSION_HITS="2", HISPARSE_STAGED_CACHE_ENTRIES="1")
        self.gather([0, 0], tx=tx)
        self.assertEqual(self.store.window_used, 0)
        self.gather([0], tx=tx)
        self.assertEqual(self.store.window_used, 32)
        self.gather([1], tx=tx)
        self.gather([1], tx=tx)
        self.assertEqual(self.store.window_used, 32)
        self.assertEqual(tx.stats()["read_staged_cache_evictions"], 1)
        self.assertEqual(tx.stats()["read_staged_cache_deferred_bytes"], 64)

    def test_clear_during_access_only_releases_on_last_completion(self):
        self.gather([1, 2])
        tx, _, item = self.read(1)
        views, _ = acquire_staged(tx, [item, item], ())
        tx.discard_host_cache()
        self.assertEqual(self.store.window_used, 64)
        self.assertEqual(self.tx.stats()["read_staged_cache_retired_entries"], 1)
        self.assertEqual(self.tx.trim_read_leases(), 32)
        with self.assertRaises(BufferError):
            self.owners[1].close()
        views[0].release()
        views[0].release()
        self.assertEqual(views[1].view[10], 42)
        views[1].release()
        self.assertEqual(self.store.window_used, 0)
        self.owners[1].close()
        with self.assertRaises(ValueError):
            tx.gather(*item)

    def test_discard_detaches_pin_before_deleting_private_object(self):
        self.gather([1, 2])
        tx, _, item = self.read(1)
        tx.discard_ref(item[0], tx.store.discard)
        self.assertEqual(self.store.window_used, 32)
        with self.assertRaises(KeyError):
            tx.gather(*item)
        self.gather([2], 15)

    def test_purge_does_not_rejoin_stale_sdk_group(self):
        ref = self.store.put("public", bytes(range(32)))
        item = (ref, self.dst, self.rows, self.rows, [(1, 0)])
        self.tx.gather(*item)
        self.store.purge_offline(["public"])
        with self.assertRaises(KeyError):
            self.tx.gather(*item)
        self.assertEqual(self.store.window_used, 0)

    def test_private_scope_and_foreign_window_never_share(self):
        self.gather([0])
        tx, _, item = self.read(1)
        with self.assertRaises(ValueError):
            tx.gather(self.refs[0], *item[1:])
        with self.assertRaises(ValueError):
            self.tx.for_store(sdk.HiSparseStore(Packed(), 128))

    def test_failed_cold_batch_preserves_only_the_old_verified_pin(self):
        self.gather([0])
        self.kv.objects[self.refs[1].key] = bytes(32)
        with self.assertRaises(ValueError):
            self.gather([0, 2, 1])
        self.assertEqual(self.store.window_used, 32)
        self.gather([0], 3)
        self.assertEqual(self.tx.stats()["read_staged_cache_hits"], 1)

    def test_late_load_cannot_resurrect_after_cancellation(self):
        ready, finish = Event(), Event()
        get = self.store._reader.get_read_only_buffers
        errors = []

        def blocked(keys):
            ready.set()
            if not finish.wait(5):
                raise TimeoutError
            return get(keys)

        def run():
            try:
                self.gather([1, 2])
            except BaseException as exc:
                errors.append(exc)

        with patch.object(self.store._reader, "get_read_only_buffers", side_effect=blocked):
            task = Thread(target=run)
            task.start()
            try:
                self.assertTrue(ready.wait(5))
                self.tx.clear_staged_cache()
                with self.assertRaises(BufferError):
                    self.owners[1].close()
            finally:
                finish.set()
                task.join(5)
            self.assertFalse(task.is_alive())
        self.assertFalse(errors)
        self.assertEqual(self.store.window_used, 0)

    def test_unknown_copy_retains_source_even_during_cleanup(self):
        for preload in (False, True):
            if preload:
                self.gather([0])
            with patch.object(bridge, "_quarantined", []) as held, patch.object(
                    bridge, "gather_rows", side_effect=DrainError("unknown")):
                with self.assertRaises(DrainError):
                    self.gather([0])
                self.tx.clear_staged_cache()
                self.assertEqual(self.store.window_used, 32)
                self.assertEqual(len(held), 1)
                held[0].release()
                self.assertEqual(self.store.window_used, 0)

    def test_conflicting_tuning_rejected(self):
        for args in (dict(mode="exact"), dict(reserve=128), dict(cap=-1),
                     dict(HISPARSE_STAGED_CACHE_BYTES="64"), dict(HISPARSE_LAB_RANGE_CACHE_BYTES="64"),
                     dict(HISPARSE_BATCH_ACQUIRE="0")):
            with self.assertRaises(ValueError):
                self.transfer(**args)
        with self.assertRaises(ValueError):
            self.tx.trim_read_leases(-1)

    def test_residency_policies(self):
        def build(**changes):
            values = dict(HISPARSE_LAB_LEASE_BYTES=4096, HISPARSE_LAB_LEASE_RESERVE_BYTES=1024,
                          HISPARSE_STAGED_CACHE_ADMISSION_HITS=2)
            values.update(changes)
            return residency_matrix.plan("smoke", arms=("staged",), policies={"staged": dict(env=values)})

        build()
        for bad in (dict(HISPARSE_STAGED_CACHE_BYTES=4096), dict(HISPARSE_LAB_LEASE_BYTES=0),
                    dict(HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1)):
            with self.assertRaises(ValueError):
                build(**bad)

    def test_decode_with_concurrent_writes_and_private_cleanup(self):
        from .replay_kv import KVShape, ReplayKV
        from .replay_workload import ReplaySpec, run_replay

        spec = ReplaySpec(requests=4, steps=8, context_rows=32, layers=2, topk=4, hot_rows=8,
                          pattern="controlled", miss_count=2)
        results = []
        for budget in (0, 4096):
            store = sdk.HiSparseStore(Packed(), 65536, profile=True)
            with patch.dict(os.environ, HISPARSE_SCOPED_READS="1", HISPARSE_BATCH_ACQUIRE="1",
                            HISPARSE_READ_POLICY="page", HISPARSE_LAB_LEASE_BYTES=str(budget),
                            HISPARSE_STAGED_CACHE_BYTES="0", HISPARSE_STAGED_ACQUIRE_PAGES="28",
                            HISPARSE_STAGED_SUBMIT_PAGES="2"):
                data = ReplayKV(KVShape(8, 1, 4, layout="split-kv"), context_rows=32, layers=2,
                                hot_rows=8, store=store, io_workers=1)
                try:
                    report = run_replay(spec, data, max_active=4, batch_size=4)
                finally:
                    data.close()
            stats = data.stats()
            self.assertEqual(stats["verified_attention_outputs"], 64)
            self.assertEqual(store.window_used, 0)
            results.append((report["trace_id"], report["batch_schedule_id"], stats["selected_onload_bytes"]))
            if budget:
                self.assertGreater(stats["transfer"]["read_staged_cache_hits"], 0)
                self.assertEqual(stats["transfer"]["read_staged_cache_used_bytes"], 0)
        self.assertEqual(*results)
