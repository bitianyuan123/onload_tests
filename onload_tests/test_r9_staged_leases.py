import os
from concurrent.futures import ThreadPoolExecutor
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

    def transfer(self, cap=96, reserve=32, mode="page", *, cleanup=True, **args):
        flags = dict(HISPARSE_STAGED_LEASE_BYTES=str(cap), HISPARSE_STAGED_LEASE_RESERVE_BYTES=str(reserve),
                     HISPARSE_STAGED_ACQUIRE_PAGES="6", HISPARSE_STAGED_SUBMIT_PAGES="2",
                     HISPARSE_SCOPED_READS="1", HISPARSE_STAGED_CACHE_BYTES="0",
                     HISPARSE_STAGED_RANGE_CACHE_BYTES="0", HISPARSE_BATCH_ACQUIRE="1")
        flags.update(args)
        with patch.dict(os.environ, flags):
            tx = PageTransfer(self.store, read_policy=ReadPolicy(mode), profile=True)
        if cleanup:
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

    def test_oversized_batch_reserve_does_not_disable_later_retention(self):
        ref = self.owners[0].put("full", bytes(range(self.store.window_bytes)))
        self.gather([0])
        tx, _, item = self.read(0)
        tx.gather(ref, *item[1:])
        self.assertEqual(self.store.window_used, 0)
        self.gather([0, 1, 2])
        self.gather([0, 1, 2])
        self.assertEqual(self.store.window_used, 96)
        self.assertEqual(tx.stats()["read_staged_cache_full_hit_batches"], 1)

    def test_unknown_release_stays_charged_and_blocks_discard_and_new_reads(self):
        tx = self.transfer(cleanup=False)
        self.gather([0, 1], tx=tx)
        scoped, _, item = self.read(0, tx=tx)
        old = next(iter(tx.lease_cache.pages.values())).lease
        started, done = Event(), Event()

        def unconfirmed():
            started.set()
            self.assertTrue(done.wait(5))
            return False

        with patch.object(bridge, "_quarantined", []) as held, patch.object(
                old, "release", side_effect=unconfirmed) as release, ThreadPoolExecutor(1) as pool:
            pending = pool.submit(scoped.discard_host_cache)
            try:
                self.assertTrue(started.wait(5))
                self.assertEqual(tx.stats()["read_staged_cache_releasing_bytes"], 32)
                self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 64)
            finally:
                done.set()
            with self.assertRaises(DrainError):
                pending.result(5)
            with self.assertRaises(DrainError):
                self.gather([1], tx=tx)
            with self.assertRaises(DrainError):
                scoped.discard_ref(item[0], lambda _: self.fail("unconfirmed lease was discarded"))
            with self.assertRaises(DrainError):
                scoped.write("new", b"X", self.rows, self.rows, [(0, 1)], 32, base_ref=item[0])
            for retry in (tx.clear_staged_cache, tx.trim_read_leases, scoped.discard_host_cache):
                with self.assertRaises(DrainError):
                    retry()
            self.assertEqual(held, [old])
            release.assert_called_once_with()
            self.assertEqual(tx.stats()["read_staged_cache_quarantined_bytes"], 32)
            self.assertEqual(tx.stats()["read_staged_cache_releasing_bytes"], 0)
            self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 32)
            self.assertEqual(self.store.window_used, 32)
        old.release()

    def test_failed_eviction_does_not_publish_or_leak_replacements(self):
        tx = self.transfer(cap=32, cleanup=False)
        self.gather([0], tx=tx)
        old = next(iter(tx.lease_cache.pages.values())).lease
        with patch.object(bridge, "_quarantined", []) as held, patch.object(
                old, "release", side_effect=RuntimeError("unconfirmed")) as release:
            with self.assertRaises(DrainError):
                self.gather([1, 2], tx=tx)
            self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 32)
            self.assertFalse(tx.stats()["read_staged_cache_entries"])
            self.assertEqual(self.store.window_used, 32)
            with self.assertRaises(DrainError):
                tx.clear_staged_cache()
            self.assertEqual(held, [old])
            release.assert_called_once_with()
        old.release()

    def test_failed_final_borrow_and_bypass_cannot_be_released_twice(self):
        for cap in (32, 16):
            with self.subTest(cap=cap):
                tx = self.transfer(cap=cap, cleanup=False)
                scoped, _, item = self.read(0, tx=tx)
                loans, _ = acquire_staged(scoped, [item], ())
                loan = loans[0]
                raw = loan.entry.lease if cap == 32 else loan.lease
                tx.clear_staged_cache()
                with patch.object(bridge, "_quarantined", []), patch.object(
                        raw, "release", side_effect=RuntimeError("unconfirmed")) as release:
                    with self.assertRaises(DrainError):
                        tx._release_read(loan)
                    loan.release()
                    with self.assertRaises(DrainError):
                        tx.clear_staged_cache()
                    release.assert_called_once_with()
                    self.assertEqual(tx.stats()["read_staged_cache_used_bytes"], 32)
                    self.assertEqual(tx.stats()["read_staged_cache_quarantined_bytes"], 32)
                    self.assertEqual(self.store.window_used, 32)
                raw.release()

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

    def test_cow_copies_directly_from_a_pinned_base_during_clear(self):
        self.gather([0, 1, 2])
        tx, _, item = self.read(0)
        begin = tx.store.begin_write

        def clear_then_begin(op_id, size):
            tx.clear_staged_cache()
            self.assertEqual(tx.store.window_used, size)
            with self.assertRaises(BufferError):
                self.owners[0].discard(item[0])
            return begin(op_id, size)

        with patch.object(tx.store, "begin_write", side_effect=clear_then_begin), patch.object(
                tx.store, "acquire_read", side_effect=AssertionError("base fetched again")):
            new = tx.write("new", b"X", self.rows, self.rows, [(0, 12)], 32, base_ref=item[0])
        self.assertEqual(tx.stats()["write_lease_base_pages"], 1)
        self.assertEqual(tx.stats()["write_lease_base_bytes"], 32)
        self.assertEqual(self.store.window_used, 0)
        with tx.store.acquire_read(new) as lease:
            self.assertEqual(bytes(lease.view), bytes(range(12)) + b"X" + bytes(range(13, 32)))
        with tx.store.acquire_read(item[0]) as lease:
            self.assertEqual(bytes(lease.view), bytes(range(32)))

    def test_cow_failed_write_aborts_output_and_releases_borrow(self):
        self.gather([0])
        tx, _, item = self.read(0)
        with patch.object(bridge, "write_blocks", side_effect=ValueError("invalid rows")):
            with self.assertRaisesRegex(ValueError, "invalid rows"):
                tx.write("new", b"X", self.rows, self.rows, [(0, 12)], 32, base_ref=item[0])
        self.assertIsNone(tx.store.query_commit("new"))
        self.assertEqual(tx.store.window_used, 32)
        self.assertEqual(tx.trim_read_leases(), 0)
        self.assertEqual(self.store.window_used, 0)

    def test_cow_window_exhaustion_retries_and_only_releases_its_own_read(self):
        self.gather([0])
        tx, _, item = self.read(0)
        blocker = self.store.begin_write("other", 96)
        try:
            with patch.object(tx.store, "acquire_read", side_effect=AssertionError("base fetched again")):
                fresh = tx.write("new", b"X", self.rows, self.rows, [(0, 12)], 32, base_ref=item[0])
            self.assertEqual(tx.stats().get("write_lease_base_pages", 0), 0)
            self.assertEqual(tx.store.window_used, 96)
        finally:
            self.store.abort(blocker)
        self.assertEqual(tx.store.window_used, 0)
        with tx.store.acquire_read(fresh) as lease:
            self.assertEqual(bytes(lease.view), bytes(range(12)) + b"X" + bytes(range(13, 32)))

    def test_cow_non_window_error_propagates_without_retry(self):
        self.gather([0])
        tx, _, item = self.read(0)
        with patch.object(tx.store, "begin_write", side_effect=BufferError("conflict")) as begin:
            with self.assertRaisesRegex(BufferError, "conflict"):
                tx.write("new", b"X", self.rows, self.rows, [(0, 12)], 32, base_ref=item[0])
        self.assertEqual(begin.call_count, 1)
        self.assertEqual(tx.trim_read_leases(), 0)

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
                     dict(HISPARSE_STAGED_CACHE_BYTES="64"), dict(HISPARSE_STAGED_RANGE_CACHE_BYTES="64"),
                     dict(HISPARSE_BATCH_ACQUIRE="0")):
            with self.assertRaises(ValueError):
                self.transfer(**args)
        with self.assertRaises(ValueError):
            self.tx.trim_read_leases(-1)

    def test_residency_policies(self):
        def build(**changes):
            values = dict(HISPARSE_STAGED_LEASE_BYTES=4096, HISPARSE_STAGED_LEASE_RESERVE_BYTES=1024,
                          HISPARSE_STAGED_CACHE_ADMISSION_HITS=2)
            values.update(changes)
            return residency_matrix.plan("smoke", arms=("staged",), policies={"staged": dict(env=values)})

        build()
        for bad in (dict(HISPARSE_STAGED_CACHE_BYTES=4096), dict(HISPARSE_STAGED_LEASE_BYTES=0),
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
                            HISPARSE_READ_POLICY="page", HISPARSE_STAGED_LEASE_BYTES=str(budget),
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
