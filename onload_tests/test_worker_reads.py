from concurrent.futures import ThreadPoolExecutor
import os
from threading import Event
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import bridge
from hisparse_onload.testing import load_test_sdk
from . import read_replay, residency_matrix
from .test_packed_interval_probe import _PackedClient


class _Worker(_PackedClient):
    packed_intervals = True
    ack = True

    def __init__(self):
        super().__init__()
        self.log = []

    def supports_exact_packed_intervals(self):
        return True

    def supports_worker_read(self):
        return True

    def prepare_worker_intervals(self, keys):
        self.log.append(("prepare", keys))

    def read_worker_intervals(self, requests):
        self.log.append(("read", requests))
        result = super().read_intervals(requests)
        result.worker_read = self.ack
        return result

    def read_intervals(self, requests):
        raise AssertionError("ordinary Get")

    def release_worker_intervals(self, keys):
        self.log.append(("release", keys))

    def delete(self, keys):
        self.log.append(("delete", keys))
        return super().delete(keys)


class WorkerReads(TestCase):
    def setUp(self):
        self.client = _Worker()
        self.open = load_test_sdk().HiSparseStore
        self.store = self.open(self.client, 8192, integrity_mode="standard", worker_read={"max_bytes": 16})
        self.a = self.store.put("first", b"0123456789abcdef")
        self.b = self.store.put("second", b"abcdefghijklmnop")
        self.client.pages.clear()

    def test_intervals_singleton_full_and_budget(self):
        s = self.store
        (lease,), stats = s.acquire_sparse_reads([(self.a, [(12, 1), (0, 2)])])
        self.assertEqual(bytes(lease.view), b"01c")
        self.assertEqual(stats["exact_bytes"], 3)
        lease.release()
        all_a = s.acquire_read(self.a)
        (lease,), _ = s.acquire_sparse_reads([(self.b, [(7, 1)])])
        self.assertEqual(bytes(lease.view), b"h")
        self.assertEqual(bytes(all_a.view), b"0123456789abcdef")
        all_a.release()
        lease.release()
        self.assertEqual(self.client.log[2], ("release", [self.a.key]))
        self.assertEqual(self.client.log[3], ("read", [(self.b.key, 7, 1)]))
        self.assertFalse(self.client.pages)
        s.release_worker_reads()
        s.release_worker_reads()
        snap = s.worker_read_stats()
        self.assertEqual((snap["live_bytes"], snap["evictions"], snap["peak_bytes"]), (0, 1, 16))
        self.assertEqual((snap["first_touches"], snap["confirmed"], snap["data_bytes"]), (2, 3, 20))
        read_replay.validate_worker_stats(s.profile_snapshot(), {"HISPARSE_WORKER_READ": 1}, 3)

    def test_shared_inventory_and_delete_after_retirement(self):
        a, b = self.store.private_request(), self.store.private_request()
        x, y = a.put("x", b"abcd"), b.put("y", b"efgh")
        leases, _ = self.store.acquire_scoped_sparse_reads([(a.store, x, [(1, 1)]), (b.store, y, [(1, 1)])])
        self.assertEqual([bytes(l.view) for l in leases], [b"b", b"f"])
        for lease in leases:
            lease.release()
        self.assertEqual(self.store.worker_read_stats()["live_keys"], 2)
        a.discard(x)
        i = self.client.log.index(("release", [x.key]))
        self.assertTrue(any(op == "delete" and x.key in keys for op, keys in self.client.log[i + 1:]))
        self.assertEqual(self.store.worker_read_stats()["live_keys"], 1)
        a.close()
        b.close()
        self.assertEqual(self.store.worker_read_stats()["live_keys"], 0)

    def test_release_failure_blocks_delete_and_new_read_until_retry(self):
        s = self.store
        self.client.ack = False
        with self.assertRaisesRegex(RuntimeError, "confirmation"):
            s.acquire_read(self.a)
        with patch.object(self.client, "release_worker_intervals", side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                s._delete_known([self.a.key])
        self.assertIn(self.a.key, self.client.objects)
        self.assertEqual(s.worker_read_stats()["retiring"], 1)
        with self.assertRaisesRegex(RuntimeError, "pending retirement"):
            s.acquire_read(self.a)
        s.release_worker_reads()
        self.assertEqual(s.worker_read_stats()["live_keys"], 0)

    def test_active_read_not_evictable_or_releasable(self):
        enter, unblock = Event(), Event()
        read = self.client.read_worker_intervals

        def block(requests):
            enter.set()
            self.assertTrue(unblock.wait(5))
            return read(requests)

        with patch.object(self.client, "read_worker_intervals", block), ThreadPoolExecutor(1) as pool:
            result = pool.submit(self.store.acquire_read, self.a)
            try:
                self.assertTrue(enter.wait(5))
                with self.assertRaisesRegex(RuntimeError, "in flight"):
                    self.store.release_worker_reads()
                with self.assertRaises(BufferError):
                    self.store.acquire_read(self.b)
            finally:
                unblock.set()
            result.result().release()
        self.store.release_worker_reads()
        self.assertEqual(self.store.worker_read_stats()["live_keys"], 0)

    def test_route_guards_and_unsupported_sdk(self):
        for extra in ({"rh2d_mode": "required"}, {"read_transport": {}}, {"rh2d_provider": "multirail"},
                      {"packed_intervals": False}, {"backend": "plugin"}, {"host_cache": {}}, {"durable": True}):
            with self.assertRaisesRegex(ValueError, "worker_read"):
                bridge.open_store(dict(worker_read={}, **extra))
        with self.assertRaises(RuntimeError):
            self.open(_PackedClient(), 8192, worker_read={}, integrity_mode="standard")
        with self.assertRaises(ValueError):
            self.open(self.client, 8192, worker_read={"max_bytes": False}, integrity_mode="standard")
        self.assertFalse(self.open(self.client, 8192).worker_read_enabled)

    def test_matrix_rejects_false_evidence(self):
        env = dict(HISPARSE_PACKED_INTERVALS=1, HISPARSE_PACKED_SINGLETONS=1,
                   HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1, HISPARSE_WORKER_READ=1)
        residency_matrix.plan("screen", ["packed"], policies={"packed": {"env": env}})
        with self.assertRaisesRegex(ValueError, "worker READ"):
            residency_matrix.plan("screen", ["required"], policies={"required": {"env": env}})
        with self.assertRaises(ValueError):
            read_replay.validate_worker_stats({}, env, 2)
        with self.assertRaises(ValueError):
            read_replay.validate_worker_stats(self.store.profile_snapshot(), {}, 0)

    def test_split_at_pin_limit_preserves_order_and_local_buffers(self):
        refs = [self.b, self.a]
        leases, stats = self.store.acquire_reads_with_stats(refs)
        self.assertEqual(stats["native_calls"], 2)
        self.assertEqual([bytes(l.view[:2]) for l in leases], [b"ab", b"01"])
        for lease in leases:
            lease.release()
        leases, stats = self.store.acquire_sparse_reads([(r, [(0, 2)]) for r in refs])
        self.assertEqual(stats["native_calls"], 2)
        self.assertEqual([bytes(l.view) for l in leases], [b"ab", b"01"])
        for lease in leases:
            lease.release()
        self.store.release_worker_reads()

    def test_cpu_decode_uses_worker_path_and_drains(self):
        from .replay_kv import KVShape, ReplayKV
        from .replay_workload import ReplaySpec, run_replay
        client = _Worker()
        store = self.open(client, 1 << 20, profile=True, integrity_mode="standard", worker_read={})
        spec = ReplaySpec(requests=3, layers=2, steps=8, context_rows=32, topk=4, hot_rows=6)
        data = ReplayKV(KVShape(8, 2, 4, layout="split-kv"), context_rows=32, layers=2,
                        store=store, hot_rows=6, verify=True)
        try:
            run_replay(spec, data, max_active=2, batch_size=2)
        finally:
            data.close()
        stats = data.stats()
        self.assertGreater(stats["issued_shards"], 0)
        read_replay.validate_worker_stats(stats["sdk"], {"HISPARSE_WORKER_READ": 1}, stats["issued_shards"])
        self.assertEqual(client.objects, {"unrelated": b"preserve"})

    def test_admission_sharing_and_last_prefix_release(self):
        from hisparse_onload.session import negotiate
        session = self.open(self.client, 8192, integrity_mode="standard",
                            worker_read={"preauthorize": True, "max_entries": 1})
        session._hisparse_backend = "datasystem"
        tx = bridge.PageTransfer(session)
        caps = negotiate(tx, "cpu", require_worker_read=True, require_packed=True)
        self.assertEqual(caps.read_authority, "datasystem-worker")
        self.assertTrue(caps.preauthorize)
        release1 = tx.retain_read_cache([self.a, self.a, self.b])
        release2 = tx.retain_read_cache([self.a])
        self.assertEqual(self.client.log, [("prepare", [self.a.key])])
        release1()
        self.assertEqual(session.worker_read_stats()["live_keys"], 1)
        release2()
        release2()
        self.assertEqual(self.client.log[-1], ("release", [self.a.key]))
        self.assertEqual(session.worker_read_stats()["live_keys"], 0)
        self.assertNotIn("data_bytes", session.worker_read_stats())

    def test_prepared_history_and_growing_decode(self):
        from .growing_replay import GrowingHistory
        from .replay_kv import KVShape
        from .replay_workload import ReplaySpec, run_replay
        client = _Worker()
        store = self.open(client, 1 << 20, profile=True, integrity_mode="standard", worker_read={"preauthorize": True})
        spec = ReplaySpec(requests=3, layers=2, steps=10, context_rows=16, topk=4, hot_rows=6)
        with patch.dict(os.environ, HISPARSE_SCOPED_READS="1", HISPARSE_PRIVATE_TAIL_BYTES="8192"):
            data = GrowingHistory(KVShape(4, 2, 4), context_rows=16, layers=2, store=store, hot_rows=6, verify=True,
                                  decode_steps=10, warmup_steps=1, measure_cpu=True)
            try:
                run_replay(spec, data, max_active=2, batch_size=2)
            finally:
                data.close()
        stats = data.stats()
        self.assertEqual(stats["sdk"]["worker_read_prepared_keys"], 24)
        self.assertEqual(stats["verified_attention_outputs"], 60)
        self.assertEqual(stats["verified_decode_rows"], 60)
        env = {"HISPARSE_WORKER_READ": 1, "HISPARSE_WORKER_PREPARE": 1}
        read_replay.validate_worker_stats(stats["sdk"], env, stats["issued_shards"])
        self.assertEqual(client.objects, {"unrelated": b"preserve"})
