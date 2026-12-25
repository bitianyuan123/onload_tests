import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload import DrainError, PageTransfer, RowLayout, bridge
from hisparse_onload.batch_groups import SharedLayerBatch, gather_scoped
from hisparse_onload.testing import NativeKVFixture, load_test_sdk


class ScopedReads(unittest.TestCase):
    def setUp(self):
        sdk = load_test_sdk()
        self.client = NativeKVFixture()
        self.store = sdk.HiSparseStore(self.client, 64, profile=True)
        self.scopes = [self.store.private_request() for _ in range(4)]
        self.refs = [req.put("op", bytes([idx + 1]) * 4) for idx, req in enumerate(self.scopes)]
        self.layout = RowLayout.linear(4, 1)
        self.dst = bytearray([255] * 4)
        for req in self.scopes:
            self.addCleanup(req.close)

    def transfer(self, enabled=True, *, store=None, pack=False, batch=True):
        with patch.dict(os.environ, HISPARSE_SCOPED_READS=str(int(enabled)), HISPARSE_PACK_READS=str(int(pack)),
                        HISPARSE_BATCH_ACQUIRE=str(int(batch))):
            return PageTransfer(store or self.store, profile=True)

    def entries(self, transfer):
        return [(transfer.for_store(req.store), str(i), (self.refs[i], self.dst, self.layout, self.layout, [(1, i)]))
                for i, req in enumerate(self.scopes)]

    def test_adaptive_shared_layer_budget(self):
        tx = self.transfer()
        with patch.dict(os.environ, HISPARSE_BATCH_SHARED_LAYERS="auto", HISPARSE_LAYER_BATCH_BYTES="8"):
            policy = SharedLayerBatch(tx, self.layout)
            self.assertTrue(policy.allows(4, 2))
            self.assertFalse(policy.allows(3, 3))
            self.assertTrue(policy.allows(0, 3))
            self.assertFalse(SharedLayerBatch(self.transfer(False), self.layout).allows(1, 2))
            self.assertEqual(tx.stats()["read_layer_estimated_bytes"], 17)
        with patch.dict(os.environ, HISPARSE_BATCH_SHARED_LAYERS="auto", HISPARSE_LAYER_BATCH_BYTES="128"):
            self.assertFalse(SharedLayerBatch(tx, self.layout).allows(33, 2))
        with patch.dict(os.environ, HISPARSE_BATCH_SHARED_LAYERS="auto", HISPARSE_LAYER_BATCH_BYTES="0"):
            with self.assertRaises(ValueError):
                SharedLayerBatch(tx, self.layout)

    def test_mixed_private_scopes_preserve_write_order_and_shared_budget(self):
        tx = self.transfer()
        reads = self.entries(tx)
        first = reads[0]
        reads.append((*first[:2], (*first[2][:4], [(1, 3)])))
        with patch.object(self.client, "get_read_only_buffers", wraps=self.client.get_read_only_buffers) as get:
            gather_scoped(iter(reads))
            get.assert_called_once_with([ref.key for ref in self.refs])
        self.assertEqual(self.dst, bytes([1, 2, 3, 1]))
        self.assertEqual(self.store.window_used, 0)
        self.assertEqual(self.store.peak_window_bytes, 16)
        self.assertEqual(tx.stats()["read_scoped_pages"], 5)
        self.assertEqual(tx.stats()["read_selected_bytes"], 5)
        self.assertEqual(tx.stats()["read_scoped_batches"], 1)

    def test_leading_local_tail_preserves_batching_of_later_remote_pages(self):
        with patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="4"):
            tx = self.transfer()
        writer = tx.for_store(self.scopes[0].store)
        tail = writer.write("open", b"abcd", self.layout, self.layout, [(0, 0)], 4, tail_valid=1)
        reads = [(tail, "first", (tail, self.dst, self.layout, self.layout, [(0, 0)]))]
        reads.extend(self.entries(tx)[1:])
        with patch.object(self.client, "get_read_only_buffers", wraps=self.client.get_read_only_buffers) as get:
            gather_scoped(reads)
            get.assert_called_once_with([ref.key for ref in self.refs[1:]])
        self.assertEqual(self.dst, b"a\x02\x03\x04")

    def test_old_sdk_disabled_or_different_session_never_combines(self):
        self.assertFalse(self.transfer(store=SimpleNamespace()).scoped_reads)
        tx = self.transfer()
        for other in (self.transfer(), self.transfer(False), self.transfer(batch=False)):
            with self.subTest(enabled=other.scoped_reads):
                reads = self.entries(tx)[:2] + self.entries(other)[2:]
                with patch.object(self.client, "get_read_only_buffers", wraps=self.client.get_read_only_buffers) as get:
                    gather_scoped(reads)
                    self.assertEqual(get.call_count, 2 if other.scoped_reads else 3)
                    self.assertEqual(self.store.window_used, 0)
        for mode in ("auto", "required"):
            other = load_test_sdk().HiSparseStore(self.client, 64, rh2d_mode=mode)
            self.assertFalse(self.transfer(store=other).scoped_reads)
        foreign = load_test_sdk().HiSparseStore(self.client, 64)
        self.assertFalse(tx.for_store(foreign).scoped_reads)

    def test_contention_splits_only_unsubmitted_window(self):
        tx = self.transfer()
        held = self.store.begin_write("pressure", 56)
        self.addCleanup(self.store.abort, held)
        with patch.object(self.client, "get_read_only_buffers", wraps=self.client.get_read_only_buffers) as get:
            gather_scoped(self.entries(tx))
        self.assertEqual([len(c.args[0]) for c in get.call_args_list], [2, 2])
        self.assertEqual(tx.stats()["read_scoped_window_splits"], 1)
        self.assertEqual(self.store.window_used, 56)
        self.assertEqual(self.dst, bytes([1, 2, 3, 4]))

    def test_invalid_scope_and_corrupt_shard_stop_before_copy(self):
        tx = self.transfer()
        reads = self.entries(tx)
        with self.assertRaises(ValueError):
            gather_scoped([reads[0], (*reads[2][:2], reads[1][2])])
        self.assertNotIn("read_native_calls", self.store.profile_snapshot())
        self.client.objects[self.refs[3].key] = b"bad!"
        with self.assertRaisesRegex(ValueError, "checksum"):
            gather_scoped(reads)
        self.assertEqual(self.dst, bytes([255] * 4))
        self.assertEqual(self.store.window_used, 0)

    def test_per_destination_pack_and_unknown_drain_hold_only_submitted_leases(self):
        tx = self.transfer(pack=True)
        reads = self.entries(tx)
        dst = bytearray(4)
        for i in (2, 3):
            transfer, rid, (ref, _, *args) = reads[i]
            reads[i] = transfer, rid, (ref, dst, *args)
        with patch("hisparse_onload.packed_reads.gather_packed", return_value=None) as pack:
            gather_scoped(reads)
            self.assertEqual([len(c.args[1]) for c in pack.call_args_list], [2, 2])
        self.assertEqual(self.dst[:2] + dst[2:], bytes([1, 2, 3, 4]))
        with patch.object(bridge, "_quarantined", []) as held, patch(
                "hisparse_onload.packed_reads.gather_packed", side_effect=DrainError("lost fence")) as pack:
            with self.assertRaisesRegex(DrainError, "lost fence"):
                gather_scoped(reads)
            self.assertEqual(pack.call_count, 1)
            self.assertEqual(self.store.window_used, 8)
            for lease in held[0]:
                lease.release()
        self.assertEqual(self.store.window_used, 0)

    def test_batched_replay_keeps_selection_and_content_with_fewer_native_gets(self):
        from onload_tests.replay_kv import KVShape, ReplayKV
        from onload_tests.replay_workload import ReplaySpec, run_replay

        spec = ReplaySpec(requests=4, steps=3, context_rows=32, layers=2, topk=4, hot_rows=8,
                          pattern="controlled", miss_count=2)
        shape = KVShape(8, 1, 4, layout="split-kv")
        observations = []
        for enabled in ("0", "1"):
            store = load_test_sdk().HiSparseStore(self.client, 65536, profile=True)
            with patch.dict(os.environ, HISPARSE_SCOPED_READS=enabled, HISPARSE_BATCH_ACQUIRE="1"):
                data = ReplayKV(shape, context_rows=32, layers=2, hot_rows=8, store=store, io_workers=1)
            try:
                report = run_replay(spec, data, max_active=4, batch_size=4)
            finally:
                data.close()
            stats = data.stats()
            self.assertEqual(stats["verified_attention_outputs"], 24)
            self.assertEqual(store.window_used, 0)
            self.assertEqual(stats["sdk"]["read_native_calls"], 24 if enabled == "0" else 6)
            observations.append((report["trace_id"], report["batch_schedule_id"], stats["selected_onload_bytes"],
                                 stats["sdk"]["read_native_keys"]))
        self.assertEqual(observations[0], observations[1])
