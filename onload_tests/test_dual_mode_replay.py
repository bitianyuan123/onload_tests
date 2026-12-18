"""Both read protocols on an identical recorded sparse workload with CPU endpoint doubles."""

import unittest
import os
from contextlib import ExitStack
from dataclasses import replace
from unittest.mock import patch

import numpy as np
import torch

from hisparse_onload import DrainedWriteError, DrainError
from hisparse_onload.multirail import MultiRailProvider
from hisparse_onload.testing import NativeKVFixture, load_test_sdk
from onload_tests.replay_kv import KVShape, ReplayKV
from onload_tests.replay_workload import ReplaySpec, run_replay
from onload_tests.test_multirail_integration import OwnerTransport


class PoolEndpoint(NativeKVFixture):
    def __init__(self):
        super().__init__()
        self.reader_replicas = set()

    def get_read_only_buffers(self, keys):
        buffers = super().get_read_only_buffers(keys)
        with self.lock:
            self.reader_replicas.update(k for k, buffer in zip(keys, buffers, strict=True) if buffer is not None)
        return buffers

    def get_object_locations(self, keys):
        with self.lock:
            return [(len(self.objects[k]), ["B", "A"] if k in self.reader_replicas else ["B"]) for k in keys]


class DualModeReplayTest(unittest.TestCase):
    spec = ReplaySpec(requests=2, steps=3, layers=2, context_rows=11, hot_rows=3, topk=4, pattern="recorded")

    def setUp(self):
        steps = np.array([[0, 1, 5, 1], [5, 1, 0, 5], [9, 6, 9, 1]], dtype=np.int32)
        self.trace = np.broadcast_to(steps[None, :, None, :], (2, 3, 2, 4))

    def store(self, mode, rails):
        endpoint = PoolEndpoint()
        transport = OwnerTransport(endpoint)
        provider = MultiRailProvider(transport, rails, stripe_threshold_bytes=16, max_wr_bytes=8,
                                     max_src_sge=4, queue_depth=4, completion_timeout_s=5, profile=True)
        store = load_test_sdk().HiSparseStore(endpoint, 4096, rh2d_mode=mode, device_read_provider=provider,
                                              profile=True)
        return store, transport

    def cpu_replay(self, store, shape, stack):
        def validate(device, owner):
            self.assertEqual((device, owner), (torch.device("cpu"), "B"))

        def export(tensor, stream):
            self.assertEqual(tensor.device.type, "cpu")
            self.assertIsNone(stream)
            return memoryview(tensor.view(torch.uint8).numpy()).cast("B"), stream

        stack.enter_context(patch("onload_tests.replay_kv._validate_direct_destination", validate))
        stack.enter_context(patch("hisparse_onload.bridge._rh2d_destination", export))
        data = ReplayKV(shape, context_rows=self.spec.context_rows, layers=self.spec.layers, hot_rows=self.spec.hot_rows,
                        owner_id="B", consumer_id="A", store=store, io_workers=2, verify=True)
        stack.callback(data.close)
        return data

    def test_normal_replay_requires_a_gpu_for_required_mode(self):
        store, _ = self.store("required", ("p0",))
        with self.assertRaisesRegex(ValueError, "CUDA destination"):
            ReplayKV(KVShape(4, 2, 4), context_rows=11, layers=2, hot_rows=3,
                     device="cpu", owner_id="B", consumer_id="A", store=store)

    def test_required_async_private_seal_matches_synchronous_decode(self):
        from .growing_replay import GrowingHistory
        from . import residency_matrix
        spec = ReplaySpec(requests=2, steps=10, layers=2, context_rows=12, topk=4,
                          hot_rows=4, pattern="window", locality_rows=4)
        outcomes = []
        for enabled in (0, 1):
            store, _ = self.store("required", ("p0",))
            env = dict(HISPARSE_PRIVATE_TAIL_BYTES=8192, HISPARSE_DIRECT_ASYNC_SEAL=enabled,
                       HISPARSE_ASYNC_SEAL_DEPTH=4 * enabled, HISPARSE_SEAL_BORROW=enabled)
            residency_matrix.plan("smoke", arms=["required"], workload=dict(decode_writeback=True,
                                  context_rows=12, page_rows=4, heads=2, head_dim=4, steps=10, topk=4, hot_rows=4),
                                  policies={"required": dict(env=env)})
            def export(dst, stream):
                return memoryview(dst.view(torch.uint8).numpy()).cast("B"), stream
            with (patch.dict(os.environ, {k: str(v) for k, v in env.items()}),
                  patch("onload_tests.replay_kv._validate_direct_destination"),
                  patch("hisparse_onload.bridge._rh2d_destination", export)):
                data = GrowingHistory(KVShape(4, 2, 4), context_rows=12, decode_steps=10, layers=2,
                                      hot_rows=4, owner_id="B", consumer_id="A", store=store, verify=True)
                try:
                    replay = run_replay(spec, data, max_active=2, batch_size=2)
                finally:
                    data.close()
            stats = data.stats()
            tx = stats["transfer"]
            self.assertEqual(tx.get("seal_confirmed", 0), 8 * enabled)
            self.assertEqual(tx.get("seal_submitted", 0), 8 * enabled)
            self.assertEqual(stats["sdk"].get("materializations", 0), 0)
            self.assertEqual(stats["verified_attention_outputs"], 40)
            self.assertEqual(stats["verified_decode_rows"], 40)
            self.assertEqual(tx["tail_used_bytes"], 0)
            outcomes.append((replay["trace_id"], stats["decode_commits"], stats["decode_unsealed_bytes"]))
        self.assertEqual(outcomes[0], outcomes[1])

    def test_layouts_and_routes_deliver_the_same_recorded_steps(self):
        shapes = (("linear", "float32"), ("padded", "float16"), ("plane-major", "bfloat16"),
                  ("head-major", "float16"), ("split-kv", "float32"))
        for layout, dtype in shapes:
            shape = KVShape(4, 2, 4, dtype, layout)
            trace_ids = set()
            for mode, rails in (("staged", ("p0", "p1")), ("required", ("p0",)), ("required", ("p0", "p1"))):
                with self.subTest(layout=layout, mode=mode, rails=rails), ExitStack() as stack:
                    store, transport = self.store(mode, rails)
                    data = self.cpu_replay(store, shape, stack)
                    replay = run_replay(self.spec, data, max_active=2, batch_size=2, row_trace=self.trace)
                    trace_ids.add(replay["trace_id"])
                    self.assertEqual(replay["miss_histogram_by_step"], [{3: 4}, {0: 4}, {2: 4}])
                    self.assertEqual((replay["completed_requests"], replay["generated_tokens"]), (2, 6))
                    stats = data.stats()
                    shards = 16 * (2 if layout == "split-kv" else 1)
                    selected_bytes = 20 * shape.row_bytes
                    reads = stats["transfer"]
                    self.assertEqual((stats["verified_attention_outputs"], stats["issued_shards"]), (12, shards))
                    self.assertEqual((reads["read_pages"], reads["read_selected_bytes"]), (shards, selected_bytes))
                    self.assertEqual(reads.get("read_rh2d_fallback_pages", 0), 0)
                    self.assertEqual(stats["owner_only_pages_at_admission"], stats["created_objects"])
                    self.assertGreater(stats["post_read_checked_pages"], 0)
                    self.assertFalse(data.requests)
                    self.assertEqual(store.window_used, 0)
                    if mode == "staged":
                        self.assertFalse(transport.sources)
                        self.assertEqual(reads["read_host_pages"], shards)
                        self.assertEqual(stats["sdk"]["materialized_bytes"], stats["referenced_shard_bytes"])
                        self.assertEqual(stats["consumer_replica_pages_after_read"], stats["post_read_checked_pages"])
                    else:
                        self.assertEqual(reads["read_rh2d_pages"], shards)
                        self.assertEqual(stats["sdk"].get("materializations", 0), 0)
                        self.assertEqual(stats["consumer_replica_pages_after_read"], 0)
                        self.assertEqual(len(transport.sources), shards)
                        self.assertTrue(all(s.released and s.group.fenced and s.group.released for s in transport.sources))
                        self.assertTrue(any(s.group.delivered != [wr[1] for wr in s.group.posted]
                                            for s in transport.sources))
                        traffic = [store.device_read_stats()[r]["completed_bytes"] for r in rails]
                        self.assertTrue(all(traffic))
                        self.assertEqual(sum(traffic), selected_bytes)
            self.assertEqual(len(trace_ids), 1, layout)

    def test_failed_rail_drains_without_emitting_a_token_or_reading_via_the_host(self):
        store, transport = self.store("required", ("p0", "p1"))
        transport.cq_hook = lambda batch: [replace(cqe, status=5) if cqe.rail == "p1" else cqe for cqe in batch]
        events = []
        with ExitStack() as stack:
            data = self.cpu_replay(store, KVShape(4, 2, 4), stack)
            with self.assertRaises(DrainedWriteError):
                run_replay(self.spec, data, max_active=2, batch_size=2, row_trace=self.trace, layer_trace=events.append)
            self.assertEqual([(e.get("status"), e["layer"]) for e in events], [(None, 0), ("error", 0)])
            self.assertEqual(events[-1]["phase"], "onload")
            self.assertEqual(data.counts["verified_attention_outputs"], 0)
            self.assertEqual(store.profile_snapshot().get("materializations", 0), 0)
            self.assertGreater(store.device_read_stats()["p1"]["cq_errors"], 0)
            self.assertTrue(all(s.released and s.group.fenced and not s.group.pending for s in transport.sources))
            self.assertFalse(data.requests)
            self.assertEqual(store.window_used, 0)

    def test_unknown_visibility_retains_the_hot_slots_and_private_source_leases(self):
        store, transport = self.store("required", ("p0", "p1"))
        transport.visibility_failure = True
        with ExitStack() as stack:
            states = stack.enter_context(patch("onload_tests.replay_kv._quarantined", []))
            stack.enter_context(patch("hisparse_onload.bridge._quarantined", []))
            stack.enter_context(patch("hisparse_onload.multirail._quarantined", []))
            data = self.cpu_replay(store, KVShape(4, 2, 4), stack)
            with self.assertRaises(DrainError):
                run_replay(self.spec, data, max_active=2, batch_size=2, row_trace=self.trace)
            self.assertEqual(len(states), self.spec.requests)
            for state in states:
                self.assertTrue(state.quarantined and state.hot.numel() > 0)
                with self.assertRaises(BufferError):
                    state.scope.close()
            self.assertEqual(len(transport.sources), self.spec.requests)
            self.assertTrue(all(s.group.delivered and not s.released and not s.group.fenced for s in transport.sources))
            self.assertEqual(data.counts["verified_attention_outputs"], 0)
            self.assertEqual(store.profile_snapshot().get("materializations", 0), 0)


if __name__ == "__main__":
    unittest.main()
