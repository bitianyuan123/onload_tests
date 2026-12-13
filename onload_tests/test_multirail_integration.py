import hashlib
import sys
import unittest
from copy import copy
from types import SimpleNamespace
from unittest.mock import Mock, patch

import torch

from hisparse_onload import PageTransfer, RowLayout, open_store
from hisparse_onload.ops import DrainedWriteError
from hisparse_onload.testing import load_test_sdk
from onload_tests.test_multirail import MemorySource, MemoryTransport
from onload_tests.test_rh2d_config import EndpointKV


class OwnerTransport(MemoryTransport):
    def __init__(self, owner):
        super().__init__()
        self.owner = owner

    def acquire_verified_source(self, key, size, digest):
        payload = self.owner.objects[key]
        if len(payload) != size or hashlib.sha256(payload).hexdigest() != digest:
            raise ValueError("corrupt source")
        source_transport = copy(self)
        source_transport.data = payload
        source = MemorySource(source_transport)
        self.sources.append(source)
        return source


class TestMultiRailIntegration(unittest.TestCase):
    def setUp(self):
        self.sdk = load_test_sdk()
        entry = Mock()

        def factory(*, reader, owner, rails):
            self.assertTrue(reader.initialized and owner.initialized)
            self.assertIsNot(reader, owner)
            self.assertEqual(rails, ("left", "right"))
            self.transport = OwnerTransport(owner)
            return self.transport

        entry.load.return_value = factory
        with (
            patch.dict(sys.modules, {
                "yr.datasystem.hisparse": self.sdk,
                "yr.datasystem.kv_client": SimpleNamespace(KVClient=EndpointKV),
            }),
            patch("hisparse_onload.providers.entry_points", return_value=[entry]) as entries,
        ):
            self.store = open_store(dict(
                local=dict(host="consumer.test", port=1), owner=dict(host="owner.test", port=1),
                namespace="multirail-tests", window_bytes=256, profile=True, rh2d_mode="required",
                rh2d_provider="multirail",
                rh2d_multirail=dict(transport="test", rails=["left", "right"], stripe_threshold_bytes=8),
            ))
            entries.assert_called_once_with(group="hisparse_onload.rail_transports", name="test")
        self.private = self.store.private_request()
        self.addCleanup(self.private.close)
        self.ref = self.private.put("tail", bytes(range(32)))
        self.rows = RowLayout.linear(8, 4)
        self.transfer = PageTransfer(self.store).for_store(self.private.store)
        self.dst = torch.full((32,), 255, dtype=torch.uint8)
        self.patch = patch("hisparse_onload.bridge._rh2d_destination",
                           side_effect=lambda dst, stream: (memoryview(dst.numpy()), stream))

    def test_private_reads_keep_request_and_aggregate_both_rails(self):
        self.assertTrue(self.transfer.request_affinity)
        with self.patch:
            for _ in range(3):
                self.transfer.gather(self.ref, self.dst, self.rows, self.rows, [(3, 1)], request_id="consumer")
            short_routes = [src.group.rails for src in self.transport.sources]
            self.assertEqual(len(set(short_routes)), 1)
            self.transfer.gather(self.ref, self.dst, self.rows, self.rows, [(0, 0), (4, 3)])
        self.assertEqual(self.transport.sources[-1].group.rails, ("left", "right"))
        self.assertEqual(self.dst[:16].tolist(), [0, 1, 2, 3, 12, 13, 14, 15, 255, 255, 255, 255, 16, 17, 18, 19])
        self.assertEqual(sum(s["completed_bytes"] for s in self.store.device_read_stats().values()), 20)
        self.assertTrue(all(s.released for s in self.transport.sources))
        self.assertEqual(self.store.profile_snapshot().get("materializations", 0), 0)

    def test_known_failure_drains_other_queue_and_allows_private_cleanup(self):
        from dataclasses import replace
        self.transport.cq_hook = lambda batch: [
            replace(cqe, status=1) if cqe.rail == "right" else cqe for cqe in batch
        ]
        with self.patch, self.assertRaises(DrainedWriteError):
            self.transfer.gather(self.ref, self.dst, self.rows, self.rows, [(0, 0), (4, 3)])
        self.assertTrue(self.transport.sources[0].released)
        self.private.close()
        self.assertEqual(self.store.profile_snapshot().get("materializations", 0), 0)
