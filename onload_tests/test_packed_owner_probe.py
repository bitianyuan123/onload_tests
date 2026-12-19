import os
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk
from . import packed_owner_probe as probe
from .test_packed_interval_probe import _PackedClient


class _Client(_PackedClient):
    def __init__(self, host, values, placement):
        super().__init__()
        self.host = host
        self.objects = values
        self.placement = placement

    def set_immutable(self, key, value, **kwargs):
        super().set_immutable(key, value, **kwargs)
        self.placement[key] = self.host

    def get_object_locations(self, keys):
        return [(len(self.objects[k]), [self.placement[k]] + (["A"] if k in self.pages else [])) for k in keys]


class PackedOwnerProbeTest(unittest.TestCase):
    def setUp(self):
        self.values = {"unrelated": b"preserve"}
        locations = {}
        self.clients = {k: _Client(k, self.values, locations) for k in "ABC"}
        self.config = dict(window_bytes=1 << 16, local=dict(host="A", port=1), owner=dict(host="B", port=2))
        self.peer = dict(self.config, owner=dict(host="C", port=3))
        self.enterContext(patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="576", HISPARSE_CHUNK_INDEX_MAX_BPS="0"))
        self.enterContext(patch.dict(sys.modules, {
            "yr.datasystem.hisparse": load_test_sdk(),
            "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **opts: self.clients[opts["host"]]),
        }))

    def tearDown(self):
        self.assertEqual(self.values, {"unrelated": b"preserve"})

    def measure(self, **kwargs):
        params = dict(config=self.config, peer_config=self.peer, owner_id="B", peer_id="C", consumer_id="A",
                      iterations=3, warmup=1, allow_ephemeral_purge=True)
        return probe.probe(**dict(params, **kwargs))

    def test_recreation_keeps_trace_and_excludes_control_reads_from_timing(self):
        plain = self.measure()
        repeated = self.measure(recreate=True)
        self.assertEqual((plain["verified_reads"], repeated["verified_reads"]), (4, 6))
        self.assertEqual(repeated["wall_ns"]["samples"], 3)
        self.assertEqual(repeated["selected_bytes_per_iteration"], 6912)
        self.assertEqual(repeated["workload_sha256"], plain["workload_sha256"])

    def test_without_isolated_sites_or_authorization_no_writes(self):
        for changes in (dict(allow_ephemeral_purge=False), dict(consumer_id="C"), dict(peer_config=self.config),
                        dict(peer_config=dict(self.peer, local=dict(host="X", port=10))), dict(iterations=0)):
            with self.subTest(changes=changes), self.assertRaises(probe.ProbeError):
                self.measure(**changes)
        self.assertFalse(self.clients["A"].placement)

    def test_corruption_and_replication_are_not_accepted(self):
        for damage in ("corrupt", "replica", "calls"):
            self.clients["A"].damage = damage
            with self.subTest(damage=damage), self.assertRaises((ValueError, RuntimeError)):
                self.measure()
