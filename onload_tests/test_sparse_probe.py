from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload.testing import Buffer, NativeKVFixture, load_test_sdk
from . import sparse_probe


class IntervalBuffers(list):
    pass


class Client(NativeKVFixture):
    packed_intervals = False

    def supports_packed_intervals(self):
        return True

    def set_packed_intervals(self, enabled):
        self.packed_intervals = enabled

    def __init__(self):
        super().__init__()
        self.objects["unrelated"] = b"preserve"
        self.requests = []
        self.full_reads = []
        self.holders = ["B"]

    def init(self):
        pass

    def get_object_locations(self, keys):
        return [(len(data), self.holders) for data in self.get(keys)]

    def supports_read_intervals(self):
        return True

    def read_intervals(self, requests):
        self.requests.append(requests)
        result = IntervalBuffers(Buffer(self.objects[key][start:start+n]) for key, start, n in requests)
        result.native_calls = 1 if self.packed_intervals else 2
        if self.packed_intervals:
            parts = [v.data for v in result]
            result.compact_view = lambda i, n: b"".join(parts[i:i+n])
        return result

    def get_read_only_buffers(self, keys):
        self.full_reads.append(keys)
        return super().get_read_only_buffers(keys)


class SparseProbeTests(unittest.TestCase):
    def setUp(self):
        self.client = Client()
        self.config = dict(local=dict(host="reader", port=1), owner=dict(host="writer", port=2),
                           namespace="production", window_bytes=262144, rh2d_mode="required",
                           host_cache={"fill_path": "dualreg"}, durable=True)
        self.clients = []

        def connect(**kwargs):
            self.clients.append(kwargs["host"])
            return self.client

        modules = {"yr.datasystem.hisparse": load_test_sdk(),
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=connect)}
        for handle in (patch.dict(sys.modules, modules),
                       patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="0", HISPARSE_BATCH_ACQUIRE="0",
                                  HISPARSE_PACKED_INTERVALS="0")):
            handle.start()
            self.addCleanup(handle.stop)

    def tearDown(self):
        self.assertEqual(self.client.objects, {"unrelated": b"preserve"})
        self.assertEqual(os.environ["HISPARSE_SPARSE_CHUNK_BYTES"], "0")
        self.assertEqual(os.environ["HISPARSE_BATCH_ACQUIRE"], "0")

    def test_nonzero_repeated_disjoint_reads_and_cpu_gathers(self):
        report = sparse_probe.probe(self.config, "B", "A", 256)
        self.assertEqual(report["status"], "VERIFIED")
        self.assertEqual(self.clients, ["reader", "writer"])
        self.assertEqual(len(self.client.requests), 4)
        first, second, sparse, auto = self.client.requests
        self.assertEqual([k for k, _, _ in first], [k for k, _, _ in second])
        self.assertEqual([(s, n) for _, s, n in first], [(256, 512), (2048, 256), (768, 256), (2816, 256)])
        self.assertEqual([(s, n) for _, s, n in second], [(s+1024, n) for _, s, n in first])
        self.assertFalse({k for k, _, _ in sparse} & {k for k, _, _ in auto})
        self.assertEqual(report["auto"]["sdk"]["materialized_bytes"], 1024)
        self.assertEqual(report["page"]["sdk"]["materialized_bytes"], 8192)
        self.assertEqual(report["window_used"], 0)
        self.assertEqual(self.config["namespace"], "production")

    def test_packed_matrix_preserves_gather_and_avoids_client_copy(self):
        with patch.dict(os.environ, HISPARSE_PACKED_INTERVALS="1"):
            current = sparse_probe.probe(self.config, "B", "A", 576)
            legacy = sparse_probe.probe(dict(self.config, packed_intervals=False), "B", "A", 576)
        self.assertTrue(current["packed_intervals"])
        self.assertFalse(legacy["packed_intervals"])
        for mode in ("sparse", "auto", "page"):
            self.assertEqual(current[mode]["output_sha256"], legacy[mode]["output_sha256"])
            stats = current[mode]["sdk"]
            self.assertEqual((stats["read_native_calls"], stats["read_native_keys"]), (1, 2))
            self.assertEqual(stats["sparse_copy_bytes"], 0)
            self.assertEqual(stats["sparse_contiguous_bytes"], 0 if mode == "page" else 4 * 576)
        for step in current["intervals"]["rounds"]:
            stats = step["sdk"]
            self.assertEqual((stats["native_calls"], stats["native_keys"]), (1, 2))
            self.assertEqual((stats["sparse_copy_bytes"], stats["sparse_contiguous_bytes"]), (0, 5 * 576))
        self.assertEqual(legacy["auto"]["sdk"]["sparse_copy_bytes"], 4 * 576)
        self.assertEqual(current["page"]["sdk"]["materialized_bytes"], 32 * 576)

    def test_requested_packed_reader_cannot_pass_as_legacy(self):
        self.client.supports_packed_intervals = lambda: False
        with self.assertRaises(sparse_probe.Unsupported):
            sparse_probe.probe(dict(self.config, packed_intervals=True), "B", "A", 256)
        self.assertFalse(self.client.requests)

    def test_placement_and_config_fail_closed(self):
        with self.assertRaises(sparse_probe.ProbeError):
            sparse_probe.probe(self.config, "B", "B")
        with self.assertRaises(sparse_probe.ProbeError):
            sparse_probe.probe(dict(self.config, expected_owner_id="other"), "B", "A")
        self.assertFalse(self.clients)
        self.client.holders.append("A")
        with self.assertRaisesRegex(sparse_probe.ProbeError, "exclusively"):
            sparse_probe.probe(self.config, "B", "A")
        self.assertFalse(self.client.requests)

    def test_non_power_of_two_chunk_and_unexpected_replica(self):
        self.assertEqual(sparse_probe.probe(self.config, "B", "A", 576)["chunk_bytes"], 576)
        read = self.client.read_intervals
        def register_replica(intervals):
            self.client.holders.append("A")
            return read(intervals)
        self.client.read_intervals = register_replica
        with self.assertRaisesRegex(sparse_probe.ProbeError, "replica"):
            sparse_probe.probe(self.config, "B", "A", 576)

    def test_legacy_client_never_passes_by_reading_whole_pages(self):
        self.client.supports_read_intervals = lambda: False
        with self.assertRaises(sparse_probe.Unsupported):
            sparse_probe.probe(self.config, "B", "A")
        self.assertFalse(self.client.requests)

    def test_incorrect_native_round_count_is_rejected(self):
        read = self.client.read_intervals

        def undercount(requests):
            result = read(requests)
            result.native_calls = 1
            return result

        self.client.read_intervals = undercount
        with self.assertRaisesRegex(sparse_probe.ProbeError, "native_calls"):
            sparse_probe.probe(self.config, "B", "A")

    def test_corrupt_response_does_not_expose_worker_info_or_leak_objects(self):
        def wrong_offset(requests):
            return [Buffer(self.client.objects[key][:n]) for key, _, n in requests]

        self.client.read_intervals = wrong_offset
        with TemporaryDirectory() as directory:
            config = Path(directory, "config.json")
            config.write_text(json.dumps(self.config))
            output = io.StringIO()
            with redirect_stdout(output):
                status = sparse_probe.main(["--config", str(config), "--owner-id", "B", "--consumer-id", "A"])
            self.assertEqual(status, 1)
            self.assertEqual(json.loads(output.getvalue())["status"], "FAILED")
            self.assertNotIn("reader", output.getvalue())

    def test_only_whole_page_may_register_a_replica_in_cli_report(self):
        self.client.get_object_locations = self.locations_after_read
        with TemporaryDirectory() as directory:
            config, target = Path(directory, "config.json"), Path(directory, "results.json")
            config.write_text(json.dumps(self.config))
            status = sparse_probe.main(["--config", str(config), "--owner-id", "B", "--consumer-id", "A",
                                        "--output", str(target)])
            self.assertEqual(status, 0, target.read_text())
            report = json.loads(target.read_bytes())
        self.assertEqual(report["intervals"]["consumer_replicas_after"], [0, 0])
        self.assertEqual(report["sparse"]["consumer_replicas_after"], [0])
        self.assertEqual(report["page"]["consumer_replicas_after"], [2])

    def locations_after_read(self, keys):
        fetched = set()
        fetched.update(key for group in self.client.full_reads for key in group)
        return [(len(self.client.objects[k]), ["B", "A"] if k in fetched else ["B"]) for k in keys]
