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

from hisparse_onload.testing import NativeKVFixture, load_test_sdk
from . import manifest_probe


class Client(NativeKVFixture):
    def __init__(self):
        super().__init__()
        self.objects["unrelated"] = b"preserve"
        self.holders = ["B"]
        self.peak = self.increases = self.decreases = 0
        self.operations = []

    def init(self):
        pass

    def get_object_locations(self, keys):
        return [(len(item), self.holders) for item in self.get(keys)]

    def increase_refs(self, keys):
        self.increases += 1
        result = super().increase_refs(keys)
        self.peak = max(self.peak, max(self.refcounts.values()))
        return result

    def decrease_refs(self, keys):
        self.decreases += 1
        return super().decrease_refs(keys)

    def delete(self, keys):
        if any(self.refcounts.values()):
            raise AssertionError("purged while held")
        self.operations.extend(keys)
        return super().delete(keys)


class ManifestProbeTests(unittest.TestCase):
    def setUp(self):
        self.sdk = load_test_sdk()
        self.config = dict(local=dict(host="reader", port=1), owner=dict(host="writer", port=2),
                           namespace="production", window_bytes=262144, rh2d_mode="required",
                           host_cache={"fill_path": "dualreg"}, durable=True)
        self.clients = []

        def connect(**kwargs):
            self.clients.append(kwargs["host"])
            return self.kv

        self.kv = Client()
        modules = {"yr.datasystem.hisparse": self.sdk,
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=connect)}
        for ctx in (patch.dict(sys.modules, modules),
                    patch.dict(os.environ, HISPARSE_LIVE_MANIFEST_BYTES="0", HISPARSE_BATCH_ACQUIRE="1",
                               HISPARSE_SPARSE_CHUNK_BYTES="576", HISPARSE_CHUNK_INDEX_MAX_BPS="0")):
            ctx.start()
            self.addCleanup(ctx.stop)

    def test_overlap_and_budget_are_independent_controls(self):
        hashes = set()
        namespaces = set()
        for limit in (0, 65536):
            for overlap in (False, True):
                with self.subTest(limit=limit, overlap=overlap):
                    self.kv = Client()
                    result = manifest_probe.probe(self.config, "B", "A", overlap=overlap, live_manifest_bytes=limit)
                    self.assertEqual(result["status"], "VERIFIED")
                    self.assertEqual(result["initial_owner_only_objects"], 8)
                    self.assertEqual((self.kv.increases, self.kv.decreases), (16, 16))
                    self.assertEqual(self.kv.peak, 4 if overlap else 1)
                    self.assertFalse(any(self.kv.refcounts.values()))
                    stats = result["admission"]
                    hits = 12 if overlap and limit else 0
                    self.assertEqual(stats["resolve_manifest_hits"], hits)
                    self.assertEqual(stats["resolve_manifest_get_keys"], 16 - hits)
                    self.assertEqual(stats["resolve_manifest_get_calls"], 1 if hits else 4)
                    self.assertEqual(stats["retain_validation_calls"], 16)
                    self.assertEqual(stats["retain_validation_keys"], 48)
                    self.assertEqual(stats["read_native_calls"], 0)
                    for event in result["admission_by_request"]:
                        self.assertEqual(event["live_manifest_pages"], 4 if limit else 0)
                        self.assertLessEqual(event["live_manifest_bytes"], limit)
                    decode = result["decode"]
                    for key in ("resolve_calls", "retain_snapshot_calls", "retain_validation_calls",
                                "resolve_manifest_get_calls"):
                        self.assertEqual(decode[key], 0)
                    self.assertEqual((decode["read_native_keys"], decode["read_native_calls"]), (192, 24))
                    self.assertEqual(result["verified_rows"], 192)
                    self.assertEqual(result["transfer"]["read_selected_bytes"], 192 * 576)
                    self.assertEqual(result["released"], {"live_manifest_bytes": 0, "live_manifest_pages": 0})
                    self.assertEqual(result["after_release"]["resolve_manifest_get_keys"], 4)
                    self.assertEqual(result["window_used"], 0)
                    self.assertEqual(result["purged_operations"], 12)
                    self.assertEqual(self.kv.objects, {"unrelated": b"preserve"})
                    self.assertEqual(self.config["namespace"], "production")
                    self.assertEqual(os.environ["HISPARSE_LIVE_MANIFEST_BYTES"], "0")
                    namespaces.add(self.kv.operations[0].split(".")[1])
                    hashes.add(result["output_sha256"])
        self.assertEqual(len(hashes), 1)
        self.assertEqual(len(namespaces), 4)
        self.assertEqual(self.clients, ["reader", "writer"] * 4)

    def test_grouped_holds_have_the_same_validation_coverage(self):
        result = manifest_probe.probe(self.config, "B", "A", overlap=True, live_manifest_bytes=65536, group_refs=True)
        self.assertEqual((self.kv.increases, self.kv.decreases, self.kv.peak), (4, 4, 4))
        self.assertEqual(result["admission"]["retain_validation_calls"], 4)
        self.assertEqual(result["admission"]["retain_validation_keys"], 48)
        self.assertEqual(result["admission"]["resolve_manifest_hits"], 12)
        self.assertEqual(result["decode"]["retain_validation_calls"], 0)
        self.assertFalse(any(self.kv.refcounts.values()))

    def test_partial_budget_and_single_page_window(self):
        config = dict(self.config, window_bytes=9216)
        report = manifest_probe.probe(config, "B", "A", pages=2, roles=1, requests=2, steps=2,
                                      overlap=True, live_manifest_bytes=1)
        self.assertEqual(report["admission"]["live_manifest_rejections"], 4)
        self.assertEqual(report["admission"]["resolve_manifest_hits"], 0)
        self.assertEqual(report["decode"]["read_native_calls"], 8)
        self.assertEqual(self.kv.objects, {"unrelated": b"preserve"})

    def test_cli_honors_environment_without_printing_worker_details(self):
        with TemporaryDirectory() as directory, patch.dict(os.environ, HISPARSE_LIVE_MANIFEST_BYTES="65536"):
            config = Path(directory, "site.json")
            config.write_text(json.dumps(self.config))
            out = io.StringIO()
            with redirect_stdout(out):
                status = manifest_probe.main(["--config", str(config), "--owner-id", "B", "--consumer-id", "A",
                                              "--pages", "2", "--roles", "2", "--requests", "3", "--steps", "2",
                                              "--overlap"])
            self.assertEqual(status, 0, out.getvalue())
            report = json.loads(out.getvalue())
            self.assertEqual(report["admission"]["resolve_manifest_hits"], 4)
            self.assertEqual(report["verified_rows"], 24)
            self.assertNotIn("reader", out.getvalue())
            self.assertNotIn("writer", out.getvalue())

    def test_rejects_bad_placement_before_serving_a_request(self):
        for work in (dict(pages=0), dict(roles=False), dict(requests=0), dict(steps=-1), dict(live_manifest_bytes=-1)):
            with self.assertRaises(manifest_probe.ProbeError):
                manifest_probe.probe(self.config, "B", "A", **work)
        with self.assertRaises(manifest_probe.ProbeError):
            manifest_probe.probe(self.config, "A", "A")
        self.assertFalse(self.clients)
        self.kv.holders.append("A")
        with self.assertRaisesRegex(manifest_probe.ProbeError, "exclusively"):
            manifest_probe.probe(self.config, "B", "A")
        self.assertEqual(self.kv.increases, 0)
        self.assertFalse(self.kv.operations)

    def test_bad_copy_forces_release_and_never_reports_success(self):
        def corrupt(batch):
            batch[0][1][0] ^= 1

        with patch.object(manifest_probe.PageTransfer, "gather_batch", side_effect=corrupt), \
                self.assertRaisesRegex(manifest_probe.ProbeError, "guard bytes"):
            manifest_probe.probe(self.config, "B", "A", overlap=True, live_manifest_bytes=65536)
        self.assertFalse(any(self.kv.refcounts.values()))
        self.assertEqual(self.kv.decreases, 4)
        self.assertFalse(self.kv.operations)
