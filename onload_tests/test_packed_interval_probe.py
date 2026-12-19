from collections import Counter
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

from hisparse_onload.testing import load_test_sdk
from . import packed_interval_probe as packed
from .test_worker_metadata_probe import _Client


class _PackedClient(_Client):
    packed_intervals = False
    damage = None

    def supports_packed_intervals(self):
        return True

    def set_packed_intervals(self, enabled):
        self.packed_intervals = enabled

    def read_intervals(self, items):
        result = super().read_intervals(items)
        if not self.packed_intervals:
            result.native_calls = max(Counter(k for k, _, _ in items).values())
            return result
        result.native_calls = 1
        result.compact_view = lambda start, count: b"".join(buf.data for buf in result[start:start + count])
        if self.damage == "replica":
            self.pages.add(items[0][0])
        elif self.damage == "corrupt":
            result[0].data = bytes(len(result[0].data))
        elif self.damage == "calls":
            result.native_calls = 2
        elif self.damage == "missing":
            result.compact_view = None
        return result


class PackedIntervalProbeTest(unittest.TestCase):
    def setUp(self):
        self.client = _PackedClient()
        self.config = dict(local=dict(host="read", port=1), owner=dict(host="write", port=2),
                           namespace="existing", durable=True, window_bytes=32768, rh2d_mode="required")
        fixtures = {
            "yr.datasystem.hisparse": load_test_sdk(),
            "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: self.client),
        }
        change = patch.dict(sys.modules, fixtures)
        change.start()
        self.addCleanup(change.stop)

    def tearDown(self):
        self.assertEqual(self.client.objects, {"unrelated": b"preserve"})
        self.assertFalse(self.client.packed_intervals)
        self.assertTrue(self.config["durable"])
        self.assertEqual(self.config["namespace"], "existing")

    def measure(self, **options):
        return packed.probe(self.config, "B", "A", **dict(dict(warmup=1, iterations=3), **options))

    def test_three_modes_compare_equal_logical_selections_and_distinct_byte_counts(self):
        with patch.dict(os.environ, HISPARSE_PACKED_INTERVALS="0"):
            results = [self.measure(mode=m) for m in ("legacy", "packed", "merged")]
            self.assertEqual(os.environ["HISPARSE_PACKED_INTERVALS"], "0")
        self.assertEqual(len({case["workload_sha256"] for case in results}), 1)
        self.assertNotEqual(results[0]["workload_sha256"], self.measure(seed=918)["workload_sha256"])
        self.assertEqual([case["native_calls_per_iteration"] for case in results], [3, 1, 1])
        self.assertEqual([case["native_keys_per_iteration"] for case in results], [12, 4, 4])
        self.assertEqual([case["materialized_bytes_per_iteration"] for case in results], [6912, 6912, 11520])
        self.assertEqual([case["sdk_copy_bytes_per_iteration"] for case in results], [6912, 0, 0])
        self.assertEqual([case["peak_window_bytes"] for case in results], [13824, 9216, 11520])
        for case in results:
            self.assertEqual(case["status"], "VERIFIED")
            self.assertEqual(case["hint_activation"], "unverified")
            self.assertEqual(case["consumer_replicas_observed"], 0)
            self.assertEqual(case["verified_logical_ranges"], 48)
            self.assertEqual(case["timed_selected_bytes"], 20736)
            self.assertEqual(case["window_used"], 0)
            self.assertEqual(case["placement_checks"], 5)

    def test_mode_uses_store_options_without_mutating_process_settings(self):
        opened = []
        original = packed._open_probe_store

        def observe(config, *args):
            opened.append((config["packed_intervals"], os.environ["HISPARSE_PACKED_INTERVALS"]))
            return original(config, *args)

        with patch.dict(os.environ, HISPARSE_PACKED_INTERVALS="1"), \
                patch.object(packed, "_open_probe_store", observe):
            self.measure(mode="legacy")
            self.measure(mode="packed")
        self.assertEqual(opened, [(False, "1"), (True, "1")])

    def test_only_timed_iterations_enter_percentiles_and_placement_is_sampled(self):
        with patch.object(packed, "perf_counter_ns", side_effect=[0, 900, 910, 920, 940, 970, 1000, 1020]), \
                patch.object(packed, "thread_time_ns", side_effect=[1, 500, 507, 510, 520, 528, 530, 535]):
            result = self.measure(objects=1, batch=1, ranges=8, check_every=20)
        self.assertEqual(result["placement_checks"], 3)
        self.assertEqual(result["timed_native_calls"], 3)
        self.assertEqual(result["wall_ns"], dict(samples=3, mean=20, p50=20, p95=30, p99=30))
        self.assertEqual(result["thread_cpu_ns"]["p50"], 5)
        self.assertEqual(result["sparse_copy_ns"]["p99"], 0)

    def test_wr_boundary_and_per_key_limit(self):
        for n in (12, 13, 14, 256):
            result = self.measure(objects=1, batch=1, ranges=n, chunk_bytes=32)
            self.assertEqual(result["native_calls_per_iteration"], 1)
            self.assertEqual(result["materialized_bytes_per_iteration"], n * 32)

    def test_legacy_needs_scratch_but_packed_fits_the_same_page_window(self):
        self.config["window_bytes"] = 16 * 576
        self.assertEqual(self.measure()["peak_window_bytes"], 16 * 576)
        for mode in ("legacy", "merged"):
            with self.assertRaises(packed.ProbeError):
                self.measure(mode=mode)

    def test_failures_never_become_success_and_release_private_objects(self):
        for damage in ("replica", "corrupt", "calls", "missing"):
            with self.subTest(damage=damage), patch.object(self.client, "damage", damage):
                with self.assertRaises((ValueError, RuntimeError)):
                    self.measure()
                self.assertEqual(self.client.objects, {"unrelated": b"preserve"})

    def test_invalid_mode_geometry_and_owner_fail_before_read(self):
        for opts in (dict(mode="auto"), dict(batch=0), dict(objects=2), dict(iterations=False), dict(ranges=1),
                     dict(ranges=257), dict(check_every=0), dict(chunk_bytes=0), dict(seed=-1),
                     dict(objects=4096, batch=4096, ranges=8), dict(objects=4096, chunk_bytes=65536)):
            with self.subTest(opts=opts), self.assertRaises(packed.ProbeError):
                self.measure(**opts)
        with self.assertRaises(packed.ProbeError):
            packed.probe(self.config, "A", "A")
        self.assertFalse(self.client.intervals)

    def test_cli_is_redacted_reports_missing_support_and_does_not_overwrite(self):
        with TemporaryDirectory() as directory:
            config = Path(directory) / "config"
            output = Path(directory) / "report"
            config.write_text(json.dumps(self.config))
            args = ["--config", str(config), "--consumer-id", "A", "--owner-id", "B", "--iterations", "1"]
            with patch.object(self.client, "supports_packed_intervals", return_value=False):
                out = io.StringIO()
                with redirect_stdout(out):
                    self.assertEqual(packed.main(args), 77)
                self.assertEqual(json.loads(out.getvalue())["status"], "BLOCKED")
            self.assertEqual(packed.main(args + ["--output", str(output)]), 0)
            report = output.read_text()
            self.assertNotIn("existing", report)
            self.assertNotIn("hs1.", report)
            with self.assertRaises(SystemExit), patch("sys.stderr", io.StringIO()):
                packed.main(args + ["--output", str(output)])
            self.assertEqual(output.read_text(), report)
