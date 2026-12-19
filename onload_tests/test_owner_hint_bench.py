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
from . import owner_hint_bench as bench
from .test_worker_metadata_probe import _Client


class _Batched(_Client):
    packed_intervals = False

    def supports_packed_intervals(self):
        return True

    def set_packed_intervals(self, enabled):
        self.packed_intervals = enabled

    def __init__(self):
        super().__init__()
        self.batches = []

    def read_intervals(self, items):
        self.batches.append(items)
        result = super().read_intervals(items)
        result.native_calls = 1 if self.packed_intervals else max(Counter(k for k, _, _ in items).values())
        if self.packed_intervals:
            parts = [v.data for v in result]
            result.compact_view = lambda i, n: b"".join(parts[i:i+n])
        return result


class OwnerHintBenchTest(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, HISPARSE_PACKED_INTERVALS="0")
        env.start()
        self.addCleanup(env.stop)
        self.client = _Batched()
        self.config = dict(local=dict(host="read", port=1), owner=dict(host="write", port=2),
                           window_bytes=32768, namespace="untouched", durable=True)
        fixtures = {
            "yr.datasystem.hisparse": load_test_sdk(),
            "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: self.client),
        }
        change = patch.dict(sys.modules, fixtures)
        change.start()
        self.addCleanup(change.stop)

    def tearDown(self):
        self.assertEqual(self.client.objects, {"unrelated": b"preserve"})
        self.assertEqual(self.config["namespace"], "untouched")
        self.assertTrue(self.config["durable"])

    def measure(self, **options):
        return bench.bench(self.config, "B", "A", **dict(dict(warmup=2, iterations=5), **options))

    def test_timing_is_per_call_and_excludes_warmup(self):
        with patch.object(bench, "perf_counter_ns", side_effect=[0, 900, 910, 1770, 1800, 1810, 1900, 1940, 2000, 2030]), \
             patch.object(bench, "thread_time_ns", side_effect=[1, 500, 507, 800, 805, 807, 820, 825, 840, 843]):
            out = self.measure(objects=1, batch=1, iterations=3, ranges=2)
        self.assertEqual(out["wall_ns"]["samples"], 3)
        self.assertEqual((out["wall_ns"]["p50"], out["wall_ns"]["p95"], out["wall_ns"]["p99"]), (30, 40, 40))
        self.assertEqual(out["thread_cpu_ns"]["p50"], 3)
        self.assertEqual(out["timed_selected_bytes"], 3 * 2 * 576)
        self.assertEqual(out["timed_native_calls"], 3)
        self.assertEqual(out["verified_ranges"], 5)
        self.assertEqual(out["placement_checks"], 6)
        self.assertEqual(out["consumer_replicas_observed"], 0)
        self.assertEqual(out["window_used"], 0)
        self.assertEqual(out["hint_activation"], "unverified")
        self.assertEqual(len(set(self.client.intervals)), 1)

    def test_identity_independent_of_private_keys_and_sensitive_to_shape(self):
        first = self.measure(objects=5, batch=2, ranges=3)
        again = self.measure(objects=5, batch=2, ranges=3)
        other = self.measure(objects=5, batch=2, ranges=3, seed=999)
        gaps = self.measure(objects=5, batch=2, ranges=3, pattern="disjoint")
        self.assertEqual(first["workload_sha256"], again["workload_sha256"])
        self.assertNotEqual(first["workload_sha256"], other["workload_sha256"])
        self.assertNotEqual(first["workload_sha256"], gaps["workload_sha256"])
        self.assertEqual(first["timed_selected_bytes"], gaps["timed_selected_bytes"])
        self.assertEqual(first["native_calls_per_iteration"], 1)
        self.assertEqual(gaps["native_calls_per_iteration"], 3)
        self.assertEqual(gaps["verified_ranges"], 7 * 2 * 3)
        for items in self.client.batches[-7:]:
            self.assertEqual(len({k for k, _, _ in items}), 2)
            for start in (0, 3):
                offsets = [off for _, off, _ in items[start:start+3]]
                self.assertEqual(offsets, [offsets[0] + i * 1152 for i in range(3)])

    def test_packed_get_only_for_disjoint_unmerged_ranges(self):
        case = dict(objects=5, batch=2, ranges=3, pattern="disjoint")
        old = self.measure(**case)
        with patch.dict(os.environ, HISPARSE_PACKED_INTERVALS="1"):
            packed = self.measure(**case)
            merged = self.measure(**case, merge_gaps=True)
            single = self.measure(ranges=1, pattern="disjoint")
            contiguous = self.measure(ranges=3)
        self.assertEqual(old["workload_sha256"], packed["workload_sha256"])
        self.assertEqual(old["timed_requested_bytes"], packed["timed_requested_bytes"])
        self.assertEqual([out["native_calls_per_iteration"] for out in (old, packed, merged)], [3, 1, 1])
        self.assertFalse(old["packed_intervals"])
        self.assertTrue(packed["packed_get"])
        for out in (merged, single, contiguous):
            self.assertTrue(out["packed_intervals"])
            self.assertFalse(out["packed_get"])
            self.assertEqual(out["native_calls_per_iteration"], 1)

    def test_packed_control_limits_and_compact_bytes_are_checked(self):
        self.config["packed_intervals"] = True
        with self.assertRaisesRegex(bench.ProbeError, "10000"):
            self.measure(objects=4096, batch=4096, ranges=3, pattern="disjoint")
        self.assertFalse(self.client.intervals)
        original = _Batched.read_intervals

        def corrupt(client, items):
            result = original(client, items)
            result.compact_view = lambda i, n: b"wrong"
            return result

        with patch.object(_Batched, "read_intervals", corrupt), self.assertRaisesRegex(bench.ProbeError, "packed"):
            self.measure(pattern="disjoint", ranges=2)

    def test_merge_matches_the_same_logical_rows_and_bounds_the_extra_bytes(self):
        case = dict(objects=5, batch=2, ranges=3, pattern="disjoint")
        exact = self.measure(**case)
        packed = self.measure(**case, merge_gaps=True)
        self.assertEqual(exact["workload_sha256"], packed["workload_sha256"])
        self.assertEqual(packed["timed_selected_bytes"], exact["timed_requested_bytes"])
        self.assertEqual(packed["requested_bytes_per_call"], 2 * 5 * 576)
        self.assertEqual(packed["native_calls_per_iteration"], 1)
        self.assertEqual(exact["native_calls_per_iteration"], 3)
        with self.assertRaises(bench.ProbeError):
            self.measure(pattern="contiguous", merge_gaps=True)
        with self.assertRaises(bench.ProbeError):
            self.measure(objects=4, batch=4, ranges=8, pattern="disjoint", merge_gaps=True)

    def test_full_range_boundary_and_sampled_replica_checks(self):
        out = self.measure(objects=2, batch=2, ranges=8, pattern="disjoint", check_every=50)
        self.assertEqual(out["placement_checks"], 3)
        for items in self.client.batches:
            self.assertTrue(all(0 <= pos < pos + size <= 16 * 576 for _, pos, size in items))

    def test_invalid_sizes_and_oversized_batch_rejected(self):
        for kw in (dict(objects=1), dict(batch=0), dict(iterations=False), dict(ranges=9), dict(pattern="random"),
                   dict(check_every=0), dict(seed=-1), dict(warmup=-1), dict(objects=4096, chunk_bytes=65536),
                   dict(objects=12, batch=12, ranges=8)):
            with self.subTest(kw=kw), self.assertRaises(bench.ProbeError):
                self.measure(**kw)
        self.assertFalse(self.client.intervals)

    def test_bad_bytes_or_rounds_never_produce_a_timing_result(self):
        read = self.client.read_intervals
        for failure in ("payload", "rounds", "replica"):
            def damaged(items):
                values = read(items)
                if failure == "payload":
                    values[0].data = b"incorrect"
                elif failure == "rounds":
                    values.native_calls += 1
                else:
                    self.client.pages.add(items[0][0])
                return values
            with patch.object(self.client, "read_intervals", side_effect=damaged), self.assertRaises(bench.ProbeError):
                self.measure()

    def test_cli_redacts_identity_and_missing_support(self):
        with TemporaryDirectory() as tmp:
            p = Path(tmp) / "input"
            p.write_text(json.dumps(self.config))
            args = ["--config", str(p), "--consumer-id", "A", "--owner-id", "B", "--iterations", "1"]
            for supported in (True, False):
                out = io.StringIO()
                with redirect_stdout(out), patch.object(self.client, "supports_read_intervals", return_value=supported):
                    self.assertEqual(bench.main(args), 0 if supported else 77)
                self.assertNotIn("untouched", out.getvalue())
                self.assertNotIn("hs1.", out.getvalue())
