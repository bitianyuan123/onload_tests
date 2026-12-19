from contextlib import redirect_stdout
from io import StringIO
import json
import os
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk
from . import staged_c4_probe as c4
from .test_exact_interval_probe import _Reader
from .test_packed_interval_probe import _PackedClient


class StagedC4ProbeTest(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {k: v for k, v in os.environ.items() if not k.startswith("HISPARSE_")}, clear=True)
        env.start()
        self.addCleanup(env.stop)

    def test_shapes_and_distinct_temporal_patterns(self):
        trace = c4._trace(917)
        self.assertEqual(sorted(map(len, trace)), [1]*7 + [2]*5 + [3]*4 + [4]*4 + [5, 6, 6, 7, 7, 8, 10, 14])
        slots = [slot for group in trace for _, slot in group]
        self.assertEqual(len(slots), 108)
        self.assertEqual(len(set(slots)), 108)
        self.assertEqual({s // 64 for s in slots}, set(range(8)))
        for group in trace:
            self.assertEqual(len({row for row, _ in group}), len(group))
        base = c4._plan(trace, "fixed", 0)
        self.assertEqual(base, c4._plan(trace, "fixed", 1))
        self.assertEqual(base, c4._plan(trace, "shift", 64))
        self.assertEqual(base, c4._plan(trace, "switch", 1))
        self.assertNotEqual(base, c4._plan(trace, "shift", 1))
        self.assertTrue(all(k == i+28 and left == right for (i, left), (k, right)
                            in zip(base, c4._plan(trace, "switch", 2), strict=True)))

    def test_same_selected_rows_under_page_exact_and_private_scopes(self):
        for pattern in ("fixed", "shift", "switch"):
            opts = dict(pattern=pattern, warmup=1, iterations=3)
            page = c4.probe(**opts)
            with patch.dict(os.environ, HISPARSE_READ_POLICY="exact", HISPARSE_INTEGRITY_MODE="standard"):
                exact = c4.probe(**opts)
                private = c4.probe(private_scopes=True, **opts)
            for field in ("output_sha256", "workload_sha256"):
                self.assertEqual(len({r[field] for r in (page, exact, private)}), 1)
            for r in (page, exact, private):
                self.assertEqual(r["transfer"]["read_selected_bytes"], 3*63072)
                self.assertEqual(r["guard_bytes_per_step"], 9*37440 - 63072)
                self.assertEqual(r["window_used"], 0)
                self.assertEqual(r["verified_steps"], 4)
            self.assertEqual(page["sdk"]["materialized_bytes"], 3*1048320)
            self.assertEqual(exact["sdk"]["materialized_bytes"], 3*63072)
            self.assertEqual(exact["sdk_materialized_per_selected"], 1)
            self.assertEqual(exact["sdk"]["read_native_calls"], 3)
            self.assertEqual(private["objects"], 56 if pattern == "switch" else 28)

    def test_exact_private_scopes_independent_widths_and_cache_residency(self):
        env = dict(HISPARSE_READ_POLICY="exact", HISPARSE_INTEGRITY_MODE="standard", HISPARSE_SCOPED_READS="1",
                   HISPARSE_STAGED_ACQUIRE_PAGES="7", HISPARSE_STAGED_SUBMIT_PAGES="2",
                   HISPARSE_STAGED_CACHE_BYTES="1048576", HISPARSE_STAGED_CACHE_ENTRIES="56")
        with patch.dict(os.environ, env):
            for pattern, hits in (("fixed", 112), ("shift", 0), ("switch", 84)):
                result = c4.probe(pattern=pattern, private_scopes=True, warmup=2, iterations=4)
                tx = result["transfer"]
                self.assertEqual(tx["read_scoped_pages"], 112)
                self.assertEqual(tx["read_staged_acquire_batches"], 16)
                self.assertEqual(tx["read_staged_submit_batches"], 64)
                self.assertEqual(tx.get("read_staged_cache_hits", 0), hits)
                self.assertEqual(tx["read_staged_cache_misses"], 112-hits)
                self.assertEqual(tx["read_sparse_bytes"], 4*63072)
                self.assertEqual(tx["read_sparse_raw_cold_bytes"], (4-hits//28)*63072)
                self.assertEqual(result["sdk"]["materialized_bytes"], (4-hits//28)*63072)
                self.assertEqual(tx["read_staged_cache_capacity_bytes"], 1048576)
                self.assertEqual(tx["read_staged_cache_entries"], 28 if pattern == "fixed" else 56)
                self.assertGreater(tx["read_staged_cache_used_bytes"], 0)
                self.assertEqual(result["window_used"], 0)

    def test_only_gather_is_timed_and_warmup_is_separate(self):
        with patch.object(c4, "perf_counter_ns", side_effect=[0, 900, 910, 920, 940, 970, 1000, 1020]), \
                patch.object(c4, "thread_time_ns", side_effect=[1, 500, 507, 510, 520, 528, 530, 535]):
            result = c4.probe(warmup=1, iterations=3)
        self.assertEqual(result["wall_ns"], dict(samples=3, mean=20, p50=20, p95=30, p99=30))
        self.assertEqual(result["warmup_wall_ns"]["p99"], 900)
        self.assertEqual(result["thread_cpu_ns"]["p50"], 5)
        self.assertEqual(result["sdk"]["materializations"], 84)

    def test_scoped_lease_batching_and_deterministic_output(self):
        opts = dict(private_scopes=True, warmup=0, iterations=2)
        separate = c4.probe(**opts)
        with patch.dict(os.environ, HISPARSE_SCOPED_READS="1"):
            merged = c4.probe(**opts)
        self.assertEqual(merged["output_sha256"], separate["output_sha256"])
        self.assertNotEqual(merged["workload_sha256"], c4.probe(seed=981, **opts)["workload_sha256"])
        self.assertTrue(merged["scoped_reads"])
        self.assertIsNone(merged["warmup_wall_ns"])
        self.assertEqual(separate["sdk"]["read_native_calls"], 56)
        self.assertEqual(merged["sdk"]["read_native_calls"], 2)

    def test_corrupt_guard_scale_value_or_latest_slot_fails_even_in_warmup(self):
        gather = c4.PageTransfer.gather_batch
        block, row = divmod(c4._trace(917)[0][0][1], 64)
        for offset in (block*37440 + row*576, block*37440 + 36864 + row*8, 37439, 8*37440):
            def corrupt(tx, items, **kwargs):
                gather(tx, items, **kwargs)
                items[0][1][offset] ^= 1

            with self.subTest(offset=offset), patch.object(c4.PageTransfer, "gather_batch", corrupt):
                with self.assertRaisesRegex(c4.ProbeError, "mismatch at step -1"):
                    c4.probe(warmup=1, iterations=1)

    def test_unknown_completion_does_not_retire_active_requests(self):
        held = []
        with patch.object(c4, "_quarantined", held), patch.object(
                c4.PageTransfer, "gather_batch", side_effect=c4.DrainError("unconfirmed")):
            with self.assertRaisesRegex(c4.DrainError, "unconfirmed"):
                c4.probe(warmup=0, iterations=1)
        cleanup, tx, _ = held.pop()
        self.assertTrue(tx.store._writer.objects)
        cleanup.close()
        self.assertFalse(tx.store._writer.objects)

    def test_worker_path_checks_placement_and_cleans_up_on_failure(self):
        reader, writer = _Reader(), _PackedClient()
        reader.objects = writer.objects
        clients = {"a": reader, "b": writer}
        modules = {"yr.datasystem.hisparse": load_test_sdk(),
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: clients[kw["host"]])}
        config = dict(local=dict(host="a", port=1), owner=dict(host="b", port=2), namespace="unchanged",
                      durable=True, rh2d_mode="required", integrity_mode="standard", window_bytes=4 << 20)
        with patch.dict(sys.modules, modules), patch.dict(os.environ, HISPARSE_READ_POLICY="exact"):
            for private in (False, True):
                result = c4.probe(config, "B", "A", warmup=1, iterations=2, private_scopes=private)
                self.assertEqual(result["backend"], "datasystem")
                self.assertEqual(result["consumer_replicas_after"], 0)
                self.assertEqual(result["sdk_materialized_per_selected"], 1)
                self.assertEqual(writer.objects, {"unrelated": b"preserve"})
            with patch.object(reader, "damage", "corrupt"), self.assertRaisesRegex(c4.ProbeError, "mismatch"):
                c4.probe(config, "B", "A", warmup=0, iterations=1)
        self.assertEqual(writer.objects, {"unrelated": b"preserve"})
        self.assertTrue(config["durable"])
        self.assertEqual(config["namespace"], "unchanged")

    def test_invalid_options_and_unavailable_cuda_are_not_success(self):
        for options in (dict(owner_id="B"), dict(pattern="missing"), dict(iterations=0), dict(warmup=-1),
                        dict(config=dict(backend="mooncake")), dict(config={}, owner_id="A", consumer_id="A")):
            with self.subTest(options=options), self.assertRaises(c4.ProbeError):
                c4.probe(**options)
        output = StringIO()
        with redirect_stdout(output), patch.dict(sys.modules, {"torch": None}):
            self.assertEqual(c4.main(["--device", "cuda"]), 77)
        self.assertEqual(json.loads(output.getvalue())["status"], "BLOCKED")
