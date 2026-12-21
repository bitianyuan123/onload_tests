import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload.testing import load_test_sdk
from . import portable_onload_probe as probe, r9_pull_compare as compare
from .staged_c4_probe import _PackedKV


def _evidence(arm):
    mode, transport, hybrid = compare.ROUTES[arm]
    stats = dict(n=2, p50=10, p95=20, p99=25, max=30)
    tx = dict(row_requests=12, row_unique=8, row_hits=4, row_unique_hits=2,
              row_selected_bytes=120, row_unique_bytes=80, row_hit_bytes=40, row_unique_hit_bytes=20,
              read_host_cache_selected_bytes=40, row_batches=2, row_fill_bytes=20 if hybrid else 60)
    if hybrid:
        tx.update(pull_fill_bytes=20, pull_fill_rail_0_bytes=20, pull_fill_completions=2,
                  pull_fill_wrs=2, read_rh2d_pages=4)
    if transport == "pull":
        lane, sent = ("pull_gpu", 80) if hybrid else ("pull_staged", 60)
        tx.update({lane + "_bytes": sent, lane + "_rail_0_bytes": sent, lane + "_completions": 6, lane + "_wrs": 6})
        tx.update(pull_unique_bytes=60, pull_selected_bytes=80)
    return dict(status="verified", cleanup="purged", all_hit_unchanged=True, group_refs=True, output_sha256="same",
                capabilities=dict(device="cuda", backend="datasystem", route=mode, intervals=transport, host_fill="rows"),
                trace=dict(steps=2, objects=1, fanout=2, row_bytes=10, ranges=3, pattern="sticky"),
                selected_bytes=120, unique_source_bytes=80, admission_ns=30, release_ns=20, teardown_ns=10,
                admission=dict(sdk=dict(resolve_calls=1), transfer=dict(pull_prepared_objects=1)),
                evidence=dict(transfer=tx, sdk={}), measured_source_bytes=None if transport == "pull" else 60,
                cold_group_bytes=60, planned_source_bytes=60,
                steps=dict(all=dict(wall_ns=stats, call_ns=stats, thread_cpu_ns=stats), first=dict(wall_ns=10)),
                row_cache=probe.row_accounting(tx, 120, 80, 10, 4, 2))


class TestRowCompare(TestCase):
    def test_warmup_keeps_resident_gauges_and_excludes_hit_counters(self):
        values = probe._delta(dict(row_resident=3, row_protected=1, row_hits=8),
                              dict(row_resident=2, row_protected=1, row_hits=5))
        self.assertEqual(values, dict(row_resident=3, row_protected=1, row_hits=3))

    def test_sticky_reuses_some_rows_on_each_page(self):
        seen = {}
        for step in range(-2, 10):
            label, requests, expected = probe._plan(step, 917, 4, 3, "sticky", 64, 12, 6, 2)
            self.assertEqual(label, "sticky")
            self.assertEqual(len(requests), 8)
            self.assertTrue((expected.reshape(-1, 12)[::2] == 255).all())
            for page in range(4):
                pair = requests[2 * page:2 * page + 2]
                self.assertEqual([entry.page for entry in pair], [2 * page, 2 * page + 1])
                rows = {src for entry in pair for src, _ in entry.pairs}
                self.assertEqual(len(rows), 4)
                self.assertIn((917 + page) % 64, rows)
                seen.setdefault(page, set()).update(rows)
        self.assertTrue(all(len(rows) > 4 for rows in seen.values()))
        with self.assertRaises(ValueError):
            probe.run({}, mode="staged", ranges=1, pattern="sticky")

    def test_sticky_uses_actual_distinct_rows_with_saturated_fanout(self):
        kv = _PackedKV()
        kv.init = Mock()
        modules = {"yr.datasystem.hisparse": load_test_sdk(),
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: kv)}
        config = dict(local=dict(host="local", port=1), window_bytes=65536, packed_intervals=True)
        with patch.dict(sys.modules, modules), patch.dict(os.environ, HISPARSE_READ_POLICY="3",
                HISPARSE_INTEGRITY_MODE="1", HISPARSE_SPARSE_CHUNK_BYTES="0"):
            result = probe.run(config, mode="staged", steps=5, warmup=2, objects=2, ranges=2, pattern="sticky",
                               row_bytes=576, page_rows=8, fanout=8, seed=917)
        self.assertEqual(result["trace"]["published"], 2)
        self.assertEqual(result["steps"]["sticky"]["wall_ns"]["n"], 5)
        self.assertEqual(result["unique_source_bytes"], 5 * 2 * 8 * 576)
        self.assertEqual(result["measured_source_bytes"], result["unique_source_bytes"])
        self.assertFalse(kv.objects)

    def test_strict_required_rejects_cache_and_hybrid_must_enable_background(self):
        config = dict(row_cache={"capacity_bytes": 65536})
        with self.assertRaisesRegex(ValueError, "strict required"):
            probe._settings(config, None, "required", "cuda")
        with self.assertRaisesRegex(ValueError, "background READ"):
            probe._settings(config, None, "required", "cuda", True)
        config["row_cache"]["background_read"] = {"max_pending_bytes": 65536}
        probe._settings(config, None, "required", "cuda", True)
        with self.assertRaisesRegex(ValueError, "select one"):
            probe._settings(dict(config, host_cache={}), None, "required", "cuda", True)

    def test_rows_partial_hit_metrics_and_failed_evidence(self):
        results = {name: _evidence(name) for name in compare.ROUTES if name.endswith("-rows")}
        arms = compare.review(results)["arms"]
        self.assertEqual(arms["pull-host-rows"]["combined_read_bytes"], 60)
        self.assertEqual(arms["pull-gpu-rows"]["combined_read_bytes"], 100)
        self.assertIsNone(arms["write-rows"]["combined_read_bytes"])
        for arm in arms.values():
            summary = arm["row_cache"]
            self.assertEqual(summary["full_batch_hit_ratio"], 0)
            self.assertEqual(summary["unique_hit_ratio"], 0.25)
            self.assertEqual(summary["consumer_hit_ratio"], 1 / 3)
        for counter, bad in (("row_hits", 0), ("row_full_hit_batches", 1), ("row_unique_hits", -1),
                             ("row_unique_bytes", 120), ("read_host_cache_selected_bytes", 20),
                             ("pull_fill_bytes", 0), ("pull_unique_bytes", 80), ("read_rh2d_pages", 0)):
            row = _evidence("pull-gpu-rows")
            row["evidence"]["transfer"][counter] = bad
            with self.subTest(counter=counter), self.assertRaises(ValueError):
                compare.review({"pull-gpu-rows": row})
        with self.assertRaisesRegex(ValueError, "route or cleanup"):
            compare.review({"packed": _evidence("packed-rows")})

    def test_cli_propagates_hybrid_only_to_required_rows(self):
        def run(command, stdout, env):
            name = command[command.index("--config") + 1]
            self.assertEqual(command[command.index("--pattern") + 1], "sticky")
            self.assertEqual("--hybrid" in command, name in ("pull-gpu-rows", "write-rows"))
            stdout.write(json.dumps(_evidence(name)).encode())
            return SimpleNamespace(returncode=0)

        with TemporaryDirectory() as directory, patch.object(compare.subprocess, "run", side_effect=run), \
                patch("builtins.print"):
            out = Path(directory) / "arms"
            args = ["--out", str(out), "--pattern", "sticky", "--reverse"]
            for name in compare.ROUTES:
                if name.endswith("-rows"):
                    args.extend(("--arm", name, name))
            self.assertEqual(compare.main(args), 0)
            self.assertEqual(len(json.loads((out / "summary.json").read_text())["arms"]), 4)
