import json
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from . import portable_onload_probe as probe, r9_pull_compare as compare


def _arm(name, steps=128):
    route, intervals, _ = compare.ROUTES[name]
    pages = 2 * steps
    selected, unique = 60 * steps, 40 * steps
    sdk, rails, extra = {}, {}, {}
    tx = dict(read_pages=pages, read_selected_bytes=selected)
    if route == "required":
        tx["read_rh2d_pages"] = pages
    if name == "write":
        tx.update(read_owner_batches=steps, read_owner_batch_pages=pages, read_rh2d_selected_bytes=selected)
        rails["rail_0"] = dict(device_gather_calls=steps, posted_bytes=selected, completed_bytes=selected,
                               posted_wrs=pages, completed_wrs=pages, cq_batches=steps, cq_errors=0)
    elif name in ("rounds", "packed"):
        sdk["read_native_calls"] = steps
    else:
        lane, traffic = ("pull_gpu", selected) if name == "pull-gpu" else ("pull_staged", unique)
        tx.update(pull_selected_bytes=selected, pull_unique_bytes=unique)
        if name == "pull-host":
            tx["read_pull_staged_pages"] = pages
        else:
            tx.update(pull_bar1_windows=1, pull_bar1_registered_bytes=65536)
            extra["bar1_after_close"] = dict(pull_bar1_windows=0, pull_bar1_registered_bytes=0)
        tx.update({lane + "_" + key: n for key, n in dict(bytes=traffic, rail_0_bytes=traffic,
                  batches=steps, posts=pages, wrs=pages, sges=pages, completions=pages).items()})
    stats = dict(n=steps, p50=10, p95=20, p99=25 if name == "pull-gpu" else 50, max=60)
    return dict(status="verified", cleanup="purged", all_hit_unchanged=True, output_sha256="same", group_refs=True,
                capabilities=dict(device="cuda", backend="datasystem", route=route, intervals=intervals, host_fill="none"),
                trace=dict(steps=steps, seed=917, objects=1, fanout=2, ranges=3, row_bytes=10,
                           page_rows=64, pattern="mixed", layout="linear", warmup=0, cold_groups=4),
                steps=dict(all=dict(wall_ns=stats, thread_cpu_ns=stats, call_ns=stats), first=dict(wall_ns=15)),
                admission=dict(sdk=dict(resolve_calls=1), transfer=dict(pull_prepared_objects=1)),
                evidence=dict(transfer=tx, sdk=sdk, rails=rails, **extra), admission_ns=1, release_ns=2, teardown_ns=3,
                selected_bytes=selected, unique_source_bytes=unique, cold_group_bytes=unique, planned_source_bytes=unique,
                measured_source_bytes=None if intervals == "pull" else unique)


def _arms(steps=128):
    return {name: _arm(name, steps) for name in ("packed", "write", "pull-host", "pull-gpu")}


class TestRh2dComparison(TestCase):
    def test_warmup_preserves_active_windows_without_counting_old_registrations(self):
        gauges = dict(pull_bar1_windows=1, pull_bar1_registered_bytes=65536, pull_bar1_registrations=2)
        self.assertEqual(probe._delta(gauges, gauges), dict(gauges, pull_bar1_registrations=0))

    def test_requires_three_distinct_paths_and_does_not_claim_hardware_proof(self):
        rows = _arms(1024)
        report = compare.review(rows, require_rh2d=True)
        self.assertFalse(report["physical_transport_verified"])
        result = report["rh2d_comparison"]
        self.assertFalse(result["p99_exploratory"])
        self.assertEqual(result["baseline_over_gpu_read"]["write"], dict(wall_p99=2, thread_cpu_p99=2))
        del rows["packed"]
        self.assertTrue(compare.review(rows, require_rh2d=True, diagnostic=True)["rh2d_comparison"]["p99_exploratory"])
        del rows["pull-host"]
        with self.assertRaisesRegex(ValueError, "at least one"):
            compare.review(rows, require_rh2d=True)

    def test_rejects_swapped_routes_missing_receipts_and_source_amplification(self):
        for arm, section, key, invalid in (
            ("pull-gpu", "transfer", "pull_staged_wrs", 1), ("pull-gpu", "transfer", "pull_gpu_posts", 0),
            ("pull-gpu", "transfer", "pull_bar1_windows", 0), ("pull-gpu", "bar1_after_close", "pull_bar1_windows", 1),
            ("pull-gpu", "transfer", "read_owner_batches", 1), ("pull-gpu", "transfer", "pull_unique_bytes", 1),
            ("pull-host", "transfer", "read_pull_staged_pages", 0), ("pull-host", "transfer", "pull_gpu_bytes", 1),
            ("write", "transfer", "read_owner_batches", 0), ("write", "transfer", "read_owner_batch_pages", 1),
            ("write", "rail_0", "completed_bytes", 0), ("write", "rail_0", "cq_errors", 1),
            ("write", "rail_0", "completed_wrs", 1), ("write", "rail_0", "device_gather_calls", 1),
            ("packed", "sdk", "read_native_calls", 0), ("packed", "transfer", "read_sparse_fallback_pages", 1),
            ("packed", "report", "measured_source_bytes", 1), ("packed", "trace", "seed", 1),
        ):
            rows = _arms()
            row = rows[arm]
            sections = dict(row["evidence"], rail_0=row["evidence"]["rails"].get("rail_0"), report=row,
                            trace=row["trace"])
            sections[section][key] = invalid
            with self.subTest(arm=arm, key=key), self.assertRaises(ValueError):
                compare.review(rows, require_rh2d=True)

    def test_exact_fanout_and_c4_against_both_sdk_readers(self):
        from hisparse_onload.testing import load_test_sdk
        from .staged_c4_probe import _PackedKV

        for kind, options, calls in (
            ("linear", dict(objects=4, fanout=2, ranges=3), 512),
            ("c4", dict(pattern="spread", row_bytes=584, objects=8, ranges=4, fanout=1), 548),
        ):
            outputs = set()
            for name in ("rounds", "packed"):
                kv = _PackedKV()
                kv.init = Mock()
                modules = {"yr.datasystem.hisparse": load_test_sdk(),
                           "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: kv)}
                config = dict(namespace="test", local=dict(host="local", port=1), window_bytes=4 << 20)
                with patch.dict(sys.modules, modules), patch.dict(os.environ, HISPARSE_READ_POLICY="3",
                        HISPARSE_INTEGRITY_MODE="1", HISPARSE_SPARSE_CHUNK_BYTES="0",
                        HISPARSE_PACKED_INTERVALS=str(int(name == "packed"))):
                    row = probe.run(config, mode="staged", layout=kind, seed=917, steps=128, warmup=0, **options)
                self.assertFalse(kv.objects)
                compare._check_route(name, row)
                self.assertEqual(row["capabilities"]["intervals"], name)
                outputs.add(row["output_sha256"])
                sdk = row["evidence"]["sdk"]
                self.assertEqual(sdk["read_native_calls"], calls if name == "rounds" else 128)
                self.assertEqual(sdk["sparse_copy_bytes"], row["unique_source_bytes"] if name == "rounds" else 0)
            self.assertEqual(len(outputs), 1)

    def test_seal_staged_baseline_is_not_packed(self):
        rows = _arms()
        rows["rounds"] = _arm("rounds")
        rows["rounds"]["evidence"]["sdk"].update(sparse_copy_bytes=123, read_native_calls=512)
        summary = compare.review(rows, require_rh2d=True)
        self.assertEqual(summary["arms"]["rounds"]["reader"]["sparse_copy_bytes"], 123)
        self.assertEqual(summary["arms"]["packed"]["reader"]["read_native_calls"], 128)
        for key in ("cold_group_bytes", "planned_source_bytes", "measured_source_bytes"):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "uncached"):
                compare.review(dict(rows, rounds=dict(rows["rounds"], **{key: 0})), require_rh2d=True)
        with self.assertRaisesRegex(ValueError, "failed route"):
            compare.review(dict(rows, rounds=_arm("packed")), require_rh2d=True)

    def test_cli_rounds_and_packed_share_config_without_changing_owner(self):
        def run(command, stdout, env):
            config = command[command.index("--config") + 1]
            if config == "staged":
                name = {"0": "rounds", "1": "packed"}[env["HISPARSE_PACKED_INTERVALS"]]
            else:
                name = config
                self.assertNotIn("HISPARSE_PACKED_INTERVALS", env)
            stdout.write(json.dumps(_arm(name)).encode())
            return SimpleNamespace(returncode=0)

        with TemporaryDirectory() as directory, patch.object(compare.subprocess, "run", side_effect=run), \
                patch.dict(os.environ), patch("builtins.print"):
            os.environ.pop("HISPARSE_PACKED_INTERVALS", None)
            out = Path(directory) / "pair"
            self.assertEqual(compare.main(["--out", str(out), "--require-rh2d", "--steps", "128",
                "--objects", "1", "--row-bytes", "10", "--arm", "rounds", "staged", "--arm", "packed", "staged",
                "--arm", "write", "write", "--arm", "pull-gpu", "pull-gpu"]), 0)
            self.assertNotIn("HISPARSE_PACKED_INTERVALS", os.environ)

    def test_cli_reverse_and_short_screen(self):
        def run(command, stdout, env):
            stdout.write(json.dumps(_arm(command[command.index("--config") + 1])).encode())
            return SimpleNamespace(returncode=0)

        with TemporaryDirectory() as directory, patch.object(compare.subprocess, "run", side_effect=run), \
                patch("builtins.print"):
            out = Path(directory) / "comparison"
            args = ["--out", str(out), "--require-rh2d", "--reverse", "--steps", "128",
                    "--objects", "1", "--row-bytes", "10"]
            for name in _arms():
                args.extend(("--arm", name, name))
            self.assertEqual(compare.main(args), 0)
            report = json.loads((out / "summary.json").read_text())
            self.assertEqual(report["order"], list(reversed(_arms())))
            self.assertTrue(report["rh2d_comparison"]["p99_exploratory"])
            args[1] = str(Path(directory) / "stale")
            with self.assertRaisesRegex(ValueError, "requested trace"):
                compare.main([*args, "--seed", "918"])

    def test_fixed_holder_target_for_every_arm_and_bar1_only_for_gpu_read(self):
        def run(command, stdout, env):
            name = command[command.index("--config") + 1]
            self.assertEqual(command[command.index("--gpu-target-factory") + 1], "site:holder")
            self.assertEqual("--prepare-bar1" in command, name == "pull-gpu")
            stdout.write(json.dumps(dict(_arm(name), holder_target=True,
                                         bar1_prepare_ns=123 if name == "pull-gpu" else 0)).encode())
            return SimpleNamespace(returncode=0)

        with TemporaryDirectory() as directory, patch.object(compare.subprocess, "run", side_effect=run), \
                patch("builtins.print"):
            out = Path(directory) / "paired"
            args = ["--out", str(out), "--require-rh2d", "--gpu-target-factory", "site:holder",
                    "--prepare-bar1", "--steps", "128", "--objects", "1", "--row-bytes", "10"]
            for name in _arms():
                args.extend(("--arm", name, name))
            self.assertEqual(compare.main(args), 0)
            rows = json.loads((out / "summary.json").read_text())["arms"]
            self.assertEqual(rows["pull-gpu"]["bar1_prepare_ns"], 123)
