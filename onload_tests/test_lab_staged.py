import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import torch

from . import lab_review, lab_staged as lab
from .lab_source import Resolver
from .residency_matrix import plan
from .staged_c4_sweep import settings


class LabReplayTest(unittest.TestCase):
    def args(self, arm, *extra):
        return lab.arguments(["--lab-root", ".", "--vllm-root", ".", "--arm", arm, "--out", ".", *extra])

    def test_export_same_plan_with_one_storage(self):
        packed, legacy = Resolver(None, True), Resolver(None, False)
        p = dict(counts=torch.zeros(1, dtype=torch.int32))
        packed.bind(plan=p)
        self.assertEqual(p["counts"].data_ptr()-p["sources"].data_ptr(), 6144)
        self.assertEqual(p["targets"].data_ptr()-p["sources"].data_ptr(), 4096)
        p["sources"][0].copy_(torch.arange(512, dtype=torch.int64))
        p["targets"][0].copy_(torch.arange(512, dtype=torch.int32).flip(0))
        for count in (-1, 0, 108, 512, 513):
            p["counts"].fill_(count)
            if 0 <= count <= 512:
                self.assertEqual(packed.export(p), legacy.export(p))
            else:
                for path in (packed, legacy):
                    with self.assertRaises(lab.ProbeError):
                        path.export(p)

    def test_route_guards(self):
        for a in (self.args("page", "--placement", "local"),
                  self.args("lease", "--window-bytes", "37440"),
                  self.args("lease", "--cache-bytes", "37439"),
                  self.args("page", "--lease-reserve-bytes", "37440"),
                  self.args("exact", "--admission-hits", "2"),
                  self.args("lease", "--ipc", "exclusive"),
                  self.args("lab-width", "--sequence", "decode"),
                  self.args("lab-width", "--acquire", "8", "--submit", "4"),
                  self.args("lab-pins", "--acquire", "28"), self.args("lab-pairs", "--standard"),
                  self.args("overlap", "--lab-client"), self.args("hbm", "--owner-id", "X"),
                  self.args("page", "--acquire", "2", "--submit", "8")):
            with self.assertRaises(lab.ProbeError):
                lab._options(a)
        for arm in ("mapped", "native", "registered"):
            with self.assertRaises(lab.Unsupported):
                lab._options(self.args(arm))

    def test_dual_registration_not_hidden_by_host_only(self):
        with tempfile.TemporaryDirectory() as folder:
            config = Path(folder) / "config.json"
            values = dict(local=dict(host="a", port=1), owner=dict(host="b", port=1))
            args = ["--config", str(config), "--placement", "remote",
                    "--owner-id", "b", "--consumer-id", "a", "--device", "cuda"]
            with patch.object(lab.ops, "open_store") as create:
                for arm in ("page", "registered"):
                    a = self.args(arm, *args)
                    if arm == "registered":
                        values.update(host_cache=dict(fill_path="dualreg"))
                    config.write_text(json.dumps(values))
                    with settings(lab._options(a)):
                        lab._store(a)
                    self.assertEqual(create.call_args.kwargs["host_only"], arm == "page")
                    self.assertEqual(create.call_args.args[0]["rh2d_mode"], "staged")
                config.write_text(json.dumps(dict(values, rh2d_mode="required")))
                with settings(lab._options(a)), self.assertRaises(lab.ProbeError):
                    lab._store(a)

    def test_trace_write_read_and_warmup(self):
        rows = [dict(write_begin_ns=i, start_ns=i+1, resolve_submit_ns=1, plan_export_ns=1,
                     onload_ns=6, step=2, warmup=not i) for i in (0, 10)]
        calls = [dict(start_ns=i, wall_ns=3100000) for i in (4, 10, 12, 13)]
        self.assertEqual(lab._classify(rows, calls)["sdk_over_3ms"], 1)
        self.assertEqual([x["stage"] for x in calls], ["read", "write", "other", "read"])
        calls.append(dict(start_ns=13, wall_ns=3200000, tid=47))
        self.assertEqual(lab._classify(rows, calls, writer_tid=47)["sdk_over_3ms"], 1)
        self.assertEqual(calls[-1]["stage"], "async_write")
        calls.append(dict(start_ns=13, wall_ns=3200000, tid=48))
        self.assertEqual(lab._classify(rows, calls, writer_tid=47, retire_tid=48)["sdk_over_3ms"], 1)
        self.assertEqual(calls[-1]["stage"], "async_retire")

    def test_slow_event_must_match_thread_and_time(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "summary.json").write_text(json.dumps(
                dict(status="CAPTURED", mode="bpf", pid=4, bpf_window_ns=[0, 100])))
            (root / "bpf.txt").write_text("slow_offcpu tid=4 start=11 wake=15 end=17\n"
                                          "slow_syscall tid=5 nr=7 start=12 duration=5\n"
                                          "slow_syscall tid=4 nr=7 start=12 duration=30\n")
            evidence = lab_review._slow_events(root, [dict(tid=4, start_ns=10, wall_ns=10, ordinal=1)])
            self.assertEqual(len(evidence["contained_examples"]), 1)
            self.assertEqual(evidence["contained_examples"][0]["wake_to_run_ns"], 2)

    def test_residency_configs(self):
        env = dict(HISPARSE_LAB_RANGE_CACHE_BYTES=65536, HISPARSE_READ_POLICY=3,
                   HISPARSE_INTEGRITY_MODE=1, HISPARSE_PACKED_INTERVALS=1,
                   HISPARSE_LAB_MAPPED_GATHER=1, HISPARSE_PACK_READS=1)
        def build(**overrides):
            return plan("smoke", arms=("staged",), policies={"staged": dict(env={**env, **overrides})})
        build()
        for invalid in (dict(HISPARSE_STAGED_CACHE_BYTES=512), dict(HISPARSE_PACKED_INTERVALS=0),
                        dict(HISPARSE_READ_POLICY=2), dict(HISPARSE_PACK_READS=0), dict(HISPARSE_MAP_HOST=1)):
            with self.assertRaises(ValueError):
                build(**invalid)

    @unittest.skipUnless(os.getenv("HISPARSE_LAB_ROOT") and os.getenv("HISPARSE_VLLM_ROOT"),
                         "requires the two source checkouts")
    def test_real_lab_replay(self):
        args = ["--lab-root", os.environ["HISPARSE_LAB_ROOT"], "--vllm-root", os.environ["HISPARSE_VLLM_ROOT"],
                "--diagnose", "--sequence", "decode", "--steps", "8"]
        with tempfile.TemporaryDirectory() as folder:
            paths = []
            for arm in ("hbm", "pinned", "lab-rows", "lab-pairs", "lab-pins",
                        "page", "lease", "page-copy", "exact", "repeat", "overlap"):
                paths.append(Path(folder) / arm)
                self.assertEqual(lab.main([*args, "--arm", arm, "--verify-reclaim", "--out", str(paths[-1])]), 0)
            results = lab_review.compare(paths)["runs"]
            for row in results[-6:]:
                self.assertEqual(row["reclaim"]["remaining"], 0)
                self.assertEqual(row["reclaim"]["versions"], 66)
            for row in results[-5:-3] + results[-2:]:
                cache = row["cache"]
                total = cache["read_staged_cache_batches"]
                self.assertGreaterEqual(total, 8)
                self.assertLess(cache["read_staged_cache_full_hit_batches"], total)
            self.assertLess(results[-1]["active"]["totals"]["materialized_bytes"],
                            results[-3]["active"]["totals"]["materialized_bytes"])
            args[args.index("decode")] = "second"
            for submit in (2, 28):
                folder2 = Path(folder) / f"width-{submit}"
                self.assertEqual(lab.main([*args, "--arm", "lab-width", "--acquire", "28",
                                           "--submit", str(submit), "--iterations", "2", "--warmup", "0",
                                           "--out", str(folder2)]), 0)
                counts = lab_review.inspect(folder2)[1]["active"]["totals"]
                self.assertEqual((counts["read_native_calls"], counts["read_submits"]), (2, 56 // submit))
            summary = paths[-1] / "summary.json"
            s = json.loads(summary.read_text())
            s["diagnostic"] = False
            summary.write_text(json.dumps(s))
            with self.assertRaisesRegex(ValueError, "different replay"):
                lab_review.compare(paths)
            s["totals"]["materialized_bytes"] += 1
            summary.write_text(json.dumps(s))
            with self.assertRaisesRegex(ValueError, "stale"):
                lab_review.inspect(paths[-1])
