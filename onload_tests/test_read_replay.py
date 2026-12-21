"""CPU replay of private scopes with synthetic BAR1 gauges."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from . import read_replay as read
from . import residency_matched as matched
from . import residency_matrix as matrix
from .r9_private_loopback import run
from .r9_pull_loopback import setup, direct_mock, _C4
from .r9_seal_grid import grid
from .test_residency_breakdown import _capture


class DecodeReadTests(TestCase):
    def test_same_write_protocol(self):
        policies = grid("screen", {}, {"env": {"HISPARSE_NATIVE_NX_BATCH": 0}}, extended=True)["g4d1"]
        p = matched.plan("screen", group="strategy", read_matrix="full", join_read=True,
                         five=True, policies=policies, diagnostic=True)
        from . import replay as cli

        self.assertEqual(len(p["arms"]), 8)
        for arm in p["arms"][2:]:
            env = p["policies"][arm]["env"]
            self.assertEqual(env["HISPARSE_SEAL_BATCH_PAGES"], 4)
            self.assertEqual(env.get("HISPARSE_DIRECT_ASYNC_SEAL", 0), int(arm in read.DIRECT))
            self.assertEqual(env["HISPARSE_PACKED_INTERVALS"], int(arm == "packed"))
            self.assertEqual(env.get("HISPARSE_PULL_JOIN", 0), int(arm == "pull-gpu"))
            flags = [*matrix.flags(p, "check", arm), "--describe", "--gpu-target-factory", "site:target"]
            self.assertNotIn("--sample-worker-placement", flags)
            if arm in read.PULL:
                flags.extend(["--read-config", "overlay"])
            with patch.dict("os.environ", {k: str(v) for k, v in env.items()}):
                description = cli.execute(cli.parser(flags).parse_args(flags))
            self.assertEqual(description["status"], "PLAN")
            self.assertEqual(description["residency_arm"], arm)
        for override in ({"HISPARSE_READ_POLICY": 2}, {"HISPARSE_INTEGRITY_MODE": 2},
                         {"HISPARSE_SCOPED_READS": 1}):
            with self.assertRaises(ValueError):
                matched.plan("screen", group="strategy", read_matrix="direct",
                             policies={"pull-gpu": {"env": override}})

    def test_overlay_cannot_change_store(self):
        with TemporaryDirectory() as folder:
            p = Path(folder) / "private.json"
            base = dict(namespace="one", rh2d_provider="multirail", rh2d_multirail=dict(rails=["one"]))
            overlay = dict(read_transport=dict(foreground="read", provider="site_pull"))
            p.write_text(json.dumps(overlay))
            self.assertEqual(read.configure(base, "pull-gpu", p), dict(namespace="one", **overlay))
            self.assertIn("rh2d_provider", base)
            p.write_text(json.dumps(dict(overlay, namespace="two")))
            with self.assertRaises(ValueError):
                read.configure(base, "pull-host", p)

    def test_join_bounds_and_alias(self):
        channel, tx, refs = setup("required", objects=2)
        self.addCleanup(tx.close_reads)
        self.addCleanup(tx.retain_read_cache(refs))
        n = _C4.page_bytes
        slab = bytearray(n * 2)

        def entry(i, dst):
            return tx, str(i), (refs[i], dst, _C4, _C4, [(7, 1)])

        first = entry(0, memoryview(slab)[:n])
        second = entry(1, memoryview(slab)[n:])
        with direct_mock():
            for invalid in (entry(1, bytearray(n)), entry(1, memoryview(slab)[:n])):
                with self.assertRaises(ValueError):
                    tx.pull.gather_scoped(tx, [first, invalid], slab, None)
            self.assertEqual(channel.counters["bind_gpu"], 0)
            tx.pull.gather_scoped(tx, [first, second], slab, None)
            expect = bytearray(n * 2)
            tx.gather_batch([entry(i, memoryview(expect)[i*n:(i+1)*n])[2] for i in range(2)])
            self.assertEqual(slab, expect)
            self.assertEqual(tx.stats()["pull_joined_calls"], 1)

    def test_growing_both_routes_and_failed_receipts(self):
        args = dict(requests=4, steps=12, context_rows=8, layers=2, page_rows=4, heads=1, head_dim=2,
                    topk=4, hot_rows=4, pattern="window", locality_rows=4, layout="split-kv",
                    cache_warmup_steps=1, max_active=2, batch_size=2)
        plans = []
        for arm, join in (("pull-host", False), ("pull-gpu", False), ("pull-gpu", True)):
            p = matched.plan("smoke", group="strategy", read_matrix="full", join_read=join, workload=args)
            env = p["policies"][arm]["env"]
            mode = "staged" if arm == "pull-host" else "required"
            with patch.dict("os.environ", HISPARSE_REPLAY_BATCH_INDEX="1"):
                data, replay, link = run(mode, pooled=True, join=join, batch=0)
            capture, _ = _capture(p, "check", arm)
            capture.update(mode=mode, read_capacity=p["read_capacity"], layer_trace_enabled=False, decode_writeback=True, data=data,
                           max_active=2, batch_size=2, replay=replay, holder_target=False,
                           read_capabilities=dict(backend="datasystem", device="cuda", route=mode,
                                                  intervals="pull", durable=False, host_fill="none"))
            if mode == "required":
                target = data["gpu_target"]
                live = dict(pull_bar1_registrations=1, pull_bar1_windows=1,
                            pull_bar1_registered_bytes=target["bytes"])
                target.update(pre_registered=True, prepare_ns=12, admission=live, active=live,
                              after_close=dict(pull_bar1_windows=0, pull_bar1_registered_bytes=0))
            metrics = matrix.validate(capture, p, "check", arm)
            self.assertEqual(data["verified_decode_rows"], 96)
            self.assertEqual(metrics["pull_retired_objects"], 80)
            self.assertEqual(metrics["pull_sealed_selected_bytes"], 128)
            self.assertEqual(metrics["pull_write_prepared_objects"], 48)
            self.assertEqual(metrics["gpu_target_reuses"], 2)
            self.assertEqual(metrics["pull_demand_prepare_calls"], 0)
            self.assertEqual(metrics["pull_selected_bytes"] + metrics["read_tail_selected_bytes"], 960)
            self.assertEqual(link.server.stats()["live_scopes"], 0)
            if mode == "required":
                plans.append(metrics)
                with patch.dict(target["after_close"], pull_bar1_windows=1), self.assertRaises(ValueError):
                    read.target_evidence(capture, arm, env)
            for key in ("pull_demand_prepare_calls", "pull_retired_objects", "pull_live_objects",
                        "read_rh2d_fallback_pages", "read_tail_selected_bytes", "pull_gpu_rail_0_bytes",
                        "pull_gpu_completions", "pull_fill_bytes"):
                with self.subTest(key=key, arm=arm), patch.dict(data["transfer"], {key: 1}), self.assertRaises(ValueError):
                    read.pull_metrics(data, arm, env)
        before, after = plans
        for key in ("pull_gpu_bytes", "pull_gpu_wrs", "pull_gpu_sges"):
            self.assertEqual(before[key], after[key])
        for key in ("pull_gpu_batches", "pull_gpu_posts"):
            self.assertEqual(before[key], 2 * after[key])

    def test_diagnostic_g4d1_crosses_32_boundaries_and_reloads_sealed_rows(self):
        from .r9_read_profile import profile

        with patch.dict("os.environ", HISPARSE_READ_TIMING="1"):
            events = []
            data, replay, link = run(pooled=True, join=True, steps=128, events=events)
        self.assertEqual(data["verified_attention_outputs"], 1024)
        self.assertEqual(data["verified_decode_rows"], 1024)
        self.assertEqual(data["transfer"]["pull_retired_objects"], 544)
        self.assertGreater(data["sealed_read_rows"], 0)
        self.assertEqual(data["transfer"]["pull_peak_objects"], 272)
        link.tx.imports.check_capacity(272, 4352)
        with self.assertRaises(BufferError):
            link.tx.imports.check_capacity(4097, 4352)
        report = dict(run_id="fixture", workload=dict(layers=2), host_cache_policy=dict(warmup_steps=1),
                      status="OK", decode_writeback=True, layer_trace_enabled=True, replay=replay,
                      data=data, residency_arm="pull-gpu")
        for event in events:
            event["run_id"] = report["run_id"]
        result = profile(report, iter(events))
        self.assertEqual(len(result["slowest_remote_layers"]), 12)
        data["transfer"]["pull_gpu_posts"] += 1
        with self.assertRaisesRegex(ValueError, "totals"):
            profile(report, iter(events))
