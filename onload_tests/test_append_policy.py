from unittest import TestCase
from unittest.mock import patch

from . import residency_matched as matched, step_policy
from .r9_fusion_grid import grid


class AppendPolicyTests(TestCase):
    def plan(self, policies, **work):
        return matched.plan("screen", workload=work, group="strategy", read_matrix="pull", policies=policies)

    def test_variants(self):
        for mode in ("private", "owner"):
            for layout in ("linear", "split-kv", "padded", "plane-major", "head-major"):
                work = dict(layers=7, layout=layout)
                policies = grid("screen", work, write="append-" + mode)
                self.assertTrue({"queue-native", "signal-worker", "joined"} <= policies.keys())
                self.assertFalse({"serial", "combined", "cache", "overlap"} & policies.keys())
                plan = self.plan(policies["queue-native"], **work)
                self.assertEqual(plan["append_capacity"]["local_pinned_bytes"], 4 * 7 * plan["row_bytes"])
                for arm in plan["arms"]:
                    env = plan["policies"][arm]["env"]
                    self.assertEqual(env["HISPARSE_DELTA_LAYERS"], 7)
                    self.assertEqual(tuple(env[k] for k in step_policy.APPEND), (mode, 64, 2))
        self.assertFalse(set(step_policy.APPEND) & grid("screen", {})["joined"]["pull-host"]["env"].keys())

    def test_no_competing_routes_or_silent_overrides(self):
        for opts in (dict(routes="full"), dict(local=True), dict(append_depth=0), dict(append_depth=33),
                     dict(append_chunk_steps=0), dict(append_chunk_steps=4097)):
            with self.assertRaises(ValueError):
                grid("screen", {}, write="append-owner", **opts)
        with self.assertRaises(ValueError):
            grid("screen", {}, append_depth=2)
        opts = grid("screen", {}, write="append-private")["joined"]
        for flag, value in (("MODE", "other"), ("MODE", "owner"), ("CHUNK_STEPS", 1), ("DEPTH", 5)):
            with patch.dict(opts["pull-gpu"]["env"], {"HISPARSE_APPEND_" + flag: value}), self.assertRaises(ValueError):
                self.plan(opts)
        for flag, value in (("PULL_JOIN", 0), ("DELTA_LAYERS", 2), ("DELTA_BOUND", 1), ("JOIN_ROW_BYTES", 128)):
            with patch.dict(opts["pull-host"]["env"], {"HISPARSE_" + flag: value}), self.assertRaises(ValueError):
                self.plan(opts)

    def test_receipts_and_partial_last_chunk(self):
        for mode in ("owner", "private"):
            opts = grid("screen", {}, write="append-" + mode, append_depth=3, append_chunk_steps=7)["joined"]
            p = self.plan(opts)
            args = p["workload"]
            env = p["policies"]["pull-gpu"]["env"]
            requests, steps = args["requests"], args["steps"]
            size = requests * steps * args["layers"] * p["row_bytes"]
            seals = 3 * requests if mode == "owner" else 0
            stats = dict(mode=mode, hardware=True, chunk_steps=7, depth=3, reservations=requests, releases=requests,
                         written_bytes=size, writes=requests*steps, wrs=80, completions=80, seal_calls=seals,
                         sealed_bytes=size if seals else 0, control_calls=2 * requests + seals, step_rpcs=0,
                         verified_bytes=size, remote_live_bytes=0, local_live_bytes=0, peak_remote_bytes=size,
                         peak_local_bytes=4 * args["layers"] * p["row_bytes"])
            stats.update(rail_0_bytes=size, posts=80, sges=80, batches=20, d2h_calls=80,
                         peak_pending=1 if seals else 0, quarantined=0)
            replay = dict(observed_peak_active=4, batches_by_size={"4": 20})
            data = dict(append=stats, append_read_rows=10, miss_rows=11, transfer={}, decode_written_bytes=size)

            def validate():
                return step_policy.audit(data, env, args, replay, verify=True)

            self.assertEqual(validate()["append_control_calls"], 2 * requests + seals)
            for field, value in (("hardware", False), ("hardware", 1), ("chunk_steps", 6), ("depth", 2),
                                 ("completions", 79), ("step_rpcs", 1), ("reservations", 0), ("releases", 0),
                                 ("written_bytes", size + 1), ("rail_0_bytes", size - 1), ("posts", 0),
                                 ("quarantined", 1), ("peak_pending", 4), ("d2h_calls", 79),
                                 ("seal_calls", seals + 1), ("verified_bytes", 0),
                                 ("remote_live_bytes", 1), ("local_live_bytes", 1), ("control_calls", 88)):
                with self.subTest(mode=mode, field=field), patch.dict(stats, {field: value}), self.assertRaises(ValueError):
                    validate()
            for patchdata in (dict(append_read_rows=12), dict(decode_commits=1), dict(step_delta={"groups": 1}),
                              dict(transfer={"pull_write_prepare_calls": 1})):
                with patch.dict(data, patchdata), self.assertRaises(ValueError):
                    validate()
            with self.assertRaises(ValueError):
                step_policy.audit(data, env, args, replay)
            stats["verified_bytes"] = 0
            self.assertEqual(step_policy.audit(data, env, args, replay)["append_read_rows"], 10)
            with self.assertRaises(ValueError):
                step_policy.audit(data, {}, args, {})
