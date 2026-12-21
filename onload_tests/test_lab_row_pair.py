from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from . import lab_row_pair as pair


class RowPairTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name) / "campaign"
        clean = patch.dict(os.environ, {"LAB": "lab", "VLLM": "vllm"}, clear=True)
        clean.start()
        self.addCleanup(clean.stop)

    def schedule(self, *args, case="pool-read"):
        out = StringIO()
        with redirect_stdout(out):
            pair.main(["--case", case, "--out", str(self.out), "--rounds", "2", "--variants", *args])
        self.assertFalse(self.out.exists())
        return json.loads(out.getvalue())

    def test_overlap_requires_verified_granule(self):
        for val in ("0", "-1", "48", "2147483648"):
            with patch.dict(os.environ, HISPARSE_LAB_ROW_GRANULE=val), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                self.schedule("d256", "--ablate", "overlap")

    @patch.dict(os.environ, HISPARSE_LAB_ROW_GRANULE="128")
    def test_single_variable(self):
        for ablate, name in (("engine", "s256"), ("fill", "d256"), ("hybrid", "m256"),
                             ("templates", "s256"), ("reuse", "l128"), ("fast", "s256"), ("overlap", "d256"), ("join", "s256"), ("slots", "s256")):
            with self.subTest(ablate=ablate):
                schedule = self.schedule(name, "--ablate", ablate)
                self.assertEqual(schedule["orders"], [["control", "candidate"], ["candidate", "control"]])
                self.assertEqual(schedule["owner_sessions_by_config"], {"DIRECT_POOL_A": 4})
                self.assertEqual(schedule["worker_processes"], 4)
                base, alt = schedule["variants"]["control"], schedule["variants"]["candidate"]
                self.assertEqual((base[0], alt[0]), (name, name))
                key, before, after = pair._SWITCHES[ablate]
                self.assertEqual((base[1].pop(key), alt[1].pop(key)), (before, after))
                self.assertEqual(base[1], alt[1])
                if ablate == "engine":
                    self.assertEqual(base[1]["HISPARSE_LAB_ROW_FILL"], "interleaved")
                    self.assertEqual(base[1]["HISPARSE_LAB_ROW_TEMPLATES"], "0")
                    self.assertEqual(base[1]["HISPARSE_LAB_ROW_REUSE"], "0")
                if ablate in ("fill", "reuse"):
                    self.assertEqual(base[1]["HISPARSE_LAB_ROW_ENGINE"], "native")

    def test_compare_compact_defaults(self):
        arms = self.schedule("s256", "--compare-defaults")["variants"]
        for arm, engine, reuse in (("control", "python", "0"), ("candidate", "native", "1")):
            flags = arms[arm][1]
            self.assertEqual(flags["HISPARSE_LAB_ROW_ENGINE"], engine)
            self.assertEqual(flags["HISPARSE_LAB_ROW_REUSE"], reuse)
            self.assertEqual(flags["HISPARSE_LAB_ROW_TEMPLATES"], "1")
        for args in (("m256",), ("s256", "--engine", "auto"), ("s256", "--ablate", "fill")):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                self.schedule(*args, "--compare-defaults")

    def test_ordinary_modes(self):
        local = self.schedule("off", "s128", "l256", "b256", "--fixture", "--engine", "python", case="local")
        self.assertEqual(local["owner_sessions_by_config"], {})
        self.assertEqual(local["settings"]["b256"][3], 2)
        self.assertEqual(local["settings"]["l256"][4], "lru")
        modes = self.schedule("m0", "m256", "d256", "--fill", "packed", "--pipeline", "tiled")["variants"]
        self.assertEqual([modes[k][1]["HISPARSE_LAB_ROW_FILL"] for k in ("m0", "m256", "d256")],
                         ["interleaved", "interleaved", "packed"])
        only = self.schedule("m256", "--hybrid")["variants"]
        self.assertEqual(only["m256"][1]["HISPARSE_LAB_HYBRID"], "1")
        with patch.dict(os.environ, {"HISPARSE_LAB_HYBRID": "1"}):
            for variant in self.schedule("off", "m0")["variants"].values():
                self.assertEqual(variant[1]["HISPARSE_LAB_HYBRID"], "0")

    def test_auto_routes_are_opt_in_and_isolated(self):
        with patch.object(pair.lab_staged, "arguments", wraps=pair.lab_staged.arguments) as parser:
            local = self.schedule("off", "s256", "a256", "--fixture", case="local")
        self.assertEqual(local["worker_processes"], 6)
        fixed, compact, auto = [call.args[0] for call in parser.call_args_list]
        for args in (fixed, compact):
            for flag in ("--row-auto", "--row-epoch", "--row-routes"):
                self.assertNotIn(flag, args)
        self.assertIn("--row-auto", auto)
        for flag in ("--mapped", "--row-cache-direct-fill", "--row-routes"):
            self.assertNotIn(flag, auto)
        for flag, value in (("--row-epoch", "16"), ("--row-cache-bytes", "262144"),
                            ("--admission-hits", "1"), ("--row-cache-policy", "segmented")):
            self.assertEqual(auto[auto.index(flag)+1], value)
        with patch.dict(os.environ, dict(HISPARSE_LAB_ROW_ENGINE="python", HISPARSE_LAB_ROW_TEMPLATES="0",
                                         HISPARSE_LAB_ROW_REUSE="0", HISPARSE_LAB_HYBRID="1",
                                         HISPARSE_LAB_ROW_FILL="packed")):
            flags = self.schedule("a256")["variants"]["a256"][1]
            self.assertEqual(flags, pair._AUTO_FLAGS)
            self.assertEqual(os.environ["HISPARSE_LAB_HYBRID"], "1")
        remote = self.schedule("off", "m256", "d256", "a256", "--row-epoch", "32", "--row-routes",
                               "compact,mapped,direct,hybrid")
        self.assertEqual(remote["owner_sessions_by_config"], {"DIRECT_POOL_A": 8})
        self.assertEqual(remote["args"]["row_epoch"], 32)
        self.assertEqual(remote["variants"]["a256"][1], pair._AUTO_FLAGS)

    def test_auto_rejects_missing_or_unapproved_policy(self):
        args = SimpleNamespace(case="local", fixture=True, row_epoch=16, row_routes=None)
        policy = dict(routes=["off"], budget_bytes=4096, epoch=16, decisions=[], current="off")
        summary = dict(row_auto=policy, totals=dict(row_auto_off_tiles=1))
        pair._verify_auto(args, summary, 4096)
        traffic = pair._traffic(dict(row_cache_hits=2, row_cache_misses=2, row_auto_bypass_rows=4))
        self.assertEqual(traffic["row_hit_fraction"], .5)
        self.assertEqual(traffic["served_by_cache_fraction"], .25)
        for change in (dict(row_auto=None), dict(row_auto=dict(policy, epoch=8)),
                       dict(row_auto=dict(policy, budget_bytes=4088)), dict(row_auto=dict(policy, current="mapped")),
                       dict(row_auto=dict(policy, routes=["off", "hybrid"])), dict(totals={}),
                       dict(totals={"row_auto_mapped_tiles": 1}),
                       dict(row_cache=dict(engine="python", capacity_rows=7, held_rows=0)),
                       dict(row_cache=dict(engine="native", capacity_rows=7, held_rows=1))):
            with self.subTest(change=change), self.assertRaises(ValueError):
                pair._verify_auto(args, {**summary, **change}, 4096)

    def test_auto_keeps_policy_across_rounds_and_allows_route_changes(self):
        def worker(args, *, env, check):
            path = Path(args[args.index("--out") + 1])
            path.mkdir(parents=True)
            auto = "--row-auto" in args
            self.assertEqual(auto, path.name == "a256")
            data = dict(arm="local-direct", placement="fixture", direct_options=dict(source="local-lease", slab_bytes=2**20),
                        runtime=dict(flags=env), direct_policy="exact", sequence="decode", samples=128,
                        pipeline="sync", tile_pages=8, tail_mode="commit", seal_every=0, worker=dict(closed=True),
                        reclaim=dict(remaining=0), totals={})
            if auto:
                self.assertEqual(args[args.index("--row-routes")+1], "compact")
                current = "compact" if path.parent.name == "r001" else "off"
                data["row_auto"] = dict(epoch=8, budget_bytes=256 << 10, routes=["off", "compact"],
                                        decisions=[dict(route=current)], current=current)
                data["totals"] = {f"row_auto_{current}_tiles": 2, "row_auto_decision_ns": 30}
                if current == "compact":
                    data["row_cache"] = dict(capacity_rows=(256 << 10)//584, engine="native", held_rows=0)
            (path / "summary.json").write_text(json.dumps(data))

        def compare(paths):
            return dict(runs=[dict(active=dict(totals=json.loads((p / "summary.json").read_text())["totals"]))
                              for p in paths])

        report = dict(baseline="off", cases=dict(off={}, a256={}), candidate_minus_baseline=dict(a256={}))
        with patch.object(pair.subprocess, "run", side_effect=worker), redirect_stdout(StringIO()), \
                patch.object(pair.lab_review, "compare", side_effect=compare), patch.object(pair.suite, "report", return_value=report):
            pair.main(["--case", "local", "--fixture", "--out", str(self.out), "--run", "--rounds", "2",
                       "--variants", "off", "a256", "--row-routes", "compact", "--row-epoch", "8"])
        result = json.loads((self.out / "paired.json").read_text())
        candidate = result["cases"]["a256"]
        self.assertEqual(candidate["effective"]["requested_routes"], ["compact"])
        self.assertEqual([r["row_auto"]["current"] for r in candidate["traffic"]], ["off", "compact"])
        self.assertEqual(candidate["traffic"][1]["row_auto"]["decisions"], [{"route": "compact"}])
        self.assertEqual(candidate["traffic"][0]["active"]["row_auto_off_tiles"], 2)
        delta = result["candidate_minus_baseline"]["a256"]["mean_paired_traffic_delta"]
        self.assertEqual(delta["measured"]["row_auto_compact_tiles"], 1)
        self.assertEqual(delta["active"]["row_auto_decision_ns"], 30)

    def test_reject_incompatible_arms_before_launch(self):
        for args in ("s256 --ablate overlap", "m256 --overlap 513", "m256 --overlap 8 --hybrid",
                     "m0 --ablate hybrid", "s256 --hybrid", "d256 --ablate hybrid",
                     "d256 --ablate reuse", "s256 --ablate fill", "d256 --fill packed --engine python",
                     "s256 --ablate engine --templates 1", "s256 --ablate engine --engine python",
                     "s256 --ablate engine --ablate templates", "s256 l256 --ablate templates",
                     "s256 --ablate reuse --engine python", "off --ablate templates",
                     "m256 --ablate hybrid --fixture", "off off", "bad",
                     "a256 --ablate engine", "a256 --compare-defaults", "a256 --row-routes off",
                     "a256 --row-routes compact,compact", "a256 --row-routes junk",
                     "a256 --row-epoch 3", "a256 --row-epoch 257", "s256 --row-routes compact",
                     "s256 --row-epoch 16", "a256 --hybrid", "a256 --row-routes mapped --fixture"):
            with self.subTest(args=args), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                self.schedule(*args.split())

    def test_hybrid_needs_cold_transfer_and_all_tiles(self):
        cache = dict(engine="native", fill="interleaved", hybrid=True, templates_enabled=False, reuse_enabled=False)
        totals = dict(read_lab_hybrid_tiles=3, row_cache_tiles=3, direct_bytes=584,
                      read_lab_hybrid_cold_bytes=584, direct_transfers=1, read_lab_hybrid_calls=1,
                      read_direct_h2d_bytes=584, read_direct_h2d_calls=1)
        pair._verify_switches(cache, totals, {"HISPARSE_LAB_HYBRID": "1"})
        for key in totals:
            with self.subTest(key=key), self.assertRaises(ValueError):
                pair._verify_switches(cache, {**totals, key: 0}, {})
        for key in ("row_cache_plan_reuses", "row_cache_shape_reuses", "row_cache_reused_bytes"):
            with self.assertRaises(ValueError):
                pair._verify_switches(cache, {**totals, key: 1}, {})
        with self.assertRaises(ValueError):
            pair._verify_switches(cache, totals, {"HISPARSE_LAB_ROW_ENGINE": "python"})

    def test_run_separates_environments_and_keeps_paired_metrics(self):
        def worker(args, *, env, check):
            self.assertTrue(check)
            self.assertIn("--worker", args)
            path = Path(args[args.index("--out") + 1])
            path.mkdir(parents=True)
            reused = env["HISPARSE_LAB_ROW_REUSE"] == "1"
            totals = dict(row_cache_hits=3, row_cache_misses=1, direct_bytes=584,
                          row_cache_reused_bytes=584 * reused, row_cache_hit_copy_bytes=584 * (3 - reused))
            data = dict(arm="local-direct", placement="fixture", direct_options=dict(source="local-lease", slab_bytes=2**20),
                        runtime=dict(flags=env), direct_policy="exact", sequence="decode", samples=128,
                        pipeline="sync", tile_pages=8, tail_mode="commit", seal_every=0, worker=dict(closed=True),
                        reclaim=dict(remaining=0), totals=totals, row_cache=dict(
                            engine="native", fill="interleaved", hybrid=False, templates_enabled=True,
                            reuse_enabled=reused, capacity_rows=(256 << 10) // 584, policy="segmented",
                            admission_hits=1, direct_fill=False))
            (path / "summary.json").write_text(json.dumps(data))

        def compare(paths):
            return dict(runs=[dict(active=dict(totals=dict(direct_wr_count=1 if p.name == "candidate" else 3)))
                              for p in paths])

        report = dict(baseline="control", cases=dict(control={}, candidate={}),
                      candidate_minus_baseline=dict(candidate=dict(pooled_p99={"test": 1})))
        with patch.object(pair.subprocess, "run", side_effect=worker) as launch, redirect_stdout(StringIO()), \
                patch.object(pair.lab_review, "compare", side_effect=compare), patch.object(pair.suite, "report", return_value=report):
            pair.main(["--case", "local", "--fixture", "--out", str(self.out), "--run", "--rounds", "2",
                       "--variants", "s256", "--ablate", "reuse"])
        self.assertEqual([call.kwargs["env"]["HISPARSE_LAB_ROW_REUSE"] for call in launch.call_args_list],
                         ["0", "1", "1", "0"])
        self.assertNotIn("HISPARSE_LAB_ROW_REUSE", os.environ)
        result = json.loads((self.out / "paired.json").read_text())
        self.assertEqual(result["worker_processes"], 4)
        candidate = result["cases"]["candidate"]
        self.assertEqual(candidate["variant"], "s256")
        self.assertTrue(candidate["effective"]["reuse"])
        self.assertEqual(candidate["worker_processes"], 2)
        self.assertEqual(candidate["traffic"][0]["measured"]["row_hit_fraction"], .75)
        change = result["candidate_minus_baseline"]["candidate"]
        self.assertEqual(change["pooled_p99"]["test"], 1)
        self.assertEqual(change["exercised_runs"], 2)
        delta = change["mean_paired_traffic_delta"]
        self.assertEqual(delta["measured"]["row_cache_hit_copy_bytes"], -584)
        self.assertEqual(delta["active"]["direct_wr_count"], -2)
        self.assertIsNone(delta["active"]["row_hit_fraction"])


if __name__ == "__main__":
    unittest.main()
