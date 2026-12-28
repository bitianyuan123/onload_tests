"""Synthetic protocol fixtures. No device or field measurements."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import bw5_native as native
from bw5_ladder import layer, load_pair
from compare_bandwidth import match_routes
from indexed_bandwidth import check_credits, cpu_groups, plans, oracle, totals, workload
from types import SimpleNamespace

CFG = dict(paths={"p0": ["udma0", 0], "p1": ["udma1", 0], "b": ["bonding_dev_0", 1]},
           cpus=[2, 3], peer="peer")


def params(*args):
    return native.arguments(["--config", "local.json", "--binary", "probe", "--paths", "p0", "--steps", "2",
                             "--port", "32000", "--side", "A", "--trial", "9", *args])


def fixture(offset=0):
    w = dict(stamp_ns=0, backoff_events=0, backoff_ns=0, all_lanes_ns=40, dispatch_ns=0, start_ns=10+offset, elapsed_ns=40, wrs=8192, posts=256, bytes=4784128, useful_bytes=4784128,
             polls=800, empty_polls=10, issuer_cpu_ns=38, post_ns=0, poll_ns=0, reap_ns=0, verify_ns=10,
             prepare_ns=1, sync_ns=0)
    frames = [dict(w, index=0), dict(w, index=1, start_ns=70+offset)]
    r = {k: 2*v for k, v in w.items() if k not in ("start_ns", "elapsed_ns")}
    r.update(actual_priority=0, replay=0, backoff=0, verified_steps=2, postflight_steps=0, warmup_steps=4,
             final_verified=True, final_verify_ns=0, postflight_verify_ns=0, perf_control=0, p50_ns=40, p99_ns=40, overlap_windows=2, lane_wrs=[16384], lane_posts=[512], backend="urma", verified=True, trial=9, op="read", rows=8192, row_bytes=584, group=1,
             jettys=1, lane_depth=512, chain=32, depth=512, steps=2, burst=1, split=0, gap=0, requests=1, pages=2048, trace=0,
             reuse=0, scatter=1, pattern=2, poll_batch=16, level="none", bond_mode="none", peak=512, lock_free=0,
             jfs_depth=1024, jfc_depth=4096, cqes=16384, completed=16384, begin_monotonic_ns=8+offset,
             end_monotonic_ns=128+offset, active_ns=80, series_ns=120, verified_series_ns=125)
    return r, frames


DEVICE = ("SPARSE_CONFIG ctp=1 priority=0 multi_path=0 jfs=1024 jfc=4096 max_sge=1 max_rsge=1 "
          "bond_mode=none level=none enabled_ports=0 active_ports=0 lock_free=0\n")


def log(r, frames):
    return (DEVICE + "".join("SPARSE_WINDOW " + json.dumps(w) + "\n" for w in frames) +
            "SPARSE_RESULT " + json.dumps(r) + "\nSPARSE_CLOSED\n")


def ds_fixture():
    cfg = SimpleNamespace(requests=1, rows=8192, pages=2048, submitters=1, windows=2, warmup=4,
                          layout="interleaved", pattern="scatter", schedule="batches", seed=2, burst=1,
                          plan_rows=8192, mode="client", gap=0, extra_pct=0, cycle_windows=0, traced=0,
                          evidence_version=2, plan_trace=0, chain=32, transport="read")
    samples = []
    digest = hashlib.sha256()
    for i in range(cfg.windows):
        spec = oracle(plans(cfg, i, digest)[0])
        size = spec["unique_bytes"]
        samples.append(dict(start_ns=1000+i*200, elapsed_ns=100, oracle=spec, sdk_ns={}, prepare_ns=1,
                            verify_release_ns=1, process_cpu_ns=10, logical_bytes=size, call_step=[0],
                            call_start_ns=[0], call_ns=[100], batch_ns=[100], ports={},
                            native=dict(bytes=size, intervals=8192, wrs=8192, rail_0_bytes=size, completed=8192,
                                        posts=256, batches=1, fair_batches=1, fair_depth_sum=8, fair_readers_sum=3,
                                        fair_capacity_sum=24)))
    return dict(status="pass", samples=samples, config=vars(cfg), lifetime_peaks={"rails":1}, client_settings={"FAIR_SHARE": 1},
                trace_sha256=digest.hexdigest(), clock=dict(begin_monotonic_ns=995, end_monotonic_ns=1305,
                timed_series_cpu_ns=26), workload=workload(samples, 1, 1), **totals(samples))


class Native(unittest.TestCase):
    def test_commands(self):
        issuer, jobs = native.prepare(params("--op", "write", "--group", "13"), CFG)
        self.assertFalse(issuer)
        self.assertIn("write_bw", jobs[0][0])
        self.assertEqual(jobs[0][1]["HS_GROUP"], "13")
        opts = params("--paths", "p0,p1", "--start", "123", "--burst", "8", "--gap", "584")
        issuer, jobs = native.prepare(opts, CFG)
        self.assertTrue(issuer)
        self.assertIn("32001", jobs[1][0])
        self.assertEqual(jobs[0][1]["HS_START_NS"], "123000000000")
        opts = params("--route", "port", "--paths", "b", "--min-active", "4")
        _, jobs = native.prepare(opts, CFG)
        self.assertNotIn("--single_path", jobs[0][0])
        self.assertEqual(jobs[0][1]["HS_LEVEL"], "port")
        for bad in (["--paths", "p0,p1"], ["--gap", "584", "--split"], ["--group", "2"],
                    ["--cq-mod", "32"], ["--tool", "perftest", "--jettys", "8"], ["--route", "port"], ["--depth", "1025"],
                    ["--op", "write", "--group", "13", "--pool", "134217728"],
                    ["--tool", "perftest", "--route", "iodie", "--paths", "b", "--cq-mod", "32"]):
            with self.assertRaises(ValueError):
                native.prepare(params(*bad), CFG)

    def test_perftest_control(self):
        opts = params("--tool", "perftest", "--cq-mod", "32")
        _, jobs = native.prepare(opts, CFG)
        self.assertFalse(jobs[0][1])
        text = """ Number of jettys : 1
 JFS depth : 1024
 JFS post list : 32
 CQ Moderation : 32
 bytes iterations BW peak[MB/sec] BW average[MB/sec] MsgRate[Mpps]
 584 1048576 0.0 9343.89 16.777021
"""
        self.assertAlmostEqual(native.validate(opts, text, True)[0]["Mpps"], 16.777021)
        with self.assertRaises(ValueError):
            native.validate(opts, text.replace("32", "16"), True)

    def test_jetty_threads(self):
        multi = params("--jettys", "2")
        cmd, env = native.prepare(multi,CFG)[1][0]
        self.assertEqual((cmd[2],env["HS_CPUS"],env["HS_JETTYS"]), ("2,3","2,3","2"))
        receiver = native.prepare(params("--jettys","2","--side","B"),CFG)[1][0]
        self.assertNotIn("HS_CPUS",receiver[1])
        r, frames = fixture()
        frames[0].update(all_lanes_ns=30)
        frames[1].update(all_lanes_ns=0)
        r.update(jettys=2, lane_depth=256, overlap_windows=1, all_lanes_ns=30, lane_wrs=[8192,8192],
                 lane_posts=[256,256])
        self.assertEqual(native.validate(multi,log(r,frames),True)[0], r)
        for invalid in (dict(all_lanes_ns=0),dict(lane_wrs=[0,16384]),dict(lane_posts=[256,255])):
            with self.assertRaises(ValueError):
                native.validate(multi,log(r | invalid,frames),True)
        for opts in (["--jettys","4"], ["--jettys","2","--depth","65"],["--jettys","2","--rows","16"]):
            with self.assertRaises(ValueError):
                native.prepare(params(*opts),CFG)

    def test_provider_reports(self):
        cmd, env = native.prepare(params("--route", "standalone", "--paths", "b", "--provider-perf"), CFG)[1][0]
        self.assertIn("standalone", cmd)
        self.assertEqual((env["HS_LEVEL"], env["HS_PROVIDER_PERF"]), ("iodie", "1"))
        data = ["SPARSE_PERF_BEGIN", "UB_JETTY_POST_SEND | 64 | 12 | 4 | 40 | 16 | 32 | 39",
                "UB_POLL_JFC | 96 | 15 | 3 | 90 | 18 | 35 | 79",
                "BOND_JETTY_POST_SEND | 2 | 81 | 50 | 123 | 95 | 110 | 121",
                "BOND_POLL_JFC | 50 | 32 | 12 | 134 | 60 | 100 | 121", "SPARSE_PERF_END"]
        r = dict(posts=2, polls=48, wrs=64)
        args = params("--route", "port")
        stats = native.provider_stats(data, args, r)
        self.assertEqual(stats["poll_coverage"], 1)
        self.assertEqual((stats["post_coverage"], stats["child_posts_per_post"], stats["wrs_per_child_post"]),
                         (1,32,1))
        with self.assertRaises(ValueError):
            native.provider_stats(data[:2]+data[3:], args, r)

    def test_overlap_is_union(self):
        a, b = fixture(), fixture(10)
        result = native.combined([a,b])
        self.assertEqual(result["streams_active_ns"], [30,40,60])
        self.assertEqual(result["all_active_fraction"], .6)
        self.assertEqual(result["active_union_ns"], 100)
        self.assertEqual(result["verified_ns"], 135)
        self.assertAlmostEqual(result["all_active_series_fraction"], 60/130)
        self.assertAlmostEqual(result["mean_active_flows"], 160/130)
        self.assertEqual(native.combined([a, fixture(200)])["all_active_fraction"], 0)

    def test_reject_fabricated_or_partial_stream(self):
        r,w = fixture()
        self.assertEqual(native.validate(params(), log(r,w), True), (r,w))
        for change in (dict(backend="cpu_mock"), dict(verified=False), dict(trial=7), dict(completed=16385),
                       dict(bytes=23), dict(series_ns=1), dict(jfs_depth=256), dict(lock_free=1)):
            with self.assertRaises(ValueError):
                native.validate(params(), log(r | change, w), True)
        for data in (log(r,w).replace("ctp=1","ctp=0"), log(r,w[:-1]), log(r,w+w), log(r,w).replace("SPARSE_CLOSED",""), log(r,w[::-1])):
            with self.assertRaises(ValueError):
                native.validate(params(), data, True)

    def test_endpoint_and_layer_check(self):
        with tempfile.TemporaryDirectory() as tmp:
            a,b = Path(tmp)/"a", Path(tmp)/"b"
            plan = native.signature(params())
            common = dict(config=plan, shape_sha256=hashlib.sha256(json.dumps(plan,sort_keys=True).encode()).hexdigest(),
                          status="local_complete", binary_sha256="a"*64, flows=1)
            for d, side, text in [(a, "A", log(*fixture())), (b, "B",
                    DEVICE + 'SPARSE_RECEIVER {"steps":2,"verified":true,"final_verified":true,"verified_steps":2,"warmup_steps":4,"postflight_steps":0,"final_verify_ns":0,"postflight_verify_ns":0,"replay":0,"backoff":0,"trial":9,"role":"source","jettys":1,"bond_mode":"none","level":"none"}\nSPARSE_CLOSED\n')]:
                d.mkdir()
                (d/"local-0.log").write_text(text)
                stats = native.validate(params(), text, side == "A")
                report = dict(common, side=side, issuer=side=="A", results=[stats[0]])
                if side == "A":
                    report["aggregate"] = native.combined([stats])
                (d/"summary.json").write_text(json.dumps(report))
            from bw6_evidence import collect
            raw = load_pair(a,b)
            pair = collect(a,b,500,.8)
            self.assertFalse(pair["coverage"]["sustained"])
            self.assertEqual(pair["A"]["streams"][0]["elapsed_ns"], [40,40])
            ds = ds_fixture()
            self.assertEqual(layer(raw, ds)["raw_posts"], 512)
            other = copy.deepcopy(ds)
            other["config"]["mode"] = "worker"
            match_routes([ds, other])
            other["config"]["cycle_windows"] = 1
            with self.assertRaises(RuntimeError):
                match_routes([ds, other])
            with self.assertRaises(ValueError):
                layer(raw, other)
            (b/"local-0.log").write_text("")
            with self.assertRaises(ValueError):
                load_pair(a,b)

    def test_credit_counters_and_affinity(self):
        counters = dict(batches=2, posts=16, early_credit_posts=16, fair_batches=2,
                        fair_capacity_sum=48, fair_readers_sum=8, fair_depth_sum=12)
        check_credits(counters, 1, 1)
        for changed in (dict(early_credit_posts=0), dict(fair_depth_sum=0), dict(fair_batches=1)):
            with self.assertRaises(RuntimeError):
                check_credits(counters | changed, 1, 1)
        with patch("os.sched_getaffinity", return_value={1,2,3}):
            self.assertEqual(cpu_groups(["1,2","3"], 2), [[1,2],[3]])
            for bad in (["1", "1"], ["1", "4"], ["2"]):
                with self.assertRaises(RuntimeError):
                    cpu_groups(bad, 2)

    def test_replay_evidence_and_controls(self):
        args = params("--replay", "--priority", "0", "--backoff", "8")
        cmd, env = native.prepare(args, CFG)[1][0]
        self.assertEqual(cmd[cmd.index("--priority")+1], "0")
        self.assertEqual((env["HS_REUSE"], env["HS_REPLAY"], env["HS_BACKOFF"]), ("1","1","8"))
        r, frames = fixture()
        r.update(backoff=8, replay=1, reuse=1, postflight_steps=1, verified_steps=0, verified=False,
                 final_verify_ns=2, postflight_verify_ns=2, prepare_ns=0, verify_ns=0)
        for w in frames:
            w.update(prepare_ns=0, verify_ns=0)
        native.validate(args, log(r,frames), True)
        for bad in ({"verified":True},{"final_verified":False},{"verified_steps":2},{"postflight_steps":0},
                    {"backoff":0},{"perf_control":1},{"postflight_verify_ns":0}):
            with self.assertRaises(ValueError):
                native.validate(args, log(r|bad,frames), True)
        with self.assertRaises(ValueError):
            native.validate(args,log(r,frames).replace("priority=0","priority=1"),True)
        for flags in (["--steps","1","--replay"],["--backoff","257"],["--perf","stat","--provider-perf"],
                      ["--tool","perftest","--replay"]):
            with self.assertRaises(ValueError):
                native.prepare(params(*flags),CFG)

    def test_reject_mismatched_rails(self):
        a = ds_fixture()
        b = copy.deepcopy(a)
        b["config"]["mode"] = "worker"
        b["lifetime_peaks"]["rails"] = 2
        for w in b["samples"]:
            w["native"]["rail_0_bytes"] //= 2
            w["native"]["rail_1_bytes"] = w["native"]["rail_0_bytes"]
        with self.assertRaises(RuntimeError):
            match_routes([a,b])
        for r in (a,b):
            r.update(processes=2, lifetime_peaks=[{"rails":2}]*2)
            for w in r["samples"]:
                v = w["native"]["bytes"]//4
                w["native"].update(rail_0_bytes=2*v,rail_1_bytes=2*v)
                w["rank_bytes"] = [[v,v,0,0],[v,v,0,0]]
        match_routes([a,b])
        b["samples"][0]["rank_bytes"] = [[2*v,0,0,0],[0,2*v,0,0]]
        with self.assertRaises(RuntimeError):
            match_routes([a,b])

    def test_inline_and_poll_pinning(self):
        from indexed_bandwidth import measure, poll_groups
        from test_indexed_bandwidth import Store, settings
        args = settings(submitters=1, schedule="batches", burst=2, processes=2, exact_rails=1,
                        process_cpus=[[1,2],[3,4]],poll_cpus=["2","4"])
        with patch("os.sched_getaffinity", return_value={1,2,3,4}):
            self.assertEqual(poll_groups(args), [[2],[4]])
            args.poll_cpus = ["1","2"]
            with self.assertRaises(RuntimeError):
                poll_groups(args)
        for fault in (None,"wrong"):
            store = Store(1,fault)
            def run():
                return measure(None,store,None,plans(args,0,hashlib.sha256()),{},args.layout)
            if fault:
                with self.assertRaises(RuntimeError):
                    run()
            else:
                record = run()
                self.assertGreaterEqual(min(record["dispatch_ns"],record["join_ns"]),0)
            for lease in store.leases:
                lease.release.assert_called_once()

    def test_matrix_plans(self):
        import bw6_matrix as matrix
        cfg = CFG | dict(cpus=list(range(16)))
        for name in matrix.matrix():
            opt = SimpleNamespace(case=name,pt="pt",probe="sp",trial=1,config="cfg",side="A",paths="p0",
                                  port=33333, root=Path("."),plan_only=True)
            plan = matrix.command(opt, ["--priority","0"])
            native.prepare(plan,cfg)
            opt.side = "B"
            other = matrix.command(opt,["--priority","0"])
            native.prepare(other,cfg)
            self.assertEqual(native.signature(plan), native.signature(other))
            if name in ("one","parts","rows","lines"):
                self.assertEqual(plan.rows*plan.bytes,434496)

    def test_series_coverage(self):
        from bw6_evidence import coverage, selected
        run = dict(config=native.signature(params("--replay")),aggregate=native.combined([fixture(),fixture(10)]))
        self.assertFalse(coverage(run,500,.8)["sustained"])
        self.assertFalse(coverage(run,.0001,.6)["sustained"])
        self.assertTrue(coverage(run,.0001,.4)["sustained"])
        self.assertEqual(len(selected(fixture()[1])),2)
        run["config"]["perf"]="stat"
        self.assertFalse(coverage(run,.0001,.4)["sustained"])

    def test_abba(self):
        from bw6_abba import analyze
        runs = []
        for i,arm in enumerate("ABBAABBA"):
            d = ds_fixture()
            d["config"]["exact_rails"] = 1
            d["client_settings"]["LAZY_WAKE"] = int(arm=="B")
            for w in d["samples"]:
                w["start_ns"] += 10000*i
                w["native"]["lazy_wake_groups"] = 256*(arm=="B")
            d["clock"]["begin_monotonic_ns"] += 10000*i
            d["clock"]["end_monotonic_ns"] += 10000*i
            d.update(totals(d["samples"]))
            runs.append(d)
        self.assertEqual(analyze(runs,"LAZY_WAKE",1000)["median_block_ratios"]["timed_ratio"],1)
        for broken in (runs[:-1],runs[::-1],runs[:4]*2):
            with self.assertRaises(RuntimeError):
                analyze(broken,"LAZY_WAKE",1000)
        runs[-1]["client_settings"]["EXTRA"]=1
        with self.assertRaises(RuntimeError):
            analyze(runs,"LAZY_WAKE",1000)

    def test_nested_credit_timing(self):
        from compare_bandwidth import issuer_profile
        t = dict(posts=5,post_ns=100,trace_credit_retry_ns=20,trace_credit_wait_ns=50,
                 trace_credit_wait_calls=2,trace_credit_wait_cpu_ns=6)
        r = issuer_profile(t)
        self.assertEqual((r["residual_post_ns_per_success"],r["wait_cpu_ns_per_attempt"]), (6,3))
        with self.assertRaises(RuntimeError):
            issuer_profile(t | dict(post_ns=69))

    def test_isolate_submitter(self):
        from indexed_bandwidth import submit_affinity
        args=SimpleNamespace(poll_cpus=[[2,3]],rank=0)
        with patch("os.sched_getaffinity",side_effect=[{1,2,3},{1}]), patch("os.sched_setaffinity") as pin:
            with self.assertRaises(TimeoutError):
                with submit_affinity(args):
                    raise TimeoutError()
            self.assertEqual([x.args[1] for x in pin.call_args_list],[{1},{1,2,3}])

    def test_sq_timeline(self):
        args = params("--trace")
        r,windows = fixture()
        r["trace"] = 1
        for w in windows:
            w["lanes"] = [dict(entry=0,first_cr=8,last_post=27,last_cr=36,exit=40,
                               cpu_ns=38,peak=512,polls=800,empty=10,wrs=8192)]
        native.validate(args, log(r,windows), True)
        windows[0]["lanes"][0]["last_post"]=39
        with self.assertRaises(ValueError):
            native.validate(args, log(r,windows), True)
