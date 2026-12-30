"""The attribution must fail closed on an unpaired application, queue or physical configuration."""
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch
import unittest

from bw5_native import arguments, signature
from bw14_ladder import check_pair, command, order_tag
from bw10_caps import check_plan
from bw14_scope import summarize_scope
from indexed_bandwidth import totals
from test_bw9_ds import capture


def diagnostic(mode):
    x = capture(mode=mode)
    x["config"]["traced"] = 1
    x["client_settings"].update(PROFILE=1, SCOPE=1)
    inside = "client_direct_execute_ns" if mode == "client" else "client_proxy_rpc_ns"
    for sample in x["samples"]:
        sample["native"].update(read_ns=80, trace_batches=1, profile_batches=1, client_total_ns=86,
                                client_build_ns=4, **{inside:82})
        if mode == "worker":
            sample["native"].update(trace_proxy_window_ns=82, trace_proxy_alloc_ns=1, trace_proxy_assemble_ns=1,
                                    trace_proxy_publish_ns=0)
        sample["sdk_ns"].update(read_index_native_ns=88, read_index_plan_ns=6,
                                read_index_reserve_ns=1, read_index_result_ns=1)
    x.update(totals(x["samples"]))
    log = "".join(
        f"[URMA_NATIVE_READ_QUEUE] batch={i} pipeline=0 rail=0 jetty=0 shard=0 posts=8 wrs=256 "
        "window_ns=60 held_wr_ns=770 cqe_lo_wr_ns=60 cqe_hi_wr_ns=80 gap_ns=0 max_gap_ns=0 gaps=0 head_ns=0 tail_ns=0\n"
        f"[URMA_NATIVE_READ_SCOPE] batch={i} wrs=256 posts=8 setup_ns=1 plan_ns=2 validate_ns=2 launch_ns=2 "
        "run_ns=65 report_ns=3 scope_ns=75 pre_post_ns=3 submit_span_ns=40 cq_drain_ns=15 return_ns=5 "
        "finish_ns=2 queue_ns=60 prepare_union_ns=5 event_union_ns=5 post_union_ns=35 provider_union_ns=26 "
        "wait_union_ns=10 reap_union_ns=3 busy_union_ns=50 overlap_ns=8\n" for i in range(9,15))
    return x, log


def settled(mode="client", spin=True):
    x, log = diagnostic(mode)
    for i in range(9, 15):
        enter, handoff, erase, after = (3, 6, 4, 3) if i == 14 else (1, 3, 3, 2)
        total = enter + handoff + erase + after
        spin_ns = 2 if spin else 0
        log += (f"I 0 [URMA_NATIVE_READ_SETTLE] batch={i} chains=8 spins={2 if spin else 0} "
                f"spin_hits={int(spin)} wait_calls=2 spin_ns={spin_ns} notify_return_ns={total} "
                f"enter_ns={enter} handoff_ns={handoff} erase_ns={erase} after_ns={after}\n")
        if i >= 13:
            x["samples"][i-13]["native"].update(trace_chains=8, trace_wait_ready=4, trace_wait_pending=4,
                                               trace_notify_to_return_ns=total, trace_pending_ns=6, wait_ns=6+total,
                                               trace_group_wait_ns=10, trace_event_reap_ns=erase)
    x.update(totals(x["samples"]))
    return x, log


def fixture():
    x = capture()
    x["config"].update(inline=True, cycle_windows=1, depth=16)
    x["bw14_match"] = "u0/base"
    x["client_settings"].update(JETTIES=1, SUBMITTERS=1, WR_BUDGET=512, JFS_DEPTH=4096, SQ_WR_LIMIT=512,
                                JFC_SHARDS=1, CQE_RUNS=0)
    for sample in x["samples"]:
        sample["native"]["observed_jetty_sum"] = 1
    x.update(totals(x["samples"]))
    opts = command(SimpleNamespace(action="raw", path="u0", geometry="base", shape="small", windows=2,
                                  trial=1, jfc=16384, run=False, stock=False, rotating=False),
                   dict(PROBE="/tmp/probe", SIDE="A", CFG_RAW="/tmp/cfg", PORT="29500", PRIORITY="6", RAW="/tmp"))
    raw = dict(config=signature(arguments(opts[3:])), A=dict(results=[
        dict(jfs_depth=4096, jfc_depth=16384, actual_priority=6)]),
        aggregate=dict(totals=dict(useful_bytes=299008, bytes=299008, wrs=512, posts=16)))
    log = ("[URMA_NATIVE_READ_JFS] shard=0 jfs=4096 jfc=16384 priority=6 max_sge=13 multi_path=1 "
           "lock_free=0 rm=1 err_timeout=0 ordered=0 bound=1\n"
           "[URMA_POLL_CONFIG] rail=0 shard=0 shards=1 pin_ok=1 spin=2 batch_override=64 stats=0 cqe_runs=0")
    return raw, x, log


class Cost(unittest.TestCase):
    def test_pinned_team_env(self):
        args = SimpleNamespace(action="env", path="u0", mode="client", role="D", geometry="q2",
                               poll_cpus="0,1", issue_cpus="2,3,4,5", pipeline_teams=2, diag=False)
        cmd = command(args, {"CFG_RAW": "test.json"})
        self.assertEqual(cmd[cmd.index("--pipeline-teams") + 1], "2")
        self.assertEqual(cmd[cmd.index("--issue-cpus") + 1], args.issue_cpus)
        args.role = "A"
        with self.assertRaisesRegex(ValueError, "pinned issuer"):
            command(args, {"CFG_RAW": "test.json"})
        args.role, args.geometry = "D", "base"
        with self.assertRaisesRegex(ValueError, "pinned issuer"):
            command(args, {"CFG_RAW": "test.json"})

    def test_client_and_proxy_same_clock(self):
        for mode in ("client", "worker"):
            x, log = diagnostic(mode)
            result = summarize_scope(x, log)
            self.assertAlmostEqual(sum(r["mean_us"] for r in result["additive"].values()), .1)
            self.assertEqual(result["nested_do_not_sum"]["queue"]["mean_us"], .06)
            for key,window in result["ranked_calls"].items():
                self.assertEqual(result["calls"][key+"_us"],window["call_us"])
                self.assertAlmostEqual(sum(window["additive_us"].values()),window["call_us"])
            self.assertEqual(result["occupancy"]["first_batch"], 13)
            self.assertAlmostEqual(result["occupancy"]["mean_held_wr"], 770/60)
            self.assertEqual(result["occupancy"]["mean_cqe_pending_bounds_wr"], [1, 80/60])

    def test_settle_is_chain_sum_not_wall(self):
        for mode in ("client", "worker"):
            x, log = settled(mode)
            result = summarize_scope(x, log, require_settle=True)
            detail = result["settle_chain_totals_not_wall"]
            self.assertEqual(detail["chains"], 16)
            self.assertEqual(detail["notify_return"]["total_ns"], 25)
            self.assertEqual(detail["phases"]["handoff"]["fraction_of_notify_return"], 9/25)
            self.assertEqual(detail["phases"]["erase"]["ns_per_chain"], 7/16)
            self.assertEqual(detail["spin_hit_fraction"], .5)
            self.assertEqual(detail["spin_fraction_of_group_wait"], .2)
            self.assertEqual(detail["wait_calls_per_chain"], .25)
            self.assertAlmostEqual(sum(r["mean_us"] for r in result["additive"].values()), .1)
            self.assertEqual(result["worst_calls"][0]["settle_us_not_wall"]["handoff"], .003)
        plain = summarize_scope(*settled(spin=False))
        self.assertIsNone(plain["settle_chain_totals_not_wall"]["spin_hit_fraction"])

    def test_require_settle_and_cross_checks(self):
        data, log = settled()
        tag = "[URMA_NATIVE_READ_SETTLE]"
        last = log.splitlines()[-1]
        for bad in (None, diagnostic("client")[1], log+last, log.replace(last, ""),
                    log.replace("batch=9 chains=8", "batch=9 chains=9"),
                    log.replace(tag, "[URMA_NATIVE_READ_SETTLE_INCOMPLETE]"),
                    log.replace("spins=2", "spins=0"), log.replace("spin_hits=1", "spin_hits=3"),
                    log.replace("spin_ns=2", "spin_ns=11"), log.replace("wait_calls=2", "wait_calls=8"),
                    log.replace("enter_ns=1", "enter_ns=1.5"), log.replace("after_ns=2", "after_ns=1"),
                    log.replace("erase_ns=3", "x=3"), log.replace("after_ns=3", "after_ns=3 after_ns=3")):
            with self.assertRaises(ValueError):
                summarize_scope(data, bad, require_settle=True)
        for key in ("trace_event_reap_ns", "trace_notify_to_return_ns", "trace_chains",
                    "trace_wait_pending", "trace_pending_ns"):
            bad = deepcopy(data)
            bad["samples"][1]["native"][key] += 1
            bad.update(totals(bad["samples"]))
            with self.assertRaisesRegex(ValueError, "SDK and settle"):
                summarize_scope(bad, log)
        with self.assertRaises(ValueError):
            summarize_scope(data, log.replace(last, ""))

    def test_settle_cli(self):
        data, log = settled("worker")
        with TemporaryDirectory() as tmp:
            result, lines = Path(tmp)/"result", Path(tmp)/"issuer"
            result.write_text(json.dumps(data))
            lines.write_text(log)
            run = [sys.executable, "-B", str(Path(__file__).with_name("bw14_scope.py")), str(result),
                   "--issuer-log", str(lines), "--require-settle"]
            report = json.loads(subprocess.check_output(run, timeout=30))
            self.assertEqual(report["settle_chain_totals_not_wall"]["spins"], 4)
            self.assertEqual(len(report["log_sha256"]), 64)

    def test_wrong_clock(self):
        x, log = diagnostic("client")
        for bad in (None, log+log, log.split("\n", 2)[2], log.replace("run_ns=65", "run_ns=64"),
                    log.replace("wrs=256", "wrs=255"), log.replace("provider_union_ns=26", "provider_union_ns=39"),
                    log.replace("batch=13", "batch=21"), log.replace("scope_ns=", "wrong=")):
            with self.assertRaises(ValueError):
                summarize_scope(x, bad)
        x["samples"][1]["sdk_ns"]["read_index_native_ns"] = 84
        with self.assertRaises(ValueError):
            summarize_scope(x, log)

    def test_device_limits_apply_to_actual_send_request(self):
        raw, _, _ = fixture()
        plan = dict(config=raw["config"], status="preview", side="A", shape_sha256="test")
        with patch("bw10_caps.live_caps", return_value={"max_jfs_sge":8, "max_jfs_rsge":1}):
            audit = check_plan(plan, dict(paths={"u0":["udma0",0]}))
        self.assertEqual(audit["endpoints"][0]["exceeded"], {"max_jfs_sge":13})

    def test_configuration_and_order(self):
        raw, x, log = fixture()
        self.assertEqual(check_pair(raw, x, log), "c3e7adabdf35b28d")
        for key, value in [("steps",1), ("depth",1024), ("jfs",1024), ("paths","u1"), ("ds_jfs",False),
                           ("reuse",False), ("poll",32), ("priority",5), ("bytes",656)]:
            bad = deepcopy(raw)
            bad["config"][key] = value
            with self.assertRaises(ValueError, msg=key):
                check_pair(bad, x, log)
        for key in ("bound=1", "priority=6", "shards=1", "pin_ok=1", "jfc=16384", "multi_path=1"):
            with self.assertRaises(ValueError, msg=key):
                check_pair(raw, x, log.replace(key, key[:-1]+"0"))

    @unittest.skipUnless(os.getenv("HS_BW10_TEST_BIN"), "needs the probe CPU mock")
    def test_c_trace_matches_compact_spans(self):
        for requests, per, pages in [(4,64,128), (16,64,128), (1,8192,2048)]:
            for reuse in (0, 1):
                env = dict(HS_DS_JFS=1, HS_PATTERN=2, HS_REQUESTS=requests, HS_PAGES=pages,
                           HS_ROWS=requests*per, HS_STEPS=2, HS_BURST=1, HS_JETTYS=1, HS_ISSUERS=1,
                           HS_CHAIN=32, HS_DEPTH=512, HS_WINDOWS=1, HS_BYTES=584, HS_REUSE=reuse)
                run = subprocess.run([Path(os.environ["HS_BW10_TEST_BIN"]), "read", "rolling"],
                                     env={k:str(v) for k,v in env.items()}, capture_output=True,
                                     timeout=30, text=True)
                self.assertEqual(run.returncode, 0, run.stderr)
                c = capture()["config"] | dict(cycle_windows=1 if reuse else 2, requests=requests,
                                              rows=per, pages=pages, plan_rows=8192)
                self.assertIn("SPARSE_DS_ORDER " + order_tag(c), run.stdout)
