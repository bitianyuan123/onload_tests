import hashlib
import json
import unittest
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch

import bw18_app as app
import bw18_close
import bw18_sdk as sdk
from indexed_bandwidth import control_counters, oracle, plans, totals, workload
from test_bw14_cost import fixture, settled
from test_bw18_pool import G, ds_log, mapping
from test_bw9_ds import capture


def stretch(x, windows, cycle):
    c, s = x["config"], x["client_settings"]
    mode = c["mode"]
    c.update(windows=windows, cycle_windows=cycle, inline=True)
    h = hashlib.sha256(f"cycle={cycle},windows={windows}".encode())
    bank = [oracle(plans(SimpleNamespace(**c), i, h)[0]) for i in range(cycle)]
    x["trace_sha256"] = h.hexdigest()
    samples = []
    for i in range(windows):
        row = deepcopy(x["samples"][0])
        row.update(start_ns=200*i+10, oracle=bank[i%cycle])
        samples.append(row)
    x.update(samples=samples, workload=workload(samples, 1, 1), **totals(samples))
    x["clock"].update(client_pid=307, end_monotonic_ns=windows*200, timed_series_cpu_ns=windows*120)
    x["client_counter_bounds"] = control_counters({"rpc_calls":10},{"rpc_calls":10+windows*(mode=="worker")})
    return x


def trace(mode):
    x, log = settled(mode)
    stretch(x, 64, 1)
    x["config"]["plan_trace"] = 1
    x["client_settings"].update(QUEUE_STATS=1, JETTIES=1, PLAN_TRACE=1, SQ_PIPELINE=0, JFC_SHARDS=1,
                                URMA_POLL_BATCH="64", URMA_POLL_SPIN="2", URMA_POLL_STATS="1", CQE_RUNS=1)
    for s in x["samples"]:
        for name in "copy select snapshot lock_wait dedup build sort merge".split():
            s["sdk_ns"]["read_index_"+name+"_ns"] = 1
        s["sdk_ns"]["read_index_build_ns"] = 3
    events = [line for line in log.splitlines() if "batch=13 " in line]
    lines = ["[URMA_POLL_CONFIG] rail=0 shard=0 shards=1 cpu=5 pin_ok=1 spin=2 spin_us=32 "
             "batch_override=64 ordered=0 stats=1 cqe_runs=1"]
    lines.extend(line.replace("batch=13 ",f"batch={i} ") for i in range(68) for line in events)
    return x, "\n".join(lines)


def score(i, pid=None):
    r = dict(d_pid_hash=pid or i, d_session=i, group="group", raw_log=str(i), raw_trial=i,
             profile="settings", trace="trace", geometry="deep",
             plan={"mean_delta_us":1}, raw_active_GBps=2,
             blocks=[dict(call_GBps=1,matched_fraction=.5,calls={"p99_us":10})]*4)
    return dict(case="score/client/small", kind="match", metrics=r, sha256=[str(i)])


class Application(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.ledger = self.root/"ledger"

    def test_site_needs_application_even_when_raw_is_complete(self):
        with patch.object(bw18_close, "review", return_value={"matrix_complete":True}):
            for ledger in (None, self.ledger):
                result = bw18_close.close("electric", [], ledger)
                self.assertFalse(result["matrix_complete"])
                self.assertIn("cpu/client/large", result["application"]["missing"])
            self.assertTrue(bw18_close.close("electric", [], raw_only=True)["matrix_complete"])
            self.assertTrue(bw18_close.close("optical", [])["matrix_complete"])

    def test_unique_plan_and_refusal_of_summary(self):
        required = list(app.plan())
        self.assertEqual(len(dict(required)), len(required))
        self.assertEqual(sum(dict(required).values()), len(required)+8)
        self.ledger.mkdir()
        (self.ledger/"forged.json").write_text('{"case":"pmu/client/large","status":"pass"}')
        out = app.audit(self.ledger)
        self.assertEqual(len(out["rejected"]),1)
        self.assertEqual(out["missing"], dict(required))

    def test_counts_by_process_and_configuration(self):
        records = {str(i):score(i, 7) for i in range(3)}
        name = "score/client/small"
        self.assertEqual(app.coverage(records, [])["counts"][name], 1)
        records = {str(i):score(i) for i in range(3)}
        self.assertEqual(app.coverage(records, [])["counts"][name], 3)
        records["stale"] = dict(case="cpu/client/small", kind="cpu", sha256=["x"],
                                metrics=dict(trial="y", trace="other", profile="settings"))
        self.assertTrue(app.coverage(records, [])["unmatched"])
        records["0"]["metrics"]["group"] = "different"
        self.assertEqual(app.coverage(records, [])["counts"][name], 2)
        records["0"]["metrics"]["raw_trial"] = 2
        self.assertTrue(app.coverage(records, [])["rejected"])

    def test_real_pool_and_change_detection(self):
        log, proof = self.root/"start", self.root/"map"
        log.write_text("\n".join(ds_log()))
        proof.write_text(json.dumps(mapping()))
        item = dict(kind="pool", inputs=[str(log), str(proof)],
                    target=dict(role="B", expect="huge:1024", size=G, node=3, base=4, count=1))
        app.register(self.ledger, "pool", item)
        self.assertEqual(app.audit(self.ledger)["counts"]["pool/B/huge:1024"], 1)
        log.write_text(log.read_text()+"\n")
        self.assertEqual(app.audit(self.ledger)["rejected"][0]["reason"], "evidence changed after registration")

    def test_real_diagnostics_and_missing_settlement(self):
        for mode in ("worker","client"):
            x, log = trace(mode)
            r = sdk.diagnose(x, log)
            self.assertEqual(r["sdk_rpc_delta"], 64*int(mode=="worker"))
            self.assertEqual(r["sq_wr"]["0/0"], 64*256)
            self.assertEqual(r["ranked_calls"]["p99"]["window_zero_based"], 63)
            self.assertEqual(r["amplification"],1)
            with self.assertRaises(ValueError):
                sdk.diagnose(x, log.replace("SETTLE","SKIP",1))
            x["client_counter_bounds"]["before"]["rpc_calls"]=None
            with self.assertRaisesRegex(ValueError, "rpc_calls"):
                sdk.diagnose(x, log)

    def test_publish_prebind_and_index_retirement(self):
        import row_decode
        d = capture()
        life = row_decode.Lifecycle()
        life.calls.update(dict.fromkeys((*row_decode.WRITE, *row_decode.HANDOFF), 4))
        for k in ("put_extent","assemble","repack"):
            life.calls[k] = 8
        life.calls["retire"] = 1
        for k in life.calls:
            life.times[k+"_ns"] = life.times[k+"_cpu_ns"] = 82
        d["admission"] = life.summary(SimpleNamespace(**d["config"]))
        d["index"] = dict(materialized_pages=512, indexed_pages=512,index_slots=4,index_chunk_bytes=4096,
                          materialize_ns=30,materialize_cpu_ns=20,index_build_ns=120,index_build_cpu_ns=131,
                          index_clear_ns=34,index_clear_cpu_ns=30)
        self.assertEqual(sdk.lifecycle(d)["indexes"][0]["index_slots"],4)
        d["admission"]["calls"]["prebind"] = 3
        with self.assertRaisesRegex(RuntimeError, "incomplete write"):
            sdk.lifecycle(d)

    def test_pressure_requires_cpu_and_real_rails(self):
        d = stretch(capture(rails=2),128,64)
        self.assertEqual(sdk.pressure(d)["rail_B"], [128*256*292]*2)
        d["samples"][0]["native"]["rail_1_bytes"] = 0
        with self.assertRaisesRegex(RuntimeError, "rail bytes"):
            sdk.pressure(d)
        d = stretch(capture(),128,64)
        for s in d["samples"]:
            s["process_cpu_ns"] = 0
        with self.assertRaisesRegex(ValueError, "D CPU"):
            sdk.pressure(d)

    def test_actual_worker_issuer_must_match_recorded_intent(self):
        raw, d, log = fixture()
        d["config"]["mode"] = "worker"
        d["clock"]["client_pid"] = 19
        d["client_settings"].update(CHAIN_ROUTES=0,WAIT_SPIN_US=0,ROW_SORT=0)
        d["bw18_issuer"] = dict(chain_routes=1,wait_spin_us=8,cqe_runs=1)
        log = log.replace("cqe_runs=0", "cqe_runs=1 pid=28 chain_routes=1 wait_spin_us=8")
        sdk.bw14_ladder.check_pair(raw,d,log)
        for wrong in ("pid=19","chain_routes=0","cqe_runs=0","wait_spin_us=0"):
            key = wrong.split("=")[0]
            import re
            with self.assertRaises(ValueError):
                sdk.bw14_ladder.check_pair(raw,d,re.sub(key+"=[0-9]+",wrong,log))

    def test_cross_device_posts_need_overlap(self):
        d = capture(rails=2)
        d["config"].update(traced=1, requests=64, rows=64, pages=128)
        d["client_settings"].update(URMA_PORT_EIDS="0",JETTIES=1,SUBMITTERS=2,QUEUE_STATS=1,
                                    SQ_PIPELINE=1,RAIL_PARALLEL=1,PIPELINE_PINNED=1)
        d["lifetime_peaks"].update(issuer_submitters=2,issuer_rail_parallel=1)
        for s in d["samples"]:
            s["native"].update(wrs=4096, completed=4096, posts=128, trace_batches=1,
                               bytes=4096*584, intervals=4096, rail_0_bytes=2048*584,rail_1_bytes=2048*584)
            s["logical_bytes"]=4096*584
        stretch(d,128,64)
        lines = []
        for i in range(132):
            lines.append(f"[URMA_NATIVE_READ_ROUTES] batch={i} contexts=2 posters=2 routes=0,1 "
                         "pinned=1 dedicated=1 peak_posters=2 wrs=4096 posts=128 peak_wr=256")
            for j in (0,1):
                lines.append(f"[URMA_NATIVE_READ_QUEUE] batch={i} pipeline=1 rail={j} jetty=0 "
                             "posts=64 wrs=2048 window_ns=60 held_wr_ns=80 cqe_lo_wr_ns=20 cqe_hi_wr_ns=120 "
                             "gap_ns=0 max_gap_ns=0 gaps=0 head_ns=0 tail_ns=0")
        log = "\n".join(lines)
        r = sdk.routes(d, log)
        self.assertEqual(r["routes"]["overlapping_post_batches"],128)
        with self.assertRaisesRegex(ValueError, "no measured post overlap"):
            sdk.routes(d, log.replace("peak_posters=2","peak_posters=1"))

    def test_pmu_replays_original_sdk_and_requires_source(self):
        from test_bw14_memory import N, document, EVENT, sample
        d = capture()
        d["config"].update(requests=1, rows=8192, pages=2048)
        for s in d["samples"]:
            s["native"].update(wrs=8192,completed=8192,posts=256,bytes=8192*584,intervals=8192,rail_0_bytes=8192*584)
            s["logical_bytes"]=8192*584
        stretch(d,1024,1)
        d["clock"].update(begin_monotonic_ns=N,end_monotonic_ns=3*N,begin_wall_ns=2*N,end_wall_ns=4*N)
        for s in d["samples"]:
            s["start_ns"] += N
        a,b = document("A"),document("B")
        paths = [self.root/k for k in "dab"]
        paths[0].write_text(json.dumps(d))
        a.update(result_sha256=sdk.sha(paths[0]),run=sdk.bw14_memory.indexed(a,d))
        b.pop("run")
        ptw = "ummu_pmcg_0/tbu_ptw_latency/"
        for side, path in ((a,paths[1]),(b,paths[2])):
            side["kind"] = "ds"
            u = side["counters"]["ummu"]
            u["events"][ptw] = sdk.bw14_memory.hw.EVENTS["tbu_ptw_latency"]
            for r in [*u["samples"],u["idle_before"],u["idle_after"]]:
                r.update(values=sample(0,{EVENT:90,ptw:4})["values"])
            path.write_text(json.dumps(side))
        self.assertEqual(sdk.pmu(paths,1)["pmcg"]["B"]["median_pct"][EVENT],90)
        paths[0].write_text(paths[0].read_text()+" ")
        with self.assertRaisesRegex(ValueError,"does not replay"):
            sdk.pmu(paths,1)

    def test_registered_matched_raw_requires_order_and_fresh_issuer(self):
        raw, x, log = fixture()
        x["lifetime_peaks"].update(issuer_wr_budget=512,pipeline_cap=16)
        stretch(x, 64, 1)
        raw["config"]["steps"] = 64
        t = raw["aggregate"]["totals"]
        t.update({k:32*v for k,v in t.items()})
        raw["aggregate"].update(cpu_ns_per_wr=7, useful_GBps=1500, series_GBps=1200)
        raw["shape_sha256"]="a"*64
        raw["A"]["streams"]=[dict(elapsed_ns=[99]*64)]
        paths = [self.root/k for k in ("d","log","a","b")]
        paths[0].write_text(json.dumps(x))
        paths[1].write_text(log)
        for folder in paths[2:]:
            folder.mkdir()
            (folder/"local-0.log").write_text(folder.name+"\nSPARSE_DS_ORDER "+sdk.bw14_ladder.order_tag(x["config"]))
            (folder/"summary.json").write_text(json.dumps(dict(config=raw["config"],binary_sha256=folder.name*64)))
        with patch.object(sdk.bw14_ladder,"collect",return_value=raw):
            result = sdk.matched(paths, x)
            self.assertEqual(app.classify("match",result), "screen/client/small/any")
            self.assertAlmostEqual(result["blocks"][0]["matched_fraction"],1495.04/1500)
            paths[1].write_text(log.replace("pin_ok=1","pin_ok=0"))
            with self.assertRaisesRegex(ValueError,"JFS/JFC"):
                sdk.matched(paths, x)
            paths[1].write_text(log)
            (paths[2]/"local-0.log").write_text("SPARSE_DS_ORDER 0000000000000000")
            with self.assertRaisesRegex(ValueError,"row order"):
                sdk.matched(paths,x)


if __name__ == "__main__":
    unittest.main()
