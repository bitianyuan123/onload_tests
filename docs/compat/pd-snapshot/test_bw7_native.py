"""CPU-only regression tests for continuous evidence, access geometry and A/B comparisons."""
from pathlib import Path
import json
import unittest

from types import SimpleNamespace
import bw5_native as native
from bw6_abba import active
from bw6_evidence import coverage
from bw7_abba import analyze
from test_bw5_native import CFG, fixture, log, params


def continuous():
    cfg = params("--stream","--burst","2")
    r, windows = fixture()
    w = dict(windows[0], elapsed_ns=80, wrs=32768, posts=1024, bytes=4*4784128, useful_bytes=4*4784128,
             polls=1600, empty_polls=20, issuer_cpu_ns=76, prepare_ns=0, verify_ns=0, sync_ns=0,
             all_lanes_ns=80, steps=2, ring_slots=2, crossings=1, slot_stalls=1,
             issuer_begin_ns=10,lane_begin_ns=10,all_issuers_ns=80, issuer_cpu_ns_list=[76], lane_turns=[1600])
    for k in w.keys() - {"elapsed_ns","start_ns","index"}:
        r[k] = w[k]
    r.update(cqes=32768, completed=32768, stream=1, issuers=1, reuse=1, replay=1,
             burst=2, p50_ns=None, p99_ns=None, verified_steps=0, postflight_steps=1,
             verified=False, final_verify_ns=10, postflight_verify_ns=10, overlap_windows=1,
             slots=131072, stride=584, lane_wrs=[32768],lane_posts=[1024])
    mem = dict(seed=0,role="destination", slots=131072, stride=584, region_bytes=2*(4784128+128), buffer_bytes=218103808,
               dispatch=0,kernel_kib=64,mmu_kib=64,hugetlb=0,vma_anon_huge_kib=0,plan_pages=147,page_crossings=146)
    return cfg,r,w,mem


def stream_log(r,w,m):
    return "SPARSE_MEMORY "+json.dumps(m)+"\n"+log(r,[w]).replace("SPARSE_WINDOW","SPARSE_STREAM")


class Controls(unittest.TestCase):
    def test_options(self):
        for args in (["--stream"],["--source-seed","5"],["--source-stride","584"],["--dispatch","provider"],
                     ["--stream","--burst","2","--dispatch","provider","--provider-perf"],
                     ["--stream","--burst","2","--dispatch","provider","--route","iodie","--paths","b"],
                     ["--issuers","4","--jettys","2"],["--pattern","packed","--source-stride","600"],
                     ["--pattern","strided","--source-slots","9000"],["--pattern","strided","--source-stride","64"],
                     ["--stream","--burst","2","--issuers","3","--jettys","4"],
                     ["--tool","perftest","--memory"],["--source-huge-mib","512","--side","B"]):
            with self.subTest(args=args), self.assertRaises(ValueError):
                native.prepare(params(*args),CFG)

    def test_same_pair_separate_backing(self):
        a = params("--stream","--burst","4","--jettys","4","--issuers","2","--memory",
                   "--source-huge-mib","512","--pool","268435456","--dest-huge-mib","1024",
                   "--source-stride","65536","--source-slots","8192","--pattern","strided",
                   "--dispatch","provider")
        issuer,[(cmd,env)] = native.prepare(a,CFG)
        self.assertTrue(issuer)
        self.assertEqual((cmd[2],env["HS_CPUS"],env["HS_DISPATCH"]),("2,3","2,3","1"))
        self.assertIn("1GB",cmd)
        expected = native.signature(a)
        a.side = "B"
        issuer,[(cmd,env)] = native.prepare(a,CFG)
        self.assertFalse(issuer)
        self.assertIn("ANY",cmd)
        self.assertEqual(native.signature(a),expected)
        self.assertEqual(env["HS_STRIDE"],"65536")
        self.assertEqual(env["HS_HUGE_MIB"],"512")

    def test_real_buffer_limit(self):
        flags = ("--pattern","strided","--source-stride","40960","--source-slots","262144","--stream","--burst","2")
        with self.assertRaises(ValueError):
            native.prepare(params(*flags), CFG)
        args = params(*flags,"--source-reg-mib","10240")
        self.assertEqual(native.registration(args,True),10*2**30)
        self.assertNotIn("HS_REG_MIB",native.prepare(args,CFG)[1][0][1])
        args.side = "B"
        self.assertEqual(native.prepare(args,CFG)[1][0][1]["HS_REG_MIB"],"10240")
        args.source_reg_mib -= 1
        with self.assertRaises(ValueError):
            native.prepare(args, CFG)

    def test_new_summary(self):
        args, r, w, mem = continuous()
        result = native.validate(args,stream_log(r,w,mem),True)
        summary = native.combined([result])
        self.assertIsNone(summary["window_p99_ns"])
        self.assertEqual(summary["min_crossing_fraction"],1)
        sample = dict(config=native.signature(args),aggregate=summary)
        self.assertTrue(coverage(sample,.00001,.6)["sustained"])
        summary["min_crossing_fraction"] = 0
        self.assertFalse(coverage(sample,.00001,.6)["sustained"])
        for k,v in (("stride",656),("dispatch",1),("plan_pages",10000),("region_bytes",64)):
            with self.assertRaises(ValueError):
                native.validate(args,stream_log(r,w,mem|{k:v}),True)
        for k,v in (("crossings",2),("slot_stalls",1601),("issuer_cpu_ns_list",[1]),("lane_turns",[2])):
            with self.assertRaises(ValueError):
                native.validate(args,stream_log(r|{k:v},w|{k:v},mem),True)
        for k,v in (("backend","cpu_mock"),("p99_ns",80),("cqes",0),("stream",0)):
            with self.assertRaises(ValueError):
                native.validate(args,stream_log(r|{k:v},w,mem),True)
        args.dest_huge_mib = 2
        with self.assertRaises(ValueError):
            native.validate(args,stream_log(r,w,mem),True)

    def test_trace_shared(self):
        args = SimpleNamespace(trace=True,stream=True,jettys=4,issuers=2,burst=2,steps=3,depth=64)
        lane = dict(entry=1,first_cr=2,last_post=3,last_cr=4,exit=5,wrs=12,peak=12,polls=4,empty=1,cpu_ns=None,
                    crossed=2,pending_sum=25,drains=0,full_polls=1)
        w = dict(start_ns=10,lane_begin_ns=11,crossings=8,issuer_cpu_ns=8,polls=16,empty_polls=4,elapsed_ns=6,all_lanes_ns=4,lane_turns=[4]*4,
                 lanes=[lane|{"issuer":i%2} for i in range(4)])
        native.validate_lanes(w,args,range(0,9,2))
        for changes in ({"cpu_ns":1},{"issuer":1}):
            w["lanes"][0]=lane|{"issuer":0}|changes
            with self.assertRaises(ValueError):
                native.validate_lanes(w,args,range(0,9,2))

    def test_controlled_abba(self):
        args, r, w, mem = continuous()
        rows = []
        for i,arm in enumerate("ABBAABBA"):
            data = dict(r,memory=mem,begin_monotonic_ns=500*i,end_monotonic_ns=500*i+120,
                        active_ports=0,enabled_ports=0)
            peer = dict(binary_sha256="same",results=[data])
            rows.append(dict(A=peer,B=peer,coverage=dict(sustained=True),aggregate=native.combined([(r,[w])]),
                             config=native.signature(args)|dict(trial=i+1,dispatch="api" if arm=="A" else "provider")))
        self.assertEqual(analyze(rows,"dispatch")["median_B_over_A"]["GBps"],1)
        for bad in (rows[::-1],rows[:4],rows[:4]*2):
            with self.assertRaises(ValueError):
                analyze(bad,"dispatch")
        rows[1]["config"]["depth"] *= 2
        with self.assertRaises(ValueError):
            analyze(rows,"dispatch")

    def test_multirail_issuers(self):
        a = params("--stream","--burst","4","--jettys","4","--issuers","2","--start","123","--paths","p0,p1")
        _,jobs = native.prepare(a,CFG | {"cpus":[1,3,5,7]})
        self.assertEqual([e["HS_CPUS"] for _,e in jobs],["1,3","5,7"])
        args,r,w,_ = continuous()
        r2 = r | dict(begin_monotonic_ns=48,end_monotonic_ns=168)
        w2 = w | dict(issuer_begin_ns=50,lane_begin_ns=50,start_ns=50)
        ag = native.combined([(r,[w]), (r2,[w2])])
        self.assertEqual(ag["global_lane_fraction"],.25)
        self.assertEqual(ag["global_issuer_fraction"],.25)
        self.assertFalse(coverage(dict(config=native.signature(args),aggregate=ag),.00001,.3)["sustained"])

    def test_ds_template(self):
        for n in (0,1,5):
            active(dict(totals=dict(posts=5,template_posts=5 if n else 0,template_reuses=n)), "WR_TEMPLATE",int(n>0))
        with self.assertRaises(RuntimeError):
            active(dict(totals=dict(posts=5,template_posts=5,template_reuses=0)), "WR_TEMPLATE",1)


if __name__ == "__main__":
    unittest.main()
