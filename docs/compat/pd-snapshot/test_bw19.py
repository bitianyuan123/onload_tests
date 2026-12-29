import hashlib
import unittest
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

import bw19_app as app
import bw19_close
import bw19_rail as rail
from bw12_ds import config
from bw19_electric import ledger
from bw6_abba import analyze, timing_issuer
from indexed_bandwidth import plans
from test_bw12_ds import DEV, parameters
from test_bw16_pair import ds_fixture, trial
from test_bw18_app import trace


class Cross(unittest.TestCase):
    def test_close_detects_missing_and_short(self):
        self.assertEqual(len(bw19_close.review("electric",[])["missing"]),21)
        reports=[]
        for size in (584,656):
            for phase in ("scan","observe","holdout","four"):
                if phase=="four" and size==656:
                    continue
                a=SimpleNamespace(first=100+100*len(reports),site="optical",seed=1042,size=size,
                                  paths="a,b,c,d" if phase=="four" else "a",block=None,
                                  phase="holdout" if phase=="four" else phase,priority=0)
                rows=[]
                for t in rail.schedule(a):
                    rows.append(dict(arm=t.arm,trial=t.trial,seed=t.args().seed,shape=t.describe(0)["shape_sha256"],
                                     coverage=dict(sustained=True),series=dict(GBps=40,cpu_ns_wr=12,sq={}),
                                     streams=[0]*len(a.paths.split(",")),
                                     A=dict(summary=f"a{t.trial}",groups=[0,0,1,1]),
                                     B=dict(summary=f"b{t.trial}",groups=[0,0,1,1])))
                reports.append((str(a.first),dict(vars(a),complete=True,expected=len(rows),errors=[],pick=None,
                               rows=rows,pairs=rail.assess(rows) if phase!="observe" else {})))
        self.assertTrue(bw19_close.review("optical",reports)["sustained_evidence"])
        r=reports[0][1]
        r["rows"][0]["coverage"]["sustained"]=False
        r["pairs"]=rail.assess(r["rows"])
        result=bw19_close.review("optical",reports)
        self.assertTrue(result["coverage_complete"])
        self.assertFalse(result["sustained_evidence"])
        r["rows"][0]["trial"]+=1
        self.assertTrue(bw19_close.review("optical",reports)["rejected"])

    def test_archive_rates(self):
        knee="knee 195200 rc=0 GBps=23.08 Mwr/s=39.52 584 2027 8192 131072 --threads 2 --queues 2 --depth 512 --chain 64 4 4096 2"
        rows=[(1,knee),(2,"sweep 193001 rc=0 GBps=11.80 Mwr/s=20.20 ht=0")]
        self.assertEqual(ledger(rows,[])["best_by_sq"][2]["chains_per_sq"],4)
        with self.assertRaises(ValueError):
            ledger([(1,knee.replace("23.08","32.08"))],[])

    def test_geometry_and_arms(self):
        for site,n in (("electric",12),("optical",48)):
            a=SimpleNamespace(site=site, size=656, paths="u0,u1,u2,u3", seed=2351, block=None, first=121,
                              phase="holdout")
            trials=list(rail.schedule(a))
            self.assertEqual(len(trials),n)
            for t in trials:
                g=t.describe(0)["geometry"]
                self.assertEqual(g["sqs"],t.args().queues*4)
                self.assertEqual(g["success_cqes"],g["rows"])
            rows=[dict(arm=t.arm, seed=t.args().seed, coverage={"sustained":True},
                       series=dict(GBps=20 if t.arm.endswith("B") else 10,cpu_ns_wr=32)) for t in trials]
            self.assertTrue(all(g["consistent_win"] for g in rail.assess(rows).values()))
            rows[0]["coverage"]["sustained"]=False
            self.assertFalse(next(iter(rail.assess(rows).values()))["consistent_win"])
            rows[2]["seed"]+=1
            with self.assertRaises(ValueError):
                rail.assess(rows)

    @patch("os.sched_getaffinity",return_value=set(range(24)))
    def test_role(self,_):
        for mode,issuer in (("worker","A"),("client","D")):
            for role in "ABD":
                args=parameters(mode=mode, role=role, policy="serial", threads=1, issue_cpus=None,
                                fast_rows=True, row_mask=True, fused_plan=True, bound_plan=True)
                env=config(args,DEV)
                self.assertEqual(env["DS_NATIVE_READ_ROW_MASK"],int(role=="D"))
                self.assertEqual(env["DS_NATIVE_READ_BOUND_PLAN"],int(role=="D" and mode=="client"))
                self.assertEqual(env["DS_NATIVE_READ_FUSED_PLAN"],int(role==issuer))
                args.auto_fused=True
                with self.assertRaises(ValueError):
                    config(args,DEV)
                args.fused_plan=False
                self.assertEqual(config(args,DEV)["DS_NATIVE_READ_FUSED_PLAN"],2 if role==issuer else 0)
                args.fast_rows=False
                with self.assertRaises(ValueError):
                    config(args,DEV)

    def test_abba(self):
        base=ds_fixture()
        for f in ("ROW_MASK","BOUND_PLAN","FUSED_PLAN"):
            samples,logs=[],[]
            for i,arm in enumerate("ABBAABBA"):
                r,lines=trial(base,i,f,int(arm=="B"))
                s=r["client_settings"]
                s.update(FAST_ROWS=1,DENSE_PLAN=1,C4_PLANES=0,ROW_SORT=1)
                s.setdefault("ROW_MASK",0)
                s.setdefault("BOUND_PLAN",0)
                r["config"]["limit"]=1
                s.setdefault("FUSED_PLAN",0)
                pid=r["clock"]["client_pid"]
                lines.append(f"[URMA_NATIVE_FAST_ROWS] indexed=1 joined=1 ranges=8192 keys=32 pid={pid}")
                if s["ROW_MASK"]:
                    lines.append(f"[URMA_NATIVE_ROW_MASK] stride=584 pieces=8192 keys=32 ranges=8192 pid={pid}")
                else:
                    lines.append(f"[URMA_NATIVE_ROW_SORT] stride=584 pieces=8192 keys=32 pid={pid}")
                if s["BOUND_PLAN"]:
                    lines.append(f"[URMA_NATIVE_BOUND_PLAN] keys=32 ranges=8192 pid={pid}")
                if s["FUSED_PLAN"]:
                    lines.append(f"[URMA_NATIVE_READ_FUSED_PLAN] pid={pid} active=1 rows=8192 checks=32 pieces=8192 rails=1")
                samples.append(r)
                logs.append(lines)
            self.assertEqual(analyze(samples,f,1000,logs)["median_block_ratios"]["sdk_union_ratio"],1)
            with self.assertRaises(RuntimeError):
                timing_issuer(samples[1],logs[1][:-1])
            with self.assertRaises(RuntimeError):
                timing_issuer(samples[1],logs[1][:-1]+[logs[1][-1].replace("pid=8101","pid=90")])

    def test_auto_issuer(self):
        r,lines=trial(ds_fixture(),0,"FUSED_PLAN",2)
        with self.assertRaises(RuntimeError):
            timing_issuer(r,lines)
        lines.append("[URMA_NATIVE_READ_FUSED_SKIP] pid=8100 rows=8192 selected=0 c4=0")
        self.assertEqual(timing_issuer(r,lines)["first_skip"]["selected"],0)
        r["client_settings"]["FUSED_PLAN"]=0
        with self.assertRaises(RuntimeError):
            timing_issuer(r,lines)

    def test_address_evidence(self):
        for mode in ("client","worker"):
            data,log=trace(mode)
            lines=[f"[URMA_NATIVE_READ_LOCALITY] batch={i} rows=256 checks=8 fused=1 pieces=256 rails=1 "
                   "runs4k=300 split4k=44 runs64k=130 split64k=10 runs2m=4 split2m=0 "
                   "runs512m=1 split512m=0 runs1g=1 split1g=0" for i in range(68)]
            combined=log+"\n"+"\n".join(lines)
            info=app.diagnostic(data,combined,1)
            self.assertEqual(info["locality"]["peer_checks_per_span"],1/32)
            for bad in (combined+"\n"+lines[-1],combined.replace(lines[-1],""),combined.replace("runs64k=130","runs64k=330")):
                with self.assertRaises(ValueError):
                    app.address_runs(data,bad)
            with self.assertRaises(ValueError):
                app.diagnostic(data,combined,0)

    def test_six_way_control(self):
        a=dict(profile=1,seed=2026,rails=1,mode="client",useful_B=256*584,shape="small",
               history_pages=512,unique_pages=256,pattern="scatter",trace="x",parent_keys=8,
               windows=128,wr=256,post=8,calls=dict(mean_us=30),d_process=dict(cpu_ns_per_useful_584B=60),call_GBps=1)
        b=dict(a,shape="small_deep",pattern="first128",history_pages=16384)
        c=dict(b,pattern="scatter",parent_keys=244,trace="y")
        rows=[dict(r,first=2*i,end=2*i+1) for i,r in enumerate((a,b,c,c,b,a))]
        self.assertEqual(app.compare_grid(rows)["admitted_capacity"][0]["GBps_ratio"],1)
        for update in (dict(trace="z"),dict(rails=2),dict(first=0),dict(parent_keys=18)):
            bad=deepcopy(rows)
            bad[1].update(update)
            with self.assertRaises(ValueError):
                app.compare_grid(bad)

    def test_large_history_same_touches(self):
        for n in (4,80):
            results=[]
            for pages,pattern,vectorized in ((128,"scatter",True),(4096,"first128",True),
                                             (4096,"first128",False),(4096,"scatter",True)):
                cfg=SimpleNamespace(rows=64,requests=n,pages=pages,pattern=pattern,layout="interleaved",gap=0,
                                    burst=1,plan_rows=8192,schedule="batches",verify_compact=True,submitters=1)
                h=hashlib.sha256()
                task=plans(cfg,37,h,vectorized=vectorized)[0][0]
                results.append((h.hexdigest(),task.spec["parent_keys"],task.expected_spans))
            for digest,parents,spans in results[1:3]:
                self.assertEqual((digest,parents),results[0][:2])
                np.testing.assert_array_equal(spans,results[0][2])
            self.assertGreater(results[-1][1],results[0][1])


if __name__=="__main__":
    unittest.main()
