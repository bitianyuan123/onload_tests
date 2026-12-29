import copy
from pathlib import Path
from types import SimpleNamespace
import unittest

import bw18_audit as audit
import bw18_close as close
import bw18_plan
import bw18_field as f


def fixture(phase,site="optical",paths="u0",size=584,first=230000,pick=None,seed=9701):
    return SimpleNamespace(site=site,phase=phase,priority=0,paths=paths,size=size,first=first,pick=pick,seed=seed)


def summaries(a):
    rows=[]
    for t in f.make(a):
        def side(s):
            p = dict(cpus=[4] if t.placement=="issuer-far" and s=="A" else [1],
                     node=int(t.placement==("source-far" if s=="B" else "dest-far")))
            return dict(placement=[p],groups=list(range(len(a.paths.split(",")))),binary="bin",summary=s+str(t.trial),
                        pmu=dict(eligible=[1,2,3],raw={}),mapping=dict(leaf_verified=True))
        rows.append(dict(trial=t.trial,shape=t.describe(a.priority)["shape_sha256"],arm=t.arm,place=t.placement,
                         seed=t.args().seed,series=dict(GBps=100,cpu_ns_wr=26,sq={}),coverage=dict(sustained=True),
                         A=side("A"),B=side("B")))
    return vars(a) | dict(rows=rows,expected=len(rows),errors=[],complete=True)


class Field(unittest.TestCase):
    def test_checklists(self):
        env=dict(ONE="u0",CROSS="u0,u2",SAME="u0,u1",FOUR="u0,u1,u2,u3")
        for site,count in (("optical",197),("electric",76)):
            tasks=list(bw18_plan.checklist(site,210000,env,{}))
            self.assertEqual(sum(t["count"] for t in tasks),count)
            self.assertTrue(all(t["needs_pick"] == (t["phase"] in ("supply","confirm")) for t in tasks))
            complete=list(bw18_plan.checklist(site,210000,env,{584:0,656:9}))
            self.assertTrue(all(t["argv"] for t in complete))
        with self.assertRaises(ValueError):
            list(bw18_plan.checklist("optical",220000,env|dict(SAME=env["CROSS"]),{}))

    def test_plans(self):
        cfg=dict(paths={f"u{i}":[f"udma{i}",0] for i in range(4)},
                 path_cpus={f"u{i}":list(range(i*8,i*8+8)) for i in range(4)},
                 path_nodes={f"u{i}":i//2 for i in range(4)})
        for site in ("electric","optical"):
            for phase in f.PHASES:
                aliases = "u0,u1,u2,u3" if phase in ("drift","drift-pmu","scale","supply","confirm","saturation") else "u0"
                for t in f.make(fixture(phase,site,aliases,pick=8)):
                    expected=t.config(0)
                    for s in "AB":
                        args=t.native(dict(RAW="/tmp",PROBE="/tmp/probe",CFG_RAW="/tmp/paths",
                                           PORT="20001",PRIORITY="0",SIDE=s))
                        flows=f.native.prepare(args,cfg)[1]
                        self.assertEqual(f.native.signature(args),expected)
                        for _,env in flows:
                            self.assertEqual(env.get("HS_ORDER_BITS"),str(expected["order_bits"])
                                             if "order_bits" in expected else None)
                        if t.arm=="split-A":
                            self.assertEqual(t.args(s).workers,"split" if s=="A" else "single")
        for i in range(10):
            for t in f.make(fixture("confirm",pick=i)):
                self.assertGreaterEqual(t.describe(0)["geometry"]["payload_bytes"]*t.args().steps*t.args().burst,300e9)

    def test_registration(self):
        mem=dict(placement=dict(page_bytes=4096,cpus=[0],mode="bind",target_node=2,observed_node=2,query_errno=0),
                 kernel_kib=1048576,buffer_bytes=1<<30,numa_stride=1<<30,numa_samples=1,hugetlb=1,
                 hugetlb_kib=1048576,aligned_1g=1,aligned_512m=1,vma_anon_huge_kib=0,plan_pages=1)
        def verify(m):
            ep=dict(execution=dict(process_model="single",device_groups=[0]),streams=[dict(memory=m)],
                    binary_sha256="bin",summary_sha256="id")
            return audit.endpoint(ep,dict(source_huge_mib=1024),"B","single",4096)
        self.assertTrue(verify(mem))
        for key in ("numa_samples","hugetlb_kib","aligned_1g","kernel_kib"):
            with self.assertRaises(ValueError):
                verify(mem|{key:0})

    def test_pmcg(self):
        events={"ummu_pmcg_0/"+k+"/":[33]*3 for k in ("tbu_tlb_cache_hit_rate","tbu_ptw_latency")}
        u=dict(status="ok",eligible=[1,2,3],eligible_raw=events,median_pct={"hit":33},zero_ambiguous={},idle_raw=[])
        c=dict(result_sha256="r",capture_sha256="c",counters=dict(ummu=u,cpu={}))
        self.assertTrue(audit.counters(c,"r"))
        with self.assertRaises(ValueError):
            audit.counters(c,"other")
        for change in (dict(status="insufficient_windows"),dict(median_pct={"hit":None}),dict(eligible_raw={})):
            with self.assertRaises(ValueError):
                audit.counters(c|dict(counters=dict(ummu=u|change,cpu={})),"r")

    def test_no_omissions(self):
        a=fixture("pages")
        a.a_root=a.b_root=Path("/dev/null")
        report=audit.campaign(a,list(f.make(a)))
        self.assertFalse(report["complete"])
        self.assertEqual(len(report["errors"]),16)
        rows=summaries(fixture("numa"))["rows"]
        audit.controls(rows,"numa")
        rows[1]["B"]=rows[0]["B"]
        with self.assertRaises(ValueError):
            audit.controls(rows,"numa")

    def test_holdout(self):
        rows=summaries(fixture("confirm",pick=1))["rows"]
        self.assertTrue(audit.summarize(rows,"confirm")["local_plateau"])
        rows[-1]["coverage"]["sustained"]=False
        self.assertFalse(audit.summarize(rows,"confirm")["local_plateau"])
        rows[-1]["coverage"]["sustained"]=True
        rows[1]["series"]["GBps"]=109
        self.assertFalse(audit.summarize(rows,"confirm")["local_plateau"])

    def test_matrix(self):
        docs=[]
        for i,p in enumerate(("map","pages","pmu","numa","scale","scale","saturation","supply","confirm","batch","churn")):
            docs.append(summaries(fixture(p,"electric","u0,u1" if 5<=i<=8 else "u0",first=10000+100*i,
                                          pick=1 if p in ("confirm","supply") else None,
                                          seed=1 if p=="saturation" else 5001)))
        self.assertTrue(close.review("electric",docs)["matrix_complete"])
        wrong=copy.deepcopy(docs)
        for r in wrong[5]["rows"]:
            r["A"]["groups"]=[0,0]
        self.assertFalse(close.review("electric",wrong)["matrix_complete"])
        self.assertIn("pmu-584",close.review("electric",docs[:2]+docs[3:])["missing"])
        with self.assertRaises(ValueError):
            close.review("electric",docs+[copy.deepcopy(docs[-1])])
