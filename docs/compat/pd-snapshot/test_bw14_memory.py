"""Matched counters and clock boundaries. No target hardware or real perf required."""
from contextlib import redirect_stdout
from copy import deepcopy
import io
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import bw14_memory as mem

N = mem.NS
EVENT = "ummu_pmcg_0/tbu_tlb_cache_hit_rate/"


def sample(ms, rates):
    trip = ms*10**6
    keys = dict.fromkeys(rates)
    text = "\n".join(f"{value};;{k};100000000;100.00;;" for k,value in rates.items())
    return dict(begin=[trip,trip+N], end=[trip+10**8,trip+N+10**8], values=(mem.hw.read_stat if EVENT in rates else mem.cpu_stat)(text,keys))


def raw_record(side, trial, source):
    cfg = dict(trial=trial, paths="u0", op="read", tool="sparse", memory=True, placement="bind",
               rows=8192, burst=4, steps=4096, bytes=584, depth=2048, jettys=1)
    node = source if side == "B" else 1
    plan = dict(cpus=[2,4], target_node=node)
    location = dict(**plan, mode="bind", observed_node=node, query_errno=0)
    reg = dict(role="source" if side == "B" else "destination", placement=location,
               kernel_kib=64, mmu_kib=64, plan_pages=128, hugetlb=0, vma_anon_huge_kib=0, buffer_bytes=1<<28)
    r = dict(trial=trial, final_verified=True, memory=reg, actual_priority=6)
    if side == "A":
        r.update(backend="urma", completed=8192, wrs=8192, useful_bytes=8192*4*4096*584,
                 polls=280, empty_polls=24, cqes=8192, issuer_cpu_ns=10000,
                 begin_monotonic_ns=N, end_monotonic_ns=3*N, begin_wall_ns=2*N, end_wall_ns=4*N)
    return dict(config=cfg, shape_sha256=mem.digest(cfg), results=[r], path_placement=[plan], flows=1,
                binary_sha256="binary", issuer=side=="A", status="local_complete", side=side)


def document(side, trial=11001, node=2):
    def series(vals):
        return dict(events={EVENT:32} if EVENT in vals else dict.fromkeys(vals),
                    idle_before=sample(1,vals), idle_after=sample(4100,vals),
                    samples=[sample(i,vals) for i in (500,1000,1400,2100,2800,3300)])
    doc = dict(schema="memory-14", session="A1", kind="raw", sample_ms=100,
               side=side, trial=trial, status="complete", returncode=0, kernel="b089", controls="alias",
               begin=[200*10**6,1200*10**6], end=[4*N,5*N],
               counters=dict(ummu=series({EVENT:90}),cpu=series({"cycles":100,"instructions":55,"cache-misses":1})))
    doc["run"] = mem.raw(doc, raw_record(side,trial,node))
    return doc


class TestMemory(unittest.TestCase):
    def test_metrics(self):
        a,b=document("A"),document("B")
        both = mem.pair(a,b,1)
        left,right=(both["endpoints"][x]["counters"] for x in "AB")
        self.assertEqual(left["ummu"]["eligible"], [1,2,3,4])
        self.assertEqual(right["ummu"]["eligible"], [2,3,4])
        self.assertAlmostEqual(left["cpu"]["ipc"], .55)
        self.assertEqual(right["ummu"]["median_pct"][EVENT],90)
        self.assertEqual(mem.pair(a,b)["endpoints"]["B"]["counters"]["cpu"]["status"],"clock_bound_required")
        b["end"][1] += 2*10**6
        self.assertEqual(mem.pair(a,b,1)["endpoints"]["B"]["counters"]["ummu"]["status"],"clock_discontinuity")

    def test_perf_cpu(self):
        inactive = mem.cpu_stat("<not counted>;;cycles;0;100.00;;", ["cycles"])
        self.assertEqual(inactive["cycles"]["raw"],None)
        for bad in ("33;;cycles;100;99.9;;", ";;cycles;1;100;;", "<not supported>;;cycles;0;100;;",
                    "3;;cycles;0;100.0;;", "3;;context-switches;2;100;;"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                mem.cpu_stat(bad, ["cycles"])
        a,b=document("A"),document("B")
        a["counters"]["cpu"]["samples"][1]["values"].update(inactive)
        stats=mem.pair(a,b,1)["endpoints"]["A"]["counters"]["cpu"]
        self.assertEqual(stats["not_counted"],[1])
        self.assertEqual(stats["eligible"],[2,3,4])

    def test_bad_samples_and_runs(self):
        for issue in ("id","shape","mux","incomplete","missing","clock","no_context"):
            with self.subTest(issue=issue), self.assertRaises(ValueError):
                a,b=document("A"),document("B")
                if issue=="id":
                    b["trial"] += 1
                elif issue=="shape":
                    a["run"]["shape"]="different"
                elif issue=="mux":
                    a["counters"]["cpu"]["samples"][0]["values"]["cycles"]["running_pct"]=98
                elif issue=="incomplete":
                    b["returncode"]=1
                elif issue=="missing":
                    b["counters"]["ummu"]["samples"][2]["values"].clear()
                elif issue=="clock":
                    a["counters"]["ummu"]["samples"][1]["begin"][0]=1
                elif issue=="no_context":
                    b["run"]["config"]["paths"]="u1"
                mem.pair(a,b,1)

    def test_controlled_ab(self):
        a=mem.pair(document("A"),document("B"),1)
        b=mem.pair(document("A",11002),document("B",11002,3),1)
        self.assertEqual(mem.compare(a,b,"src_numa")["levels"],[[2],[3]])
        for issue in ("node","control","mixed","short","repeat","cpu","axis","coverage"):
            with self.subTest(issue=issue), self.assertRaises(ValueError):
                c=deepcopy(b)
                if issue=="node":
                    c["config"]["A"]["nodes"]=[0]
                elif issue=="control":
                    c["config"]["A"]["inventory"]=None
                elif issue=="mixed":
                    c["config"]["B"]["nodes"]=[-2]
                elif issue=="short":
                    c["wall_ns"]=1000
                elif issue=="repeat":
                    c["trial"]=a["trial"]
                elif issue=="cpu":
                    c["config"]["B"]["cpus"]=[[4,7]]
                elif issue=="coverage":
                    c["endpoints"]["B"]["counters"]["ummu"]["status"]="clock_bound_required"
                mem.compare(a,c,"dst_numa" if issue=="axis" else "src_numa")

    def test_queue_scope(self):
        a,b=document("A"),document("B")
        for d in (a,b):
            obj=raw_record(d["side"],11001,2)
            obj["config"]["queue_stats"]=True
            obj["shape_sha256"]=mem.digest(obj["config"])
            obj["joint_process_cpu_ns"]=16384
            obj["results"][0]["sq_timing"]=[dict(active_ns=2*N, pending_wr_ns=1024*2*N,starved_ns=N//5)]
            d["run"]=mem.raw(d,obj)
        cost=mem.pair(a,b,1)["cost"]
        self.assertEqual(cost["budget_fill"],.5)
        self.assertEqual(cost["starved_active_fraction"],.1)
        self.assertEqual(cost["joint_process_cpu_ns_per_wr"],2)

    def test_axis_selection(self):
        for axis, key, level in (("rotate","repeat_bank",True),("stride","source_stride",1024),
                                  ("shared_jfc","shared_jfc",True),("source_huge","source_huge_mib",1024)):
            x=mem.pair(document("A"),document("B"),1)
            y=mem.pair(document("A",11002),document("B",11002),1)
            y["config"]["config"][key]=level
            if axis=="source_huge":
                with self.assertRaises(ValueError):
                    mem.compare(x,y,axis)
                y["config"]["B"]["mapping"][0][:3]=[1048576,1048576,1]
            self.assertEqual(mem.compare(x,y,axis)["levels"][1],level)
        x=mem.pair(document("A"),document("B"),1)
        y=mem.pair(document("A",11002),document("B",11002),1)
        for side in "AB":
            x["config"][side]["process_model"]="single"
            y["config"][side]["process_model"]="split"
        self.assertEqual(mem.compare(x,y,"processes")["levels"],[["single"]*2,["split"]*2])

    def test_zero_hits_unknown_and_bad_actual_node(self):
        a,b=document("A"),document("B")
        a["counters"]["ummu"]["samples"][2]=sample(1400,{EVENT:0})
        read=mem.pair(a,b,1)["endpoints"]["A"]["counters"]["ummu"]
        self.assertIsNone(read["median_pct"][EVENT])
        self.assertEqual(read["zero_ambiguous"][EVENT],1)
        raw=raw_record("B",11001,2)
        raw["results"][0]["memory"]["placement"]["observed_node"]=3
        with self.assertRaises(ValueError):
            mem.raw(b,raw)

    def test_ds_scope(self):
        from test_bw9_ds import capture
        obj=capture(tick=N)
        obj["clock"].update(begin_wall_ns=2*N,end_wall_ns=2*N+400)
        doc=document("A")
        run=mem.indexed(doc,obj)
        self.assertEqual(run["calls"],[(N+10,N+110),(N+210,N+310)])
        self.assertAlmostEqual(mem.active_fraction(run["calls"],dict(begin=[N+20],end=[N+220])),.5)
        with self.assertRaises(ValueError):
            mem.indexed(doc,obj|dict(status="failed"))

    def test_abba_each_phase(self):
        from test_bw9_ds import capture
        a,b=document("A"),document("B")
        del b["run"]
        for doc in (a,b):
            doc.update(kind="ds", end=[12*N,13*N])
            for stream in doc["counters"].values():
                keep=stream["samples"]
                stream["samples"]=[]
                for s in keep:
                    for i in range(4):
                        q=deepcopy(s)
                        for k in ("begin","end"):
                            q[k]=[v+i*2*N for v in q[k]]
                        stream["samples"].append(q)
                stream["samples"].sort(key=lambda r:r["begin"][0])
                for k in ("begin","end"):
                    stream["idle_after"][k]=[v+8*N for v in stream["idle_after"][k]]
        blocks=[]
        for i in range(4):
            obj=capture(tick=(i*2+1)*N)
            obj["clock"].update(begin_wall_ns=(i*2+2)*N,end_wall_ns=(i*2+4)*N,end_monotonic_ns=(i*2+3)*N)
            if i in (0,3):
                obj["config"]["prepared"]=True
            blocks.append(obj)
        payload=dict(status="pass",experiment="prepared-abba",blocks=blocks)
        a["run"]=mem.replay(a,payload)
        with self.assertRaises(ValueError):
            mem.pair(a,b,1)
        x,y=mem.pair(a,b,1,0),mem.pair(a,b,1,1)
        self.assertEqual(mem.compare(x,y,"ds_plan")["levels"],[True,False])
        y["endpoints"]["B"]["capture_sha256"]="changed"
        with self.assertRaises(ValueError):
            mem.compare(x,y,"ds_plan")
        blocks[1]["config"]["prepared"]=True
        with self.assertRaises(ValueError):
            mem.replay(a,payload)

    def test_control_digest_and_pid(self):
        p=mem.process(os.getpid())
        self.assertGreater(p["start_ticks"],0)
        self.assertTrue(p["cpus"])
        with TemporaryDirectory() as folder:
            f=Path(folder)/"cfg"
            f.write_text('{"path_nodes":{"u0":1},"paths":["u0"]}')
            sig=mem.controls(f)
            f.write_text('{"path_nodes":{"u0":2},"paths":["u0"]}')
            self.assertEqual(sig,mem.controls(f))
            f.write_text('{"path_nodes":{"u0":2},"paths":["u1"]}')
            self.assertNotEqual(sig,mem.controls(f))

    def test_mock_collector(self):
        with TemporaryDirectory() as work, patch.object(mem.hw,"events",return_value={EVENT:32}), \
                patch.dict(os.environ,{"CFG_RAW":""}), redirect_stdout(io.StringIO()):
            root=Path(work)
            fake=root/"perf"
            fake.write_text('#!/bin/sh\nsleep .05\ncase "$*" in\n*ummu*) echo "81;;'+EVENT+
                            ';40000000;100.00;;" >&2;;\n*) echo "42;;cycles;40000000;100.00;;" >&2;;\nesac\n')
            fake.chmod(0o700)
            program="""
import json,time,sys
s=json.loads(sys.argv[1])
r=s["results"][0]
r.update(begin_monotonic_ns=time.monotonic_ns(), begin_wall_ns=time.time_ns())
time.sleep(.4)
r.update(end_monotonic_ns=time.monotonic_ns(), end_wall_ns=time.time_ns())
with open(sys.argv[2],"x") as out:
    json.dump(s,out)
"""
            out=root/"a"
            res=root/"summary.json"
            opts=["capture","--trial","42","--session","m","--kind","raw","--side","A",
                  "--out",str(out),"--result",str(res),"--cpu-events","cycles","--sample-ms","50",
                  "--cpus",str(min(os.sched_getaffinity(0))),"--idle","0.1","--perf",str(fake)]
            cmd=["--",sys.executable,"-B","-c",program,json.dumps(raw_record("A",42,1)),str(res)]
            mem.main(opts+cmd)
            self.assertFalse(out.exists())
            mem.main(opts+["--run"]+cmd)
            doc=json.loads(out.read_text())
            self.assertEqual(doc["status"],"complete")
            self.assertEqual(mem.metrics(doc,"ummu",doc["run"],None)["status"],"ok")
            self.assertEqual(mem.metrics(doc,"cpu",doc["run"],None)["status"],"ok")
            with self.assertRaises(ValueError):
                mem.main(opts+["--run"]+cmd)


if __name__ == "__main__":
    unittest.main()
