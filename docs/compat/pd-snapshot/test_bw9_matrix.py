"""BW9 protocol, wall-clock, trace accounting and Linux rendezvous regression tests."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest

import bw5_native as native
from bw6_evidence import collect
from bw9_evidence import summarize
from bw9_matrix import plan, totals
from bw9_sched import analyze
from bw9_sync import aligned_windows, configure
from test_bw5_native import DEVICE, fixture, log, params


def matrix(mode, aliases, options="", side="A"):
    return plan(("--root root --probe probe --config private.json --priority 0 --trial 9 --port 20202 "
                 f"--plan-only --paths {aliases} --side {side} --mode {mode} {options}").split())


def frame(i):
    return dict(index=i,start_ns=100+i*10,elapsed_ns=5,useful_bytes=584)


class Matrix(unittest.TestCase):
    def test_balanced(self):
        aliases=["u0","u1","u2","u3"]
        cfg=dict(paths={k:["udma"+str(i),0] for i,k in enumerate(aliases)},
                 path_cpus={k:[i*4+j for j in range(4)] for i,k in enumerate(aliases)})
        for p in (1,2,4):
            for mode in ("stream","batch","checked"):
                for width in (584,656,1968):
                    extra=f"--bytes {width} --threads {max(2,p)} --source-slots {131072//p}"
                    a,b=[matrix(mode,",".join(aliases[:p]),extra,x) for x in "AB"]
                    self.assertEqual(native.signature(a),native.signature(b))
                    for x in (a,b):
                        _,streams=native.prepare(x,cfg)
                        self.assertEqual(len(streams),p)
                        g=totals(native.signature(x))
                        self.assertEqual((g["rows"],g["depth"],g["queues"],g["threads"]),(8192,2048,4,max(2,p)))
                        self.assertEqual(x.bw9_sync,p>1)
                        self.assertEqual(x.source_stride,width)

    def test_scans(self):
        cfg=dict(paths={"u":["udma0",0]},path_cpus={"u":[0,1,2,3]})
        for mode,flags in (("checked","--layout indexed --rows 256 --requests 4 --pages 128 --queues 1 --chain 32 --depth 512"),
                           ("batch","--threads 2 --bytes 656 --source-order mapped"),
                           ("stream","--threads 2 --bytes 656 --exclusive --cqe-group 2"),
                           ("stream","--op write --group 13"),("stream","--layout linear --bytes 1968"),
                           ("stream","--source-reg-mib 10240 --source-slots 262144 --source-stride 40960")):
            native.prepare(matrix(mode,"u",flags),cfg)
        for args in ("--layout indexed", "--threads 1","--queues 1","--rows 9","--depth 201","--jettys 4","--output /tmp"):
            with self.assertRaises(ValueError):
                matrix("stream","u,u",args)
        self.assertFalse(matrix("stream","u,u","--op write").bw9_sync)

    def test_pair_legacy_and_new(self):
        with TemporaryDirectory() as tmp:
            a,b = Path(tmp)/"a",Path(tmp)/"b"
            a.mkdir()
            b.mkdir()
            for sync in (True,False):
                args=params("--paths","u,v")
                args.bw9_sync=sync
                shape=native.signature(args)
                for folder,side in ((a,"A"),(b,"B")):
                    records=[]
                    for i,offset in enumerate((0,10)):
                        text=log(*fixture(offset))
                        if sync:
                            text+="SPARSE_PROCESS cpu_ns=100\n"
                            text+=f"SPARSE_ALIGN rank={i} count=2 rounds=2 spins=10\n"
                        if side=="B":
                            text=DEVICE+'SPARSE_RECEIVER {"steps":2,"verified":true,"final_verified":true,"verified_steps":2,"warmup_steps":4,"postflight_steps":0,"final_verify_ns":0,"postflight_verify_ns":0,"replay":0,"backoff":0,"trial":9,"role":"source","jettys":1,"bond_mode":"none","level":"none"}\nSPARSE_CLOSED\n'
                        (folder/f"local-{i}.log").write_text(text)
                        records.append(native.validate(args,text,side=="A"))
                    info=dict(config=shape,shape_sha256=hashlib.sha256(json.dumps(shape,sort_keys=True).encode()).hexdigest(),
                              status="local_complete",flows=2,side=side,binary_sha256="a"*64,
                              issuer=side=="A",results=[r for r,_ in records])
                    if side=="A":
                        info.update(aggregate=native.combined(records))
                    (folder/"summary.json").write_text(json.dumps(info))
                row=summarize(collect(a,b,1,.8),a)
                s=row["series"]
                self.assertEqual(s["wall_ns"],130)
                self.assertLess(s["GBps"],s["sum_individual_GBps_diagnostic"])
                if sync:
                    self.assertEqual(s["process_cpu_ns"],200)
                    self.assertEqual(row["batch_ns"]["p50"],50)
                    self.assertIsNone(row["batch_ns"]["p99"])
                else:
                    self.assertIsNone(row["batch_ns"])

    def test_corrupt_epoch(self):
        with TemporaryDirectory() as tmp:
            d=Path(tmp)
            cfg=dict(rows=1,burst=1,bytes=584,steps=2)
            for i in range(2):
                first=frame(0)
                first["elapsed_ns"]=11 if i else 5
                (d/f"local-{i}.log").write_text(f"SPARSE_ALIGN rank={i} count=2 rounds=2 spins=1\n"+
                    "".join("SPARSE_WINDOW "+json.dumps(x)+"\n" for x in (first,frame(1))))
            with self.assertRaisesRegex(ValueError,"overlap"):
                aligned_windows(d,cfg,2,True)
            with self.assertRaisesRegex(ValueError,"alignment"):
                aligned_windows(d,dict(cfg,stream=True),2,True)

    def test_barrier(self):
        with TemporaryDirectory() as tmp:
            d=Path(tmp)
            cmd=["cc","-std=gnu11","-Wall","-Werror","-O2","-I",str(Path(__file__).parent),"-x","c","-","-o",str(d/"check")]
            src='#include "bw9_barrier.h"\nint main(void){bw9_enter(0,2000);for(int i=0;i<2000;++i)bw9_wait(i);bw9_leave();return 0;}'
            subprocess.run(cmd,text=True,input=src,check=True)
            args=SimpleNamespace(tool="sparse",op="read",out=d)
            streams=[([],dict(os.environ)) for _ in range(4)]
            configure(args,streams,True)
            workers=[subprocess.Popen([d/"check"],env=env,stdout=subprocess.PIPE,text=True) for _,env in streams]
            for rank,worker in enumerate(workers):
                result=worker.communicate(timeout=10)[0]
                self.assertEqual(worker.returncode,0)
                self.assertIn(f"rank={rank} count=4 rounds=2000",result)
            old=subprocess.run([d/"check"],env=streams[0][1],capture_output=True,text=True,timeout=2)
            self.assertIn("bw9_duplicate",old.stderr)

    def test_sched(self):
        sample=["a [000] .... 1.000000: sched_switch: prev_pid=13 prev_state=S ==> next_pid=12",
                "b [000] .... 1.000030: sched_wakeup: comm=A pid=13 prio=120 target_cpu=001",
                "c [001] .... 1.000040: sched_switch: prev_pid=11 prev_state=S ==> next_pid=13",
                "d [001] .... 1.000045: sched_switch: prev_pid=13 prev_state=R+ ==> next_pid=12",
                "e [000] .... 1.000048: sched_switch: prev_pid=12 prev_state=D ==> next_pid=13"]
        r=analyze(sample,13)
        self.assertEqual((r["ready_ns"]["total"],r["sleep_ns"]["total"],r["running_ns"]["total"]),(13000,30000,5000))
        self.assertFalse(analyze(sample,13,1)["complete"])
        self.assertFalse(analyze([],13)["complete"])
        self.assertRaises(ValueError,analyze,sample,222)


if __name__=="__main__":
    unittest.main()
