"""CPU-only PMCG alignment, huge page lifecycle and SDK activation checks."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import bw14_memory as mem
import bw17_diagnose as diag
import bw17_vm as vm
import bw6_abba
from test_bw14_memory import document, EVENT, N
from test_bw16_pair import trial, ds_fixture
from test_bw12_ds import DEV, parameters
from bw12_ds import config


def snapshot(ms, n):
    return dict(mono_ns=ms*10**6,wall_ns=N+ms*10**6,cost_ns=10,pools={},nodes={},kib={},vm={"thp_fault_alloc":n})


class Pmcg(unittest.TestCase):
    def test_validation(self):
        a,b=document("A"),document("B")
        latency="ummu_pmcg_0/tbu_ptw_latency/"
        for doc in a,b:
            s=doc["counters"]["ummu"]
            s["events"][latency]=0x6c
            for r in [s["idle_before"],*s["samples"],s["idle_after"]]:
                r["values"][latency]=dict(raw=764,run_ns=99991000,running_pct=100)
            s["samples"][2]["values"][EVENT].update(raw=0,hit_pct=None)
            doc["vm"]=[snapshot(i,j) for j,i in enumerate((0,1300,1800,4100))]
        report=diag.diagnose(a,b)
        self.assertEqual(report["B"]["samples"],[])
        self.assertEqual(report["B"]["status"]["ummu"],"clock_bound_required")
        self.assertEqual(report["A"]["samples"][1]["zero_ambiguous"],[EVENT])
        report=diag.diagnose(a,b,1)
        self.assertEqual(report["B"]["samples"][0]["raw"][latency],764)
        self.assertEqual(report["B"]["vm_timed"][0]["events"]["thp_fault_alloc"],1)
        self.assertEqual(report["B"]["vm_whole_command"]["events"]["thp_fault_alloc"],3)
        b["counters"]["ummu"]["events"][latency]=0x6b
        with self.assertRaises(ValueError):
            diag.diagnose(a,b,1)

    def test_vm_only(self):
        a,b=document("A"),document("B")
        for doc in a,b:
            doc["counters"]={}
            doc["vm"]=[snapshot(i,j) for j,i in enumerate((0,1300,1800,4100))]
            doc["vm"][1]["pools"]={"free":16}
        result=diag.diagnose(a,b)
        self.assertEqual(len(result["A"]["vm_timed"]),1)
        self.assertTrue(result["B"]["vm_clock_unverified"])
        self.assertEqual(len(result["A"]["vm_pool_transitions"]),2)
        self.assertEqual(len(diag.diagnose(a,b,1)["B"]["vm_timed"]),1)

    def test_inexact_windows(self):
        lanes=[[[0,0,0,0],[20,0,0,100],[40,0,0,200],[60,0,0,300]]]
        self.assertEqual(diag.retirement(lanes,20,40,(0,0),1),[5,5])
        self.assertEqual(diag.retirement(lanes,20,40,(-1,1),1),[0,15])
        self.assertEqual(diag.sdk([(11,22),(24,35)],10,36,(-2,2))["contained"],0)
        self.assertIsNone(diag.sdk([(11,22),(24,35)],10,36,(0,0))["p99_ns"])

    def test_same_trial(self):
        a,b=document("A"),document("B")
        for doc in a,b:
            doc["result_sha256"]="receipt"+doc["side"]
            doc["run"]["config"].update(stream=True,progress=True,issuers=1)
        lane=[[N,0,0,0,0,0,0],[2*N,N,2**26,2**26,99,200,22],[3*N,2*N,2**27,2**27,201,400,33]]
        stream=dict(milestones=[lane],begin_monotonic_ns=N,end_monotonic_ns=3*N,begin_ns=0,end_ns=2*N,
                    submit_calls=201,polls=400,empty_polls=33,progress=1)
        evidence=dict(shape_sha256=a["run"]["shape"],config=dict(a["run"]["config"],trial=a["trial"]),
                      A=dict(summary_sha256="receiptA",streams=[stream]),B=dict(summary_sha256="receiptB"),
                      series=dict(wall_ns=2*N),coverage=dict(sustained=False))
        d=diag.diagnose(a,b,1,evidence)
        self.assertIn("retired_GBps_bounds",d["B"]["samples"][0])
        evidence["A"]["summary_sha256"]="different"
        with self.assertRaises(ValueError):
            diag.diagnose(a,b,1,evidence)


class Reservation(unittest.TestCase):
    def test_rollback(self):
        with tempfile.TemporaryDirectory() as d:
            sys=Path(d)
            pool=vm.page_path(sys,1,2048)
            files={pool/"nr_hugepages":10,pool/"free_hugepages":8,pool/"surplus_hugepages":0,
                   sys/"kernel/mm/hugepages"/pool.name/"resv_hugepages":1,
                   sys/vm.NODE/"node1/meminfo":"Node 1 MemFree: 4000000 kB\nNode 1 MemTotal: 8000000 kB",
                   sys/"meminfo":"MemAvailable: 5000000 kB",sys/"sys/kernel/random/boot_id":"boot"}
            for file,value in files.items():
                file.parent.mkdir(parents=True,exist_ok=True)
                file.write_text(str(value))
            job=vm.plan(1,2,32,sys,sys)
            self.assertEqual(job["target"],19)
            with self.assertRaises(ValueError):
                vm.plan(1,2,4096,sys,sys)
            with self.assertRaises(ValueError):
                vm.restore(job|dict(boot="another"),sys,sys)
            with self.assertRaises(ValueError):
                vm.reserve(job,sys/"record",sys,sys)
            with self.assertRaises(ValueError):
                vm.restore(job,sys,sys)
            (pool/"free_hugepages").write_text("17")
            old=Path.write_text
            def update(path,text):
                if path.name=="nr_hugepages":
                    old(pool/"free_hugepages",str(int(text)-2))
                return old(path,text)
            with patch.object(Path,"write_text",update):
                self.assertEqual(vm.restore(job,sys,sys),job["before"])
                self.assertEqual(vm.reserve(job,sys/"other",sys,sys)["free"],17)
                self.assertEqual(vm.restore(job,sys,sys),job["before"])
                with self.assertRaises(FileExistsError):
                    vm.reserve(job,sys/"other",sys,sys)


class FastRows(unittest.TestCase):
    @patch("os.sched_getaffinity",return_value=set(range(16)))
    def test_roles(self,_):
        for mode in ("client","worker"):
            for role in "ABD":
                env=config(parameters(mode=mode,role=role,policy="serial",threads=1,
                                      issue_cpus=None,fast_rows=True),DEV)
                self.assertEqual(env["DS_NATIVE_READ_FAST_ROWS"],int(role=="D"))

    def test_active(self):
        base=ds_fixture()
        rows,logs=[],[]
        for i,arm in enumerate("ABBAABBA"):
            r,l=trial(base,i,"FAST_ROWS",int(arm=="B"))
            if arm=="B":
                l.append(f"[URMA_NATIVE_FAST_ROWS] indexed=1 joined=1 keys=32 ranges=128 pid={8100+i} ordered=0")
            rows.append(r)
            logs.append(l)
        out=bw6_abba.analyze(rows,"FAST_ROWS",1000,logs)
        self.assertEqual(out["settings"],dict(A=0,B=1))
        for change in ("pid=1","keys=0","indexed=0"):
            with self.assertRaises((ValueError, RuntimeError)):
                bw6_abba.timing_issuer(rows[1],logs[1][:-1]+[logs[1][-1]+" "+change])
        with self.assertRaises(RuntimeError):
            bw6_abba.timing_issuer(rows[1],logs[1][:-1])


if __name__=="__main__":
    unittest.main()
