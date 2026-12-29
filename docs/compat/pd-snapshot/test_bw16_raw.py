"""CPU-only coverage for BW16 plans, progress records and ordered CQ handling."""
import copy
import json
import os
import subprocess
import unittest

import bw5_native as native
import bw7_abba
from bw9_matrix import plan
import bw15_limit as limit
import bw16_matrix as matrix
import bw16_progress as progress


def points(phase, paths="u0", *flags):
    return list(matrix.plans(matrix.parser().parse_args([paths,"162000",phase,*flags])))


def config(point, side="A"):
    env = dict(PROBE="/bin/probe", RAW="/tmp/raw", CFG_RAW="/tmp/cfg", PORT="31001", PRIORITY="6", SIDE=side)
    opts = limit.options(limit.parser().parse_args(point["argv"]), env)
    i = opts.index("--workers")
    return plan(opts[:i]+opts[i+2:])


class Matrix(unittest.TestCase):
    def test_shapes(self):
        host = dict(paths={f"u{i}":[f"udma{i}",0] for i in range(4)},
                    path_cpus={f"u{i}":list(range(i*8,i*8+8)) for i in range(4)})
        for paths in ("u0","u0,u1","u0,u1,u2,u3"):
            for phase,count in (("shape",8),("knee",34),("drift",8 if "," in paths else 4)):
                rows = points(phase,paths,"--size","656","--reg-mib","1024")
                self.assertEqual([r["trial"] for r in rows],list(range(162000,162000+count)))
                for row in rows:
                    with self.subTest(paths=paths,phase=phase,trial=row["trial"]):
                        a,b = config(row),config(row,"B")
                        self.assertEqual(native.signature(a),native.signature(b))
                        g = row["geometry"]
                        self.assertEqual(a.depth,g["budget_per_sq"]*a.jettys)
                        self.assertEqual(g["payload_bytes"],a.rows*g["contexts"]*656)
                        self.assertEqual(a.burst,2 if phase=="shape" else 4)
                        for cfg in (a,b):
                            commands = native.prepare(cfg,host)[1]
                            self.assertEqual(len(commands),g["contexts"])
                            for _,env in commands:
                                self.assertEqual(int(env["HS_TRIAL"]),row["trial"])
                                self.assertEqual(int(env.get("HS_PROGRESS",0)),cfg.progress)

    def test_pair_controls(self):
        for phase, axis in (("stock","exclusive_read"),("queues","jettys"),("depth","depth"),("order","ordered_each"),
                            ("retire","linear_cq"),("tail","notification")):
            rows = []
            for i,point in enumerate(points(phase)):
                self.assertEqual(point["axis"],axis)
                a = config(point)
                mem = dict(kernel_kib=4,mmu_kib=4,hugetlb=False,vma_anon_huge_kib=0,
                           placement=dict(mode=a.placement,cpus=[0,1,2,3],observed_node=1,query_errno=0))
                result = dict(begin_monotonic_ns=1+i*500,end_monotonic_ns=120+i*500,memory=mem,
                              active_ports=0,enabled_ports=0,actual_priority=6,resources={"max_sge":1})
                peer = dict(binary_sha256="b",results=[result])
                agg = dict(series_GBps=1,cpu_ns_per_wr=1,series_million_wrs_per_second=1,duty=1,
                           lane_overlap_fraction=1,observed_cr=1,inferred_wrs=0)
                rows.append(dict(config=native.signature(a),aggregate=agg,coverage=dict(sustained=True),A=peer,B=peer))
            with self.subTest(phase=phase):
                check = bw7_abba.analyze(rows,axis)
                self.assertEqual(len(check["blocks"]),2)
                rows[2]["config"]["progress"] = True
                with self.assertRaises(ValueError):
                    bw7_abba.analyze(rows,axis)

    def test_limits(self):
        for phase,paths,flags in (("shape","u0,u0",[]),("knee","u0",["--steps","65536"]),
                                  ("drift","u0,u1,u2",[])):
            with self.assertRaises(ValueError):
                points(phase,paths,*flags)
        for flags in ("--progress","--stock-ring","--schedule ring --stock-ring --notify tail", "--schedule ring --mode batch --progress", "--schedule ring --mode batch --burst 2",
                      "--schedule ring --linear-cq --notify plain", "--schedule ring --linear-cq --notify tail"):
            with self.assertRaises(ValueError):
                limit.geometry(limit.parser().parse_args(["u0","1",*flags.split()]))
        a = limit.parser().parse_args("u0 1 --schedule ring --rows 4096 --burst 2 --plan-banks 2 --slots 16384".split())
        self.assertEqual(limit.geometry(a)["burst"],2)


def sample():
    lane = [[101,0,0,0,0,0,0],[111,7,6,4,2,7,5],[131,15,8,8,4,15,11]]
    flow = dict(progress=1,begin_monotonic_ns=101,end_monotonic_ns=131,begin_ns=0,end_ns=30,
                submit_calls=4,polls=15,empty_polls=11,milestones=[lane])
    cfg = dict(op="read",stream=True,progress=True,trial=10,paths="u0",jettys=1,issuers=1,
               rows=2,burst=2,steps=2,depth=2,bytes=584)
    return dict(config=cfg,coverage=dict(sustained=False),series=dict(wall_ns=30),A=dict(streams=[flow]))


class Progress(unittest.TestCase):
    def test_time_bounds(self):
        record = sample()
        point = progress.analyze(record,3)["contexts"][0]
        self.assertEqual(point["retired_GBps_bounds"],[[233.6,233.6],[0,233.6],[0,233.6]])
        self.assertEqual(point["lanes"][0]["worst_begin_ns"],10)
        self.assertEqual(point["lanes"][0]["issuer_cpu_fraction"],.4)
        self.assertEqual(point["lanes"][0]["empty_fraction"],.75)
        late = copy.deepcopy(record["A"]["streams"][0])
        for k in ("begin_monotonic_ns","end_monotonic_ns","begin_ns","end_ns"):
            late[k] += 30
        for mark in late["milestones"][0]:
            mark[0] += 30
        record["A"]["streams"].append(late)
        record["series"]["wall_ns"] = 60
        record["config"]["paths"] = "u0,u1"
        first,second = progress.analyze(record,2)["contexts"]
        self.assertEqual(first["retired_GBps_bounds"],[[8*584/30]*2,[0,0]])
        self.assertEqual(second["retired_GBps_bounds"],first["retired_GBps_bounds"][::-1])
        late["begin_monotonic_ns"] += 1
        with self.assertRaises(ValueError):
            progress.analyze(record,2)

    def test_bad_samples(self):
        for mark,field,value in ((0,1,1),(1,0,101),(1,2,7),(1,2,3),(1,3,True),(1,4,5),
                                 (1,5,5),(1,6,8),(2,0,132),(2,1,6),(2,3,7)):
            record = sample()
            record["A"]["streams"][0]["milestones"][0][mark][field] = value
            with self.subTest(mark=mark,field=field,value=value), self.assertRaises(ValueError):
                progress.analyze(record,3)
        for update in (dict(progress=0),dict(linear_cq=1),dict(polls=16),dict(empty_polls=14),dict(submit_calls=3),dict(milestones=[])):
            record = sample()
            record["A"]["streams"][0].update(update)
            with self.assertRaises(ValueError):
                progress.analyze(record,3)
        record = sample()
        record["coverage"]["sustained"] = True
        with self.assertRaises(ValueError):
            progress.analyze(record,3)


class Probe(unittest.TestCase):
    def run_probe(self,fault="ok",stage=None,peer=False,**changes):
        name = "HS_BW13_PEER_BIN" if peer else "HS_BW10_TEST_BIN"
        if not os.getenv(name):
            self.skipTest("compiled RAM probe required")
        opts = dict(BW8_EXCLUSIVE=1,REUSE=1,REPLAY=1,ORDER_GROUP=1,LINEAR_CQ=1,PROGRESS=1,
                    CHAIN=16,JETTYS=2,ISSUERS=1,STREAM=1,BURST=2,ROWS=512,DEPTH=128,STEPS=8,TRIAL=161013)
        opts.update(changes)
        output = subprocess.run([os.environ[name],"read",fault],env={"HS_"+k:str(v) for k,v in opts.items()},
                                capture_output=True,text=True,timeout=12)
        if stage:
            self.assertNotEqual(output.returncode,0)
            self.assertIn("stage="+stage+" ",output.stderr)
            self.assertNotIn("SPARSE_RESULT ",output.stdout)
            return
        self.assertEqual(output.returncode,0,output.stderr)
        results = {}
        for line in output.stdout.splitlines():
            tag,_,data = line.partition(" ")
            if tag in ("SPARSE_RECEIVER","SPARSE_RESULT"):
                self.assertNotIn(tag,results)
                entry = results[tag] = json.loads(data)
                self.assertEqual(entry["trial"],opts["TRIAL"])
                self.assertEqual(entry.get("progress",0),opts["PROGRESS"])
                self.assertEqual(entry.get("linear_cq",0),opts["LINEAR_CQ"])
                self.assertTrue(entry["final_verified"])
        self.assertEqual("SPARSE_RECEIVER" in results,peer)
        r = results["SPARSE_RESULT"]
        self.assertEqual(r["wrs"],r["rows"]*r["steps"]*r["burst"])
        self.assertEqual(r["completed"],r["wrs"])
        self.assertEqual(r["cqes"],r["wrs"]//max(1,r["cqe_group"]*r["chain"]))
        if opts["PROGRESS"]:
            progress.validate(r,r["jettys"],r["wrs"],r["depth"],r["issuers"])
        else:
            self.assertNotIn("milestones",r)
        return r

    def test_progress_modes(self):
        self.run_probe("rolling")
        for queues,issuers in ((2,1),(2,2),(4,2)):
            for opts in ({},{"PROGRESS":0},{"ORDER_GROUP":0,"LINEAR_CQ":0},
                         {"ORDER_GROUP":0,"LINEAR_CQ":0,"CQE_GROUP":2}):
                with self.subTest(queues=queues,issuers=issuers,opts=opts):
                    self.run_probe(JETTYS=queues,ISSUERS=issuers,**opts)

    def test_faults(self):
        faults = dict(linear_completion="wrong_slot stream_duplicate stream_future old_replay old cross out_of_order",
                      completion="foreign receive",partial="partial",status="error",poll="poll",
                      late_completion="residual_error",content="no_replay")
        for stage,names in faults.items():
            for name in names.split():
                with self.subTest(name=name):
                    self.run_probe(name,stage)
        for opts in (dict(ORDER_GROUP=0),dict(SCHEDULE=1),dict(BW8_EXCLUSIVE=0),
                     dict(ORDER_GROUP=0,CQE_GROUP=1),dict(STREAM=0,ISSUERS=2)):
            self.run_probe(stage="stream_policy",**opts)

        self.run_probe(stage="stream_credits",ROWS=48,DEPTH=64)
        self.run_probe(stage="stream_credits",ROWS=64,DEPTH=256)

    def test_peer(self):
        self.run_probe(peer=True)
        for fault in ("mismatch","progress_mismatch","linear_mismatch"):
            with self.subTest(fault=fault):
                self.run_probe(fault,"sync",peer=True)


if __name__ == "__main__":
    unittest.main()
