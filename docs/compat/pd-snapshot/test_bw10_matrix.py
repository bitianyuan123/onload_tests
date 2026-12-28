"""BW10 plan, flight integral and reference-accounting checks without real URMA."""
import json
import math
from pathlib import Path
from tempfile import TemporaryDirectory
from bw10_caps import check_plan
import os
import subprocess
import unittest

import bw5_native as native
from bw10_cases import cases
from bw9_matrix import plan
from bw6_evidence import coverage


def raw(flags, side="A", n=1):
    aliases = ",".join(f"u{i}" for i in range(n))
    args = plan(("--root test --probe /bin/true --trial 1 --side " + side +
                 " --mode stream --config local.json --priority 0 --port 29283 --paths " + aliases).split() +
                ["--source-slots", str(131072//n)] + flags)
    cfg = dict(paths={f"u{i}":[f"udma{i}",0] for i in range(n)},
               path_cpus={f"u{i}":list(range(8*i,8*i+8)) for i in range(n)},peer="test")
    return args, native.prepare(args, cfg)[1]


class ReadGroups(unittest.TestCase):
    def test_both_ends(self):
        for n in (1,2,4):
            items = list(cases(n))
            self.assertEqual(len(items),len(dict(items)))
            for name, (profile, *flags) in items:
                if profile == "write":
                    flags += ["--op","write"]
                with self.subTest(name=name,n=n):
                    a, left = raw(flags,n=n)
                    b, right = raw(flags,side="B",n=n)
                    self.assertEqual(native.signature(a),native.signature(b))
                    self.assertEqual(len(left),n)
                    self.assertEqual(left[0][1].get("HS_SCHEDULE"),right[0][1].get("HS_SCHEDULE"))

    def test_pack_geometry(self):
        catalog = dict(cases())
        batch = catalog["pack-r112"][1:] + ["--op", "write"]
        a, streams = raw(batch,"B")
        self.assertEqual(streams[0][1]["HS_PACK_ROWS"], "112")
        self.assertEqual(native.signature(a)["pack_rows"], 112)
        self.assertEqual(a.pool, raw(catalog["write-batch-g13"][1:] + ["--op","write"])[0].pool)
        for invalid in ("--op read", "--pack-rows 113", "--threads 2 --queues 2", "--mode stream",
                        "--group 5", "--route iodie", "--pool 78643200", "--seed 0"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                raw(batch + invalid.split())

    def test_invalid_shape_and_transport(self):
        for override in ("--route iodie","--depth 4096","--chain 32","--rows 4000",
                         "--op write","--db-group 2 --wqe-replay","--order-group 2"):
            with self.assertRaises(ValueError):
                raw(dict(cases())["aiv-aiv-tail-584"][1:]+override.split())
        with self.assertRaises(ValueError):
            raw(["--schedule","pull"])
        with self.assertRaises(ValueError):
            raw(dict(cases())["pull-pull-tail-584"][1:]+["--depth","2048"])

    def test_caps_report_unknown_does_not_claim_support(self):
        args, _ = raw(dict(cases())["aiv-aiv-tail-584"][1:])
        shape = dict(config=native.signature(args),status="preview",side="A",shape_sha256="mock")
        with TemporaryDirectory() as root:
            dev = Path(root)/"ubcore"/"udma0"
            dev.mkdir(parents=True)
            (dev/"max_jfs_depth").write_text("4096")
            (dev/"max_jfs_sge").write_text("0xd")
            result = check_plan(shape, {"paths":{"u0":["udma0",0]}}, Path(root))
            q, = result["endpoints"]
            self.assertEqual(q["caps"]["max_jfs_sge"],13)
            self.assertEqual(q["exceeded"],{"max_jfs_depth":8192})
            self.assertIn("max_jfc_depth",q["unknown"])
            self.assertEqual(q["budget_per_sq"],512)
            (dev/"max_jetty").write_text("6")
            shape["config"]["paths"]="u0,u0"
            queues=check_plan(shape, {"paths":{"u0":["udma0",0]}}, Path(root))
            self.assertEqual(queues["endpoints"][0]["exceeded"]["max_jetty"],8)

    def test_integral_bounds_and_group_tails(self):
        args, _ = raw(dict(cases())["aiv-aiv-tail-stats"][1:])
        lanes = [dict(sq=i, active_ns=90, pending_wr_ns=256*80, starved_ns=5, initial_post_ns=5,
                      max_starved_ns=4, starvations=2, peak_wr=256, group_tails=args.steps*args.burst*8,
                      max_group_skew_ns=10) for i in range(4)]
        result = dict(active_ns=100,sq_timing=lanes)
        cuts = [0,16,32,48,64]
        native.validate_queues(args,result,cuts)
        for change in (dict(pending_wr_ns=256*80+1),dict(initial_post_ns=30),
                       dict(max_starved_ns=6),dict(group_tails=2),dict(sq=1),dict(peak_wr=513)):
            with self.assertRaises(ValueError):
                native.validate_queues(args,dict(result,sq_timing=[lanes[0]|change,*lanes[1:]]),cuts)

    def test_sustained_call_loop_is_distinct_from_ring_progress(self):
        args,_ = raw(dict(cases())["pull-pull-tail-584"][1:])
        agg = dict(series_ns=10**9,duty=.95,all_active_series_fraction=.93,lane_overlap_fraction=.94,
                   global_issuer_fraction=.97,global_lane_fraction=.93,min_crossing_fraction=0)
        original = native.signature(args)
        for overrides,ok in (({},True),({"queue_stats":True},False),({"schedule":"base"},False)):
            report = coverage(dict(config=original|overrides,aggregate=agg),500,.8)
            self.assertEqual(report["sustained"],ok)

    @unittest.skipUnless(os.getenv("HS_BW10_TEST_BIN"),"compiled mock required")
    def test_counters_from_c(self):
        sweep = os.getenv("HS_BW10_SWEEP") == "1"
        core = {f"{kind}-{kind}-{signal}-{shape}" for kind in ("aiv","pull")
                for signal in ("each","tail") for shape in ("584","p99-8192")}
        for n in (1,2,4):
            for name, (profile,*parts) in cases(n):
                if not sweep and name not in core and name != "pack-r112":
                    continue
                with self.subTest(name=name,contexts=n):
                    if profile == "write":
                        parts += ["--op","write"]
                    parts += ["--steps","3","--burst","1" if "--burst" in parts else "2",
                              "--trace","--queue-stats"]
                    args,streams = raw(parts,side="B" if profile == "write" else "A",n=n)
                    self.run_mock(name,args,streams[0][1])

    def run_mock(self,name,args,options):
        env = {k:v for k,v in os.environ.items() if not k.startswith("HS_")}
        env.update(options,HS_CHAIN=str(args.chain),HS_SLOTS="16384",HS_WINDOWS="1")
        for k in ("HS_PLACE_CPU","HS_CPUS","HS_NUMA_NODE"):
            env.pop(k,None)
        fault = "pack_poison" if args.pack_rows else "ok"
        log = subprocess.check_output([os.environ["HS_BW10_TEST_BIN"],args.op,fault],
                                      env=env,text=True,timeout=20)
        result, = [json.loads(l.split(" ",1)[1]) for l in log.splitlines()
                   if l.startswith("SPARSE_RESULT ")]
        self.assertEqual(result["backend"],"cpu_mock")
        frames = [json.loads(l.split(" ",1)[1]) for l in log.splitlines()
                  if l.startswith(("SPARSE_WINDOW ","SPARSE_STREAM "))]
        wrs = math.ceil(args.rows / (args.pack_rows or args.group))
        posts = math.ceil(wrs / args.chain)
        cuts = [i*posts//args.jettys for i in range(args.jettys+1)]
        # The single-process mock also performs A's destination checks for WRITE.
        args.side = "A"
        native.verification(result,args)
        native.validate_queues(args,result,cuts)
        if args.exclusive:
            native.group_accounting(args,result,frames,cuts)
        batches = args.steps * args.burst
        self.assertEqual((result["wrs"],result["posts"]),(wrs*batches,posts*batches))
        for w in frames:
            native.validate_lanes(w,args,[min(wrs,n*args.chain) for n in cuts])
        if name in ("aiv-aiv-tail-584","pull-pull-tail-584"):
            self.assertEqual(result["cqes"],(32 if args.schedule=="aiv" else 8)*batches)


if __name__ == "__main__":
    unittest.main()
