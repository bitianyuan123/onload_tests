import contextlib
import io
import itertools
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

import bw5_native as native
from bw9_matrix import plan
from bw15_limit import geometry, options, parser
import bw14_multi
import bw15_sweep
from bw7_abba import analyze
from test_bw8_native import fixture
from test_bw7_native import continuous, stream_log


class Ceiling(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cfg = dict(paths={f"u{i}":[f"udma{i}",0] for i in range(4)},
                        path_cpus={f"u{i}":list(range(i*8,i*8+8)) for i in range(4)})
        path = Path(tmp.name)/"test.json"
        path.write_text(json.dumps(self.cfg))
        self.env = dict(PROBE="/bin/probe",RAW=tmp.name,CFG_RAW=str(path),PORT="31001",PRIORITY="6",SIDE="A")

    def args(self, flags, paths="u0"):
        return parser().parse_args([paths,"1","--steps","2","--slots","32768",*flags.split()])

    def test_geometry(self):
        for schedule, n, posts, cqes in (("aiv",8192,64,32),("aiv",4096,32,16),("aiv",2048,16,4),
                                        ("pull",8192,256,8),("pull",2048,64,4)):
            g = geometry(self.args(f"--mode batch --schedule {schedule} --size 656 --rows {n} --notify tail"))
            self.assertEqual((g["logical_posts"],g["submits"],g["success_cqes"],g["payload_bytes"]),(posts,posts,cqes,n*656))

    def test_preview(self):
        for mode in ("--mode checked --schedule ring --notify plain", "--schedule pull --shared-jfc",
                     "--jfr 512 --jfs-sge 13 --lock-free --engine encoded --notify tail", "--mode batch --size 656"):
            for paths in ("u0", "u0,u1", "u0,u1,u2,u3"):
                with self.subTest(mode=mode,paths=paths):
                    a = self.args(mode+" --rows 16384 --slots 65536",paths)
                    records = []
                    for side in ("A","B"):
                        out = io.StringIO()
                        with contextlib.redirect_stdout(out):
                            bw14_multi.main(options(a,self.env | dict(SIDE=side)))
                        records.append(json.loads(out.getvalue()))
                    self.assertEqual(records[0]["shape_sha256"],records[1]["shape_sha256"])
                    self.assertEqual(records[0]["global_shape"]["depth"],geometry(a)["total_budget"])
                    self.assertEqual(records[0]["config"]["jfs_sge"],a.jfs_sge)

    def test_sweeps(self):
        for phase in ("kvaf","schedule","pressure","submit","resources"):
            for paths in ("u0","u0,u1","u0,u1,u2,u3"):
                if phase == "kvaf" and paths != "u0":
                    continue
                for engine in ("system","encoded","resident","static"):
                    spec = bw15_sweep.parser().parse_args([paths,"101",phase,"--engine",engine])
                    for point in bw15_sweep.plans(spec):
                        with self.subTest(paths=paths,phase=phase,engine=engine,trial=point["trial"]):
                            opts = options(parser().parse_args(point["argv"]),self.env)
                            i = opts.index("--workers")
                            args = plan(opts[:i]+opts[i+2:])
                            streams = native.prepare(args,self.cfg)[1]
                            self.assertEqual(len(streams),point["geometry"]["contexts"])
                            if engine in ("resident","static"):
                                self.assertEqual(args.sq_reuse,"tail" if engine=="resident" else "static")
                                self.assertTrue(args.private_provider and args.wqe_replay and args.cqe_group)
                                self.assertEqual(2*args.jfs%point["geometry"]["plan_period_per_sq"],0)
                                self.assertEqual(streams[0][1]["HS_SQ_REUSE"],"1" if engine=="resident" else "2")

    def test_reuse_pairs(self):
        spec = bw15_sweep.parser().parse_args(["u0,u1","101","reuse"])
        series = list(bw15_sweep.plans(spec))
        self.assertEqual([s["trial"] for s in series],list(range(101,125)))
        for x,y in itertools.combinations(("encoded","resident","static"),2):
            pair = [point for point in series if point["axis"]==x+"_"+y]
            rows = []
            for i,point in enumerate(pair):
                arg = parser().parse_args(point["argv"])
                self.assertEqual(arg.engine,x if "ABBA"[i%4]=="A" else y)
                opts = options(arg,self.env)
                idx = opts.index("--workers")
                cfg = plan(opts[:idx]+opts[idx+2:])
                self.assertEqual(cfg.sq_reuse,{"encoded":None,"resident":"tail","static":"static"}[arg.engine])
                a,r,w,mem = fixture()
                a.sq_reuse = cfg.sq_reuse
                result = dict(r,memory=mem,begin_monotonic_ns=i*500,end_monotonic_ns=i*500+120,
                              active_ports=0,enabled_ports=0)
                peer = dict(binary_sha256="b",results=[result])
                rows.append(dict(config=native.signature(a)|dict(trial=cfg.trial),aggregate=native.combined([(r,[w])]),
                                 coverage=dict(sustained=True),A=peer|dict(private_build={"hash":"same"}),B=peer))
            self.assertEqual(analyze(rows,"sq_reuse")["settings"],dict(A=x,B=y))
            rows[2]["config"]["cqe_group"] = 8
            with self.assertRaises(ValueError):
                analyze(rows,"sq_reuse")

    def test_resident_accounting(self):
        a,r,w,mem = fixture()
        a.jfs = r["jfs_depth"] = 8192
        a.jfc = r["jfc_depth"] = 16384
        def verify():
            raw = stream_log(r,w,mem).replace("jfs=1024 jfc=4096","jfs=8192 jfc=16384")
            native.validate(a,raw,True)
        stats = r["wqe_stats"]
        r["postflight_steps"] = 2
        stats.update(wraps=8,wrs=8*16384,posts=8*256,doorbells=8*256)
        for mode in ("tail","static"):
            a.sq_reuse = mode
            stats.update(reuse=1 if mode=="tail" else 2,ring_slots=16384,prefilled=16384,
                         owner_stores=stats["wrs"],wrid_stores=stats["wrs"]//64 if mode=="tail" else 0)
            verify()
            for field in ("reuse","ring_slots","prefilled","owner_stores","wrid_stores","wraps"):
                with self.subTest(mode=mode,field=field),self.assertRaises(ValueError):
                    stats[field] += 1
                    verify()
                stats[field] -= 1
            stats.update(ring_slots=8192,prefilled=8192,wraps=14)
            with self.assertRaises(ValueError):
                verify()
            stats.update(ring_slots=16384,prefilled=16384,wraps=8)
            a.sq_reuse = None
            with self.assertRaises(ValueError):
                verify()
        del stats["reuse"]
        a.sq_reuse = "static"
        with self.assertRaises(ValueError):
            verify()

    def test_resident_gates(self):
        for flags in ("", "--notify each", "--notify tail --rows 6144", "--notify tail --plan-banks 2",
                      "--notify tail --shared-jfc", "--notify plain --schedule ring"):
            with self.subTest(flags=flags),self.assertRaises(ValueError):
                geometry(self.args("--engine static "+flags))
        for key,value in (("exclusive",False),("shared_jfc",True),("private_provider",False),
                          ("wqe_replay",False),("cqe_group",0),("rows",8191),("plan_banks",2),("depth",16385),("rows",65536)):
            a,*_ = fixture()
            a.sq_reuse = "tail"
            setattr(a,key,value)
            with self.subTest(field=key),self.assertRaises(ValueError):
                native.experiment(a)

    def test_pair_resources(self):
        for axis in ("jfr","jfs_sge","private_provider"):
            rows = []
            for i,arm in enumerate("ABBAABBA"):
                a,r,w,mem = fixture(0,2,False,1)
                a.jfs_sge = 13 if axis=="jfs_sge" and arm=="B" else 1
                a.jfr = 1024 if axis=="jfr" and arm=="B" else 256
                a.private_provider = axis=="private_provider" and arm=="B"
                caps = dict(jfr=a.jfr,max_sge=a.jfs_sge,order_type=2)
                result = dict(r,memory=mem,begin_monotonic_ns=i*500,end_monotonic_ns=i*500+120,
                              active_ports=0,enabled_ports=0,resources=caps)
                peer = dict(binary_sha256="b",results=[result])
                rows.append(dict(config=native.signature(a)|dict(trial=i+1),aggregate=native.combined([(r,[w])]),
                                 coverage=dict(sustained=True),A=peer|dict(private_build={"hash":"same"} if a.private_provider else None),B=peer))
            self.assertEqual(analyze(rows,axis)["factor"],axis)
            rows[2]["B"]["results"][0]["resources"]["order_type"] = 0
            with self.assertRaises(ValueError):
                analyze(rows,axis)

    def test_readback(self):
        args,result,window,mem = continuous()
        args.jfs_sge, args.jfr = 13, 256
        raw = stream_log(result,window,mem).replace("max_sge=1 ","max_sge=13 ").replace(
            "lock_free=0", "lock_free=0 jfr=256 share_jfr=1 inline_bytes=0 order_type=2 outorder_comp=0 err_timeout=16 rnr_retry=7")
        observed = native.validate(args,raw,True)[0]["resources"]
        self.assertEqual((observed["max_sge"],observed["jfr"],observed["order_type"]),(13,256,2))
        for old,new in (("max_sge=13","max_sge=1"),("jfr=256","jfr=512"),("share_jfr=1","share_jfr=0")):
            with self.assertRaises(ValueError):
                native.validate(args,raw.replace(old,new),True)

    def test_refuse(self):
        for flags in ("--jfr 0","--jfr 96","--jfs-sge 14","--chain 64","--notify plain","--db-group 2",
                      "--depth 512","--group-wr 512","--shared-jfc --engine encoded","--mode checked",
                      "--schedule ring --group-wr 0","--mode batch --schedule ring --notify plain --engine encoded"):
            with self.subTest(flags=flags), self.assertRaises(ValueError):
                geometry(self.args(flags))

    @unittest.skipUnless(os.getenv("HS_BW10_TEST_BIN"), "compiled RAM probe required")
    def test_probe(self):
        matrix = [f"--schedule {s} --mode {m} --engine {e} --notify {q}"
                  for s,m,e,q in itertools.product(("aiv","pull"),("batch","stream"),("system","private","encoded"),("each","tail"))]
        matrix += ["--plan-banks 2 --rows 4096 --notify tail","--mode batch --threads 4 --engine encoded --notify tail --rows 2048 --size 656",
                   "--shared-jfc --notify tail --stats","--schedule pull --shared-jfc --stats",
                   "--schedule ring --engine encoded --notify plain --db-group 2 --jfs-sge 13 --lock-free",
                   "--schedule ring --engine encoded --notify tail --db-group 8 --depth 4096"]
        matrix += [f"--schedule {schedule} --mode {mode} --engine {engine} --notify tail"
                   for schedule,mode,engine in itertools.product(("aiv","pull","ring"),("batch","stream"),("resident","static"))
                   if schedule!="ring" or mode=="stream"]
        matrix.append("--schedule ring --engine static --notify tail --db-group 8 --depth 4096")
        matrix.extend(f"--schedule ring --notify each --group-wr 128 --order-bits {bits}" for bits in range(8))
        for flags in matrix:
            with self.subTest(flags=flags):
                a = self.args(flags)
                opts = options(a,self.env)
                i = opts.index("--workers")
                cfg = plan(opts[:i]+opts[i+2:])
                cmd, env = native.prepare(cfg,self.cfg)[1][0]
                self.assertEqual(cmd[cmd.index("-R")+1],str(a.jfr))
                self.assertEqual(int(env["HS_JFS_CAP"]),a.jfs_sge)
                env.pop("HS_CPUS",None)
                env.pop("HS_PLACE_CPU",None)
                env["HS_CHAIN"] = str(cfg.chain)
                if cfg.private_provider:
                    env["HS_BW8_PROVIDER_SO"] = "/mock"
                if cfg.sq_reuse:
                    env["HS_FAKE_JFS"] = str(cfg.jfs)
                output = subprocess.check_output([os.environ["HS_BW10_TEST_BIN"],"read","ok"],env=env,text=True,timeout=15)
                result, = [json.loads(l.split(" ",1)[1]) for l in output.splitlines() if l.startswith("SPARSE_RESULT ")]
                windows = [json.loads(l.split(" ",1)[1]) for l in output.splitlines() if l.startswith(("SPARSE_STREAM ","SPARSE_WINDOW "))]
                native.verification(result,cfg)
                native.group_accounting(cfg,result,windows,[cfg.rows*i//cfg.jettys//cfg.chain for i in range(cfg.jettys+1)])
                g = geometry(a)
                for observed, predicted in (("wrs","rows"),("submit_calls","submits"),("cqes","success_cqes")):
                    self.assertEqual(result[observed],g[predicted]*cfg.steps*cfg.burst)
