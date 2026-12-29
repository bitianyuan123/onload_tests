"""BW17 address controls. HS_BW13_TEST_BIN and HS_BW13_PEER_BIN run the RAM-backed probes."""
import json
import os
import subprocess
import unittest

import bw5_native as native
import bw7_abba
import bw17_layout as layout
import bw17_pages as matrix
from test_bw16_raw import config


def plans(phase, *args, kib=4):
    return list(matrix.plans(matrix.parser().parse_args(["u0,u1","171000",phase,"--page-kib",str(kib),*args])))


class PagePlans(unittest.TestCase):
    def test_working_sets(self):
        host = dict(paths={f"u{i}":[f"udma{i}",0] for i in range(2)},
                    path_cpus={f"u{i}":list(range(i*8,i*8+8)) for i in range(2)})
        for kib in (4,64):
            rows = plans("sweep", "--reg-mib", "2048", kib=kib)
            self.assertEqual(len(rows),11)
            for row in rows:
                a,b = config(row),config(row,"B")
                self.assertEqual(native.signature(a),native.signature(b))
                for args in (a,b):
                    _,flows = native.prepare(args,host)
                    self.assertEqual(len(flows),2)
                    for _,env in flows:
                        self.assertEqual(int(env["HS_PAGE_KIB"]),kib)
                        self.assertEqual(int(env["HS_ROWS"])*int(env["HS_BURST"]),8192)
                        self.assertEqual(int(env["HS_STRIDE"]),1024)
                        self.assertEqual(int(env["HS_PAGE_COUNT"]),a.page_count)
                sets = []
                for order in layout.ORDERS:
                    offsets = layout.positions(a.source_slots,kib,a.page_count,a.unique_rows,order,a.source_seed)
                    self.assertEqual(len(set(offsets)),a.unique_rows)
                    self.assertEqual(len({x//kib for x in offsets}),a.page_count)
                    self.assertLess(max(offsets),a.source_slots)
                    sets.append(sorted(offsets))
                self.assertEqual(sets[0],sets[1])
                self.assertEqual(sets[1],sets[2])
                self.assertEqual(sets[2],offsets)

    def test_vma_extent(self):
        info = dict(has_anon_huge=1,vma_anon_huge_kib=1024,vma_kib=2048,buffer_bytes=2<<20,hugetlb=0)
        self.assertEqual(native.thp_coverage(info),"partial")
        self.assertEqual(native.thp_coverage(info|dict(vma_kib=4096)),"unknown")
        self.assertEqual(native.thp_coverage(info|dict(vma_anon_huge_kib=2048)),"full")
        self.assertEqual(native.thp_coverage(info|dict(vma_anon_huge_kib=0)),"none")
        self.assertEqual(native.thp_coverage(info|dict(vma_anon_huge_kib=0,has_anon_huge=0)),"unknown")
        self.assertEqual(native.thp_coverage(info|dict(hugetlb=1,vma_anon_huge_kib=0)),"hugetlb")
        for invalid in (dict(vma_kib=1024),dict(vma_anon_huge_kib=4096),dict(has_anon_huge=0)):
            with self.assertRaises(ValueError):
                native.thp_coverage(info|invalid)

    def test_thp_pair_requires_full_mapping(self):
        rows = []
        for i,point in enumerate(plans("source-thp")):
            a = config(point)
            def endpoint(on):
                mem = dict(kernel_kib=4,mmu_kib=4,hugetlb=0,buffer_bytes=512<<20,
                           vma_anon_huge_kib=(512<<10 if on else 0),vma_kib=512<<10,has_anon_huge=1,
                           thp_coverage="full" if on else "none",thp_policy=2 if on else 1,
                           placement=dict(mode=a.placement,cpus=[0],observed_node=1,query_errno=0))
                result = dict(begin_monotonic_ns=1+i*500,end_monotonic_ns=120+i*500,memory=mem,
                              active_ports=0,enabled_ports=0,actual_priority=6,resources={"max_sge":1})
                return dict(binary_sha256="b",results=[result])
            agg = dict(series_GBps=1,cpu_ns_per_wr=1,series_million_wrs_per_second=1,duty=1,
                       lane_overlap_fraction=1,observed_cr=1,inferred_wrs=0)
            rows.append(dict(config=native.signature(a),aggregate=agg,coverage=dict(sustained=True),
                             A=endpoint(False),B=endpoint(a.source_thp=="on")))
        self.assertEqual(len(bw7_abba.analyze(rows,"source_thp")["blocks"]),2)
        mem = rows[1]["B"]["results"][0]["memory"]
        for reported,vma in (("full",512),("partial",512),("unknown",1024)):
            mem.update(thp_coverage=reported,vma_anon_huge_kib=256<<10,vma_kib=vma<<10)
            with self.assertRaises(ValueError):
                bw7_abba.analyze(rows,"source_thp")

    def test_address_span(self):
        pts = plans("sweep","--span-mib","1024","--reg-mib","2048","--progress")
        self.assertEqual(config(pts[0]).source_slots,1 << 20)
        self.assertTrue(config(pts[0]).progress)
        self.assertEqual(pts[0]["geometry"]["planned_pages_per_sq"], [256]*4)
        self.assertEqual(pts[-1]["geometry"]["pages_common_to_all_sqs"],0)
        for span in (8,33,1024):
            with self.assertRaises(ValueError):
                plans("sweep","--span-mib",str(span))

    def test_single_variable(self):
        for phase, flags in (("count",[]),("bucket",[]),("sorted",[]),
                             ("source-huge",["--source-huge-mib","1024"]),("dest-huge",["--dest-huge-mib","512"]),
                             ("source-thp",[]),("dest-thp",[])):
            rows = plans(phase,*flags)
            self.assertEqual(len(rows),8)
            axis = rows[0]["axis"]
            settings = []
            for i,row in enumerate(rows):
                a = config(row)
                cfg = native.signature(a)
                settings.append(cfg.pop(axis))
                cfg.pop("trial")
                if not i:
                    fixed = cfg
                self.assertEqual(cfg,fixed)
                self.assertIn(axis,bw7_abba.FACTORS)
            self.assertNotEqual(settings[0], settings[1])
            self.assertEqual(settings,[settings[0],settings[1],settings[1],settings[0]]*2)

    def test_bad_shapes(self):
        for phase,flags in (("count","--low 900"),("bucket","--unique-rows 2048"),
                            ("sorted","--page-count 4097"),("count","--unique-rows 3072"),
                            ("source-huge",""),("source-huge","--source-huge-mib 1024 --reg-mib 1024"),
                            ("dest-thp","--dest-huge-mib 2"),("sweep","--steps 65537")):
            with self.subTest(phase=phase,flags=flags),self.assertRaises(ValueError):
                plans(phase,*flags.split())

    def test_coverage_is_revalidated(self):
        args = config(plans("bucket")[1])
        info = dict(page_plan=layout.expected(args.source_slots,4,2048,4096,"bucket",args.source_seed),
                    stride=1024,slots=args.source_slots,os_page_bytes=4096,plan_banks=1,repeat_bank=0,source_offset=0)
        native.verify_footprint(info,args,False,1)
        info["page_plan"] = dict(info["page_plan"],sequence="wrong")
        with self.assertRaises(ValueError):
            native.verify_footprint(info,args,False,1)


@unittest.skipUnless(os.getenv("HS_BW13_TEST_BIN") and os.getenv("HS_BW13_PEER_BIN"),"RAM probe required")
class PageProbe(unittest.TestCase):
    def invoke(self, order, kib=4, *, peer=False, fault="ok", error="", **options):
        params = dict(PAGE_KIB=kib,PAGE_COUNT=73,UNIQUE_ROWS=256,PAGE_ORDER=order,REUSE=1,REPLAY=1,STREAM=1,
                      ROWS=256,BYTES=584,STRIDE=1024,SOURCE_SEED=1337,SLOTS=32768,BURST=2,STEPS=2,MEMORY=1,
                      SCHEDULE_AUDIT=1,CHAIN=16,DEPTH=128,WINDOWS=1)
        params.update(options)
        env = {k:v for k,v in os.environ.items() if not k.startswith("HS_")}
        env.update({"HS_"+k:str(v) for k,v in params.items()})
        binary = os.environ["HS_BW13_PEER_BIN" if peer else "HS_BW13_TEST_BIN"]
        run = subprocess.run([binary,"read",fault],env=env,capture_output=True,text=True,timeout=15)
        if error:
            self.assertNotEqual(run.returncode,0)
            self.assertIn("stage="+error,run.stderr)
            self.assertNotIn("SPARSE_RESULT ",run.stdout)
            return
        self.assertEqual(run.returncode,0,run.stderr)
        lines = run.stdout.splitlines()
        mem = [json.loads(s.partition(" ")[2]) for s in lines if s.startswith("SPARSE_MEMORY ")]
        expected = layout.expected(32768,kib,73,256,layout.ORDERS[order],1337)
        self.assertEqual(len(mem),2 if peer else 1)
        self.assertTrue(all(m["page_plan"] == expected for m in mem))
        for m in mem:
            self.assertEqual(m["thp_coverage"],native.thp_coverage(m))
        if peer:
            source, = (m for m in mem if m["role"]=="source")
            self.assertEqual(source["footprint"]["unique_rows"],256)
            if source["os_page_bytes"] == kib*1024:
                self.assertEqual(source["footprint"]["os_pages"],73)
        else:
            offsets = layout.positions(32768,kib,73,256,layout.ORDERS[order],1337)
            observed = set()
            for line in lines:
                if line.startswith("BW11_ROW "):
                    step,dest,src = map(int,line.split()[1:])
                    burst,d = divmod(dest,256*584+128)
                    self.assertEqual(src,offsets[d//584]*1024)
                    self.assertFalse(d%584)
                    observed.add((step,burst,d))
            self.assertEqual(len(observed),1024)

    def test_actual_wrs_and_peer(self):
        for order in range(3):
            for kib in (4,64):
                self.invoke(order,kib,fault="audit_banks")
                self.invoke(order,kib,peer=True)

    def test_faults(self):
        self.invoke(1,peer=True,fault="page_mismatch",error="sync")
        for options in (dict(UNIQUE_ROWS=255),dict(PAGE_COUNT=63),dict(PAGE_COUNT=257),dict(STRIDE=640),
                        dict(SOURCE_ORDER=2),dict(PLAN_BANKS=2),dict(PAGE_KIB=8),dict(UNIQUE_ROWS=0)):
            with self.subTest(options=options):
                self.invoke(0,error="page_shape",**options)


if __name__ == "__main__":
    unittest.main()
