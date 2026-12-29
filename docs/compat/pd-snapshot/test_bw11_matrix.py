"""Offline checks for paired BW11 READs."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest

from bw6_evidence import coverage
from bw11_cases import cases
from bw11_limits import audit
from bw5_native import signature, verify_footprint, verify_banks
from compare_bandwidth import match_layouts
from test_bw10_matrix import raw
from test_indexed_bandwidth import settings, plans


class Matrix(unittest.TestCase):
    def test_endpoints(self):
        for n in (1, 2, 4):
            items = list(cases(n))
            self.assertEqual(len(items), len(dict(items)))
            for name, (_, *flags) in items:
                with self.subTest(name=name, n=n):
                    a, left = raw(flags, n=n)
                    b, right = raw(flags, side="B", n=n)
                    self.assertEqual(signature(a), signature(b))
                    for key in ("HS_PLAN_BANKS","HS_REPEAT_BANK","HS_SOURCE_OFFSET","HS_REFILL_POSTS","HS_STEPS"):
                        self.assertEqual(left[0][1][key], right[0][1][key])
                    if name.startswith("long-"):
                        self.assertEqual(a.rows * a.steps * a.burst, 1 << 27)
                    if name.startswith("full-"):
                        self.assertEqual(a.rows * a.burst * a.plan_banks * n, 1 << 24)
                        self.assertEqual(a.source_slots * n, 1 << 24)
                    if name.startswith("rotate-"):
                        self.assertEqual(a.rows * a.burst * a.plan_banks, 262144)

    def test_plan_scope(self):
        aggregate = dict(series_ns=10**9, duty=.98, all_active_series_fraction=.95,
                         lane_overlap_fraction=.94, global_issuer_fraction=.97,
                         global_lane_fraction=.93, min_crossing_fraction=.95)
        for name, scope in (("rotate-s640", "continuous_rotating_plan"),
                            ("repeat-s640", "continuous_fixed_plan"),
                            ("batch-s640", "rotating_plan")):
            args, _ = raw(dict(cases())[name][1:])
            report = coverage(dict(config=signature(args), aggregate=aggregate), 1000, .8)
            self.assertEqual(report["scope"], scope)
            self.assertTrue(report["sustained"])

    def test_banks_reject(self):
        flags = dict(cases())["rotate-s640"][1:]
        for wrong in ("--plan-banks 9", "--plan-banks 1 --repeat-bank", "--op write", "--mode checked",
                      "--steps 65537", "--steps 65536", "--source-offset 64",
                      "--refill-posts 2", "--source-order sorted", "--source-slots 65536"):
            with self.subTest(wrong=wrong), self.assertRaises(ValueError):
                raw(flags+wrong.split())
        a, _ = raw(flags)
        data = dict(plan_banks=8, repeat_bank=0, source_offset=0, refill_posts=0, bank_validation_steps=8)
        verify_banks(data, a)
        with self.assertRaises(ValueError):
            verify_banks(data | {"bank_validation_steps": 1}, a)
        fp = dict(plan_rows=262144, unique_rows=262144, unique_bytes=262144*584, span_bytes=262144*640-56,
                  os_pages=40960, kernel_pages=40960, aligned64_rows=262144, cross64k_rows=2048, line64_count=2621440)
        info = data | dict(os_page_bytes=4096, kernel_kib=4, slots=262144, footprint=fp)
        verify_footprint(info,a,True,2**30)
        fp["unique_rows"] -= 1
        with self.assertRaises(ValueError):
            verify_footprint(info,a,True,2**30)

    def test_limit_evidence(self):
        src = ("LOG [URMA_NATIVE_READ_SQ_LIMIT] limit=256 serial_max=256 serial=1 pieces=256 "
               "width=128 depth=4 lanes=2 peak=128 row_wrs=256 aligned64=256 aligned1024=16 cross64k=3")
        self.assertEqual(audit([src],256,256,True)["peak_held_wr"],128)
        for bad in ("",src.replace("limit=256","limit=384"),src.replace("peak=128","peak=384"),
                    src.replace("pieces=256","pieces=4096"),src.replace("aligned64=256","aligned64=0")):
            with self.assertRaises(ValueError):
                audit([bad],256,256,True)

    def test_storage_oracle(self):
        for shape in ((4,64,128),(64,128,4096)):
            ref = set()
            for layout in ("interleaved", "stride640", "stride1024"):
                cfg = settings(requests=shape[0], rows=shape[1], pages=shape[2], schedule="batches", seed=2026,
                               plan_rows=8192, layout=layout, submitters=1, burst=1, verify_compact=True)
                for fast in (False,True):
                    digest = hashlib.sha256()
                    ((task,),) = plans(cfg,0,digest,vectorized=fast)
                    ref.add(digest.hexdigest())
                    self.assertEqual(task.spec["unique_bytes"],shape[0]*shape[1]*584)
                    self.assertEqual(task.spec["extra_bytes"],0)
                    self.assertEqual(task.spec["intervals"],shape[0]*shape[1])
            self.assertEqual(len(ref),1)

    def test_layout_evidence(self):
        cfg = dict(transport="read", evidence_version=2, verify_compact=True, gap=0, extra_pct=0, layout="interleaved")
        a = dict(config=cfg, client_settings={}, lifetime_peaks={"rails":1}, trace_sha256="t",
                 samples=[dict(call_ns=[11],native=dict(rail_0_bytes=584,bytes=584))])
        b = a | dict(config=cfg | dict(layout="stride640",memory_floor={"data":40960}))
        match_layouts([a,b])
        for bad in (a,b | dict(trace_sha256="other"),b | dict(client_settings={"WR_BUDGET":32})):
            with self.assertRaises(Exception):
                match_layouts([a,bad])

    def test_layout_abba(self):
        from bw6_abba import active, analyze
        from test_bw9_ds import capture
        rows = []
        for i, arm in enumerate("ABBAABBA"):
            record = capture(tick=i*1000)
            if arm == "B":
                record["config"]["layout"] = "stride640"
            rows.append(record)
        self.assertEqual(analyze(rows, "LAYOUT", 1)["settings"]["B"], "stride640")
        for i,r in enumerate(rows):
            r["config"]["layout"] = "interleaved"
            r["client_settings"]["SQ_WR_LIMIT"] = (128,256,256,128)[i%4]
        self.assertEqual(analyze(rows, "SQ_WR_LIMIT", 1)["settings"]["A"], 128)
        rows[-1]["config"]["mode"] = "worker"
        with self.assertRaises(RuntimeError):
            analyze(rows, "SQ_WR_LIMIT", 1)
        r = rows[0]
        r["client_settings"]["SUBMITTERS"] = 2
        active(r,"SERIAL_MAX_PIECES",256)
        with self.assertRaises(RuntimeError):
            active(r,"SERIAL_MAX_PIECES",0)

    def test_capacity_shell(self):
        with TemporaryDirectory() as tmp:
            base = Path(tmp)
            (base/"cfg").write_text('{"window_bytes":8388608}')
            cmd = """set -eu
source "$PD/bw10_ds.sh"
bw10_read 4 2 128 16 2048 1024 1
bw11_limits 256 128
if bw11_limits 65537 0 2>/dev/null; then exit 3; fi
bw10_indexed plan client capacity 64 "$1"
"""
            for layout, stride in (("interleaved",584), ("stride640",640), ("stride1024",1024)):
                env = os.environ | dict(PD=str(Path(__file__).resolve().parent),BW5_TRUSTED="1",
                                        CFG5=str(base/"cfg"),BW11_LAYOUT=layout,BW11_MIB="20000")
                subprocess.run(["bash","-c",cmd,"plan",str(base/layout)], env=env,check=True)
                data = json.loads((base/layout).read_text())
                self.assertEqual(data["memory_floor"]["remote_kv_bytes"],2**24*stride)
                self.assertEqual(data["first_process_transfer_bytes"],8192*584)


if __name__ == "__main__":
    unittest.main()
