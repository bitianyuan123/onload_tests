"""BW12 single-client launch, pinned issuer policy and diagnostic evidence."""
from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from bw12_ds import config
from bw12_routes import audit
from indexed_bandwidth import plans
from test_indexed_bandwidth import settings
from types import SimpleNamespace


def parameters(**opts):
    values = dict(paths="a,b,c,d", role="D", mode="client", queues=2, threads=8, policy="pinned",
                  depth=8, budget=4096, jfs=2048, chain=128, spin_us=32, trace=True,
                  limit=512, serial_max=0, align_rows=True, no_wr_metrics=False,
                  poll_cpus="0,1,2,3", issue_cpus="4,5,6,7,8,9,10,11")
    return SimpleNamespace(**(values | opts))


DEV = {"a":["d0",0], "b":["d0",1], "c":["d1",0], "d":["d1",1]}


class SingleBatch(unittest.TestCase):
    @patch("os.sched_getaffinity", return_value=set(range(16)))
    def test_policy(self, _):
        values = config(parameters(), DEV)
        self.assertEqual(values["DS_NATIVE_READ_SUBMITTERS"], 8)
        self.assertEqual(values["DS_URMA_PORT_EIDS"], 1)
        self.assertEqual(values["DS_HISPARSE_CLIENT_UDMA_RAILS"], "d0:0,d0:1,d1:0,d1:1")
        self.assertEqual(values["DS_NATIVE_READ_PIPELINE_CPUS"], "4,5,6,7,8,9,10,11")
        for changes in (dict(threads=9),dict(paths="a,a"),dict(queues=1),dict(depth=1),
                        dict(poll_cpus="0,1,2,4"),dict(mode="worker"),dict(policy="round"),
                        dict(jfs=1000),dict(limit=32),dict(budget=511)):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                config(parameters(**changes), DEV)
        with self.assertRaises(ValueError):
            config(parameters(), DEV | {"d": ["d0",1]})
        for role, mode in (("B","worker"),("A","client"),("D","worker")):
            values = config(parameters(role=role, mode=mode, issue_cpus=None), DEV)
            self.assertNotIn("DS_NATIVE_READ_PIPELINE_CPUS", values)

    @patch("os.sched_getaffinity", return_value=set(range(64)))
    def test_pinned_concurrent_readers(self, _):
        cores = ",".join(map(str, range(4, 20)))
        opts = dict(pipeline_teams=2, issue_cpus=cores)
        self.assertEqual(config(parameters(), DEV)["DS_NATIVE_READ_PIPELINE_TEAMS"], 1)
        for mode, role in (("client", "D"), ("worker", "A")):
            result = config(parameters(**opts, mode=mode, role=role), DEV)
            self.assertEqual(result["DS_NATIVE_READ_PIPELINE_TEAMS"], 2)
            self.assertEqual(result["DS_NATIVE_READ_PIPELINE_CPUS"], cores)
        for bad in (dict(pipeline_teams=0), dict(pipeline_teams=5), dict(pipeline_teams=9),
                    dict(role="A"), dict(policy="independent"), dict(issue_cpus="4,5,6,7,8,9,10,11"),
                    dict(issue_cpus=cores.replace(",19", ",4")), dict(issue_cpus=cores.replace(",19", ",2")),
                    dict(issue_cpus=cores.replace(",19", ",64"))):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                config(parameters(**(opts | bad)), DEV)

    def test_replay_pairs(self):
        args = settings(requests=1, rows=4096, pages=2048, schedule="batches", seed=2026,
                        plan_rows=8192, layout="interleaved", submitters=1, burst=1, verify_compact=True)
        digests = []
        for pair in (True, False):
            args.row_pairs = pair
            digest = hashlib.sha256()
            ((one,),) = plans(args,0,digest)
            digests.append(digest.hexdigest())
            if pair:
                self.assertTrue(one.pairs.flags.c_contiguous)
                self.assertTrue((one.pairs == one.rows[:,1:]).all())
            else:
                self.assertIsNone(one.pairs)
        self.assertEqual(*digests)

    def test_real_preview(self):
        with TemporaryDirectory() as tmp:
            p = Path(tmp)
            (p/"profile").write_text(json.dumps({"paths": DEV}))
            (p/"cfg").write_text('{"window_bytes":8388608}')
            code = """set -eu
python3 -B bw12_ds.py env --role D --mode client --config "$DIR/profile" --paths "$1" \
    --queues 2 --threads "$2" --policy independent > "$DIR/settings"
source "$DIR/settings"
python3 -B bw12_ds.py plan "$3" --prove --windows 16 --memory-mib 20000
"""
            for paths, t, shape in (("a",2,"large"),("a,c",4,"kvaf"),("a,b,c,d",8,"batch"),
                                    ("a,b,c,d",4,"wide"),("a,b,c,d",8,"capacity"),
                                    ("a",2,"one200"),("a,c",4,"batch200"),("a,c",4,"capacity80")):
                env = os.environ | dict(DIR=tmp, CFG5=str(p/"cfg"), BW5_TRUSTED="1")
                data = subprocess.check_output(["bash","-c", code,"run",paths,str(t),shape],
                                               cwd=Path(__file__).parent, env=env)
                report = json.loads(data)
                self.assertEqual(report["first_process_calls"], 1)
                self.assertEqual(report["native_submitters"], t)
                self.assertEqual(report["exact_rails"], len(paths.split(",")))

    def test_queue_trace(self):
        r = dict(status="pass", config=dict(windows=1,warmup=1,inline=True,traced=1,transport="read",
                 require_issuer_config=True,mode="client",burst=1,submitters=1,exact_rails=2),
                 client_settings=dict(JETTIES=2,SUBMITTERS=4,QUEUE_STATS=1,SQ_PIPELINE=1,
                                      RAIL_PARALLEL=1,PIPELINE_PINNED=1,WR_BUDGET=1024),
                 samples=[dict(call_ns=[123],native=dict(rail_0_bytes=149504,rail_1_bytes=149504,
                              bytes=299008,batches=1,wrs=512,completed=512,posts=4))])
        lines = []
        for batch in (4,5):
            lines.append(f"[URMA_NATIVE_READ_ROUTES] batch={batch} contexts=2 posters=4 routes=0,1,0,1 "
                         "pinned=1 dedicated=1 peak_posters=3 wrs=512 posts=4 peak_wr=256")
            for i in range(4):
                lines.append(f"[URMA_NATIVE_READ_QUEUE] batch={batch} pipeline=1 rail={i//2} jetty={i%2} "
                             f"posts=1 wrs=128 window_ns=100 held_wr_ns=80 cqe_lo_wr_ns=20 cqe_hi_wr_ns=120 "
                             f"gap_ns=0 max_gap_ns=0 gaps=0 head_ns={i*5} tail_ns={15-i*5}")
        out = audit(r, lines, True)
        self.assertEqual(out["all_sq_software_lower_bound"]["mean"], .70)
        for bad in (lines[1:], lines[:-1], lines*2, [l.replace("dedicated=1","dedicated=0") for l in lines],
                    [l.replace("rail=1","rail=0") for l in lines], [l.replace("0,1,0,1","0,0,1,1") for l in lines]):
            with self.assertRaises(ValueError):
                audit(r, bad, True)
        for change in (dict(binds=1),dict(posts=5),dict(rpc_calls=1),dict(completed=511)):
            wrong = deepcopy(r)
            wrong["samples"][0]["native"].update(change)
            with self.assertRaises(ValueError):
                audit(wrong,lines,True)
