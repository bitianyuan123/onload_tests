"""CPU-only checks for BW10 dispatch evidence and matched DS inputs."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from bw10_queues import parse
from bw6_abba import active
from compare_bandwidth import check_write_ack, issuer_profile
from test_bw9_ds import capture


class Dispatch(unittest.TestCase):
    def test_observation(self):
        def record(i):
            return (f"time [URMA_NATIVE_READ_QUEUE] batch={i//2} pipeline=1 rail=0 jetty={i%2} "
                    "posts=2 wrs=32 window_ns=100 held_wr_ns=800 cqe_lo_wr_ns=700 "
                    "cqe_hi_wr_ns=900 gap_ns=15 max_gap_ns=15 gaps=1 head_ns=10 tail_ns=5")
        rows=[record(i) for i in range(4)]
        def observe(items):
            return parse(items,2,64,4,2,1)
        summary=observe(rows[::-1])
        self.assertEqual(summary["mean_held_wr"],16)
        self.assertEqual(summary["gap_fraction"],.15)
        self.assertEqual(summary["cqe_observation_wr_bounds"],[14,18])
        for invalid in (rows[1:],rows+rows[:1],rows+["[URMA_NATIVE_READ_QUEUE_INCOMPLETE]"],
                        [r.replace("pipeline=1","pipeline=0") for r in rows],
                        [r.replace("max_gap_ns=15","max_gap_ns=22") for r in rows],
                        [r.replace("lo_wr_ns=700","lo_wr_ns=999") for r in rows]):
            with self.assertRaises(ValueError):
                observe(invalid)

    def test_write_depth(self):
        state=dict(chain_limit=64,pipeline_cap=8,peak_depth=3)
        result=dict(config=dict(write_depth=8,write_chain=64),lifetime_peaks=state)
        check_write_ack(result)
        for invalid in (dict(peak_depth=9),dict(pipeline_cap=1),dict(chain_limit=32)):
            with self.assertRaises(RuntimeError):
                check_write_ack(result|dict(lifetime_peaks=state|invalid))

    def test_parallel_stalls_dont_subtract_across_threads(self):
        t=dict(posts=11,post_ns=10,trace_credit_wait_ns=20)
        self.assertIsNone(issuer_profile(t,True)["residual_post_ns_per_success"])
        with self.assertRaises(RuntimeError):
            issuer_profile(t)

    def test_activation(self):
        r=capture()
        t=r["totals"]
        t.update(parallel_posts=t["posts"],parallel_post_groups=t["batches"],parallel_overlap_groups=0)
        with self.assertRaises(RuntimeError):
            active(r,"SQ_PIPELINE",1)
        t["parallel_overlap_groups"]=1
        active(r,"SQ_PIPELINE",1)
        t["parallel_posts"]-=1
        with self.assertRaises(RuntimeError):
            active(r,"SQ_PIPELINE",1)

    def test_inputs_and_guards(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            cfg=root/"local"
            cfg.write_text('{"window_bytes":16777216}')
            env=dict(os.environ,CFG5=str(cfg),PD=str(Path(__file__).resolve().parent),OUT=d,BW5_TRUSTED="1")
            subprocess.run(["bash","-euc",r'''
                source "$PD/bw10_ds.sh"
                if bw10_read 1 2 128 16 2048 1024 1 2>/dev/null; then exit 3; fi
                bw10_read 4 2 128 16 2048 1024 1
                bw10_indexed plan client small 2 "$OUT/client"
                bw10_indexed plan worker small 2 "$OUT/worker"
                bw10_write_control 13 64 832 8
                if bw10_indexed plan client small 2 "$OUT/bad"; then exit 4; fi
                bw10_indexed plan worker small 2 "$OUT/write"
            '''],env=env,check=True)
            plans=[json.loads((root/k).read_text()) for k in ("client","worker","write")]
            self.assertEqual(len({p["first_process_trace_sha256"] for p in plans}),1)
            self.assertTrue(all(p["first_process_calls"]==1 and p["first_process_transfer_bytes"]==149504
                                for p in plans))


if __name__ == "__main__":
    unittest.main()
