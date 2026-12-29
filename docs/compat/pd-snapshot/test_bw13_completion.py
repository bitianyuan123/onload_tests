"""Verify the issuer environment, per-JFC evidence and numeric telemetry."""
from copy import deepcopy
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np

from bw12_ds import config
from bw13_completion import audit
from indexed_bandwidth import compact_scatter, oracle
from shared_decode import scalar_json
from test_bw12_ds import DEV, parameters


class CompletionTests(unittest.TestCase):
    @patch("os.sched_getaffinity", return_value=set(range(40)))
    def test_issuer_only(self, _):
        cpus = lambda first, n: ",".join(map(str, range(first, first+n)))
        settings = dict(jfc_shards=2, cqe_runs=True, poll_cpus=cpus(12,8),
                        poll_batch=64, poll_spin=2, poll_stats=True)
        for mode,role in (("client","D"),("worker","A")):
            flags = config(parameters(mode=mode,role=role,**settings), DEV)
            self.assertEqual(flags["DS_NATIVE_READ_JFC_SHARDS"], 2)
            self.assertEqual(flags["DS_NATIVE_READ_CQE_RUNS"], 1)
            self.assertEqual(flags["DS_URMA_POLL_SPIN"], 2)
        for role in ("A","B"):
            f = config(parameters(role=role,issue_cpus=None,poll_cpus=cpus(1,4),jfc_shards=2),DEV)
            self.assertEqual(f["DS_NATIVE_READ_JFC_SHARDS"],1)
        for broken in (dict(poll_cpus=None),dict(jfc_shards=3),dict(poll_cpus=cpus(12,4)),
                       dict(poll_cpus=cpus(7,8)),dict(poll_spin=1),dict(poll_batch=65)):
            with self.assertRaises(ValueError):
                config(parameters(**(settings | broken)), DEV)

    def test_numpy_numeric_scalars(self):
        self.assertEqual(json.loads(json.dumps([np.int64(4),np.bool_(False),np.float32(.25)],
                                              default=scalar_json)), [4,False,.25])
        with self.assertRaises(TypeError):
            json.dumps(np.array([7]), default=scalar_json)
        import hashlib
        from test_indexed_bandwidth import settings
        spec = settings(requests=4,rows=64,pages=128,schedule="batches", layout="interleaved",plan_rows=8192)
        count = np.count_nonzero
        with patch("numpy.count_nonzero",side_effect=lambda x: np.int64(count(x))):
            task = compact_scatter(spec,0,0,hashlib.sha256())
        result = json.loads(json.dumps(oracle([task]), default=scalar_json))
        self.assertIsInstance(result["intervals"],int)

    def test_uninstrumented_client_only(self):
        from bw6_abba import active
        r = dict(config=dict(mode="client", require_issuer_config=True),
                 totals=dict(completed=8, wrs=8), client_settings=dict(URMA_POLL_STATS="0", QUEUE_STATS=0))
        active(r, "JFC_SHARDS", 2)
        r["client_settings"]["URMA_POLL_STATS"] = "1"
        with self.assertRaises(RuntimeError):
            active(r, "JFC_SHARDS", 2)

    def test_completion_evidence(self):
        r = dict(status="pass",config=dict(mode="client",exact_rails=1,windows=1,warmup=1,traced=1,
                   require_issuer_config=True,transport="read",submitters=1,burst=1,inline=True),
                 client_settings=dict(JETTIES=2,QUEUE_STATS=1,SQ_PIPELINE=0,JFC_SHARDS=2,
                                      URMA_POLL_BATCH="64",URMA_POLL_SPIN="2",URMA_POLL_STATS="1",CQE_RUNS=1),
                 samples=[dict(call_ns=[123],native=dict(wrs=256,completed=256,batches=1,posts=2))])
        from indexed_bandwidth import control_counters
        r["client_counter_bounds"] = control_counters({"rpc_calls": 3}, {"rpc_calls": 3})
        lines = []
        for q in (0,1):
            lines.append(f"[URMA_POLL_CONFIG] rail=0 shard={q} shards=2 cpu={q} pin_ok=1 spin=2 spin_us=32 "
                         "batch_override=64 ordered=0 stats=1 cqe_runs=1")
            for i in (0,1):
                lines.append(f"[URMA_NATIVE_READ_QUEUE] batch={i} pipeline=0 rail=0 jetty={q} shard={q} posts=1 "
                             "wrs=128 window_ns=100 held_wr_ns=800 cqe_lo_wr_ns=60 cqe_hi_wr_ns=80 "
                             "gap_ns=0 max_gap_ns=0 gaps=0 head_ns=0 tail_ns=0")
                lines.append(f"[URMA_POLL_TOTAL] rail=0 shard={q} thread_cpu_ns={200*i} calls={4*i} cqes={128*i} "
                             f"full={2*i} empty={2*i} spins=0 rests=0 posted=0 rest_ns=0 poll_errors=0 "
                             f"run_cqes={64*i} active_poll_ns={50*i} dispatch_ns={150*i}")
        summary=audit(r,lines,2,counters=True)
        folded = [line + (" fold_cqes=64 fold_locks=2 fold_publishes=1" if "cqes=128 " in line
                          else " fold_cqes=0 fold_locks=0 fold_publishes=0")
                  if "[URMA_POLL_TOTAL]" in line else line for line in lines]
        counters = audit(r, folded, 2, counters=True)["process_snapshot_intervals_not_timed_windows"]
        self.assertEqual(counters["0/1"]["delta"]["fold_cqes"], 64)
        self.assertEqual(counters["0/1"]["run_fraction"], .5)
        self.assertTrue(summary["client_rpc_count_verified"])
        self.assertIsNone(summary["client_counter_deltas"]["refreshes"])
        missing = deepcopy(r)
        missing["client_counter_bounds"] = control_counters({}, {})
        self.assertFalse(audit(missing,lines,2)["client_rpc_count_verified"])
        missing["client_counter_bounds"] = control_counters({"rpc_calls": 3}, {"rpc_calls": 4})
        with self.assertRaises(ValueError):
            audit(missing,lines,2)
        self.assertEqual(summary["timed_wrs"],{"0/0":128,"0/1":128})
        entry=summary["process_snapshot_intervals_not_timed_windows"]["0/1"]
        self.assertEqual((entry["run_fraction"],entry["cr_per_nonempty"]),(.5,64))
        for bad in (lines[1:],lines[:-1],lines*2,[x.replace("shard=1","shard=0") for x in lines],
                    [x.replace("cqe_runs=1","cqe_runs=0") for x in lines],
                    [x.replace("pin_ok=1","pin_ok=0") for x in lines],
                    [x.replace("run_cqes=64","run_cqes=256") for x in lines]):
            with self.assertRaises(ValueError):
                audit(r,bad,2,counters=True)
        broken=deepcopy(r)
        broken["samples"][0]["native"]["rpc_calls"]=1
        with self.assertRaises(ValueError):
            audit(broken,lines,2)
