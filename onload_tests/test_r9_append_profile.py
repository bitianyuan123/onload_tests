import os
from unittest import TestCase
from unittest.mock import patch

from .r9_append_loopback import replay
from .r9_append_profile import profile


def _capture(mode="staged", policy="owner"):
    rows = []
    data, result, _ = replay(mode, policy, events=rows)
    trial = dict(run_id="test", layer_trace_enabled=True, status="OK", decode_writeback=True,
                 data=data, replay=result, workload=dict(layers=2), host_cache_policy=dict(warmup_steps=1))
    return trial, [dict(row, run_id="test") for row in rows]


class ProfileTests(TestCase):
    def test_end_to_end_seal_reap_and_drain(self):
        for mode in ("required", "staged"):
            for policy in ("private", "owner"):
                workers = 2 if mode == "required" else 1
                with patch.dict(os.environ, HISPARSE_APPEND_WORKERS=str(workers)):
                    run, rows = _capture(mode, policy)
                report = profile(run, rows)
                self.assertTrue(report["diagnostic_only"])
                self.assertFalse(report["hardware"])
                self.assertEqual(report["mode"], policy)
                self.assertEqual(report["steady_batches"], 22)
                self.assertEqual(report["workers"], workers)
                self.assertEqual(report["steady"]["transport"]["parallel_batches"], 22 if workers > 1 else 0)
                self.assertEqual(report["warmup"]["batches"], 2)
                self.assertEqual(report["mixed"]["batches"], 0)
                self.assertEqual(len(report["slowest"]), 12)
                self.assertEqual(report["outside_layers"]["releases"], 4)
                self.assertEqual(report["outside_layers"]["seal_calls"], 4 if policy == "owner" else 0)
                self.assertEqual(report["outside_layers"]["control_calls"], 12 if policy == "owner" else 8)
                steady = report["steady"]
                self.assertNotIn("p99", steady["quantiles_ns"]["wall_ns"])
                self.assertAlmostEqual(sum(steady["exclusive_wall_pct"].values()), 100)
                self.assertEqual(steady["request_steps"], 44)
                self.assertEqual(sum(steady["phases"].values()), steady["wall_ns"])
                self.assertEqual(sum(steady["writeback"].values()), steady["phases"]["writeback_ns"])
                self.assertEqual(sum(steady["write"].values()), steady["write_service_ns"])
                self.assertEqual(steady["transport"]["written_bytes"], 704)
                self.assertEqual(steady["transport"]["wrs"], 44)
                self.assertEqual(steady["transport"]["read_bytes"], 704)
                for field in ("seal_queue_ns", "seal_exchange_ns", "owner_commit_ns", "seal_wait_ns"):
                    observed = sum(report[k]["observed_seal"][field] for k in ("warmup", "mixed", "steady"))
                    self.assertEqual(observed + report["outside_layers"][field], run["data"]["append"].get(field, 0))

    def test_mixed_warmup_parallel_writes_have_separate_clocks(self):
        cohorts = [[(0, 0)], [(0, 1), (1, 0)], [(0, 2), (1, 1)], [(1, 2)]]
        meta = dict(mode="private", workers=2, hardware=False, quarantined=0, step_rpcs=0)
        events = []
        for batch, cohort in enumerate(cohorts):
            start = 100 + batch * 1_000_000
            count = len(cohort)
            common = dict(start_ns=start, clock="monotonic_ns", run_start_ns=100, run_id="test", layer=0,
                          requests=[dict(request_id=r, step=s, miss_rows=0) for r, s in cohort])
            delta = dict(batches=1, parallel_batches=int(count > 1), writes=count, written_bytes=16 * count, posts=count, wrs=count,
                         sges=count, completions=count, rail_0_bytes=16 * count, pack_ns=5, d2h_submit_ns=5,
                         d2h_wait_ns=10, write_wall_ns=100, write_ns=85 * count, write_queue_ns=10 * count,
                         post_ns=15 * count, cq_wait_ns=65 * count, write_cpu_ns=80 * count)
            for key, value in delta.items():
                meta[key] = meta.get(key, 0) + value
            events.append(dict(common, event="layer_start"))
            events.append(dict(common, event="layer_end", status="ok", end_ns=start+200, planning_ns=10,
                               onload_ns=10, attention_ns=10, verification_ns=5, writeback_ns=130,
                               append_delta=delta, transfer_deltas={}, delta_interval_ns=[start+30, start+155]))
        result = dict(run_start_ns=100, batches_by_size={"1": 2, "2": 2}, steady_decode=dict(batches=2),
                      per_request=[dict(request_id=i, arrival_ms=i, token_ms=[i+1, i+2, i+3]) for i in (0, 1)])
        run = dict(run_id="test", layer_trace_enabled=True, status="OK", decode_writeback=True,
                   data=dict(append=meta, decode_writeback_ns=520), replay=result, workload=dict(layers=1),
                   host_cache_policy=dict(warmup_steps=1))
        report = profile(run, events)
        self.assertEqual(report["mixed"]["batches"], 1)
        steady = report["steady"]
        self.assertEqual(steady["batches"], 2)
        self.assertEqual(steady["writeback"]["write_wall_ns"], 200)
        self.assertEqual(steady["write_service_ns"], 255)
        self.assertEqual(steady["write_queue_ns"], 30)
        self.assertEqual(steady["exclusive_wall_pct"]["write_wall"], 50)
        self.assertEqual(sum(steady["exclusive_wall_pct"].values()), 100)

    def test_fail_closed(self):
        run, rows = _capture()
        with self.assertRaises(ValueError):
            profile(run, rows[:-1])
        for obj, values in ((rows[3]["append_delta"], {"completions": 0}),
                            (rows[3]["append_delta"], {"cq_wait_ns": 10**13}),
                            (rows[1]["append_delta"], {"post_ns": -1}),
                            (rows[1], {"delta_interval_ns": [0, 1]}),
                            (rows[1], {"run_id": "wrong"}),
                            (run["data"]["append"], {"batches": 48}),
                            (run["data"]["append"], {"step_rpcs": 1}),
                            (run["data"], {"decode_writeback_ns": 0})):
            with patch.dict(obj, values), self.assertRaises(ValueError):
                profile(run, rows)
