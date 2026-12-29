"""Synthetic clock pairings exercise the real SDK result auditor without UB hardware."""
import hashlib
import json
import os
from pathlib import Path
from types import SimpleNamespace
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from bw18_cpu import identity, idle, inspect, MS, process_clock
from indexed_bandwidth import oracle, plans, totals, workload
from test_bw9_ds import capture

EPOCH = 1730000000 * 10**9


def sdk(mode):
    d = capture(tick=400*MS, mode=mode)
    clock = d["clock"]
    clock.update(cpu_trial="cpu18", client_pid=103, cpu_workers=dict(A=101, B=102),
                 cpu_process=dict(pid=103, start=334, boot="a"*64, exe="python3"),
                 begin_wall_ns=EPOCH+400*MS, end_wall_ns=EPOCH+600*MS, end_monotonic_ns=600*MS,
                 timed_series_cpu_ns=300*MS)
    for name, start in (("before", 100*MS), ("after", 600*MS)):
        clock["idle_"+name] = dict(begin_wall_ns=EPOCH+start, end_wall_ns=EPOCH+start+300*MS,
                                   begin_monotonic_ns=start, end_monotonic_ns=start+300*MS,
                                   timed_series_cpu_ns=150*MS)
    return d


def worker(role):
    local = role == "A"
    proc = dict(pid=101 if local else 102, start=123, boot=role.lower()*64, exe="datasystem_worker")
    samples = []
    for i in range(950):
        t = i*MS
        active = max(0, min(200*MS, t-400*MS))
        c = t+active if local else active
        samples.append([t if local else t+10**9, EPOCH+t, c, 10])
    return dict(status="pass", trial="cpu18", role=role, worker=proc, skew_ns=0 if local else 500_000,
                samples=samples)


class TestCpu(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.paths = [Path(temp.name) / name for name in ("sdk", "a", "b")]

    def audit(self, docs):
        for path, data in zip(self.paths, docs, strict=True):
            path.write_text(json.dumps(data))
        return inspect(self.paths)

    def test_same_window_all_workers_and_busy_poll_cost(self):
        for mode in ("client", "worker"):
            out = self.audit([sdk(mode), worker("A"), worker("B")])
            self.assertEqual((out["shape"], out["mode"], out["useful_rows"]), ("small", mode, 512))
            self.assertEqual(out["duration_ns"], 200*MS)
            self.assertEqual(out["status"], "pass")
            cpu = out["cpu"]
            lower, upper = cpu["ns_per_useful_row_bounds"]
            self.assertLess(lower, 900*MS/512)
            self.assertGreater(upper, 900*MS/512)
            self.assertEqual(cpu["total_cpu_ns"], sum(r["cpu_ns"] for r in cpu["roles"].values()))
            self.assertAlmostEqual(cpu["cores"], 4.5, delta=.03)
            self.assertAlmostEqual(cpu["idle_cores"], 1.5, delta=.01)
            self.assertAlmostEqual(cpu["excess_ns_per_useful_row"]*512, 600*MS, delta=5*MS)
            self.assertEqual(cpu["d_dispatch_ns_per_useful_row"], 160/512)
            self.assertNotIn("pid", json.dumps(out))

    def test_large_replays_real_row_plan(self):
        d = sdk("worker")
        d["config"].update(requests=1, rows=8192, pages=2048, plan_rows=8192, cycle_windows=1)
        digest = hashlib.sha256(b"cycle=1,windows=2")
        spec = oracle(plans(SimpleNamespace(**d["config"]), 0, digest)[0])
        d["trace_sha256"] = digest.hexdigest()
        for sample in d["samples"]:
            size = 8192*584
            sample.update(oracle=spec, logical_bytes=size)
            sample["native"].update(bytes=size, intervals=8192, wrs=8192, completed=8192,
                                    posts=256, rail_0_bytes=size)
        d.update(workload=workload(d["samples"], 1, 1), **totals(d["samples"]))
        out = self.audit([d, worker("A"), worker("B")])
        self.assertEqual((out["shape"], out["useful_rows"]), ("large", 16384))
        self.assertEqual(out["result_sha256"], hashlib.sha256(self.paths[0].read_bytes()).hexdigest())

    def test_missing_swapped_or_unrelated_worker_clock(self):
        with self.assertRaisesRegex(ValueError, "need SDK"):
            inspect(self.paths[:2])
        for mutate in (
            lambda d,a,b: a.update(role="B"),
            lambda d,a,b: b.update(trial="old"),
            lambda d,a,b: d["clock"].update(client_pid=101),
            lambda d,a,b: b["worker"].update(boot="a"*64),
            lambda d,a,b: b["worker"].update(pid=444),
            lambda d,a,b: a["worker"].update(exe="other"),
            lambda d,a,b: a["samples"].reverse(),
            lambda d,a,b: b.update(samples=b["samples"][150:]),
            lambda d,a,b: b.update(skew_ns=0),
            lambda d,a,b: b.update(skew_ns=15*MS),
            lambda d,a,b: b["samples"][501].__setitem__(1, EPOCH+502*MS),
            lambda d,a,b: a["samples"][500].__setitem__(2, 0),
            lambda d,a,b: a.update(samples=a["samples"][:300]+a["samples"][405:]),
            lambda d,a,b: d["clock"].pop("idle_after"),
            lambda d,a,b: d["clock"].update(timed_series_cpu_ns=100),
            lambda d,a,b: d["clock"].update(end_wall_ns=EPOCH+630*MS),
            lambda d,a,b: d["samples"][0].update(start_ns=1),
            lambda d,a,b: d["samples"][0]["native"].update(completed=0),
            lambda d,a,b: d["config"].update(traced=1),
        ):
            docs = [sdk("client"), worker("A"), worker("B")]
            mutate(*docs)
            with self.subTest(mutation=mutate.__code__.co_firstlineno), self.assertRaises(ValueError):
                self.audit(docs)

    @unittest.skipUnless(sys.platform == "linux", "uses Linux process clocks")
    def test_process_clock_and_idle_hook(self):
        process = identity(os.getpid())
        self.assertEqual(process["pid"], os.getpid())
        before = time.process_time_ns()
        observed = time.clock_gettime_ns(process_clock(os.getpid()))
        self.assertLessEqual(before, observed)
        self.assertLessEqual(observed, time.process_time_ns())
        clock = {}
        with patch.dict(os.environ, BW18_CPU_WORKERS="101,102", BW18_CPU_IDLE_MS="250", BW18_CPU_TRIAL="check"):
            idle(clock, "before")
        self.assertEqual(clock["cpu_process"], process)
        self.assertEqual(clock["cpu_workers"], {"A": 101, "B": 102})
        span = clock["idle_before"]
        self.assertGreaterEqual(span["end_monotonic_ns"]-span["begin_monotonic_ns"], 250*MS)


if __name__ == "__main__":
    unittest.main()
