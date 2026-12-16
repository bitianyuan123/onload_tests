from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

from .system_observe import Sampler, _align, _append, _collect, main, run_with_observer


class SystemObserverTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "output.jsonl"
        self.trace = self.root / "layers.jsonl"
        self.proc, self.cg = self.root / "proc", self.root / "cgroups"
        self.target = self.proc / "786"
        self.group = self.cg / "workload"
        self.group.mkdir(parents=True)
        (self.proc / "pressure").mkdir(parents=True)
        self.stat(self.target, 10)
        (self.target / "cgroup").write_text("0::/workload\n")
        self.thread(786, 10, "100 12 5")
        self.thread(788, 12, "20 18 7")

    def stat(self, task, birth):
        task.mkdir(exist_ok=True, parents=True)
        (task / "stat").write_text("786 (weird ) name) R " + "0 " * 16 + f"2 0 {birth} 0\n")

    def thread(self, tid, start, sched):
        task = self.target / "task" / str(tid)
        self.stat(task, start)
        (task / "schedstat").write_text(sched + "\n")

    def test_scheduler_throttle_psi_and_privacy(self):
        sampler = Sampler(786, 16, self.proc, self.cg)
        (self.group / "cpu.stat").write_text("nr_throttled 1\nthrottled_usec 214\n")
        (self.group / "cpu.pressure").write_text("some avg10=0.00 total=50\n")
        (self.proc / "pressure" / "memory").write_text("full total=12\n")
        prev = sampler.read()
        self.thread(786, 10, "160 19 12")
        self.thread(788, 12, "120 37 8")
        (self.group / "cpu.stat").write_text("nr_throttled 3\nthrottled_usec 271\n")
        (self.group / "cpu.pressure").write_text("some avg10=4.00 total=90\n")
        (self.proc / "pressure" / "memory").write_text("full total=20\n")
        row = sampler.delta(prev, sampler.read())
        self.assertEqual((row["threads"], row["threads_sampled"]), (2, 2))
        self.assertEqual((row["main_runtime_ns"], row["main_runqueue_ns"], row["main_slices"]), (60, 7, 7))
        self.assertEqual((row["worker_runqueue_ns"], row["worker_max_runqueue_ns"]), (19, 19))
        self.assertEqual((row["group_nr_throttled"], row["group_throttled_usec"]), (2, 57))
        self.assertEqual((row["group_cpu_some_usec"], row["host_memory_full_usec"]), (40, 8))
        self.assertNotIn("host_io_some_usec", row)
        for forbidden in ("/", "weird", "workload", "pid", "tid"):
            self.assertNotIn(forbidden, json.dumps(row))

    def test_limits_missing_sources_and_identity_changes(self):
        sampler = Sampler(786, 1, self.proc, self.cg)
        self.assertEqual(len(sampler.read()["sched"]), 1)
        sampler = Sampler(786, 64, self.proc, self.cg)
        (self.group / "cpu.stat").write_text("nr_throttled 1\n")
        prev = sampler.read()
        self.thread(788, 24, "400 100 52")
        (self.target / "cgroup").write_text("0::/../other\n")
        (self.target / "task/786/schedstat").unlink()
        row = sampler.delta(prev, sampler.read())
        self.assertEqual(row["workers_compared"], 0)
        self.assertNotIn("main_runqueue_ns", row)
        self.assertTrue(row["group_changed"])
        self.assertNotIn("group_nr_throttled", row)
        self.stat(self.target, 99)
        with self.assertRaises(ProcessLookupError):
            sampler.read()

    def test_v1_throttle_nanoseconds_are_converted(self):
        (self.target / "cgroup").write_text("3:cpu,cpuacct:/workload\n")
        group = self.cg / "cpu,cpuacct" / "workload"
        group.mkdir(parents=True)
        (group / "cpu.stat").write_text("throttled_time 1234000\n")
        sampler = Sampler(786, 1, self.proc, self.cg)
        self.assertEqual(sampler.read()["counters"]["group_throttled_usec"], 1234)

    def make_trace(self):
        rows = []
        for layer, (start, end) in enumerate(((1, 5), (9, 25), (26, 36))):
            event = dict(layer=layer, run_id="a" * 32, clock="monotonic_ns", run_start_ns=0, start_ns=start * 10**6)
            rows.extend([dict(event, event="layer_start"),
                         dict(event, event="layer_end", status="ok", end_ns=end * 10**6, attention_ns=(end-start)*10**6)])
        self.trace.write_text("".join(json.dumps(e) + "\n" for e in rows))
        return rows

    def test_join_counts_slow_end_once_and_rejects_mixed_clock(self):
        items = self.make_trace()
        windows = [dict(start_ns=i*10**6, end_ns=(i+10)*10**6) for i in (6, 16, 26)]
        result = _align(windows, self.trace)
        self.assertEqual((result["layers_overlapping"], result["layers_ended"]), (2, 2))
        self.assertEqual([w["peak_ordinal"] for w in windows], [1, 1, 2])
        self.assertEqual([w["layer_overlap_ns"] for w in windows], [7*10**6, 9*10**6, 10**7])
        self.assertEqual([w.get("slow_attention_ends", 0) for w in windows], [0, 1, 0])
        with self.assertRaises(ValueError):
            _align([dict(start_ns=80*10**6, end_ns=90*10**6)], self.trace)
        for change in ({"clock": "wall"}, {"run_id": "b" * 32}, {"layer": 10}, {"attention_ns": -1}):
            rows = items[:-1] + [dict(items[-1], **change)]
            self.trace.write_text("".join(json.dumps(e) + "\n" for e in rows))
            with self.assertRaises(ValueError):
                _align(windows, self.trace)

    def test_clean_stop_or_target_exit_and_sampler_budget(self):
        sampler, stop = Mock(limit=1), Mock()
        start = dict(at=1)
        sampler.read.side_effect = [start, start, ProcessLookupError()]
        stop.wait.side_effect = [True, False]
        for reason in ("signal", "target_exit"):
            rows, summary = _collect(sampler, 0.1, 20, stop)
            self.assertEqual((rows, summary["reason"]), ([], reason))
        args = ["--pid", "1", "--output", str(self.out)]
        for flags in (["--seconds", "100", "--interval-ms", "20"], ["--interval-ms", "1"],
                      ["--max-threads", "65"], ["--layer-trace", str(self.out)]):
            with self.assertRaises(SystemExit), redirect_stderr(StringIO()):
                main(args + flags)

    @unittest.skipUnless(Path("/proc/self/stat").exists(), "Linux only")
    def test_local_process_and_exclusive_output(self):
        args = ["--pid", str(os.getpid()), "--output", str(self.out), "--seconds", "0.05", "--interval-ms", "20"]
        with redirect_stdout(StringIO()) as result:
            self.assertEqual(main(args), 0)
        rows = [json.loads(line) for line in self.out.read_text().splitlines()]
        self.assertEqual(rows[-1], json.loads(result.getvalue()))
        self.assertEqual(rows[-1]["samples"], len(rows) - 1)
        self.assertTrue(1 <= len(rows) - 1 <= 3)
        self.assertGreater(rows[-1]["sampler_cpu_ns"], 0)
        with redirect_stdout(StringIO()):
            self.assertEqual(main(args), 2)
        self.assertEqual(len(self.out.read_text().splitlines()), len(rows))

    def test_trace_mismatch_preserves_unannotated_system_samples(self):
        args = ["--pid", "1", "--output", str(self.out), "--layer-trace", str(self.trace)]
        windows = [dict(start_ns=6*10**6, end_ns=36*10**6)]
        self.make_trace()
        with self.trace.open("a") as sink:
            sink.write("{}\n")
        with (patch("onload_tests.system_observe.Sampler"),
              patch("onload_tests.system_observe._collect", return_value=(windows, {})),
              redirect_stdout(StringIO()) as output):
            self.assertEqual(main(args), 2)
        self.assertEqual(json.loads(output.getvalue())["status"], "TRACE_MISMATCH")
        self.assertNotIn("peak_attention_ns", self.out.read_text())

    def test_long_capture_bounded_contiguous_and_missing_counters_stay_missing(self):
        rows, factor = [], 1
        for i in range(12001):
            item = dict(sample_count=1, event="system_interval", start_ns=i, end_ns=i+1, read_ns=i+10,
                        main_runtime_ns=1, main_runqueue_ns=3, group_changed=i == 2, threads_sampled=4)
            if i != 1:
                item["worker_max_runqueue_ns"] = i
            factor = _append(rows, item, factor)
        self.assertLessEqual(len(rows), 4096)
        self.assertEqual(factor, 4)
        self.assertEqual((rows[0]["start_ns"], rows[-1]["end_ns"]), (0, 12001))
        self.assertEqual((rows[0]["sample_count"], rows[-1]["sample_count"]), (4, 1))
        self.assertTrue(all(a["end_ns"] == b["start_ns"] for a, b in zip(rows, rows[1:])))
        self.assertEqual(sum(r["main_runtime_ns"] for r in rows), 12001)
        self.assertEqual((rows[0]["read_ns"], rows[0]["threads_sampled"]), (13, 4))
        self.assertNotIn("worker_max_runqueue_ns", rows[0])
        self.assertTrue(rows[0]["group_changed"])

    @unittest.skipUnless(Path("/proc/self/stat").exists(), "Linux only")
    def test_spawn_wait_and_join_after_trace_is_flushed(self):
        program = """
import json, sys, time
time.sleep(.05)
start = time.monotonic_ns()
time.sleep(.06)
event = dict(run_id='d'*32, layer=0, start_ns=start, run_start_ns=start, clock='monotonic_ns')
with open(sys.argv[1], 'x') as out:
    print(json.dumps(dict(event, event='layer_start')), file=out)
    print(json.dumps(dict(event, event='layer_end', status='ok', end_ns=time.monotonic_ns(),
                          attention_ns=11000000)), file=out)
    time.sleep(.05)
"""
        status = run_with_observer([sys.executable, "-c", program, self.trace], os.environ,
                                   self.trace, self.out, 20)
        self.assertEqual(status, 0)
        *rows, summary = map(json.loads, self.out.read_text().splitlines())
        self.assertEqual(summary["replay_returncode"], 0)
        self.assertEqual(summary["trace"]["layers_seen"], 1)
        self.assertEqual(sum(r.get("slow_attention_ends", 0) for r in rows), 1)
        self.assertEqual(summary["raw_samples"], len(rows))

    @unittest.skipUnless(Path("/proc/self/stat").exists(), "Linux only")
    def test_child_failure_propagates_and_missing_trace_is_not_success(self):
        status = run_with_observer([sys.executable, "-c", "raise SystemExit(11)"], os.environ,
                                   self.trace, self.out, 20)
        self.assertEqual(status, 11)
        self.assertEqual(json.loads(self.out.read_text().splitlines()[-1])["status"], "REPLAY_FAILED")
        with self.assertRaisesRegex(ValueError, "TRACE_MISMATCH"):
            run_with_observer([sys.executable, "-c", "import time; time.sleep(.08)"], os.environ,
                              self.trace, self.root / "bad.jsonl", 20)

    def test_sampler_failure_reaps_stubborn_child_and_restores_signals(self):
        child = Mock()
        child.poll.return_value = None
        child.wait.side_effect = [subprocess.TimeoutExpired("replay", 5), -9]
        previous = signal.getsignal(signal.SIGTERM)
        with (patch("onload_tests.system_observe.subprocess.Popen", return_value=child),
              patch("onload_tests.system_observe.Sampler", side_effect=PermissionError()),
              self.assertRaises(PermissionError)):
            run_with_observer(["replay"], {}, self.trace, self.out, 20)
        child.terminate.assert_called_once()
        child.kill.assert_called_once()
        self.assertEqual(child.wait.call_count, 2)
        self.assertEqual(signal.getsignal(signal.SIGTERM), previous)
