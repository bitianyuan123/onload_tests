from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

from . import lab_profile as profile


class LabProfileTest(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.out = Path(root.name) / "diagnostic"
        self.base = ["--pid", str(os.getpid()), "--out", str(self.out)]

    def invoke(self, mode, *args):
        with redirect_stdout(StringIO()) as output:
            code = profile.main([*self.base, "--mode", mode, *args])
        return code, json.loads(output.getvalue())

    def summary(self):
        return json.loads((self.out / "summary.json").read_bytes())

    def test_dry_run_never_attaches_or_writes(self):
        with patch.object(profile, "_collect", side_effect=AssertionError):
            for mode in ("stat", "record", "bpf", "proc", "spe"):
                rc, result = self.invoke(mode, "--dry-run")
                self.assertEqual((rc, result["status"]), (0, "PLANNED"))
                cmd = result["steps"][0][1]
                self.assertIn(str(os.getpid()), cmd)
                self.assertNotIn("-a", cmd)
                self.assertNotIn("--unsafe", cmd)
        self.assertFalse(self.out.exists())

    def test_input_validation(self):
        invalid = [("stat", "--events", "cycles,cycles"), ("stat", "--events", "cycles;id"),
                   ("record", "--frequency", "0"), ("bpf", "--duration", "0.1"),
                   ("stat", "--symbol", "foo"), ("proc", "--interval-ms", "0"), ("stat", "--pid", "-1"),
                   ("spe", "--spe-pmu", "arm_spe/pa_enable=1/"), ("record", "--duration", "inf")]
        for arguments in invalid:
            with self.subTest(args=arguments), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                self.invoke(*arguments, "--dry-run")
        self.assertFalse(self.out.exists())

    @unittest.skipUnless(Path("/proc/self/stat").exists(), "requires procfs")
    def test_process_scheduler_uses_existing_sampler(self):
        code, _ = self.invoke("proc", "--duration", "0.05", "--interval-ms", "20")
        self.assertEqual(code, 0)
        stats = self.summary()["proc"]
        self.assertGreater(stats["samples"], 0)
        self.assertTrue((self.out / "sched.jsonl").is_file())
        self.assertEqual(self.out.stat().st_mode & 0o077, 0)
        self.assertEqual(self.invoke("proc")[0], 1)
        self.assertEqual(self.summary()["proc"], stats)

    def fake(self, files, exit_code=0):
        def invoke(cmd, out, name, timeout):
            (out / (name + ".txt")).write_text(files.get(name + ".txt", ""))
            (out / (name + ".err")).write_text(files.get(name + ".err", ""))
            if name == "stat" and "counters.csv" in files:
                (out / "counters.csv").write_text(files["counters.csv"])
            if name == "capture":
                (out / "capture.data").write_bytes(b"test")
            return exit_code
        return invoke

    @patch.object(profile.shutil, "which", return_value=None)
    def test_missing_tool_is_unavailable(self, which):
        self.assertEqual(self.invoke("bpf")[0], 77)
        self.assertEqual(self.summary()["reason"], "missing_bpftrace")

    @patch.object(profile.shutil, "which", return_value="perf")
    def test_stat_preserves_measurement_gaps_and_multiplexing(self, which):
        csv = "# start\n100;;cycles;500;75.50;;\n<not counted>;;cache-misses;0;0.00;;\n"
        with patch.object(profile, "_run", self.fake({"counters.csv": csv})):
            rc, _ = self.invoke("stat", "--events", "cycles,cache-misses,cache-references")
        self.assertEqual(rc, 77)
        result = self.summary()
        self.assertEqual(result["missing_events"], ["cache-misses", "cache-references"])
        self.assertEqual(result["counters"][0]["running_pct"], 75.5)
        self.assertIsNone(result["counters"][1]["value"])

    @patch.object(profile.shutil, "which", return_value="perf")
    def test_record_annotate_uses_same_capture(self, which):
        symbol = "ReadWorker::Fetch(const char*)"
        data = {"report.txt": "# Total Lost Samples: 5\n    4.20%         16  code   [.] Fetch\n",
                "stats.txt": "    SAMPLE events: 900\n", "annotate.txt": " 75.00 :    123:  ldr\n"}
        with patch.object(profile, "_run", side_effect=self.fake(data)) as run:
            self.assertEqual(self.invoke("record", "--symbol", symbol)[0], 0)
        self.assertEqual([call.args[2] for call in run.call_args_list], ["capture", "report", "stats", "annotate"])
        self.assertIn("--max-size", run.call_args_list[0].args[0])
        self.assertEqual(run.call_args_list[-1].args[0][-1], symbol)
        self.assertTrue(all("capture.data" in call.args[0] for call in run.call_args_list))
        self.assertEqual(self.summary()["lost_samples"], 5)
        self.assertEqual(self.summary()["raw_sample_events"], 900)

    @patch.object(profile.shutil, "which", return_value="perf")
    def test_no_samples_cannot_certify_record(self, which):
        with patch.object(profile, "_run", self.fake({"report.txt": "# No samples\n"})):
            self.assertEqual(self.invoke("record")[0], 77)
        self.assertIsNone(self.summary()["raw_sample_events"])

    def test_spe_selects_explicit_pmu_only_and_requests_memory_breakdown(self):
        with patch.object(profile, "_PMU", self.out.parent):
            for name in ("arm_spe_0", "arm_spe_1"):
                (self.out.parent / name).mkdir()
            code, report = self.invoke("spe", "--dry-run", "--spe-pmu", "arm_spe_1")
            self.assertEqual(code, 0)
            self.assertIn("arm_spe_1//", report["steps"][0][1])
            self.assertIn("--mem-mode", report["steps"][-1][1])
            self.assertEqual(self.invoke("spe")[0], 77)

    @patch.object(profile.shutil, "which", return_value="bpftrace")
    def test_bpf_exposes_sums_maxima_and_clock(self, which):
        output = ("window_start_ns=1\nwindow_end_ns=8000000000\n"
                  "@calls[0]: 3\n@calls[1]: 7\n@sys_max_ns[0]: 90\n@sys_max_ns[1]: 200\n"
                  "@switches[79]: 4\n@wake_to_run_ns[79]: 57\n@off_us:\n[8,16)  12 |@@|\n")
        with patch.object(profile, "_run", self.fake({"bpf.txt": output})):
            self.assertEqual(self.invoke("bpf")[0], 0)
        report = self.summary()
        self.assertEqual(report["bpf_totals"], {"calls": 10, "sys_max_ns": 200, "switches": 4,
                                                  "wake_to_run_ns": 57})
        self.assertEqual(report["bpf_window_ns"], [1, 8000000000])

    @patch.object(profile.shutil, "which", return_value="perf")
    def test_permission_denied_retains_diagnostics(self, which):
        with patch.object(profile, "_run", self.fake({"capture.err": "No permission to enable event"}, 255)):
            self.assertEqual(self.invoke("record")[0], 77)
        self.assertEqual(len(self.summary()["steps"]), 1)
        self.assertTrue((self.out / "capture.err").is_file())

    @patch.object(profile.shutil, "which", return_value="perf")
    def test_pid_reuse_does_not_mix_tasks(self, which):
        with (patch.object(profile, "_run", self.fake({})),
              patch.object(profile.system_observe, "Sampler", side_effect=[Mock(identity=2), Mock(identity=3)])):
            code, report = self.invoke("record")
        self.assertEqual((code, report["reason"]), (1, "target_changed"))

    def test_timeout_only_signals_profiler_process_group(self):
        self.out.mkdir()
        child = Mock(pid=901234)
        child.wait.side_effect = [subprocess.TimeoutExpired("perf", 1), 0]
        child.poll.return_value = None
        with (patch.object(profile.subprocess, "Popen", return_value=child) as create,
              patch.object(os, "killpg") as kill, self.assertRaises(subprocess.TimeoutExpired)):
            profile._run(["perf", "stat"], self.out, "stat", 1)
        self.assertTrue(create.call_args.kwargs["start_new_session"])
        kill.assert_called_once_with(child.pid, profile.signal.SIGINT)
