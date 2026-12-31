import json
import os
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

import bw23_system as base
import bw25_collect as sensors
import bw27_doctor as doctor


class ToolProbe(TestCase):
    def test_deadline_cannot_be_swallowed_by_fallback_and_reaps_subprocess(self):
        handler = signal.getsignal(signal.SIGALRM)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaisesRegex(TimeoutError, "sensor_deadline"):
                with base.deadline(0.2):
                    try:
                        base.invoke(
                            root,
                            "test",
                            [
                                sys.executable,
                                "-c",
                                "import os,time; print(os.getpid(),flush=True); time.sleep(30)",
                            ],
                            30,
                        )
                    except sensors.FAILURES:
                        self.fail("outer deadline suppressed")
            self.assertTrue((root / "test.timeout").is_file())
            self.assertFalse((root / "test.rc").exists())
            with self.assertRaises(ProcessLookupError):
                os.kill(int((root / "test").read_text()), 0)
        self.assertEqual(signal.getsignal(signal.SIGALRM), handler)
        self.assertEqual(signal.getitimer(signal.ITIMER_REAL), (0, 0))

    def test_busy_timer_left_intact(self):
        with base.deadline(5):
            with self.assertRaisesRegex(ValueError, "busy_timer"):
                with base.deadline(1):
                    pass
            self.assertGreater(signal.getitimer(signal.ITIMER_REAL)[0], 1)

    def test_force_independent_scheduler_source(self):
        args = SimpleNamespace(kind="sched", seconds=0.2)
        with (
            patch.dict(os.environ, BW27_SCHED_SOURCE="perf"),
            patch.object(base, "collect", return_value=dict(filtered=True)),
            patch.object(sensors.bw17_trace, "capture") as trace,
        ):
            detail = sensors.capture(args, None, (2, 0))
            self.assertFalse(trace.called)
            self.assertEqual(detail["source"], "perf_sched")

    def test_spe_period_and_budget(self):
        a = SimpleNamespace(kind="spe", tid=None, pid=14, seconds=0.25, spe="arm_spe_0")
        with (
            TemporaryDirectory() as tmp,
            patch.dict(os.environ, BW27_SPE_PERIOD="65536", BW27_PERF_MAX_MIB="1"),
            patch.object(base, "doctor", return_value={"pmu": [a.spe]}),
            patch.object(base, "invoke") as call,
        ):
            path = Path(tmp)
            detail = base.collect(a, path, (14, 0))
            cmd = call.call_args.args[2]
            self.assertEqual(cmd[cmd.index("-c") + 1], "65536")
            with (path / "perf.data").open("wb") as out:
                out.truncate(1024 * 1024 + 1)
            with self.assertRaisesRegex(ValueError, "decode_budget"):
                sensors.decode(a, path, detail, None)
            with patch.dict(os.environ, BW27_SPE_PERIOD="13"), self.assertRaises(ValueError):
                base.collect(a, path, (14, 0))

    def test_bpf_needs_actual_blocking_wait(self):
        detail = dict(span_ns=10**9, syscalls={"98": 1}, entries={}, completed=[], totals={}, censored=0)
        with self.assertRaisesRegex(ValueError, "controlled_futex_wait"):
            doctor.evidence("bpf", detail, 3)
        detail["totals"] = dict(wait_calls=5, wait_offcpu_ns=4000)
        self.assertEqual(doctor.evidence("bpf", detail, 3)["totals"], detail["totals"])

    def test_waitstack_requires_named_caller(self):
        detail = dict(
            begin_ns=1,
            end_ns=2,
            completed_in_window=2,
            slow=2,
            returned=2,
            entered=2,
            caller_resolved=2,
            longest=[dict(stack=["other", "main"])],
        )
        with self.assertRaisesRegex(ValueError, "missing_wait_caller"):
            doctor.evidence("waitstack", detail, 4)
        detail["longest"][0]["stack"] = ["syscall+25", "bw27_probe_caller+9"]
        self.assertEqual(doctor.evidence("waitstack", detail, 4)["caller_resolved"], 2)

    def test_idle_ummu_is_never_traffic_evidence(self):
        detail = dict(
            system_wide=True,
            counters={"x": dict(running_pct=100, run_ns=10**9, zero_ambiguous=True)},
            events={"x": 32},
        )
        proof = doctor.evidence("ummu", detail, 1)
        self.assertEqual(proof["traffic"], "not_generated")
        self.assertEqual(proof["ambiguous"], 1)
        detail["counters"]["x"]["running_pct"] = 50
        with self.assertRaises(ValueError):
            doctor.evidence("ummu", detail, 1)

    def test_retry_preserves_limits(self):
        row = dict(kind="spe", status="gap", cause="sensor_deadline", action="period")
        self.assertEqual(doctor.retry(row, 0.2, 65536), (0.1, 262144))
        self.assertIsNone(doctor.retry(dict(row, status="ready"), 0.2, 65536))
        self.assertEqual(doctor.recommend("cpu", "record_failed", "Permission denied"), "permissions")
        self.assertEqual(doctor.recommend("spe", "perf_script_exceeds_decode_budget", ""), "period")
        self.assertEqual(doctor.recommend("spe", "no_spe_device", ""), "spe")

    def test_live_threads_then_absent_spe(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "doctor"
            p = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    str(Path(doctor.__file__)),
                    "--out",
                    str(root),
                    "--kinds",
                    "threads,spe",
                    "--spe",
                    "arm_spe_impossible",
                ],
                capture_output=True,
                timeout=15,
            )
            info = json.loads((root / "doctor.json").read_text())
            self.assertEqual(p.returncode, 1)
            self.assertEqual(info["gaps"], ["spe"])
            self.assertEqual(info["sensors"]["threads"][0]["status"], "ready")
            self.assertNotIn("pid", json.dumps(info))
            self.assertGreater(info["sensors"]["threads"][0]["load_cpu_ns"], 0)
