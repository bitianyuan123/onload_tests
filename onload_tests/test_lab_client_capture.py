import io
import json
import os
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic_ns
import unittest
from unittest.mock import patch

from . import lab_client_capture as capture


class ClientCaptureTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.out = self.root / "capture"
        self.client = ["--", "--lab-root", "private-dir", "--vllm-root", "vllm", "--arm", "local-direct"]
        self.loss = False
        self.cold = True
        self.cmd = None

    def invoke(self, mode, *args):
        with redirect_stdout(io.StringIO()) as stream:
            code = capture.main(["--mode", mode, "--out", str(self.out), *args, *self.client])
        public = stream.getvalue()
        self.assertNotIn("private-dir", public)
        self.assertNotIn("lab_staged", public)
        return code, json.loads(public)

    def summary(self):
        return json.loads((self.out / "summary.json").read_bytes())

    def fake_client(self, cmd, out, name):
        self.cmd = cmd
        self.base = monotonic_ns()
        trial = out / "replay"
        trial.mkdir()
        meta = dict(status="VERIFIED", diagnostic=True, runtime=dict(main_tid=100),
                    miss_queue=dict(tid=101), sequence="decode", warmup=0, arm="local-direct")
        (trial / "summary.json").write_text(json.dumps(meta))
        with (trial / "steps.jsonl").open("w") as stream:
            for start in (self.base, self.base + 200):
                row = dict(start_ns=start, end_ns=start+100, warmup=False, resolve_submit_ns=10,
                           plan_export_ns=10, onload_ns=50, attention_and_drain_ns=30,
                           metrics=dict(gpu_miss_rows=1, gpu_service_ns=30),
                           issuer_interval=[start+50, start+80])
                print(json.dumps(row), file=stream)
        (out / (name + ".err")).write_text("")
        (out / (name + ".txt")).write_text("")
        if name == "stat":
            (out / "counters.csv").write_text("100;;cycles;500;75.50;;\n")
        else:
            (out / "capture.data").write_bytes(b"fake")
        return 0

    def fake_decode(self, cmd, out, name, timeout):
        def sample(tid, offset):
            s, ns = divmod(self.base + offset, 10**9)
            return f"{tid} {s}.{ns:09d}: cycles:u: 0xf000 fn+0x4 (/private-dir/a.so)\n"

        text = " 2.2% 3 [.] example\n"
        if name == "script":
            text = sample(100, 60) + sample(100, 208) + sample(101, 260 if self.cold else 289)
        elif name == "stats":
            text = "   SAMPLE events: 3\n"
        (out / (name + ".txt")).write_text(text)
        (out / (name + ".err")).write_text("lost 2 samples" if self.loss and name == "report" else "")
        return 0

    def collect(self, mode="record", *args):
        with (patch.object(capture.shutil, "which", return_value="/bin/perf"),
              patch.object(capture, "_launch", side_effect=self.fake_client),
              patch.object(capture.lab_profile, "_run", side_effect=self.fake_decode),
              patch.object(capture.lab_review, "inspect", return_value=("verified", {}))):
            return self.invoke(mode, *args)

    def test_record_captures_the_replay_and_inherited_issuer(self):
        self.assertEqual(self.collect()[0], 0)
        self.assertIn("onload_tests.lab_staged", self.cmd)
        self.assertIn("--diagnose", self.cmd)
        self.assertIn("mono", self.cmd)
        for option in ("-p", "-a", "--no-inherit", "sleep"):
            self.assertNotIn(option, self.cmd)
        report = self.summary()
        self.assertEqual((report["main_tid"], report["issuer_tid"]), (100, 101))
        self.assertEqual((report["active_steps"], report["first_decode_excluded"]), (1, 1))
        self.assertEqual(report["issuer_cold_samples"], 1)
        self.assertEqual(report["phase_samples"]["warmup"], 1)
        self.assertEqual(self.out.stat().st_mode & 0o077, 0)
        self.assertTrue(all(p.stat().st_mode & 0o077 == 0 for p in self.out.rglob("*")))
        self.assertNotIn("private-dir", (self.out / "phases.json").read_text())
        self.assertEqual(self.collect()[0], 1)
        self.assertEqual(self.summary(), report)

    def test_no_samples_on_short_issuer_interval(self):
        self.cold = False
        rc, info = self.collect()
        self.assertEqual((rc, info["reason"]), (77, "no_cold_service_samples"))
        self.assertEqual(self.summary()["status"], "INCOMPLETE")

    def test_spe_loss(self):
        self.loss = True
        with patch.object(capture.lab_profile, "_PMU", self.root):
            (self.root / "arm_spe_2").mkdir()
            self.assertEqual(self.collect("spe")[0], 77)
        self.assertIn("arm_spe_2//", self.cmd)
        self.assertIn("report_loss", self.summary()["issues"])
        self.assertTrue((self.out / "memory.txt").exists())

    def test_stat_lifetime_and_missing_events(self):
        rc, info = self.collect("stat", "--events", "cycles,instructions")
        self.assertEqual((rc, info["reason"]), (77, "incomplete_counters"))
        self.assertEqual(self.summary()["missing_events"], ["instructions"])
        self.assertEqual(self.summary()["scope"], "client_lifetime")
        self.assertFalse((self.out / "phases.json").exists())

    def test_permission_failure_before_launch(self):
        def denied(cmd, out, name):
            (out / (name + ".err")).write_text("No permission to enable event")
            return 255

        with patch.object(capture.shutil, "which", return_value="perf"), patch.object(capture, "_launch", denied):
            rc, info = self.invoke("record")
        self.assertEqual((rc, info["status"]), (77, "UNAVAILABLE"))
        self.assertNotIn("client", self.summary())

    def test_dry_run_keeps_private_arguments_and_does_not_write(self):
        for mode in ("stat", "record", "spe"):
            with self.subTest(mode=mode):
                self.assertEqual(self.invoke(mode, "--dry-run")[0], 0)
        self.assertFalse(self.out.exists())

    def test_refuse_other_commands_or_scope(self):
        for args in (("--frequency", "1000"), ("--record-event", "cycles;other"), ("--pid", "12")):
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                self.invoke("record", *args)
        self.client += ["--out", "other"]
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            self.invoke("stat")
        self.assertFalse(self.out.exists())
