"""Replay a process window and the probe protocol without requiring a PMU or URMA."""
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import bw23_system as sysdiag
import bw5_native
from test_bw5_native import CFG, params, fixture, log


class System(unittest.TestCase):
    def test_stat_and_bpf(self):
        lines = "145;;cycles;900;100.00;;\n2;;cache-misses;800;94.00;;"
        counters = sysdiag.stat_counts(lines, ("cycles", "cache-misses"))
        self.assertEqual(counters["cache-misses"]["running_pct"], 94)
        with self.assertRaises(ValueError):
            sysdiag.stat_counts(lines.replace("145", "<not counted>"), ("cycles",))
        with self.assertRaises(ValueError):
            sysdiag.stat_counts(lines, ("instructions",))
        text = ("@ops[7]: 4\n@syscalls[123]: 9\n@futex_us[-11]:\n[0]   2 |@@ |\n"
                "[1, 2)  4 |@@@@|\n\n@off_us:\n[1K, 2K) 4 |@@|\n")
        data = sysdiag.bpf_counts(text)
        self.assertEqual(data["hist_us"]["off_us"], {"[1K, 2K)": 4})
        self.assertEqual(data["counts"]["syscalls"], {"123": 9})
        with self.assertRaises(ValueError):
            sysdiag.bpf_counts("@off_us:\nUnknown\n")

    def test_sample_offsets_and_privacy(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/"sample"
            path.write_text("1.123456789: cycles:u:  7ffc0405b1a0 eval+0x24 (/private/lib.so)\n"
                            "1.133456789: cycles:u:  7ffc0405b1a0 0x7ffc0405b1a0+0x24 (/host/name.so)\n"
                            "9.133456789: cycles:u:  7ffc0405b1a0 ignore+0x24 (/host/name.so)\n")
            rows, best = sysdiag.samples(path, 10**9, 2*10**9)
            self.assertEqual(best, "eval")
            self.assertEqual(rows["instructions"][0]["offset"], "0x24")
            self.assertEqual(rows["events"]["cycles:u"], 2)
            self.assertNotRegex(json.dumps(rows), r"7ffc|private|host|ignore")
            self.assertEqual(sysdiag.clean_label("operator/secret"), "[redacted]")

    def test_capture_and_audit(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp)/"run"
            args = SimpleNamespace(kind="threads", seconds=.055, case=9, role="D", trial=12,
                                   out=path, tid=None, pid=os.getpid(), window_dir=None, wait=.5)
            report = sysdiag.capture(args)
            self.assertEqual(report["status"], "pass")
            self.assertNotIn('"tid":', json.dumps(report))
            self.assertNotIn('"pid":', json.dumps(report))
            evidence = path/"summary.json"
            check = sysdiag.audit([evidence], "D", 9, ["threads", "cpu"])
            self.assertEqual(check["missing"], ["cpu"])
            self.assertEqual(sysdiag.audit([evidence], "D", 9, ["threads"], require_exit=True)["missing"],
                             ["threads"])
            (path.parent/"app.exit").write_text("0")
            self.assertFalse(sysdiag.audit([evidence], "D", 9, ["threads"], require_exit=True)["missing"])
            with self.assertRaises(ValueError):
                sysdiag.audit([evidence, evidence], "D", 9, ["threads"])
            with self.assertRaises(ValueError):
                sysdiag.audit([evidence], "D", 9, ["threads"], True)
            with self.assertRaises(FileExistsError):
                sysdiag.capture(args)
            args.tid = 1 << 29
            args.out = Path(tmp)/"invalid"
            self.assertEqual(sysdiag.capture(args)["status"], "gap")

    def test_window(self):
        with TemporaryDirectory() as tmp:
            dest = Path(tmp)
            args = SimpleNamespace(kind="threads", seconds=.055, case=9, role="D", trial=12,
                                   out=dest/"run", tid=None, pid=None, window_dir=dest, wait=.5)
            mark = dest/f"{os.getpid()}.json"
            start = time.monotonic_ns()
            def stamp(first, end):
                mark.write_text(json.dumps(dict(pid=os.getpid(), start_ns=first, end_ns=end)))
            stamp(start, 0)
            wait = sysdiag.wait_window
            def trigger(folder, pid, phase, timeout):
                if phase == "done":
                    stamp(start, time.monotonic_ns())
                return wait(folder, pid, phase, timeout)
            with patch.object(sysdiag, "wait_window", trigger):
                self.assertEqual(sysdiag.capture(args)["status"], "pass")
            self.assertFalse(sysdiag.audit([args.out/"summary.json"], "D", 9, ["threads"], True)["missing"])
            with self.assertRaises(ValueError):
                wait(dest, None, "ready", .1)
            stamp(start, start-1)
            with self.assertRaises(ValueError):
                wait(dest, os.getpid(), "done", .1)
            stamp(start, 0)
            (dest/"79.json").write_text("{}")
            with self.assertRaises(ValueError):
                wait(dest, None, "ready", .1)

    def test_ds_matching_readback(self):
        args = params("--ds-jfs", "--priority", "0")
        _, jobs = bw5_native.prepare(args, CFG)
        self.assertEqual(jobs[0][1]["HS_DS_JFS"], "1")
        self.assertNotIn("--single_path", jobs[0][0])
        for version in (89, 131):
            text = log(*fixture()).replace("SPARSE_CONFIG ",
                f"SPARSE_DS_ORDER 0000000000000000\nSPARSE_CONFIG pt_version={version} ds_jfs=1 ds_contract=23 "
                "inline_bytes=0 outorder_comp=0 order_type=0 err_timeout=0 rnr_retry=7 ")
            text = text.replace("multi_path=0", "multi_path=1").replace("max_sge=1 ", "max_sge=13 ")
            actual = bw5_native.validate(args, text, True)[0]["resources"]
            self.assertEqual(actual["pt_version"], version)
            oi = text.replace("order_type=0", "order_type=2")
            if version == 131:
                self.assertEqual(bw5_native.validate(args, oi, True)[0]["resources"]["order_type"], 2)
            else:
                with self.assertRaises(ValueError):
                    bw5_native.validate(args, oi, True)
            legacy = text.replace("ds_contract=23 ", "")
            if version == 89:
                self.assertNotIn("resources", bw5_native.validate(args, legacy, True)[0])
            else:
                with self.assertRaises(ValueError):
                    bw5_native.validate(args, legacy, True)
            for k in ("multi_path", "max_sge", "lock_free", "ds_jfs", "rnr_retry", "inline_bytes", "jfc"):
                with self.assertRaises(ValueError):
                    bw5_native.validate(args, text.replace(f"{k}={actual[k]}", f"{k}=99"), True)
            with self.assertRaises(ValueError):
                bw5_native.validate(params(), text, True)


if __name__ == "__main__":
    unittest.main()
