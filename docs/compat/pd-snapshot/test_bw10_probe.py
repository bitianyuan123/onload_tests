"""Validate ordered schedules against the actual probe with the in-memory transport."""
import json
import os
import subprocess
import unittest
from types import SimpleNamespace

import bw5_native as native


@unittest.skipUnless(os.getenv("HS_BW10_TEST_BIN"), "use build_urma_tail_probe.sh")
class ProbeSchedule(unittest.TestCase):
    def run_case(self, schedule, failure="", fault="rolling", **overrides):
        settings = dict(BW8_EXCLUSIVE=1, REPLAY=1, REUSE=1, STREAM=1, TRACE=1, WINDOWS=1,
                        STEPS=3, BURST=2, ROWS=8192, JETTYS=4, ISSUERS=2, CHAIN=128, DEPTH=2048,
                        CQE_GROUP=2, SCHEDULE=schedule, QUEUE_STATS=1, POLL=64)
        if schedule == 2:
            settings.update(ISSUERS=1, CHAIN=32, DEPTH=4096, CQE_GROUP=32)
        settings.update(overrides)
        env = {k: v for k, v in os.environ.items() if not k.startswith("HS_")}
        env.update({"HS_" + k: str(v) for k, v in settings.items()})
        proc = subprocess.run([os.environ["HS_BW10_TEST_BIN"], "read", fault], env=env,
                              capture_output=True, text=True, timeout=20)
        if failure:
            self.assertEqual(proc.returncode, 2, proc.stdout)
            self.assertIn("stage=" + failure + " ", proc.stderr)
            self.assertNotIn("SPARSE_RESULT ", proc.stdout)
            return
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertTrue(proc.stdout.endswith("SPARSE_CLOSED\n"))
        lines = proc.stdout.splitlines()
        out, = (json.loads(x.partition(" ")[2]) for x in lines if x.startswith("SPARSE_RESULT "))
        self.assertEqual(out["backend"], "cpu_mock")
        self.assertTrue(out["final_verified"])
        self.assertEqual((out["schedule"], out["queue_stats"]), (schedule, settings["QUEUE_STATS"]))
        frames = [json.loads(x.partition(" ")[2]) for x in lines
                  if x.startswith(("SPARSE_STREAM ", "SPARSE_WINDOW "))]
        stream = settings["STREAM"]
        self.assertEqual(len(frames), 1 if stream else out["steps"])
        self.assertEqual(out["p99_ns"] is None, bool(stream))
        batches = settings["STEPS"] * settings["BURST"]
        args = SimpleNamespace(db_group=1)
        args.stream = stream
        args.exclusive = bool(settings["BW8_EXCLUSIVE"])
        args.private_provider = args.wqe_replay = bool(settings.get("WQE_REPLAY"))
        args.issuers, args.jettys = settings["ISSUERS"], settings["JETTYS"]
        args.depth, args.chain = settings["DEPTH"], settings["CHAIN"]
        args.cqe_group, args.order_group = settings["CQE_GROUP"], settings.get("ORDER_GROUP", 0)
        args.rows, args.burst, args.steps = settings["ROWS"], settings["BURST"], settings["STEPS"]
        args.trace = bool(settings["TRACE"])
        per_sq = args.rows // args.jettys
        cuts = [i * per_sq // args.chain for i in range(args.jettys + 1)]
        issued = [i * per_sq for i in range(args.jettys + 1)]
        self.assertEqual(out["wrs"], args.rows * batches)
        self.assertEqual(out["posts"], args.rows // args.chain * batches)
        self.assertEqual(out["cqes"], sum(out["lane_cqes"]))
        for frame in frames:
            native.validate_lanes(frame, args, issued)
        if args.exclusive:
            native.group_accounting(args, out, frames, cuts)
        if settings["QUEUE_STATS"]:
            native.validate_queues(args, out, cuts)
            for q in out["sq_timing"]:
                self.assertGreater(q["pending_wr_ns"], 0)
                self.assertLessEqual(q["initial_post_ns"] + q["starved_ns"], q["active_ns"])
        else:
            self.assertNotIn("sq_timing", out)
        audit = [x for x in lines if x.startswith("BW10_")]
        return out, audit

    def test_aiv_two_groups(self):
        out, audit = self.run_case(1, SCHEDULE_AUDIT=1, STREAM=0, BURST=1, STEPS=2)
        for core in (0, 1):
            observed = [line for line in audit if int(line.split()[1]) % 2 == core]
            expected = []
            for group in range(8):
                if group >= 2:
                    for sq in (core, core+2):
                        expected.append(f"BW10_RETIRE {sq} {(group-1)*256}")
                for j in range(4):
                    row = core*4096 + group*512 + j*128
                    expected.append(f"BW10_POST {core+2*(j%2)} {group*256+j//2*128} {row} {row+1}")
            for group in (7, 8):
                for sq in (core, core+2):
                    expected.append(f"BW10_RETIRE {sq} {group*256}")
            self.assertEqual(observed, expected)
        self.assertEqual((out["posts"], out["cqes"], out["peak"]), (2*64, 2*32, 2048))
        self.assertTrue(all(q["starvations"] == 0 for q in out["sq_timing"]))

    def test_pull_all_post_before_retire(self):
        out, audit = self.run_case(2, SCHEDULE_AUDIT=1, STREAM=0, BURST=1, STEPS=2)
        expected = []
        for wave in range(2):
            for sq in range(4):
                for chain in range(32):
                    off = wave*1024 + chain*32
                    row = off*4 + sq
                    expected.append(f"BW10_POST {sq} {off} {row} {row+4}")
            for sq in range(4):
                expected.append(f"BW10_RETIRE {(sq+wave)%4} {(wave+1)*1024}")
        self.assertEqual(audit, expected)
        self.assertEqual((out["posts"], out["cqes"], out["peak"]), (2*256, 2*8, 4096))
        self.assertTrue(all(q["starvations"] == 2 for q in out["sq_timing"]))

    def test_stream_and_batch(self):
        for mode, group in ((1, 2), (2, 32)):
            with self.subTest(mode=mode):
                slow, _ = self.run_case(mode, fault="slow", BACKOFF=8, WQE_REPLAY=1)
                self.assertEqual(slow["crossings"], 8 if mode == 1 else 0)
                self.run_case(mode, ORDER_GROUP=group, CQE_GROUP=0, ROWS=2560)
                self.run_case(mode, STREAM=0, BURST=1, WQE_REPLAY=1, TRACE=0, QUEUE_STATS=0)
                self.run_case(mode, STREAM=0, BURST=1, ORDER_GROUP=group, CQE_GROUP=0,
                              JETTYS=1, ISSUERS=1, DEPTH=512 if mode == 1 else 1024, ROWS=128)
                self.run_case(mode, JETTYS=8, ISSUERS=4, DEPTH=4096 if mode == 1 else 8192,
                              MEMORY=1, SLOTS=16384, SOURCE_SEED=1337, SOURCE_ORDER=2)

    def test_default_schedule_timing(self):
        self.run_case(0)
        self.run_case(0, ORDER_GROUP=2, CQE_GROUP=0)
        self.run_case(0, BW8_EXCLUSIVE=0, CQE_GROUP=0, JETTYS=1, ISSUERS=1, ROWS=256)
        self.run_case(0, BW8_EXCLUSIVE=0, CQE_GROUP=0, ROWS=1024, TRACE=0)

    def test_reject_bad_geometry_and_completions(self):
        for mode in (1, 2):
            for opts in (dict(CHAIN=16), dict(DEPTH=1024), dict(CQE_GROUP=0),
                         dict(ROWS=8191), dict(DB_GROUP=2)):
                self.run_case(mode, "schedule_shape", **opts)
            for fault, stage in (("partial", "partial"), ("prefix_error", "status"),
                                 ("old_replay", "schedule_completion"), ("cross", "schedule_completion"),
                                 ("non_tail", "schedule_completion"), ("no_replay", "content"),
                                 ("late_error", "late_completion")):
                with self.subTest(mode=mode, fault=fault):
                    self.run_case(mode, stage, fault=fault, ROWS=1024)


@unittest.skipUnless(os.getenv("HS_BW10_TEST_BIN"), "use build_urma_tail_probe.sh")
class PackedWrite(unittest.TestCase):
    def invoke(self, fault="pack_poison", op="write", **overrides):
        cfg = dict(PACK_ROWS=112, REUSE=1, REPLAY=1, STEPS=3, ROWS=8192, SLOTS=16384, MEMORY=1,
                   WINDOWS=1, SOURCE_SEED=1337, TRACE=1, CHAIN=32, DEPTH=512, QUEUE_STATS=1)
        cfg.update(overrides)
        env = {k:v for k,v in os.environ.items() if not k.startswith("HS_")}
        env.update({"HS_"+k:str(v) for k,v in cfg.items()})
        return subprocess.run([os.environ["HS_BW10_TEST_BIN"], op, fault], env=env, text=True,
                              capture_output=True, timeout=20)

    def test_pack_every_iteration(self):
        for width in (1, 13, 64, 112):
            with self.subTest(width=width):
                proc = self.invoke(PACK_ROWS=width)
                self.assertEqual(proc.returncode, 0, proc.stderr)
                lines = proc.stdout.splitlines()
                self.assertEqual([int(x.split()[1]) for x in lines if x.startswith("BW10_PACK ")],
                                 list(range(8)))
                out, = [json.loads(x.partition(" ")[2]) for x in lines if x.startswith("SPARSE_RESULT ")]
                frames = [json.loads(x.partition(" ")[2]) for x in lines if x.startswith("SPARSE_WINDOW ")]
                self.assertEqual((len(frames), out["pack_rows"], out["group"]), (3, width, 1))
                self.assertEqual(out["backend"], "cpu_mock")
                self.assertTrue(out["final_verified"])
                wrs = (8192+width-1)//width
                for frame in frames:
                    lane, = frame["lanes"]
                    self.assertEqual(frame["pack_bytes"], 8192*584)
                    self.assertEqual((frame["wrs"],frame["posts"]),(wrs,(wrs+31)//32))
                    self.assertGreater(frame["pack_cpu_ns"], 0)
                    self.assertEqual(frame["pack_ns"]+frame["transport_ns"], frame["elapsed_ns"])
                    self.assertEqual(lane["cpu_ns"]+frame["pack_cpu_ns"], frame["issuer_cpu_ns"])
                    self.assertEqual(lane["entry"], frame["pack_ns"])
                    self.assertEqual(lane["exit"], frame["elapsed_ns"])
                self.assertEqual(out["pack_ns"]+out["transport_ns"], out["active_ns"])
                self.assertGreaterEqual(out["series_ns"], out["active_ns"])
                for key in ("pack_bytes","pack_ns","pack_cpu_ns","transport_ns","issuer_cpu_ns"):
                    self.assertEqual(out[key], sum(frame[key] for frame in frames))

    def test_pack_bounds_and_failures(self):
        for opts, stage in ((dict(PACK_ROWS=113),"pack_shape"), (dict(op="read"),"pack_shape"),
                            (dict(GROUP=2),"pack_shape"), (dict(BURST=2, STREAM=1),"pack_shape"),
                            (dict(JETTYS=2),"pack_shape"), (dict(SLOTS=32768, STRIDE=1024),"pack_region"),
                            (dict(fault="no_replay"),"content"), (dict(fault="partial"),"partial"),
                            (dict(fault="no_postflight"),"content")):
            with self.subTest(opts=opts):
                proc = self.invoke(**opts)
                self.assertEqual(proc.returncode, 2, proc.stdout)
                self.assertIn("stage="+stage+" ", proc.stderr)


if __name__ == "__main__":
    unittest.main()
