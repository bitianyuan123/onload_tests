"""CPU-only replay checks. Run with HS_BW11_TEST_BIN pointing to a SPARSE_FAKE build."""
import json
import os
import subprocess
import unittest


def permute(index, slots, seed):
    shift = 1 + (slots.bit_length() - 1) // 2
    x = (index + seed) % slots
    x = ((x ^ (x >> shift)) * 0x85EBCA6B) % slots
    x = (((x ^ (x >> shift)) + (seed >> 8)) * 0xC2B2AE35) % slots
    return x ^ (x >> shift)


@unittest.skipUnless(os.getenv("HS_BW11_TEST_BIN"), "SPARSE_FAKE probe required")
class RotatingRead(unittest.TestCase):
    def invoke(self, expected=None, fault="audit_banks", op="read", **options):
        cfg = dict(MEMORY=1, PLAN_BANKS=3, SOURCE_SEED=1337, STRIDE=640, SLOTS=8192,
                   BYTES=584, STEPS=8, ROWS=256, BURST=2, REPLAY=1, REUSE=1, STREAM=1,
                   SCHEDULE_AUDIT=1, DEPTH=256, CHAIN=32, JETTYS=2, ISSUERS=1, TRACE=1,
                   QUEUE_STATS=1, WINDOWS=1)
        cfg.update(options)
        env = {k: v for k, v in os.environ.items() if not k.startswith("HS_")}
        env.update({"HS_"+k: str(v) for k, v in cfg.items()})
        run = subprocess.run([os.environ["HS_BW11_TEST_BIN"], op, fault], env=env,
                             text=True, capture_output=True, timeout=15)
        if expected:
            self.assertNotEqual(run.returncode, 0)
            self.assertIn("stage="+expected+" ", run.stderr)
            self.assertNotIn("SPARSE_RESULT ", run.stdout)
            return
        self.assertEqual(run.returncode, 0, run.stderr)
        lines = run.stdout.splitlines()
        self.assertEqual(lines[-1], "SPARSE_CLOSED")
        def one(label):
            item, = [json.loads(line.partition(" ")[2]) for line in lines if line.startswith(label+" ")]
            return item
        result = one("SPARSE_RESULT")
        self.assertEqual(result["backend"], "cpu_mock")
        for lane in result["sq_timing"]:
            if cfg["STREAM"]:
                marks = lane["retire_ns_wr"]
                self.assertLessEqual(len(marks),16)
                self.assertEqual(marks[-1][1], result["lane_wrs"][lane["sq"]])
                self.assertLessEqual(marks[-1][0], lane["active_ns"])
            else:
                self.assertNotIn("retire_ns_wr",lane)
        self.assertTrue(result["final_verified"])
        self.assertGreater(result["postflight_verify_ns"], 0)
        self.assertEqual(result["verified_steps"], 0)
        self.assertGreater(result["stamp_ns"], 0)
        self.assertEqual(result["refill_posts"], cfg.get("REFILL_POSTS", 0))
        if cfg.get("REFILL_POSTS"):
            self.assertGreater(result["refill_limit_hits"], 0)
            self.assertEqual(result["peak_turn_posts"], cfg["REFILL_POSTS"])
        memory = one("SPARSE_MEMORY")
        self.assertEqual(memory["os_page_bytes"], os.sysconf("SC_PAGE_SIZE"))
        banks = cfg["PLAN_BANKS"]
        repeats = cfg.get("REPEAT_BANK", 0)
        offset = cfg.get("SOURCE_OFFSET", 0)
        self.assertEqual(result["bank_validation_steps"], banks if banks > 1 else 0)
        for record in (result, memory):
            self.assertEqual((record["plan_banks"], record["repeat_bank"], record["source_offset"]),
                             (banks, repeats, offset))
        rows, width = cfg["ROWS"], cfg["BYTES"]
        slots = cfg["SLOTS"]
        burst = cfg["BURST"]
        n = rows * burst
        self.assertEqual(result["wrs"], n * cfg["STEPS"])
        self.assertEqual(result["bytes"], result["wrs"] * width)
        if fault != "audit_banks":
            return
        touched, posted = set(), set()
        for line in lines:
            if not line.startswith("BW11_ROW "):
                continue
            step, dest, source = map(int, line.split()[1:])
            b, pos = divmod(dest, rows * width + 128)
            self.assertLess(b, burst)
            self.assertLess(pos, rows * width)
            self.assertFalse(pos % width)
            logical = b * rows + pos // width
            self.assertNotIn((step, logical), posted)
            posted.add((step, logical))
            bank = 0 if repeats else step % banks
            self.assertEqual(source, permute(bank*n + logical, slots, cfg["SOURCE_SEED"]) * cfg["STRIDE"])
            touched.add(source)
        self.assertEqual(len(posted), result["wrs"])
        self.assertEqual(len(touched), min(slots, n * (1 if repeats else banks)))
        sample = one("BW11_SOURCE")
        addrs = [sample["offset_64k"] + offset + pos for pos in touched]
        def pages(size):
            return len({p for a in addrs for p in range(a//size, (a+width-1)//size+1)})
        expected = dict(plan_rows=n*banks, unique_rows=len(touched), unique_bytes=len(touched)*width,
                        span_bytes=max(addrs)-min(addrs)+width, os_pages=pages(sample["page_bytes"]),
                        kernel_pages=pages(sample["page_bytes"]), line64_count=pages(64),
                        aligned64_rows=sum(a%64 == 0 for a in addrs),
                        cross64k_rows=sum(a//65536 != (a+width-1)//65536 for a in addrs))
        self.assertEqual(sample["footprint"], expected)

    def test_long_stream_does_not_expand_sample_array(self):
        self.invoke(fault="ok", STEPS=8192, ROWS=64)
        self.invoke(expected="HS_STEPS", STREAM=0, STEPS=4097)

    def test_rotation_during_timed_submission(self):
        for stream in (0, 1):
            for mode, width, queues, issuers in ((0, 32, 4, 4), (1, 128, 4, 2), (2, 32, 4, 1)):
                for signal in ("ORDER_GROUP", "CQE_GROUP"):
                    with self.subTest(stream=stream, schedule=mode, signal=signal):
                        self.invoke(STREAM=stream, SCHEDULE=mode, CHAIN=width,
                                    DEPTH=queues * width * (4 if mode == 1 else 2),
                                    ROWS=512, JETTYS=queues, ISSUERS=issuers,
                                    BW8_EXCLUSIVE=int(mode != 0), SOURCE_OFFSET=57, **{signal: 2 if mode else 0})

    def test_cpu_control_and_exact_footprint(self):
        self.invoke(REPEAT_BANK=1)
        self.invoke(SOURCE_OFFSET=57, PLAN_BANKS=1)
        self.invoke(PLAN_BANKS=1, SLOTS=256, STRIDE=584)
        self.invoke(PLAN_BANKS=4, BYTES=1968, STRIDE=2048, SOURCE_SEED=0xffffffff)
        self.invoke(PLAN_BANKS=64, STEPS=65, ROWS=64, SLOTS=8192)

    def test_refill_budget_per_sq(self):
        for stream in (0, 1):
            for posts in (1, 2, 4):
                self.invoke(STREAM=stream, REFILL_POSTS=posts, DEPTH=512, ROWS=512)
        self.invoke(BW8_EXCLUSIVE=1, CQE_GROUP=2, REFILL_POSTS=2, DEPTH=512, ROWS=513)
        self.invoke(BW8_EXCLUSIVE=1, ORDER_GROUP=2, REFILL_POSTS=2, DEPTH=512, ROWS=512)
        for options in (dict(ISSUERS=2), dict(op="write"), dict(CQE_GROUP=2, BW8_EXCLUSIVE=1),
                        dict(SCHEDULE=1, BW8_EXCLUSIVE=1, CQE_GROUP=1, CHAIN=128)):
            self.invoke("refill_shape", REFILL_POSTS=1, **options)

    def test_unusable_windows(self):
        for options, stage in ((dict(PLAN_BANKS=65), "HS_PLAN_BANKS"),
                               (dict(PLAN_BANKS=1, REPEAT_BANK=1), "repeat_bank"),
                               (dict(PLAN_BANKS=9), "bank_window"), (dict(SLOTS=1024), "bank_window"),
                               (dict(SOURCE_OFFSET=64), "HS_SOURCE_OFFSET"),
                               (dict(STRIDE=1024, SLOTS=32768, SOURCE_OFFSET=1), "working_set"),
                               (dict(SOURCE_SEED=0), "bank_shape"), (dict(SOURCE_ORDER=2), "bank_shape"),
                               (dict(BW8_EXCLUSIVE=1, WQE_REPLAY=1), "bank_shape"),
                               (dict(op="write"), "bank_shape"), (dict(SPLIT=1), "bank_shape")):
            with self.subTest(options=options):
                self.invoke(stage, **options)

    def test_intermediate_bank_and_completion_failures(self):
        for fault, stage in (("no_bank", "content"), ("no_postflight", "content"),
                             ("no_replay", "content"), ("partial", "partial"),
                             ("old_replay", "completion"), ("guard", "guard")):
            with self.subTest(fault=fault):
                self.invoke(stage, fault=fault)


if __name__ == "__main__":
    unittest.main()
