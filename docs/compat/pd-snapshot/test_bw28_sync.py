import json
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest import TestCase

import bw27_target
import bw28_sync as sync


EVENTS = """BEGIN 100
SYNC 101 149 21 2 3 128 -11 12345678 10

	1234 syscall+25 (/x)
	2000 app_foo+7 (/real/secret.so)

DONE
SYNC 151 175 22 4 4 129 0 12345678 0
	2234 notify+4 (/tmp/private.so)
DONE
END 200
@seen[21, 0]: 5
@seen[22, 1]: 2
@taken[21]: 1
@taken[22]: 1
@done[21]: 1
@done[22]: 1
"""


class SyncStack(TestCase):
    def sample(self, text=EVENTS, end=200):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "syncstack").write_text(text)
            (root / "placement.private").write_text(json.dumps({21: dict(worker=7, pin_hint="reader")}))
            (root / "symbols.private").write_text("{}")
            phases = SimpleNamespace(at=lambda t: "read" if t < 130 else "release")
            return dict(begin_ns=100, end_ns=end, **sync.attribute(root, phases, 100, end))

    def test_capture_links_operations(self):
        result = self.sample()
        sync.verify(result)
        self.assertEqual(result["full_entries"], 7)
        read = result["phases"]["read"]
        self.assertEqual(
            [read[x] for x in ("wait_eagain", "switched_cpu", "cross_phase", "offcpu_ns")], [1, 1, 1, 10]
        )
        self.assertEqual(result["phases"]["release"]["wake_zero"], 1)
        self.assertEqual(result["threads"][0]["worker"], 7)
        self.assertEqual(result["threads"][1]["pin_hint"], "unknown")
        first, last = result["top"]
        self.assertEqual(first["caller"], "app_foo+7")
        self.assertEqual(first["words"], last["words"])
        self.assertNotIn("/real/", json.dumps(result))
        self.assertNotIn("12345678", json.dumps(result))
        self.assertEqual(result["offcpu_top"], [first])

    def test_clip_keeps_denominator_separate(self):
        result = self.sample(end=150)
        sync.verify(result)
        self.assertEqual(result["samples"], 1)
        self.assertEqual(result["full_returned"], 2)
        self.assertEqual(result["full_entries"], 7)
        self.assertNotIn("release", result["phases"])

    def test_malformed_or_incomplete(self):
        for text in (
            EVENTS.replace("@done[21]: 1", "@done[21]: 2"),
            EVENTS.replace("END 200", "DONE\nEND 200"),
            EVENTS.replace("101 149", "149 101"),
            EVENTS.replace("12345678 10", "12345678 90"),
            EVENTS.replace("@seen[22, 1]: 2", "@seen[22, 0]: 2"),
            EVENTS.replace("BEGIN 100", "BEGIN 200"),
            EVENTS.replace("@seen[22, 1]: 2", "@seen[22, 1]: 0"),
        ):
            with self.subTest(text=text), self.assertRaises(ValueError):
                self.sample(text)
        with self.assertRaisesRegex(ValueError, "sample_cap"):
            sync.verify(self.sample(EVENTS + "@capped[21]: 1\n"))

    def test_stack_validation(self):
        stack = "1234 syscall+25 (/x)\n2000 destructor+0 (/y)"
        self.assertEqual(sync.caller(sync.symbols.frames(stack, {"8192-1": "real_caller"})), "real_caller")
        self.assertIsNone(sync.caller(sync.symbols.frames(stack, {})))
        stack = "1234 syscall+25 (/x)\n0 0 ([unknown])\n2000 misleading+7 (/y)"
        self.assertIsNone(sync.caller(sync.symbols.frames(stack, {})))
        self.assertIsNone(sync.caller(("pthread_cond_signal+9", "sem_trywait", "__lll_lock_wake_private")))
        for op, ret, label in (
            (0, -110, "wait_timeout"),
            (9, -11, "wait_eagain"),
            (138, 0, "wake_zero"),
            (1, 2, "wake_positive"),
            (129, -1, "wake_error"),
        ):
            self.assertEqual(sync.outcome(op, ret), label)

    def test_crop_and_edges_do_not_invent_rates(self):
        phases = SimpleNamespace(spans=[(0, 10), (11, 20), (21, 30)])
        raw = sync.workload_units(phases, 2, 22, 22, 6)
        self.assertEqual((raw["complete"], raw["partial"], raw["approx_entries_per_wave"]), (1, 2, 6))
        self.assertIsNone(sync.workload_units(phases, 2, 22, 28, 6)["approx_entries_per_wave"])
        self.assertIsNone(
            sync.workload_units(SimpleNamespace(steps=[dict(start_ns=1, end_ns=2)]), 1, 3, 3, 1)[
                "approx_entries_per_wave"
            ]
        )

    def test_real_workload_coverage(self):
        detail = self.sample()
        target = dict(kind="syncstack", sensor_ns=100, phase_ns={"onload": 40}, detail=detail)
        self.assertFalse(bw27_target.match(target, "read"))
        detail["phases"]["onload"] = dict(samples=20, resolved=13)
        self.assertFalse(bw27_target.match(target, "read"))
        detail["phases"]["onload"]["resolved"] = 14
        self.assertTrue(bw27_target.match(target, "read"))
        detail["full_capped"] = 1
        self.assertFalse(bw27_target.match(target, "read"))
