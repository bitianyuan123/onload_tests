"""Use the pinned Lab comparison code via PYTHONPATH=$LAB/scripts."""

import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import native_read_compare as compare

from summarize import summarize


class Report(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.order = ["worker-1.json", "client-1.json"]
        (self.directory / "order.json").write_text(json.dumps(self.order))
        sample = {
            "step": 1,
            "misses": 1,
            "selected_bytes": 584,
            "sha256": "ok",
            "append_rows": 0,
            "warmup": False,
            "plan_export_ns": 2,
            "gather_host_ns": 5,
            "fence_ns": 1,
            "gather_ns": 6,
            "ready_ns": 8,
            "mirror_ns": 1,
            "total_ns": 9,
            "process_cpu_ns": 7,
        }
        self.run_data = dict.fromkeys(compare.CONDITIONS, 0)
        self.run_data.update(
            scope="adapter-replay",
            mode="worker",
            status="pass",
            check="strict",
            steps=2,
            warmup=1,
            samples=[dict(sample, warmup=True), dict(sample, step=2)],
            after_warmup={"transfer": {}, "native": {"wrs": 4, "completed": 4}},
            after={"transfer": {}, "native": {"wrs": 6, "completed": 6}},
            prefill_ns=1,
            close_ns=2,
        )
        (self.directory / self.order[0]).write_text(json.dumps(self.run_data))
        self.run_data["mode"] = "client"

    def collect(self):
        (self.directory / self.order[1]).write_text(json.dumps(self.run_data))
        return list(summarize(self.directory, compare))

    def test_excludes_warmup(self):
        left, right = self.collect()
        self.assertEqual(left["n"], 1)
        self.assertEqual(left["selected_bytes"], 584)
        self.assertEqual(right["gather_share"], 5 / 8)
        self.assertEqual(right["native_delta"]["completed"], 2)
        self.assertEqual(right["latency"]["total_ns"]["p95_ns"], 9)

    def test_output_mismatch(self):
        self.run_data["samples"][-1]["sha256"] = "bad"
        with self.assertRaisesRegex(ValueError, "incompatible"):
            self.collect()

    def test_timings(self):
        self.run_data["samples"][-1]["ready_ns"] += 1
        with self.assertRaisesRegex(ValueError, "timing"):
            self.collect()

    def test_completion(self):
        self.run_data["after"]["native"]["completed"] -= 1
        with self.assertRaisesRegex(ValueError, "incomplete READ"):
            self.collect()

    def test_reset(self):
        self.run_data["after"]["native"]["wrs"] = 1
        with self.assertRaisesRegex(ValueError, "counter reset"):
            self.collect()


if __name__ == "__main__":
    unittest.main()
