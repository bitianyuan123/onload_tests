from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

import bw25_system
import bw27_evidence as evidence
import bw27_target
from bw27_runtime import LocalUntilBarrier, signal_step
from bw27_wait import attribute, parse
from bw23_review import unobserved


class EvidenceTests(unittest.TestCase):
    def test_equal_work_rejects_different_actual_misses(self):
        from dataclasses import asdict
        from bw20_runtime import cases, trace
        from bw26_shape import logical_step, lengths

        docs = []
        for c in cases("equalrows"):
            if c.mode != "remote":
                continue
            b = c.batch
            selected = trace(c)
            last, _ = logical_step(next(selected), None, c.context)
            _, pairs = logical_step(next(selected), last, c.context)
            self.assertEqual(lengths(len(pairs)), [4096] * 16)
            docs.append(
                dict(
                    case=asdict(c),
                    settings={},
                    cpu_placement={},
                    builds={},
                    budget={},
                    runtime_sha="r",
                    source_sha="s",
                    device="d",
                    info={"native": {"bytes": (b * 1024 + 127 * 65536) * 656}},
                    samples=[{"misses_by_request": [65536 // b if i else 1024] * b} for i in range(128)],
                )
            )
        self.assertEqual(evidence.equal_work(docs)["steady_bytes"], 42991616)
        docs[-1]["samples"][8]["misses_by_request"][0] -= 1
        self.assertRaises(ValueError, evidence.equal_work, docs)
        docs[-1]["samples"][8]["misses_by_request"][0] += 1
        docs[-1]["cpu_placement"] = {"allowed": [0]}
        self.assertRaises(ValueError, evidence.equal_work, docs)

    def test_zero_diagnostic_flags_in_environment(self):
        for value in ["0", 0]:
            self.assertFalse(evidence.enabled({"flag": value}, "flag"))
        self.assertFalse(evidence.enabled({}, "flag"))
        self.assertTrue(evidence.enabled({"flag": "1"}, "flag"))

    def test_trigger_and_wrong_step(self):
        with tempfile.TemporaryDirectory() as root:
            signal_step(root, 121)
            self.assertGreater(bw25_system.wait_for_step(Path(root), None, 121, 2), 0)
            with self.assertRaisesRegex(ValueError, "wrong_step"):
                bw25_system.wait_for_step(Path(root), None, 120, 2)

    def test_score_isolation(self):
        for setting, value in [
            ("HISPARSE_INDEX_TIMING", "row"),
            ("HISPARSE_READ_TIMELINE", 1),
            ("HISPARSE_BW23_DIAGNOSTIC", 3),
            ("HISPARSE_SEAL_TIMING", 1),
        ]:
            with self.assertRaisesRegex(RuntimeError, "diagnostics"):
                unobserved({"settings": {setting: value}})

    def test_retention_does_not_publish_before_barrier(self):
        target = Mock(depth=4, pending=0)
        t = LocalUntilBarrier(target, 2, 128)
        item = (SimpleNamespace(complete=True, size=64), "a", None)
        t.submit(*item)
        t.poll()
        target.submit_many.assert_not_called()
        self.assertRaises(ValueError, t.verify)
        t.submit(*item)
        self.assertRaises(BufferError, t.submit, *item)
        t.drain_store(object())
        self.assertEqual(t.verify(), dict(pages=2, peak_payload_bytes=128, flushed=2))
        self.assertEqual(target.submit_many.call_count, 2)
        t.close()
        self.assertEqual(target.submit_many.call_count, 2)

    def test_before_close_failure_is_not_success(self):
        target = Mock(depth=4, pending=0)
        target.submit_many.side_effect = RuntimeError("no ack")
        t = LocalUntilBarrier(target, 1, 64)
        t.submit(SimpleNamespace(complete=True, size=64), "a", None)
        self.assertRaises(RuntimeError, t.drain)
        self.assertRaises(ValueError, t.verify)

    def test_long_wait_join(self):
        raw = "BEGIN 5\nWAIT 10 110 80 2 0 9999943 92347\n   syscall+25\n   0\n   wait_future+0x123\nDONE\nEND 111 1 1 1\n"
        with tempfile.TemporaryDirectory() as root:
            p = Path(root) / "t"
            p.write_text(raw)
            data = attribute(p, SimpleNamespace(at=lambda t: "drain_seal"), 5, 111, {92347})
            self.assertEqual(data["longest"][0]["last_waker"], "writer")
            self.assertNotIn("9999943", str(data))
            self.assertNotIn("92347", str(data))
            self.assertEqual(data["caller_resolved"], 1)
            self.assertEqual(attribute(p, None, 5, 100, {})["completed_in_window"], 0)
        self.assertRaises(ValueError, parse, raw.replace("111 1 1 1", "111 2 2 2"))

    def test_stage_denominators(self):
        sample = dict(wall_ns=100, cpu_ns=24, process_cpu_ns=220, misses=4, gpu_onload_ns=24)
        for stage in evidence.STAGES:
            sample[stage + "_ns"] = 25
            sample[stage + "_thread_cpu_ns"] = 6
            sample[stage + "_process_cpu_ns"] = 55
        summary = evidence.summarize([sample, sample], 656)
        self.assertEqual(summary["process_cores"], 2.2)
        self.assertEqual(summary["caller_nonrunning_ns"], 152)
        sample["process_cpu_ns"] += 1
        self.assertRaises(ValueError, evidence.summarize, [sample], 656)

    def test_overlap_and_loss(self):
        steps = [dict(step_start_mono=100, wall_ns=100, misses=20)]
        r = dict(
            window=1,
            rows=10,
            issue_start_ns=100,
            issue_end_ns=105,
            reader_start_ns=106,
            reader_end_ns=116,
            result_start_ns=107,
            result_end_ns=117,
            submit_start_ns=118,
            submit_end_ns=125,
            close_start_ns=146,
            close_end_ns=198,
            lease_start_ns=194,
            lease_end_ns=196,
        )
        d = dict(seen=2, dropped=0, clock="perf_counter_ns", records=[r, dict(r, window=2)])
        out = evidence.windows(d, steps)[1]
        self.assertEqual(out["mean_readers_while_active"], 2)
        self.assertEqual(out["submissions_before_first_close"], 2)
        self.assertIsNone(out["native_cpu_ns"])
        self.assertIsNone(out["event_wait_ns"])
        self.assertRaises(ValueError, evidence.windows, dict(d, dropped=1), steps)
        self.assertRaises(ValueError, evidence.windows, d, [dict(steps[0], wall_ns=35)])

    def test_write_ledger(self):
        g = dict(
            group=1,
            pages=2,
            bytes=64 * 2 * 656,
            worker_tid=76666,
            submitted_ns=1,
            worker_start_ns=2,
            worker_end_ns=9,
            result_start_ns=4,
            result_end_ns=10,
            installed_ns=11,
            reason="drain",
            worker_cpu_ns=2,
            result_cpu_ns=1,
            install_cpu_ns=1,
        )
        d = dict(groups=[g], waits=[], dropped=0, pending_pages=0)
        result = evidence.timeline(d, 2, 656)
        self.assertEqual(result["elapsed_ns"], 10)
        self.assertNotIn("76666", str(result))
        self.assertRaises(ValueError, evidence.timeline, d, 3, 656)
        self.assertRaises(ValueError, evidence.timeline, dict(d, pending_pages=2), 2, 656)

    def test_scatter_waits_have_different_boundaries(self):
        for phase, mode in (("write", "local"), ("finish", "pinned"), ("onload", "read")):
            case = dict(kind="stat", phase_ns={phase: 50}, sensor_ns=100, detail={})
            self.assertTrue(bw27_target.match(case, mode))
            self.assertFalse(bw27_target.match(case, "exit"))

    def test_no_cross_phase_promotion(self):
        rows = [
            dict(kind=k, phase_ns={"onload": 1000}, sensor_ns=1000, detail={})
            for k in ("waitstack", "ftrace")
        ]
        doc = dict(
            scope="runtime",
            case=44,
            shape={"mode": "remote"},
            identity="id",
            status="pass",
            gaps=[],
            observations=[dict(records=rows, source="verified_directory")],
        )
        self.assertEqual(bw27_target.review(doc, "exit")["coverage"], "gap")
        rows[0].update(
            phase_ns={"drain_seal": 999},
            detail=dict(longest=[dict(phase="drain_seal", offcpu_us=1, stack=["syscall+22"])]),
        )
        self.assertFalse(bw27_target.match(rows[0], "exit"))
        rows[0]["detail"]["longest"][0]["stack"].append("queue_wait")
        self.assertTrue(bw27_target.match(rows[0], "exit"))


if __name__ == "__main__":
    unittest.main()
