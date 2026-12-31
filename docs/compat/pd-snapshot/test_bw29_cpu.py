import unittest
from unittest.mock import patch

import bw29_cpu as replay
import bw29_pairs as paired
import bw29_perf as perf
import bw29_placement as placement
import bw29_tail as tail


class ReplayTests(unittest.TestCase):
    def test_wall_is_union_and_excludes_verification(self):
        data = dict(
            sdk=dict(read_index_async_calls=2, read_index_async_retired=2, read_index_async_owner=2),
            calls=[dict(cpu_ns=40, verify_ns=500)] * 2,
            waves=[dict(jobs=[(10, 70), (30, 80)], ns=100, release_ns=20, cpu_ns=110, release_cpu_ns=15)],
        )
        values = dict(zip(replay.FIELDS, replay.phase(data), strict=True))
        self.assertEqual((values["wall"], values["process"], values["verify"]), (120, 125, 1000))
        self.assertEqual(
            (values["start"], values["service"], values["collect"], values["overlap"]), (10, 70, 20, 40)
        )
        with self.assertRaises(RuntimeError):
            replay.phase(data, 0)
        data["sdk"]["read_index_async_retired"] = 1
        with self.assertRaises(RuntimeError):
            replay.phase(data)

    def test_quantiles_and_slow_waves(self):
        rows = [tuple([n * 1000] * len(replay.FIELDS)) for n in range(1, 1025)]
        result = replay.summarize(rows)
        self.assertEqual((result["p50"], result["p99"], result["slow_count"]), (512.5, 1014, 11))
        self.assertEqual(result["slow"]["worker_cpu"], 1019)

    def test_mirrored_order(self):
        self.assertEqual([j for _, j, _ in paired.order(paired.CASES["stats"], 4)], [0, 1, 1, 0, 0, 1, 1, 0])

    def test_placement_restored_and_disjoint(self):
        masks = {0: {3, 7, 31}, 111: {3}, 112: {31}}

        def apply(tid, mask):
            masks[tid] = mask

        with (
            patch.object(placement, "readers", return_value=[111, 112]),
            patch.object(placement.os, "sched_setaffinity", side_effect=apply),
            patch.object(placement.os, "sched_getaffinity", side_effect=masks.get),
        ):
            with self.assertRaisesRegex(RuntimeError, "shares"):
                with placement.placed(3, [3, 31]):
                    self.fail()
            with self.assertRaisesRegex(RuntimeError, "test"):
                with placement.placed(7, [3, 31]):
                    self.assertEqual(masks[0], {7})
                    raise RuntimeError("test")
            self.assertEqual(masks[0], {3, 7, 31})
            with self.assertRaisesRegex(RuntimeError, "mismatch"):
                with placement.placed(7, [3, 31]):
                    masks[111] = {3, 31}
            self.assertEqual(masks[0], {3, 7, 31})

    def test_perf_requires_full_coverage(self):
        lines = ["worker-42;3.5;msec;task-clock;20;100.00", "ds-row-reader-58;2.5;msec;task-clock;20;99.99"]
        result = perf.counters(lines, [42, 58], 5)
        self.assertEqual(result["readers"]["task_us"], 500)
        for data in (lines[:1], lines * 2, [lines[0], lines[1].replace("99.99", "50.20")]):
            with self.assertRaises(RuntimeError):
                perf.counters(data, [42, 58], 5)

    def test_period_weight_and_private_paths(self):
        data = [
            "python3 42 100 0a fun (/x/python3+0xaa)",
            "ds-row-reader 58 100 0b native::MaskedJoined() (/private/rows_memory.so+0x1)",
            "ds-row-reader 58 300 0c [unknown] (/usr/lib/libc.so.6+0x3)",
        ]
        output = perf.samples(data, [42, 58])
        self.assertEqual(output["readers"]["pct"]["mask"], 25)
        self.assertNotIn("private", str(output))
        with self.assertRaises(RuntimeError):
            perf.samples(data[:1], [42, 58])


class TailTests(unittest.TestCase):
    def test_scheduling_overlap_only_counted_once(self):
        row = {"total_ns": 180, "read_ns": 120, "release_ns": 60, "read_cpu_ns": 80, "release_cpu_ns": 40}
        for phase in ("read", "release"):
            for key, v in dict(
                blocked=20, blocked_reader_runnable=12, runnable=4, preempt=0, wake_run=8
            ).items():
                row[f"{phase}_caller_{key}_ns"] = v
        self.assertEqual(tail.interval(row), (180, 120, 60, 24, 24, 120))
        row["read_caller_blocked_reader_runnable_ns"] = 30
        with self.assertRaises(RuntimeError):
            tail.interval(row)


class FieldTests(unittest.TestCase):
    def test_profile_and_claim_must_match(self):
        import bw24_accept
        from test_bw24_accept import trial
        from bw23_review import inspect_sdk

        _, detail = inspect_sdk(trial("B"), True)
        detail["profile_label"] = "parallel+mask+stats"
        detail["settings"].update(SPARSE_MASK=1, DIRECT_STATS=1)
        bw24_accept.check_profile(detail, "parallel+mask+stats")
        detail["settings"]["SPARSE_MASK"] = 0
        with self.assertRaisesRegex(RuntimeError, "effective configuration"):
            bw24_accept.check_profile(detail, "parallel+mask+stats")
