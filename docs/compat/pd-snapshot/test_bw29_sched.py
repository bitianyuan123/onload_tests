import unittest
from collections import Counter
from typing import ClassVar

import bw29_sched as sched


class SchedulerTraceTest(unittest.TestCase):
    header = "# entries-in-buffer/entries-written: 1/1"
    switch = (
        "worker-7 [002] d..2 2.000002: sched_switch: prev_comm=x prev_pid=7 prev_prio=120 "
        "prev_state=R ==> next_comm=y next_pid=8 next_prio=120"
    )
    threads: ClassVar[dict] = {7: "caller", 8: "reader0"}

    @staticmethod
    def wave():
        return (100, 200, 300, 400), {
            "ns": 100,
            "release_ns": 100,
            "cpu_ns": 120,
            "release_cpu_ns": 50,
            "jobs": [(1, 60), (10, 90)],
            "peak": 2,
        }

    def test_switch_between_targets_is_one_event_with_two_states(self):
        self.assertEqual(
            list(sched.fields([self.header, self.switch], self.threads)),
            [(2000002000, "caller", "out", "R@reader0"), (2000002000, "reader0", "in", None)],
        )

    def test_loss_truncation_and_duplicate_header(self):
        for lines in (
            [self.header],
            [self.switch],
            [self.header, self.header, self.switch],
            [self.header.replace("1/1", "1/2"), self.switch],
        ):
            with self.subTest(lines=lines), self.assertRaises(ValueError):
                list(sched.fields(lines, self.threads))
        for field in ("overrun", "commit overrun", "dropped events"):
            counters = {k: int(k == field) for k in ("overrun", "commit overrun", "dropped events")}
            with self.assertRaises(ValueError):
                sched.ts.check_stats("\n".join(f"{key}: {value}" for key, value in counters.items()))

    def test_block_wakeup_run_and_preemption_are_clipped_to_measurement(self):
        events = [
            (90, "reader0", "out", "S"),
            (105, "caller", "out", "S"),
            (110, "reader0", "wake", None),
            (120, "reader1", "out", "R+"),
            (140, "reader0", "in", None),
            (150, "reader1", "in", None),
            (160, "caller", "wake", None),
            (165, "caller", "in", None),
            (170, "caller", "out", "R@reader0"),
            (340, "caller", "in", None),
            (360, "caller", "migrate", None),
        ]
        (row,) = sched.attribute(events, [self.wave()])
        for k, v in {
            "total_ns": 200,
            "read_caller_blocked_ns": 55,
            "read_caller_wake_run_ns": 5,
            "read_reader0_blocked_ns": 10,
            "read_readers_runnable_union_ns": 40,
            "read_caller_blocked_reader_runnable_ns": 40,
            "read_caller_runnable_to_reader_ns": 30,
            "release_caller_runnable_ns": 40,
            "read_reader1_preemptions": 1,
            "read_reader1_preempt_ns": 30,
            "release_caller_migrate": 1,
        }.items():
            self.assertEqual(row[k], v, k)

    def test_wakeup_before_deschedule_not_counted_as_runqueue_delay(self):
        events = [(110, "caller", "wake", None), (115, "caller", "out", "R"), (130, "caller", "in", None)]
        (row,) = sched.attribute(events, [self.wave()])
        self.assertEqual(row["read_caller_wake_without_block"], 1)
        self.assertEqual(row["read_caller_runnable_ns"], 15)
        self.assertEqual(row["read_caller_wake_run_ns"], 0)
        with self.assertRaises(ValueError):
            sched.attribute(events[:2] * 2, [self.wave()])

    def test_missing_wakeup_is_unclassified(self):
        (row,) = sched.attribute([(150, "reader0", "out", "S"), (320, "reader0", "in", None)], [self.wave()])
        self.assertEqual(row["read_reader0_unclassified_ns"], 50)
        self.assertEqual(row["release_reader0_unclassified_ns"], 20)

    def test_nearest_rank_and_common_fields(self):
        rows = [Counter(wave=i, total_ns=i + 1) for i in range(128)]
        report = sched.report(rows, self.threads.values())
        self.assertEqual(report["tail_ids"], [126, 127])
        self.assertEqual(report["p99_ns"], 127)
        self.assertEqual(report["mean_per_wave"]["middle"]["count"], 64)
        self.assertEqual(report["mean_per_wave"]["tail"]["read_caller_runnable_to_reader_ns"], 0)
        self.assertEqual(report["mean_per_wave"]["tail"]["release_reader0_wake_without_block"], 0)
        with self.assertRaises(ValueError):
            sched.report(rows[:32], self.threads.values())


if __name__ == "__main__":
    unittest.main()
