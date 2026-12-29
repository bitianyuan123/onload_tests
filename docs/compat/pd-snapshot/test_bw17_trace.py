"""Synthetic scheduler traces only. Never mount, read or configure tracefs in these tests."""
import json
import unittest

import bw17_trace as tr


def lines(*events):
    return [f"# entries-in-buffer/entries-written: {len(events)}/{len(events)}   #P:4", *events]


def event(t, text, tid=11, flags="d..2."):
    return f"     private-name-{tid} ( 1000) [002] {flags} 42.{t:06d}: {text}"


def switch(t, before, after, why="S"):
    return event(t, f"sched_switch: prev_comm=a prev_pid={before} prev_prio=120 prev_state={why} "
                    f"==> next_comm=b next_pid={after} next_prio=120", before)


class Trace(unittest.TestCase):
    def test_schedule(self):
        events = lines(switch(1,11,22),
                       event(2,"sched_wakeup: comm=x pid=11 prio=120 target_cpu=1", 302),
                       event(3,"sched_migrate_task: comm=x pid=11 orig_cpu=1 dest_cpu=0"),
                       switch(6,22,11,"R+"),
                       event(7,"mm_compaction_begin: zone_start=0x100 free_pfn=0x234"),
                       event(8,"mm_vmscan_direct_reclaim_begin: order=0",flags=""),
                       switch(14,11,22))
        report = tr.summarize(events,[11,22],tr.filters([11,22],True))
        a,b = report["threads"]
        self.assertEqual(report["entries"],7)
        self.assertEqual(a["events"]["mm_compaction_begin"],1)
        self.assertEqual(a["events"]["mm_vmscan_direct_reclaim_begin"],1)
        self.assertEqual(a["events"]["migrate"],1)
        self.assertEqual(a["wake_to_run"]["max_ns"],4000)
        self.assertEqual(a["offcpu"]["p50_ns"],5000)
        self.assertIsNone(a["wake_to_run"]["p99_ns"])
        self.assertEqual(b["runnable_to_run"]["max_ns"],8000)
        self.assertEqual(b["events"]["unpaired_in"],1)
        self.assertTrue(a["outstanding"])
        self.assertFalse(b["outstanding"])
        for text in ("private-name","zone_start","0x100","pid="):
            self.assertNotIn(text,json.dumps(report))

    def test_losses_and_mix(self):
        for data in ([], ["# entries-in-buffer/entries-written: 0/1"],
                     lines(switch(2,11,22))[:1], lines("CPU:1 [LOST 1 EVENTS]"),
                     lines(switch(2,30,40)), lines(switch(2,11,22),switch(1,22,11)),
                     lines(switch(2,11,22),switch(3,11,22)),
                     lines(event(1,"mm_compaction_begin: zone_start=0x100",99)),
                     lines(event(1,"sched_wakeup: pid=99")),
                     lines(event(1,"sched_wakeup: pid=11 pid=11"))):
            with self.subTest(data=data), self.assertRaises(ValueError):
                tr.summarize(data,[11],tr.filters([11],True))
        stats = "overrun:     0\ncommit overrun: 0\ndropped events: 0\n"
        tr.check_stats(stats)
        for bad in (stats.splitlines()[0],stats.replace("0","1")):
            with self.assertRaises(ValueError):
                tr.check_stats(bad)

    def test_args_and_filters(self):
        f = tr.filters([11,22],False)
        self.assertEqual(len(f),3)
        self.assertIn("prev_pid == 11",f["sched/sched_switch"])
        self.assertIn("next_pid == 22",f["sched/sched_switch"])
        self.assertEqual(f["sched/sched_wakeup"],"pid == 11 || pid == 22")
        self.assertEqual(tr.filters([11],True)["compaction/mm_compaction_begin"],"common_pid == 11")
        for tids,duration in (([11,11],1),([],1),([22],10),([0],1),([22],float("nan"))):
            with self.assertRaises(ValueError):
                tr.validate(tids,duration)
