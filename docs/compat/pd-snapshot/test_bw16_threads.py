import os
from pathlib import Path
import unittest
from unittest.mock import patch

import profile_threads as threads


class Profile(unittest.TestCase):
    def test_affinity(self):
        snap = threads.snapshot(Path("/proc") / str(os.getpid()))
        sample = threads.report(snap, snap, 1)
        self.assertTrue(sample["threads"][0]["affinity_begin"])
        self.assertEqual(sample["threads"][0]["runqueue_ns"], 0)

    def test_intervals(self):
        one = {(1, "start"): dict(comm="thread", cpu=0, runtime_ns=1)}
        two = {(1, "start"): dict(comm="thread", cpu=1, runtime_ns=22)}
        restarted = {(1, "later"): two[1, "start"]}
        with patch.object(threads, "snapshot", side_effect=[one, two, restarted]), \
             patch.object(threads.time, "monotonic_ns", side_effect=[0, 1, 51, 52, 53, 99, 100]), \
             patch.object(threads.time, "sleep"):
            samples = threads.intervals(Path("1"), 1, 50)
            first = next(samples)
            self.assertEqual((first["end_ns"], first["threads"][0]["runtime_ns"]), (52,21))
            with self.assertRaises(SystemExit):
                next(samples)
