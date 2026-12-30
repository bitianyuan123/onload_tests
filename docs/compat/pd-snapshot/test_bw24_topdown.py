import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import bw24_topdown as td
import bw17_trace
from test_bw24_accept import trial


class Correlation(unittest.TestCase):
    def setUp(self):
        self.ledger = dict(pid=4, diag_io_only=1, shape={}, samples=[{"calls": [{}]}])
        self.window = dict(start_ns=0, end_ns=1200)
        self.trace = dict(pid=4, shape={}, io_only=1, clock="CLOCK_MONOTONIC", turns=2,
                          spans=[[100, 200, 300, 400], [500, 700, 700, 800]])
        self.phases = td.Phases(self.trace, self.ledger, self.window)

    def test_tracefs_budget(self):
        self.assertEqual(bw17_trace.buffer_kib(4, 4096), 4096)
        self.assertLessEqual(bw17_trace.buffer_kib(384, 4096) * 384, 512 * 1024)
        with self.assertRaises(ValueError):
            bw17_trace.buffer_kib(4, 0)

    def test_phase_boundaries(self):
        self.assertEqual([self.phases.at(t) for t in (0, 100, 199, 200, 300, 400, 700, 800)],
                         ["outside", "read", "read", "verify_and_bookkeeping", "release", "outside", "release", "outside"])
        self.assertEqual(self.phases.duration(150, 740), {"outside": 100, "read": 250,
                                                          "verify_and_bookkeeping": 100, "release": 140})
        self.trace["spans"][1][0] = 350
        with self.assertRaisesRegex(RuntimeError, "overlapping"):
            td.Phases(self.trace, self.ledger, self.window)

    def test_anonymous_hotspots(self):
        reads = ["0.000000100: cycles:u: aa1234567 Plan+0x20 (/path/lib.so)",
                 "0.000000700: cycles:u: aa1234568 Free+0x10 (/path/lib.so)",
                 "0.000000120: cycles:u: aa1234568 [unknown] (/path/lib.so)"]
        v = td.by_phase(reads, self.phases, 0, 1200)
        self.assertEqual(v["phases"]["read"]["unresolved"], 1)
        self.assertEqual(v["phases"]["release"]["instructions"][0][0], ("lib.so", "Free", "0x10"))
        self.assertNotRegex(json.dumps(v), "aa123|/path")
        data = ["0.000000110: 0000fefff100", "0.000000120: 0xfefff200", "0.000000130: 0"]
        summary = td.footprint(data, self.phases, 0, 1200, 64, 4096)
        self.assertEqual(summary["phases"]["read"]["distinct_lines"], 2)
        self.assertEqual(summary["phases"]["read"]["distinct_pages"], 1)
        self.assertEqual(summary["zero_addresses"], 1)
        self.assertNotIn("fefff", json.dumps(summary))

    def test_tail_same_windows(self):
        with TemporaryDirectory() as temp:
            path = Path(temp)/"case"
            path.write_text(json.dumps(trial("A")))
            result = td.work(path)
            self.assertEqual(result["at_or_above_p99"]["n"], 2)
            self.assertEqual(result["excess_us"]["total_us"], 0)
