from unittest import TestCase
from unittest.mock import patch

from bw29_bpf import symbols
from bw29_bpf_report import audit


class AttributionTests(TestCase):
    def setUp(self):
        self.raw = """LEDGER 16 123456 150000
@phase: 2
@start: 100
@stop: 300
@entries[2020, 28, 129]: 31
@entries[3030, 28, 129]: 32
@entries[2020, 16, 129]: 16
@entries[1010, 5, 0]: 2
@entries[3030, 8, 393]: 1
@completed[2020, 28, 129, 0]: 31
@completed[3030, 28, 129, 0]: 32
@completed[2020, 16, 129, 0]: 16
@completed[1010, 5, 0, -11]: 1
@completed[1010, 5, 0, 0]: 1
@wall[2020, 28, 129, 0]: 4000
@wall[3030, 28, 129, 0]: 4000
@wall[2020, 16, 129, 0]: 4000
@wall[1010, 5, 0, -11]: 150
@wall[1010, 5, 0, 0]: 900
@away[2020, 28, 129, 0]: 0
@away[3030, 28, 129, 0]: 0
@away[2020, 16, 129, 0]: 0
@away[1010, 5, 0, -11]: 0
@away[1010, 5, 0, 0]: 600
@switched[1010, 5, 0, 0]: 1
"""
        for name in ("calls", "returns"):
            self.raw += "".join(f"@{name}[1010, {i}]: 32\n" for i in range(1, 6))
            for t in (2020, 3030):
                self.raw += "".join(f"@{name}[{t}, {i}]: 16\n" for i in (6, 7))

    def test_link_and_count(self):
        r = audit(self.raw, 16, "00")
        self.assertEqual(r["counts"]["wake_zero"], 79)
        self.assertEqual(r["counts"]["censored"], 1)
        self.assertEqual(r["ns_per_wave"]["result_release_off"], 37.5)
        self.assertEqual(r["per_wave"]["reader_mutex_zero"], 63 / 16)
        self.assertEqual(r["per_wave"]["once_zero"], 1)
        self.assertEqual(r["counts"]["eagain"], 1)
        self.assertEqual({row["thread"] for row in r["rows"]}, {"caller", "reader_0", "reader_1"})

    def test_missing_probe_or_bad_timing(self):
        for x, y in (
            ("@calls[1010, 1]: 32", "@calls[1010, 1]: 0"),
            (" 600", " 920"),
            (" 150\n", " 150\n@wall[1010, 5, 0, -11]: 150\n"),
            ("@phase: 2", "@phase: 1"),
            ("@entries[3030, 8, 393]: 1", "@entries[3030, 8, 393]: 2"),
            ("@returns[1010, 4]: 32", "@returns[1010, 4]: 31"),
            ("LEDGER", "WARNING: File exists\nLEDGER"),
            ("@entries[2020, 28, 129]: 31", "@entries[2020, 28, 129]: 30"),
        ):
            with self.subTest(x=x), self.assertRaises(RuntimeError):
                audit(self.raw.replace(x, y), 16, "00")

    def test_right_censored_reader_release(self):
        audit(self.raw.replace("@returns[2020, 7]: 16", "@returns[2020, 7]: 15"), 16, "00")
        with self.assertRaises(RuntimeError):
            audit(self.raw.replace("@returns[2020, 7]: 16", "@returns[2020, 7]: 14"), 16, "00")

    def test_missing_symbol(self):
        with patch("bw29_bpf.subprocess.check_output", return_value="0001 T RowTicket::Wait()\n"):
            with self.assertRaises(RuntimeError):
                symbols("dummy", False)
