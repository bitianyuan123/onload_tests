import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from onload_tests import two_host


class TestPortCounters(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.first = Path(directory.name, "port0")
        self.second = Path(directory.name, "port1")
        self.first.write_text("100\n")
        self.second.write_text("200\n")

    def bench(self, *options):
        argv = [
            "two_host", "--backend", "fixture", "--phase", "bench", "--source", "host",
            "--device", "cpu", "--run-id", "port-samples", "--rows", "4", "--pages", "2",
            "--width", "1", "--topk", "2", "--iterations", "2", "--warmup", "1", *options,
        ]
        output = io.StringIO()
        with patch("sys.argv", argv), contextlib.redirect_stdout(output):
            two_host.main()
        return json.loads(output.getvalue())["bench"]

    def test_two_ports_exclude_warmup_and_share_wall_interval(self):
        gather = two_host.gather_rows

        def gather_and_count(*args, **kwargs):
            for path, ticks in ((self.first, 2), (self.second, 5)):
                path.write_text(str(int(path.read_text()) + ticks))
            return gather(*args, **kwargs)

        with patch.object(two_host, "gather_rows", side_effect=gather_and_count):
            bench = self.bench(
                "--traffic-counter", str(self.first), "--traffic-counter", str(self.second),
                "--counter-unit-bytes", "4", "--min-traffic-bytes", "16",
            )
        self.assertEqual(bench["port_counters"], [
            dict(path=str(self.first), start=102, end=106, unit_bytes=4, bytes=16),
            dict(path=str(self.second), start=205, end=215, unit_bytes=4, bytes=40),
        ])
        self.assertIsNone(bench["traffic_counter"])
        self.assertIsNone(bench["observed_counter_bytes"])
        self.assertGreater(bench["measured_wall_ns"], bench["verification_ns"])
        self.assertGreater(bench["verification_ns"], 0)
        self.assertGreater(bench["useful_MiB_per_s"], bench["wall_useful_MiB_per_s"])
        self.assertAlmostEqual(
            bench["wall_useful_MiB_per_s"] * bench["measured_wall_ns"] * 2**20 / 1e9,
            bench["requested_row_bytes"],
        )

    def test_single_counter_retains_scalar_output(self):
        bench = self.bench("--traffic-counter", str(self.first))
        self.assertEqual(bench["traffic_counter"], str(self.first))
        self.assertEqual(bench["observed_counter_bytes"], 0)
        self.assertEqual(bench["port_counters"][0]["unit_bytes"], 1)

    def test_each_port_must_reach_minimum(self):
        before = two_host.read_port_counters((self.first, self.second))
        self.first.write_text("200")
        after = two_host.read_port_counters((self.first, self.second))
        with self.assertRaisesRegex(AssertionError, "port1 advanced by 0"):
            two_host.port_counter_deltas(before, after, unit_bytes=4, min_bytes=1)

    def test_counter_alias_is_rejected(self):
        alias = self.first.with_name("alias")
        os.link(self.first, alias)
        for path in (self.first, alias):
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, "duplicate"):
                two_host.read_port_counters((self.first, path))

    def test_counter_reset_replacement_and_invalid_snapshot(self):
        before = two_host.read_port_counters((self.first,))
        self.first.write_text("99")
        with self.assertRaisesRegex(ValueError, "backwards"):
            two_host.port_counter_deltas(
                before, two_host.read_port_counters((self.first,)), unit_bytes=1, min_bytes=0
            )
        self.second.replace(self.first)
        with self.assertRaisesRegex(ValueError, "files changed"):
            two_host.port_counter_deltas(
                before, two_host.read_port_counters((self.first,)), unit_bytes=1, min_bytes=0
            )
        for text in ("-1", "", "5.0", "1 3", "5 packets", "1_000"):
            with self.subTest(text=text), self.assertRaisesRegex(ValueError, "nonnegative integer"):
                self.first.write_text(text)
                two_host.read_port_counters((self.first,))
