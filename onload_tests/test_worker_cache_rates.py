import json
import os
from pathlib import Path
import tempfile
import unittest

from . import worker_cache_rates as rates


class WorkerCacheRatesTest(unittest.TestCase):
    def sample(self, when, values):
        return rates.snapshot(json.dumps(dict(time=when, event="resource_snapshot", metrics={
            "oc_hit_num": dict(zip(rates.NAMES, values))})))

    def test_native_counts_are_worker_wide_and_handle_idle(self):
        first = self.sample("2026-12-13T12:00:00", [3, 1, 0, 2, 1])
        second = self.sample("2026-12-13T12:01:00", [9, 1, 0, 6, 1])
        self.assertEqual(rates.delta(first, second)["mem_fraction"], .6)
        self.assertIsNone(rates.delta(first, dict(first, time=second["time"]))["mem_fraction"])
        with self.assertRaises(ValueError):
            rates.delta(second, dict(first, time="2026-12-13T12:02:00"))
        with self.assertRaises(ValueError):
            rates.delta(second, first)
        self.assertIsNone(rates.snapshot('{"event":"other"}'))

    def test_requires_live_log_writer(self):
        with tempfile.TemporaryDirectory() as dest:
            path = Path(dest) / "kv_resource.log"
            with path.open("ab"):
                self.assertEqual(len(rates.writer_identity(path, [os.getpid()])), 64)
            with path.open("rb"), self.assertRaises(ValueError):
                rates.writer_identity(path, [os.getpid()])
