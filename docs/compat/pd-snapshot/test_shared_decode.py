"""Exercise the real SDK with an instrumented in-memory transport, no real DMA."""

import os
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk
from shared_decode import run
from compare_shared import compare
from test_extent_decode import LocalEndpoint


class InstrumentedEndpoint(LocalEndpoint):
    def __init__(self, objects, limit, overlap, delay_us):
        super().__init__(objects)
        self.stats.update(inflight=0, peak_inflight=0, concurrency_limit=limit, hot_batches=0)
        self.delay_us = delay_us
        self.slots = threading.Semaphore(limit)
        self.wait = threading.Barrier(2, timeout=5) if overlap else None

    def native_read_intervals(self, mode, intervals, *, trusted):
        with self.slots:
            with self.lock:
                self.stats["inflight"] += 1
                self.stats["peak_inflight"] = max(self.stats["inflight"], self.stats["peak_inflight"])
                self.stats["hot_batches"] += int(self.stats["concurrency_limit"] > 1)
            try:
                if self.wait:
                    self.wait.wait()
                if self.delay_us:
                    time.sleep(self.delay_us / 1e6)
                with self.lock:
                    return super().native_read_intervals(mode, intervals, trusted=trusted)
            finally:
                with self.lock:
                    self.stats["inflight"] -= 1


def fixture(mode, schedule, limit, rows=4, steps=3, delay_us=None, warmup=1):
    objects = {}
    overlap = delay_us is None and schedule in ("threads", "sharded") and limit == 2
    endpoint = InstrumentedEndpoint(objects, limit, overlap, delay_us)
    minimum = 512 if schedule == "sharded" else 0
    args = SimpleNamespace(mode=mode, requests=2, steps=steps, warmup=warmup, pages=64, rows=rows,
                           schedule=schedule, limit=limit, minimum=minimum)
    config = dict(integrity_mode="standard", native_read_mode=mode, native_read_trusted=mode == "client",
                  extent_pages=64, profile=True, request_index_format="compact")
    sdk = load_test_sdk()
    with patch.dict(os.environ, HISPARSE_NATIVE_READ_SHARD_BYTES=str(minimum), DS_NATIVE_READ_CONCURRENCY=str(limit)):
        p = sdk.HiSparseStore(LocalEndpoint(objects), 8 << 20, **config)
        d = sdk.HiSparseStore(endpoint, 8 << 20, native_read_prebind="all", **config)
        result = run(p, d, args, lambda *_: None)
    if objects:
        raise AssertionError("orphaned KV objects")
    return result


class SharedSessionTest(unittest.TestCase):
    def test_one_session_multiple_requests(self):
        digest = set()
        for mode in ("worker", "client"):
            records = {}
            for schedule, limit in (("serial", 1), ("threads", 1), ("threads", 2), ("batch", 2), ("sharded", 2)):
                with self.subTest(mode=mode, schedule=schedule, limit=limit):
                    result = fixture(mode, schedule, limit)
                    records["locked" if schedule == "threads" and limit == 1 else schedule] = result
                    digest.add(result["digest"])
                    self.assertEqual(result["peak"], limit if schedule != "batch" else 1)
                    self.assertEqual(result["samples"][0]["bytes"], 4672)
            summary = compare(records)
            self.assertTrue(summary["threads"]["overlap_observed"])
            self.assertFalse(summary["locked"]["overlap_observed"])
            with patch.dict(records["batch"], digest="incorrect"):
                with self.assertRaisesRegex(RuntimeError, "unpaired"):
                    compare(records)
            records["sharded"]["samples"][0]["native"]["completed"] = 0
            with self.assertRaisesRegex(RuntimeError, "completion"):
                compare(records)
        self.assertEqual(len(digest), 1)


if __name__ == "__main__":
    unittest.main()
