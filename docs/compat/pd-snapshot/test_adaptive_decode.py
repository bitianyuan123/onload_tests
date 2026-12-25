"""Real PageSlice handling, simulated transport and policy counters. No hardware timing assertions."""

import os
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from hisparse_onload.testing import Buffer, load_test_sdk
from adaptive_decode import ARMS, SHAPES, run, summarize
from test_shared_decode import InstrumentedEndpoint, LocalEndpoint


class Endpoint(InstrumentedEndpoint):
    def __init__(self, objects, arm):
        super().__init__(objects, 1, False, 0)
        self.auto = arm == "auto"
        self.caller = threading.get_ident()
        self.stats.update(pipeline_cap=4 if arm in ("deep", "auto") else 1, chain_limit=16, rails=1, peak_chains=0)

    def supports_native_read_groups(self):
        return True

    def native_read_groups(self, mode, groups, *, trusted):
        parts = [(key, a, n) for key, ranges in groups for a, n in ranges]
        buffers = iter(self.native_read_intervals(mode, parts, trusted=trusted))
        return [Buffer(b"".join(next(buffers).data for _ in ranges)) for _, ranges in groups]

    def native_read_intervals(self, mode, intervals, *, trusted):
        if threading.get_ident() != self.caller:
            raise AssertionError("unexpected issuer thread")
        result = super().native_read_intervals(mode, intervals, trusted=trusted)
        depth = min(self.stats["pipeline_cap"], (len(intervals) + 15) // 16)
        self.stats["peak_chains"] = max(self.stats["peak_chains"], depth)
        if self.auto:
            for key in ("auto_batches", f"auto_depth_{depth}"):
                self.stats[key] = self.stats.get(key, 0) + 1
            if depth > 1:
                self.stats["auto_pipelined"] = self.stats.get("auto_pipelined", 0) + 1
        return result


def replay(mode, arm):
    sdk = load_test_sdk()
    objects = {}
    args = SimpleNamespace(mode=mode, arm=arm, steps=len(SHAPES), warmup=1, requests=4, pages=128)
    cfg = dict(integrity_mode="standard", native_read_mode=mode, native_read_trusted=mode == "client",
               extent_pages=64, profile=True, request_index_format="compact")
    with patch.dict(os.environ, HISPARSE_NATIVE_READ_GROUPS=str(int(arm != "legacy")),
                    HISPARSE_NATIVE_READ_SHARD_BYTES="0", DS_NATIVE_READ_CONCURRENCY="1"):
        p = sdk.HiSparseStore(LocalEndpoint(objects), 8 << 20, **cfg)
        d = sdk.HiSparseStore(Endpoint(objects, arm), 8 << 20, native_read_prebind="all", **cfg)
        result = run(p, d, args, lambda *_: None)
    if objects:
        raise AssertionError("orphaned KV objects")
    return result


class AdaptiveReplayTest(unittest.TestCase):
    def test_variable_batch_no_host_threads(self):
        digests = set()
        for mode in ("client", "worker"):
            records = {arm: replay(mode, arm) for arm in ARMS}
            summary = summarize(records)
            digests.add(records["legacy"]["digest"])
            self.assertEqual(summary["auto"]["by_shape"]["4x64"]["bytes_per_step"], 149504)
            self.assertEqual(summary["auto"]["by_shape"]["1x1"]["totals"]["auto_depth_1"], 1)
            first = records["auto"]["samples"][0]
            for key, value in (("cap", 1), ("group_calls", 0), ("requests", 4), ("shards", 2)):
                with patch.dict(first, {key: value}), self.assertRaises(RuntimeError):
                    summarize(records)
            for key, value in (("completed", 0), ("auto_batches", 0), ("binds", 1), ("rpc_calls", 2)):
                with patch.dict(first["native"], {key: value}), self.assertRaises(RuntimeError):
                    summarize(records)
            with patch.dict(records["legacy"], digest="different"), self.assertRaisesRegex(RuntimeError, "unpaired"):
                summarize(records)
        self.assertEqual(len(digests), 1)


if __name__ == "__main__":
    unittest.main()
