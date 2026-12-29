import os
import unittest
from pathlib import Path
from types import SimpleNamespace

import numpy as np

import bw20_linear as bench


class LinearTests(unittest.TestCase):
    def test_grid(self):
        for batch in bench.BATCHES:
            shape = bench.Shape(batch, 131072, 2027, 128, 8192)
            plan = shape.plan({"window_bytes": 8 << 20}, 65536, 32768)
            self.assertEqual(plan["indexed_calls"], 2 if batch == 256 else 1)
            pairs, tags = bench.window(shape, 127)
            self.assertEqual(pairs.dtype, np.int32)
            self.assertEqual(len(set(pairs[:, 0] // 64)), shape.rows)
            self.assertEqual(max(pairs[:, 1]), shape.rows + 63)
            for k in (0, batch - 1):
                i = k * 64 + 63
                self.assertEqual(tags[i] >> 22, k)
                self.assertEqual(pairs[i, 0] - 64 - k * (shape.context + 128), tags[i] % (1 << 22))
        with self.assertRaisesRegex(RuntimeError, "WINDOW_KEYS"):
            shape.plan({"window_bytes": 8 << 20}, 65536, 4096)
        with self.assertRaisesRegex(RuntimeError, "window_bytes"):
            shape.plan({"window_bytes": 4 << 20}, 65536, 32768)
        with self.assertRaisesRegex(RuntimeError, "budget"):
            shape.plan({"window_bytes": 8 << 20}, 512, 32768)

    def test_verification_and_release(self):
        shape = bench.Shape(1, 16384, 2027, 128, 8192)
        pairs, tags = bench.window(shape, 37)
        payload = bench.history(0, 0, shape.context)
        order = np.arange(shape.rows)[::-1]
        data = payload[tags[order]]
        spans = np.column_stack((order, pairs[:, 1], np.ones(len(pairs), int))).astype(np.int64) * bench.WIDTH
        closed = []
        lease = SimpleNamespace(
            indexed_pages=64,
            indexed_count=64,
            copied=data.nbytes,
            view=memoryview(data).cast("B"),
            spans=memoryview(spans).cast("B"),
            release=lambda: closed.append(True),
        )
        bench.verify(lease, pairs, tags)
        spans[0, 0] = spans[1, 0]
        with self.assertRaisesRegex(RuntimeError, "map"):
            bench.verify(lease, pairs, tags)
        spans[0, 0] = order[0] * bench.WIDTH
        data[-1, -1] ^= 1
        d = SimpleNamespace(
            native_read_stats=dict, profile_snapshot=dict, acquire_indexed_rows=lambda *_: lease
        )
        with self.assertRaisesRegex(RuntimeError, "bytes"):
            bench.sample(d, None, shape, pairs, tags)
        self.assertEqual(closed, [True])

    def test_audit(self):
        shape = bench.Shape(256, 16384, 2027, 128, 8192)
        settings = {"rails": 2, "LINEAR_PLAN": 1, "PHYSICAL_INDEX": 1, "PLAN_THREADS": 4}
        n = shape.rows
        sample = {
            "calls": [{"rows": 8192, "ns": 300, "cpu_ns": 300, "verify_ns": 99, "release_ns": 20}] * 2,
            "native": {
                "batches": 2,
                "compact_plan_batches": 2,
                "completed": n,
                "wrs": n,
                "posts": 128,
                "rail_0_bytes": n * 328,
                "rail_1_bytes": n * 328,
                "bytes": n * 656,
                "linear_plan_batches": 2,
                "physical_index_batches": 2,
                "parallel_plan_batches": 2,
                "parallel_plan_shards": 8,
            },
            "sdk": {
                "read_index_batches": 2,
                "read_index_pages": n,
                "read_index_misses": n,
                "read_index_bytes": n * 656,
                "read_index_plan_ns": 100,
                "read_index_native_ns": 400,
            },
        }
        bench.check_sample(sample, shape, settings)
        for k, v in (
            ("rpc_calls", 1),
            ("physical_index_fallbacks", 1),
            ("linear_plan_batches", 0),
            ("parallel_plan_shards", 4),
            ("completed", 0),
            ("bytes", n * 657),
        ):
            bad = dict(sample, native=dict(sample["native"], **{k: v}))
            with self.assertRaises(RuntimeError):
                bench.check_sample(bad, shape, settings)


def memory_replay(ds):
    """Use an existing rows_memory build, with real P/D, SDK and C++ row planning. No URMA timing."""
    import rows_memory

    from measure_rows_cpu import load_client

    client = load_client(Path(ds), rows_memory)
    from yr.datasystem import hisparse as sdk

    from test_adaptive_decode import Endpoint, LocalEndpoint

    objects = {}
    endpoint = Endpoint(objects, "deep")
    for method in (
        "native_read_groups",
        "native_read_intervals",
        "select_native_rows",
        "plan_native_rows",
        "native_read_rows",
        "supports_native_rows",
        "native_row_backend",
    ):
        setattr(endpoint, method, getattr(client, method))
    opts = {
        "integrity_mode": "standard",
        "native_read_mode": "client",
        "native_read_trusted": True,
        "extent_pages": 64,
        "request_index_format": "compact",
        "profile": True,
    }
    p = sdk.HiSparseStore(LocalEndpoint(objects), 8 << 20, **opts)
    d = sdk.HiSparseStore(endpoint, 8 << 20, native_read_prebind="all", **opts)
    shape = bench.Shape(4, 16384, 2027, 128, 128)
    sources = [
        bench.remote_claim(
            p, d, rank, shape.context, bench.WIDTH, bench.history, lambda *_: None, first_remote=not rank
        )
        for rank in range(shape.batch)
    ]
    for key, val in objects.items():
        client._client.Save(key, val)
    index = d.new_row_index(64)
    try:
        for rank, (reader, refs, _) in enumerate(sources):
            for i, ref in enumerate(refs):
                bench.require(
                    index.set(1 + rank * (shape.context // 64 + 2) + i, reader, ref, (1 << 64) - 1),
                    "index refused page",
                )
        for step in range(-bench.WARMUP, shape.windows):
            result = bench.sample(d, index, shape, *bench.window(shape, step))
            bench.require(result["sdk"]["read_index_batches"] == 2, "expected two chunks")
    finally:
        index.clear()
        bench.retire(p, d, sources)
    bench.require(not objects, "leaked objects")


if __name__ == "__main__":
    if os.getenv("BW20_LINEAR_MEMORY_DS"):
        memory_replay(os.environ["BW20_LINEAR_MEMORY_DS"])
        print("128 steps, CPU memory and compiled binding verified")
    unittest.main()
