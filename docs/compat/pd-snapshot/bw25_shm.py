"""Matched fixed waves vs completion-driven refill using C++ indexed reads and shared memory."""

import argparse
import json
import os
from pathlib import Path
import statistics
import sys

import bw20_linear as sdk
import bw21_shm as shm
from probe_pd import require


def run(ds, binding, workers, turns, chunk):
    sys.path.insert(0, str(binding.resolve()))
    import rows_memory

    for key in (
        "DENSE_PLAN",
        "FAST_ROWS",
        "LINEAR_PLAN",
        "PHYSICAL_INDEX",
        "COMPACT_PLAN",
        "COMPACT_CHUNKS",
        "WIDE_DIRECTORY",
        "SHARED_SNAPSHOT",
        "BATCH_SCOPE",
        "OWNER_RETIRE",
        "SPAN_VIEW",
        "LANE_STATS",
    ):
        os.environ["DS_NATIVE_READ_" + key] = "1"
    os.environ.update(
        DS_NATIVE_READ_ASYNC_THREADS=str(workers),
        DS_NATIVE_READ_ASYNC_CPUS="",
        DS_NATIVE_READ_CONCURRENCY=str(workers),
    )
    n = chunk * 8 // 64
    shape = sdk.Shape(n, 16384, 2027, turns, chunk)
    geometry = shm.Shape(n, 64, shape.context, chunk, shape.seed, "linear")
    with shm.admitted(ds.resolve(), rows_memory, geometry, slots=8) as (store, table, _):
        start = table._table.storage_stats()
        require(start["two_run_chunks"] > 0 and not start["dense_chunks"], "index not compressed")
        results = []
        for refill in (0, 1, 1, 0):
            os.environ["BW25_REFILL"] = str(refill)
            times, costs, pauses, deferred = [], [], [], []
            for i in range(-4, turns):
                pairs, tags = sdk.window(shape, i)
                data = sdk.sample(store, table, shape, pairs, tags, None, workers, True)
                s, waves = data["sdk"], data["waves"]
                require(
                    s["read_index_async_retired"]
                    == s["read_index_async_owner"]
                    == s["read_index_async_calls"]
                    == s["read_index_lane_retire_jobs"]
                    == len(shape.slices)
                    and s["read_index_lane_jobs"] == 2 * len(shape.slices)
                    and not store.window_used
                    and len(waves) == (1 if refill else 8 // workers)
                    and all(w["peak"] <= workers for w in waves),
                    "unbalanced reads or queue depth",
                )
                if i >= 0:
                    times.append(sum(w["ns"] + w["release_ns"] for w in waves))
                    costs.append(sum(w["cpu_ns"] + w["release_cpu_ns"] for w in waves))
                    pauses.append(s["read_index_async_reaps"])
                    deferred.append(s.get("read_index_async_deferred", 0))
            results.append(
                dict(
                    refill=refill,
                    median_us=statistics.median(times) / 1000,
                    p99_us=sorted(times)[-1 - (turns // 100)] / 1000,
                    cpu_us=statistics.mean(costs) / 1000,
                    reaps=sum(pauses),
                    deferred=sum(deferred),
                )
            )
        require(start == table._table.storage_stats(), "unstable immutable table")
        return dict(
            backend="MAP_SHARED",
            workers=workers,
            chunk=chunk,
            calls=8 * turns * 4,
            verified_bytes=shape.rows * turns * 4 * sdk.WIDTH,
            table=start,
            cases=results,
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("ds", type=Path)
    p.add_argument("binding", type=Path)
    p.add_argument("--workers", type=int, default=2, choices=[2, 4])
    p.add_argument("--turns", type=int, default=128, choices=range(16, 1025), metavar="COUNT")
    p.add_argument("--chunk", type=int, default=128, choices=[64, 128, 256])
    print(json.dumps(run(**vars(p.parse_args()))))
