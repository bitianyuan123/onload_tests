"""Run the BW24 SDK sampler against the real C++ row index and MAP_SHARED backend without URMA."""
import argparse
import json
import os
from pathlib import Path
import sys

import bw20_linear as linear
import bw21_shm
from bw24_topdown import Phases
from probe_pd import require


def replay(ds, binding, owner):
    sys.path.insert(0, str(binding.resolve()))
    import rows_memory

    for name in ("COMPACT_CHUNKS", "BATCH_SCOPE", "SHARED_SNAPSHOT", "DENSE_PLAN", "COMPACT_PLAN",
                 "PHYSICAL_INDEX", "LINEAR_PLAN", "FAST_ROWS"):
        os.environ["DS_NATIVE_READ_" + name] = "1"
    os.environ.update(DS_NATIVE_READ_ASYNC_THREADS="2", DS_NATIVE_READ_CONCURRENCY="2",
                      DS_NATIVE_READ_OWNER_RETIRE=str(owner), DS_NATIVE_READ_ASYNC_CPUS="")
    shape = linear.Shape(4, 16384, 2027, 128, 128)
    geom = bw21_shm.Shape(shape.batch, 64, shape.context, shape.chunk, shape.seed, "linear")
    with bw21_shm.admitted(ds.resolve(), rows_memory, geom) as (store, index, _):
        before = index._table.storage_stats()
        require(before["two_run_chunks"] and not before["dense_chunks"], "two-run compression bypassed")
        spans = []
        for i in range(shape.windows):
            pairs, tags = linear.window(shape, i)
            result = linear.sample(store, index, shape, pairs, tags, None, 2, True, timeline=spans)
            sdk, calls = result["sdk"], result["calls"]
            require(sdk["read_index_async_calls"] == sdk["read_index_async_retired"] == 2
                    and sdk.get("read_index_async_owner", 0) == 2 * owner, "wrong retirement")
            require(sdk["read_index_async_cpu_ns"] == sum(c["cpu_ns"] for c in calls)
                    and sdk["read_index_plan_ns"] + sdk["read_index_native_ns"] == sum(c["ns"] for c in calls)
                    and sum(c["release_cpu_ns"] for c in result["waves"]) > 0, "bad job timing")
        from time import monotonic_ns
        ledger = dict(shape=vars(shape), pid=os.getpid(), samples=[result], diag_io_only=0)
        trace = dict(shape=vars(shape), pid=os.getpid(), io_only=0, turns=shape.windows, spans=spans,
                     clock="CLOCK_MONOTONIC")
        phases = Phases(trace, ledger, dict(start_ns=0, end_ns=monotonic_ns()))
        totals = phases.duration(spans[0][0], spans[-1][-1])
        require(totals["read"] > 0 and totals["release"] > 0, "empty phase trace")
        require(before == index._table.storage_stats(), "unstable page table")
    return dict(backend="MAP_SHARED", jobs=2 * shape.windows, steps=shape.windows, owner_retire=owner,
                verified_bytes=shape.rows*shape.windows*linear.WIDTH, table=before)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("ds", type=Path)
    p.add_argument("binding", type=Path)
    p.add_argument("--owner-retire", type=int, choices=(0, 1), default=1)
    args = p.parse_args()
    print(json.dumps(replay(args.ds, args.binding, args.owner_retire)))
