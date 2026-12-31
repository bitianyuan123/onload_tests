"""Matched indexed READ, verification and retirement on SHM. No site traffic or BPF."""

import argparse
import json
import os
from pathlib import Path
from statistics import mean, median
import sys

import bw20_linear as sdk
import bw21_shm as shm
from probe_pd import require


def run(ds, binding, turns, rounds):
    sys.path.insert(0, str(binding.resolve()))
    import rows_memory

    for flag in (
        "COMPACT_CHUNKS",
        "BATCH_SCOPE",
        "SHARED_SNAPSHOT",
        "DENSE_PLAN",
        "COMPACT_PLAN",
        "PHYSICAL_INDEX",
        "LINEAR_PLAN",
        "FAST_ROWS",
        "SPARSE_TAIL",
        "OWNER_RETIRE",
        "PAIR_SNAPSHOT",
        "FUSED_ACQUIRE",
    ):
        os.environ["DS_NATIVE_READ_" + flag] = "1"
    os.environ.update(
        DS_NATIVE_READ_ASYNC_THREADS="2",
        DS_NATIVE_READ_CONCURRENCY="2",
        DS_NATIVE_READ_LANE_STATS="0",
        BW25_REFILL="0",
    )
    shape = sdk.Shape(16, 16384, 2027, turns, 512)
    geometry = shm.Shape(16, 64, 16384, 512, 2027, "linear")
    inputs = [sdk.window(shape, i) for i in range(turns)]
    results = []
    arms = ("00", "10", "11", "01")
    for r in range(rounds):
        order = arms[r % 4 :] + arms[: r % 4]
        for code in order + order[::-1]:
            os.environ.update(DS_NATIVE_READ_LANE_NOTIFY=code[0], DS_NATIVE_READ_LANE_TICKET=code[1])
            with shm.admitted(ds.resolve(), rows_memory, geometry) as (d, table, _):
                times, cpu, release = [], [], []
                for i in range(-16, turns):
                    data = sdk.sample(d, table, shape, *inputs[i], None, 2, True)
                    counters = data["sdk"]
                    require(
                        counters["read_index_async_retired"]
                        == counters["read_index_async_owner"]
                        == counters["read_index_async_calls"]
                        == 2
                        and not d.window_used,
                        "incomplete read",
                    )
                    (w,) = data["waves"]
                    if i >= 0:
                        times.append(w["ns"] + w["release_ns"])
                        cpu.append(w["cpu_ns"] + w["release_cpu_ns"])
                        release.append(w["release_cpu_ns"])
                results.append(
                    dict(
                        code=code,
                        trial=r,
                        cpu_us=mean(cpu) / 1000,
                        release_cpu_us=mean(release) / 1000,
                        mean_us=mean(times) / 1000,
                        p50_us=median(times) / 1000,
                        p99_us=sorted(times)[-1 - turns // 100] / 1000,
                    )
                )
    return dict(
        turns=turns,
        rounds=rounds,
        samples=results,
        median={
            a: {
                k: median(row[k] for row in results if row["code"] == a)
                for k in results[0]
                if k.endswith("_us")
            }
            for a in arms
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("binding", type=Path)
    parser.add_argument("--turns", type=int, choices=(128, 256, 512, 1024), default=256)
    parser.add_argument("--rounds", type=int, choices=(1, 2, 3, 4), default=2)
    args = parser.parse_args()
    print(json.dumps(run(args.ds, args.binding, args.turns, args.rounds), allow_nan=False))
