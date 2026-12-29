"""CPU route selection and descriptor-pool replay. No GPU, URMA or fictitious transfer times."""

import argparse
import csv
import os
from pathlib import Path
from statistics import median
from time import perf_counter_ns
from types import SimpleNamespace

import numpy as np
from hisparse_onload import cpu_plan, ops
from hisparse_onload.resident import ResidentSource


def case(batch, miss, local_pct, seed, dtype=np.int32):
    rng = np.random.default_rng(seed)
    stride = 2048
    n = batch * stride + 1
    here = np.zeros(n, dtype=bool)
    for req in rng.permutation(batch)[: batch * local_pct // 100]:
        here[1 + req * stride : 1 + (req + 1) * stride] = True
    layer = SimpleNamespace(num_pages=n, page_rows=64, row_bytes=656, layout=1, guard=object())
    source = ResidentSource(layer, layer, local_blocks=here)
    ids = np.arange(1, n)
    stable = ids % stride != 0
    mapped = ids[stable & here[1:]]
    cached = ids[stable & ~here[1:] & (ids % 128 == 1)]
    source.shm[mapped] = 0xA0000000 + mapped * 64 * layer.row_bytes
    source.cached[cached] = np.arange(len(cached)) * 64 * layer.row_bytes
    base = (1 + np.arange(batch)[:, None] * stride) * 64
    logical = base + rng.integers(0, 64 * stride, (batch, miss))
    slots = batch * max(4096, miss)
    # Stable unique hot destinations with holes, random request-local order.
    targets = np.arange(batch)[:, None] * (slots // batch) + rng.permuted(
        np.broadcast_to(np.arange(miss), (batch, miss)), axis=1
    )
    pairs = np.column_stack([logical.ravel(), targets.ravel()]).astype(dtype)
    return source, pairs, slots


def compare(left, right):
    for x, y in zip(left, right, strict=True):
        if (x is None) != (y is None) or x is not None and (x.dtype != y.dtype or not np.array_equal(x, y)):
            raise ValueError("route drift")


def benchmark(layer, pairs, slots, iterations):
    fast = cpu_plan.library()
    if fast is None:
        raise ValueError("compile spans.cpp and enable HISPARSE_CPU_PLANS")
    layer.cpu_plan = None
    reference = layer.split(pairs, slots)
    for leg in ("a1", "b1", "b2", "a2"):
        layer.cpu_plan = fast if leg[0] == "b" else None
        compare(reference, layer.split(pairs, slots))
        elapsed = []
        hits = layer.counters["native_route_batches"]
        for i in range(iterations + 4):
            start = perf_counter_ns()
            result = layer.split(pairs, slots)
            value = perf_counter_ns() - start
            if i >= 4:
                elapsed.append(value)
        compare(reference, result)
        expected = (iterations + 4) if layer.cpu_plan else 0
        if layer.counters["native_route_batches"] - hits != expected:
            raise ValueError("wrong implementation")
        yield leg, median(elapsed) / 1000, float(np.percentile(elapsed, 95)) / 1000


def replay_pool(depth, steps=128):
    quota = ops._PinnedBudget(32 << 20)
    quota.pack_slots = depth
    count = 0
    key = ("test", 1, False)
    for _ in range(steps):
        live = []
        for size in (131072, 196608, 196608):
            slot, epoch, _ = quota.acquire_pack(key, size, quota.limit)
            if slot is None:
                slot = SimpleNamespace(capacity=size)
                count += 1
            live.append((slot, epoch))
        if len({id(x) for x, _ in live}) != len(live):
            raise RuntimeError("live descriptors reused")
        for slot, epoch in reversed(live):
            quota.retire_pack(key, slot, quota.limit, epoch)
        if quota.used or quota.idle_bytes > quota.limit:
            raise RuntimeError("leaked or overcommitted pinned budget")
    return count, quota.idle_bytes


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--iterations", type=int, default=64)
    p.add_argument("--seed", type=int, default=2027)
    a = p.parse_args()
    if not 8 <= a.iterations <= 1024 or len(os.sched_getaffinity(0)) != 1:
        p.error("pin the process to a single physical core; use 8..1024 iterations")
    with a.out.open("x") as f:
        csvout = csv.writer(f, lineterminator="\n")
        csvout.writerow(["batch", "miss", "local_pct", "seed", "samples", "arm", "p50_us", "p95_us"])
        for b, m in ((4, 64), (64, 64), (128, 64), (256, 256)):
            for pct in (50, 100):
                x = case(b, m, pct, a.seed)
                for leg, p50, p95 in benchmark(*x, a.iterations):
                    csvout.writerow([b, m, pct, a.seed, a.iterations, leg, round(p50, 3), round(p95, 3)])
    for slots in (1, 2, 3):
        print("idle_slots,allocations,retained_bytes", slots, *replay_pool(slots))


if __name__ == "__main__":
    main()
