"""CPU-only, warm DS mapping and descriptor construction. No CUDA submission or data transfer."""

import argparse
from collections import Counter
from contextlib import nullcontext
import ctypes as ct
import json
from mmap import mmap
import os
from statistics import median
from time import perf_counter_ns, thread_time_ns
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from hisparse_onload import RowLayout, cpu_plan, ops
from hisparse_onload.layout import CompactSource
from hisparse_onload.mapped_read import ReadMappings, _DirectPlan
from hisparse_onload.packed_reads import _MappedPlan
from hisparse_onload.read_stages import ReadStages


class IdentityMapping:
    hisparse_copy_registered = None

    @staticmethod
    def hisparse_map_host(address, size, flag, ptr):
        ct.cast(ptr, ct.POINTER(ct.c_void_p))[0] = address
        return 0

    @staticmethod
    def hisparse_unmap_host(address):
        return 0


def run(stride, direct, offset, iterations):
    n, width, slots = 4096, 656, 256 * 1024
    payload, bound = n * width, slots * width
    data = mmap(-1, 16 << 20)
    base = ct.addressof(ct.c_char.from_buffer(data))
    view = memoryview(data)[offset:offset + payload].toreadonly()
    lease = SimpleNamespace(view=view, shm_region=lambda: (base, len(data), offset, data))
    layout = RowLayout.linear(64, width)
    rng = np.random.default_rng(3037)
    pairs = np.column_stack([np.arange(n), rng.permutation(n)]).astype(np.int32)
    spans = np.column_stack([pairs.astype(np.int64) * width, np.full(n, width, np.int64)])
    src = CompactSource._native(layout, SimpleNamespace(packed_size=payload), layout, pairs, bound, spans)
    scratch = np.empty(n * 48, np.uint8)
    counters, trace = Counter(), ReadStages()
    with patch.dict(os.environ, HISPARSE_DS_MAP_STRIDE_BYTES=str(stride), HISPARSE_DS_MAP_DIRECT=str(int(direct))):
        pool = ReadMappings(len(data), "cpu", IdentityMapping(), ops._PinnedBudget(len(data)))

    def one(stages=None):
        with pool.plan([lease], [(None, None, src, layout, pairs)], bound, counters,
                       direct=True, stages=stages) as (runs, size):
            plan = runs if isinstance(runs, _DirectPlan) else _MappedPlan(runs, size, None)
            buf = scratch[:plan.wire_bytes]
            plan.pack(buf)
            return buf.view(np.uint64).reshape(-1, 3)

    try:
        for _ in range(4):
            result = one()
        starts = result[:, 0] - base - offset
        if (int(result[:, 2].sum()) != payload
                or not np.array_equal(starts, np.cumsum(result[:, 2]) - result[:, 2])
                or not np.array_equal(result[:, 1], spans[starts // width, 1] + starts % width)):
            raise ValueError("window descriptors changed the source or destination")
        if bool(counters["read_ds_map_direct_batches"]) != (direct and offset % stride + payload <= stride):
            raise ValueError("unexpected direct path")
        initial = counters["read_ds_map_registrations"]
        times = []
        start = thread_time_ns()
        for _ in range(iterations):
            t = perf_counter_ns()
            one()
            times.append(perf_counter_ns() - t)
        cpu = thread_time_ns() - start
        if counters["read_ds_map_registrations"] != initial:
            raise ValueError("unexpected registration during warm replay")
        one(trace)
        return dict(stride=stride, direct_requested=direct, direct_used=bool(counters["read_ds_map_direct_batches"]),
                    descriptors=len(result), registered_blocks=initial, p50_ns=median(times),
                    p90_ns=sorted(times)[(9 * iterations - 1) // 10], loop_cpu_ns=cpu,
                    separate_observation=trace.snapshot())
    finally:
        try:
            torch = SimpleNamespace(cuda=SimpleNamespace(device=lambda _: nullcontext()))
            with patch.dict("sys.modules", torch=torch):
                pool.close()
        finally:
            view.release()
            data.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iterations", type=int, default=128)
    parser.add_argument("--offset", type=int, default=0)
    args = parser.parse_args()
    if not 1 <= args.iterations <= 10000 or not 0 <= args.offset < (8 << 20):
        parser.error("expected 1..10000 iterations and offset in [0, 8 MiB)")
    if not hasattr(cpu_plan.library(), "hisparse_direct_window"):
        parser.error("set HISPARSE_OPS_LIBRARY to the CPU library built from spans.cpp")
    variants = [(65536, False), (8 << 20, False), (8 << 20, True)]
    trials = [run(s, d, args.offset, args.iterations) for s, d in variants + variants[::-1]]
    print(json.dumps(dict(scope="cpu_mmap_mock_registration", rows=4096, width=656,
                          iterations=args.iterations, offset=args.offset, trials=trials)))


if __name__ == "__main__":
    main()
