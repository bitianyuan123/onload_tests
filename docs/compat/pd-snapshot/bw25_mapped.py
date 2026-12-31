"""Compare two-stage and fused direct descriptors on CPU using real shared mappings."""

import argparse
from collections import Counter
import ctypes as ct
import json
import mmap
from pathlib import Path
from statistics import median
from time import perf_counter_ns
from types import SimpleNamespace

import numpy as np
from hisparse_onload import cpu_plan
from hisparse_onload.packed_reads import _Unmapped
from hisparse_onload.resident import _HistoryPlan
from probe_pd import require


def compare(lib, n, steps=128):
    width = 656
    slots = n + 64
    pages = (slots + 63) // 64
    arena = mmap.mmap(-1, pages * width * 64, flags=mmap.MAP_SHARED)
    raw = np.frombuffer(arena, np.uint8)
    table = raw.ctypes.data + np.arange(pages, dtype=np.int64) * 64 * width
    src = SimpleNamespace(
        cpu_plan=lib,
        shm=table,
        width=width,
        page_rows=64,
        counters=Counter(),
        cached=np.full(pages, -1, np.int64),
        local_blocks=np.ones(pages, np.bool_),
        _seen=np.empty((slots + 63) // 64, np.uint64),
    )
    rng = np.random.default_rng(3037)
    rows = np.column_stack((rng.permutation(n) + 64, rng.permutation(n) + 64)).astype(np.int32)
    target = np.empty((n, 3), np.int64)
    plan = _HistoryPlan(rows, n * width, None, owners=src, absolute=True)
    plan.slots = slots
    scratch = {}
    a, b = [], []
    buf = target.view(np.uint8).reshape(-1)
    out = np.empty_like(target)
    for step in range(steps + 4):
        rows[:, 0] = (rows[:, 0] - 64 + 11) % n + 64

        def direct():
            begin = perf_counter_ns()
            plan.pack(buf)
            return perf_counter_ns() - begin

        def baseline():
            begin = perf_counter_ns()
            old, *_ = cpu_plan.route(src, rows, slots, scratch=scratch)
            np.copyto(out, old)
            return perf_counter_ns() - begin

        if step % 2:
            x, y = baseline(), direct()
        else:
            y, x = direct(), baseline()
        require(
            np.array_equal(out, target)
            and np.all(target[:, 0] == raw.ctypes.data + rows[:, 0].astype(np.int64) * width)
            and np.all(target[:, 1] == rows[:, 1] * width)
            and np.all(target[:, 2] == width),
            "bad descriptor",
        )
        if step >= 4:
            a.append(x)
            b.append(y)
    for column, value, kind in [
        (1, rows[0, 1], ValueError),
        (0, -1, ValueError),
        (1, slots, ValueError),
        (0, 0, _Unmapped),
    ]:
        saved = rows[-1, column]
        rows[-1, column] = value
        src.shm[0] = 0
        try:
            plan.pack(buf)
        except kind:
            pass
        else:
            raise AssertionError("accepted invalid plan")
        rows[-1, column] = saved
    del raw
    arena.close()
    return dict(
        rows=n,
        steps=steps,
        plan_copy_B=target.nbytes,
        route_copy_us=median(a) / 1000,
        direct_us=median(b) / 1000,
        ratio=median(b) / median(a),
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("library", type=Path)
    lib = cpu_plan._configure(ct.CDLL(str(p.parse_args().library.resolve())))
    print(json.dumps([compare(lib, n) for n in (512, 6528, 26112, 262144)]))
