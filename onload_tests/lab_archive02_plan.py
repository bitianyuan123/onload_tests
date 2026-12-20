"""Compare a reviewed, isolated archive-02 planner library with the current C4 implementation."""

import argparse
import ctypes as c
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import random

import numpy as np

from hisparse_onload.lab_ranges import C4, plan_c4, planner_backend


@dataclass(frozen=True)
class _Page:
    index: int
    size: int = C4.page_bytes


def compare(library, cases, seed):
    if planner_backend() != "native" or os.getenv("HISPARSE_LAB_SLOW_SCATTER") == "1":
        raise RuntimeError("enable the current native plan and contiguous descriptors")
    old = c.CDLL(str(library.resolve())).hso_lab_plan_c4_exact
    old.argtypes = [c.c_void_p, c.c_uint32, c.c_int64, c.c_int64, c.c_void_p, c.c_uint32,
                    c.c_void_p, c.c_void_p, c.c_void_p, c.c_void_p, c.c_void_p]
    old.restype = c.c_int
    rng = random.Random(seed)
    digest = sha256()
    capacity = 9 * C4.page_bytes
    for i in range(cases):
        pages = rng.choice([1, 2, 28, 64])
        groups = {}
        n = (108, 475, 511, 513)[i] if i < 4 else rng.randint(1, 160)
        for slot in rng.sample(range(513), n):
            pairs = groups.setdefault(_Page(rng.randrange(pages)), [])
            pairs.append((rng.randrange(64), slot))
            if rng.randrange(8) == 0:
                pairs.append(pairs[-1])
        plan = plan_c4(groups.items(), capacity, "exact")
        triples = np.array([(j, *pair) for j, rows in enumerate(groups.values()) for pair in rows], np.int64)
        ranges = np.empty((2*len(triples), 4), np.int64)
        spans = np.empty((2*len(triples), 3), np.int64)
        count, sizes = c.c_uint32(), np.zeros(3, np.int64)
        rc = old(triples.ctypes.data, len(triples), len(groups), capacity, ranges.ctypes.data,
                 len(ranges), c.byref(count), spans.ctypes.data, *(sizes.ctypes.data + j*8 for j in range(3)))
        if (rc or tuple(sizes) != (plan.payload, plan.selected, plan.useful) or
                plan.refs != list(groups) or not np.array_equal(plan.ranges, ranges[:count.value]) or
                not np.array_equal(plan.scatter, spans[:2*n])):
            raise ValueError(f"archive-02 plan mismatch at case {i}")
        digest.update(plan.ranges.tobytes())
        digest.update(plan.scatter.tobytes())
    return dict(status="VERIFIED", cases=cases, seed=seed, policy="exact", output_sha256=digest.hexdigest())


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--reviewed-library", type=Path, required=True)
    p.add_argument("--cases", type=int, default=4000)
    p.add_argument("--seed", type=int, default=4090)
    a = p.parse_args()
    if not 1 <= a.cases <= 100000:
        p.error("expected 1..100000 cases")
    print(json.dumps(compare(a.reviewed_library, a.cases, a.seed)))


if __name__ == "__main__":
    main()
