"""CPU wall time to produce identical remote requests and scatter descriptors. No I/O."""

import argparse
import json
from random import Random
from statistics import median
from time import perf_counter_ns
from typing import NamedTuple

import numpy as np

from hisparse_onload.joined_staging import _pack, _prepare
from hisparse_onload.pull_transport import _compile, _location
from .staged_c4_probe import _C4


class _Ref(NamedTuple):
    page: int
    size: int


def _case(count, pages, rows, rng):
    target = bytearray(count * _C4.page_bytes)
    items = []
    for request in range(count):
        dst = memoryview(target)[request * _C4.page_bytes:(request + 1) * _C4.page_bytes]
        for page in range(pages):
            pairs = [(rng.randrange(64), page * rows + i) for i in range(rows)]
            ref = _Ref(request * pages + page, _C4.page_bytes)
            items.append((ref, dst, _C4, _C4, pairs))
    return items, target


def _reference(items, target, capacity):
    seg, union, n = _compile(items, direct=True, slab=target)
    requests, moves = _pack(seg, union, capacity)[0]
    plan = np.array([(start, to, size) for _, to, start, size in moves], dtype=np.int64)
    return requests, plan, n


def _native(items, target, capacity, planner):
    _, _, n, _, (_, requests, moves) = _prepare(planner, items, target, capacity, _location)
    return requests, moves, n


def compare(count, pages, rows, rng, groups, planner):
    items, target = _case(count, pages, rows, rng)
    args = items, target, 2 << 20
    expected = _reference(*args)
    actual = _native(*args, planner)
    if (expected[0] != actual[0] or expected[2] != actual[2]
            or sorted(expected[1].tolist()) != sorted(actual[1].tolist())):
        raise AssertionError("joined planner requests or target descriptors differ")
    timings = [[], []]
    variants = (lambda: _reference(*args), lambda: _native(*args, planner))
    for _ in range(groups):
        for side in (0, 1, 1, 0):
            start = perf_counter_ns()
            variants[side]()
            timings[side].append((perf_counter_ns() - start) / 1000)
    base, fast = map(median, timings)
    return dict(requests=count, pages_per_request=pages, selected_per_page=rows, spans=len(actual[1]),
                abba_groups=groups, python_median_us=base, native_median_us=fast, ratio=base / fast,
                measurement="cpu_plan_only", verified=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--groups", type=int, default=40)
    args = parser.parse_args()
    if args.groups < 1:
        parser.error("--groups must be positive")
    from _hisparse_read_plan import joined_plan

    rng = Random(1729)
    for shape in ((1, 1, 4), (4, 4, 8), (28, 8, 8), (32, 32, 2)):
        print(json.dumps(compare(*shape, rng, args.groups, joined_plan)), flush=True)


if __name__ == "__main__":
    main()
