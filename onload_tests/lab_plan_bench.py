"""Matched CPU-only plan and descriptor measurements using a trusted HS-023/083 schedule."""

import argparse
from collections import defaultdict
from dataclasses import dataclass
import json
import os
from pathlib import Path
from runpy import run_path
from time import perf_counter_ns
from unittest.mock import patch

import numpy as np

from hisparse_onload.lab_ranges import C4, _compiled, _native_tiles, plan_c4, planner_backend, tiles

_MAX_BYTES = 9 * C4.page_bytes


@dataclass(frozen=True)
class _Ref:
    page: int
    size: int = C4.page_bytes


def inputs(lab_root):
    schedule = run_path(str(Path(__file__).resolve().parents[1] / "docs/compat/lab-read-plan.py"))["schedule"]
    batches = []
    for step, keys in schedule(lab_root):
        groups = defaultdict(list)
        for slot, key in enumerate(keys):
            page, row = divmod(key, 64)
            groups[_Ref(page)].append((row, slot))
        if groups:
            batches.append((step, list(groups.items())))
    if len(batches) != 161 or sum(len(rows) for _, groups in batches for _, rows in groups) != 14134:
        raise RuntimeError("unexpected replay footprint")
    return batches


def run(batches, policy, rounds):
    modes = [("python", 1), ("python", 0), ("native", 0)]
    host = np.empty((1026, 3), dtype=np.int64)
    rows = defaultdict(list)
    references = []
    for iteration in range(rounds+1):
        for mode, slow in (modes if iteration % 2 == 0 else modes[::-1]):
            with patch.dict(os.environ, HISPARSE_LAB_PLAN=mode, HISPARSE_LAB_SLOW_SCATTER=str(slow)):
                planner_backend()
                for i, (step, groups) in enumerate(batches):
                    begin = perf_counter_ns()
                    plan = plan_c4(groups, _MAX_BYTES, policy)
                    planned = perf_counter_ns()
                    host[:len(plan.scatter)] = plan.scatter
                    end = perf_counter_ns()
                    if not iteration:
                        record = (plan.refs, plan.payload, plan.useful, plan.selected,
                                  np.asarray(plan.ranges, np.uint32).tobytes(), host[:len(plan.scatter)].tobytes())
                        if slow:
                            references.append(record)
                        elif references[i] != record:
                            raise AssertionError(f"plan mismatch at batch {i} using {mode}")
                        continue
                    delta = planned-begin, end-planned, end-begin
                    rows[mode, slow, "decode"].append(delta)
                    if step == 2:
                        rows[mode, slow, "step2"].append(delta)
    for (mode, slow, sample), values in rows.items():
        result = dict(policy=policy, planner=mode, slow_scatter=slow, sample=sample, count=len(values))
        for metric, values_ns in zip(("plan", "descriptor", "combined"), zip(*values)):
            result[metric+"_ns"] = dict(zip(("p50", "p95", "p99"),
                                              map(int, np.percentile(values_ns, [50, 95, 99]))))
        yield result


def compare_tiles(batches, policy, rounds, width):
    """Compare two ways to split the same indexed batch, excluding lookup and GPU work."""
    if _native_tiles is None:
        raise RuntimeError("rebuild _hisparse_c4_plan with tile support")
    results = defaultdict(list)
    for _, groups in batches:
        refs = [ref for ref, _ in groups]
        indexed = [(i, pairs) for i, (_, pairs) in enumerate(groups)]
        if len(set(refs)) != len(refs):
            raise ValueError("expected unique replay pages")
        for repeat in range(rounds + 1):
            for fused in ((False, True) if repeat % 2 == 0 else (True, False)):
                begin = perf_counter_ns()
                plan = _compiled(refs, indexed, _MAX_BYTES, policy, 500, False, width if fused else 0)
                parts = plan if fused else list(tiles(plan, width))
                elapsed = perf_counter_ns() - begin
                if repeat:
                    results[fused].append(elapsed)
                    continue
                data = [(x.refs, x.payload, x.useful, x.selected, x.ranges.tobytes(), x.scatter.tobytes())
                        for x in parts]
                if not fused:
                    reference = data
                elif data != reference:
                    raise AssertionError("fused C4 tile mismatch")
    for fused, values in results.items():
        yield dict(fused=fused, policy=policy, tile_pages=width, count=len(values),
                   plan_and_split_ns=dict(zip(("p50", "p95", "p99"),
                                              map(int, np.percentile(values, [50, 95, 99])))))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lab-root", type=Path, required=True)
    parser.add_argument("--rounds", type=int, default=12)
    parser.add_argument("--tile-pages", type=int, help="also compare indexed native plans and splitting")
    args = parser.parse_args()
    if args.tile_pages is not None and not 1 <= args.tile_pages <= 65:
        parser.error("select 1..65 pages per tile")
    if args.rounds < 2:
        parser.error("use at least two rounds for alternating order")
    batches = inputs(args.lab_root)
    policies = ("exact", "adaptive", "scale-span")
    result = dict(scope="CPU only, sequential destination slots, pageable descriptor copy",
                  batch_count=len(batches), rounds=args.rounds,
                  measurements=[row for policy in policies for row in run(batches, policy, args.rounds)])
    if args.tile_pages:
        result["indexed_plan_tiles"] = [row for policy in policies
                                        for row in compare_tiles(batches, policy, args.rounds, args.tile_pages)]
    print(json.dumps(result))


if __name__ == "__main__":
    main()
