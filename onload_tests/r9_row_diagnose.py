"""Summarize adaptive row paths, retaining actual tail samples from a diagnostic step log."""

import argparse
from collections import Counter, defaultdict
import json
from math import ceil
from pathlib import Path


def summarize(records):
    groups = defaultdict(list)
    schedule = Counter()
    for i, step in enumerate(records):
        c = step["evidence"]["transfer"]
        if (step["step"] != i or c.get("row_batches") != 1 or not 0 <= c["row_unique_hits"] <= c["row_unique"]
                or step["wall_ns"] <= 0 or step["thread_cpu_ns"] < 0):
            raise ValueError("expected consecutive timed row-cache batches")
        n = c["row_unique"] - c["row_unique_hits"]
        bucket = str(n) if n <= 2 else "3-8" if n <= 8 else "9-31" if n <= 31 else "32+"
        actions = [k for k in ("hot", "serial", "parallel", "stream", "bypass") if c.get("row_policy_" + k)]
        if len(actions) > 1:
            raise ValueError("multiple row decisions in one batch")
        action = actions[0] if actions else "fixed"
        actual = "hot" if not n else "overlap" if c.get("row_overlap_batches") else "serial"
        schedule[action, actual] += 1
        for label in ("all", bucket):
            groups[label].append(step)
    if not groups:
        raise ValueError("no row samples")
    result = {}
    for label, group in groups.items():
        group.sort(key=lambda row: row["wall_ns"])
        sample = group[ceil(0.99 * len(group)) - 1]
        actual = sample["evidence"]["transfer"]
        summary = {k: v for k, v in actual.items() if k.startswith(("row_", "pull_", "host_cache_")) and v}
        result[label] = dict(n=len(group), p50_ns=group[(len(group)-1)//2]["wall_ns"],
                             p99_ns=sample["wall_ns"] if len(group) >= 1000 else None,
                             diagnostic_rank_step=sample["step"], wall_ns=sample["wall_ns"],
                             thread_ns=sample["thread_cpu_ns"], counters=summary)
    return dict(schedule={a + "/" + b: n for (a, b), n in schedule.items()}, by_cold_rows=result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("log", type=Path)
    args = parser.parse_args()
    with args.log.open() as stream:
        print(json.dumps(summarize(map(json.loads, stream)), allow_nan=False))


if __name__ == "__main__":
    main()
