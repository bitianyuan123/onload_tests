"""Compare old, expanded and compact CPU memory runs in forward and reverse order."""
import argparse
import csv
from collections import defaultdict
from math import ceil
from pathlib import Path


def summary(directory, out, trees=("B", "M")):
    writer = csv.writer(out, lineterminator="\n")
    fields = ("cpu_ns", "wall_ns", "release_cpu_ns")
    writer.writerow(["tree", "route", "shape", "order", "revision", "steps", "keys", "intervals",
                     *(f"{name}_p{q}" for name in fields for q in (50, 99))])
    for tree in trees:
        trace = None
        for order in ("ab", "ba"):
            for rev in ("old", "expanded", "compact"):
                path = directory / f"{tree}-{rev}-{order}.csv"
                groups = defaultdict(list)
                with path.open() as f:
                    rows = list(csv.DictReader(f))
                evidence = [tuple(r[k] for k in ("mode", "requests", "misses", "step", "digest", "keys", "intervals"))
                            for r in rows]
                if not evidence or trace is not None and evidence != trace:
                    raise ValueError(f"unpaired inputs or results in {path}")
                trace = evidence
                for r in rows:
                    groups[r["mode"], r["requests"] + "x" + r["misses"]].append(r)
                if len(groups) != 8 or len({len(g) for g in groups.values()}) != 1:
                    raise ValueError(f"incomplete matrix in {path}")
                for (mode, shape), g in groups.items():
                    if [int(r["step"]) for r in g] != list(range(len(g))):
                        raise ValueError(f"out-of-order samples in {path}")
                    cols = [sorted(int(r[k]) for r in g) for k in fields]
                    writer.writerow([tree, mode, shape, order, rev, len(g), g[0]["keys"], g[0]["intervals"],
                                     *(col[ceil(q * len(g) / 100) - 1] for col in cols for q in (50, 99))])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--tree", choices=("B", "M"))
    args = parser.parse_args()
    with args.output.open("x", newline="") as out:
        summary(args.directory, out, [args.tree] if args.tree else ("B", "M"))
