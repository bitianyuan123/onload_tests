"""Compare two complete ABBA blocks from bw17_row_bench.cpp without pooling percentiles."""
import argparse
import csv
from pathlib import Path
from statistics import median
import sys

SHAPES = {(order, batch, miss) for order in (0, 1)
          for batch, miss in ((1, 200), (4, 64), (16, 200), (64, 128), (1, 8192))}
PHASES = ("total50", "total99", "select50", "snapshot50", "dedup50", "build50", "sort50", "merge50", "validate50")
ARMS = (0, 1, 1, 0) * 2


def load(paths):
    runs = [{} for _ in ARMS]
    if len(paths) not in (1, len(ARMS)) or len({p.resolve() for p in paths}) != len(paths):
        raise ValueError("supply eight distinct ABBA ABBA CSVs or a single combined CSV")
    for number, path in enumerate(paths, 1):
        with path.open(newline="") as handle:
            for values in csv.DictReader(handle):
                row = {k: int(v) for k, v in values.items()}
                trial = row.pop("trial") if len(paths) == 1 else number
                key = (row["sorted"], row["batch"], row["miss"])
                if not 1 <= trial <= len(ARMS) or row["fast"] != ARMS[trial - 1] or row["samples"] != 256:
                    raise ValueError(f"unexpected arm or sample count at {path} {key}")
                if any(val < 0 for val in row.values()) or not 0 < row["total50_ns"] <= row["total99_ns"]:
                    raise ValueError(f"invalid metric at {path} {key}")
                if key in runs[trial - 1]:
                    raise ValueError(f"duplicate at {path} {key}")
                runs[trial - 1][key] = row
    if any(run.keys() != SHAPES for run in runs):
        raise ValueError("incomplete shape set")
    return runs


def compare(runs):
    for key in sorted(SHAPES):
        rows = [run[key] for run in runs]
        if len({r["checksum"] for r in rows}) != 1:
            raise ValueError(f"plan checksum mismatch at {key}")
        result = dict(zip(("sorted", "batch", "miss"), key))
        for name in PHASES:
            values = [r[name + "_ns"] for r in rows]
            a, b = [median(v for x, v in zip(ARMS, values) if x == arm) for arm in (0, 1)]
            result[name + "_ref_ns"] = a
            result[name + "_fast_ns"] = b
            if name.startswith("total"):
                result[name + "_drop_pct"] = round(100 * (1 - b / a), 2)
                result[name + "_wins"] = sum(
                    values[i + 1] + values[i + 2] < values[i] + values[i + 3] for i in (0, 4)
                )
        yield result


def write(handle, rows):
    table = csv.DictWriter(handle, fieldnames=rows[0], lineterminator="\n")
    table.writeheader()
    table.writerows(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csvs", nargs="+", type=Path)
    parser.add_argument("--combine", type=Path)
    args = parser.parse_args()
    runs = load(args.csvs)
    summary = list(compare(runs))
    if args.combine:
        with args.combine.open("x", newline="") as handle:
            write(handle, [dict(trial=i, **r) for i, group in enumerate(runs, 1) for r in group.values()])
    write(sys.stdout, summary)
