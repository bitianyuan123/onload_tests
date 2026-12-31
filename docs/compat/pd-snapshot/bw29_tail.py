"""Pool matched ftrace repetitions and separate time on the caller's critical path."""

import argparse
import csv
import hashlib
from math import ceil
from pathlib import Path
from statistics import mean
import sys

from probe_pd import require


def interval(d):
    def caller(key):
        return sum(d[phase + "_caller_" + key + "_ns"] for phase in ("read", "release"))

    queued = caller("runnable") + caller("preempt") + caller("wake_run")
    overlap = caller("blocked_reader_runnable")
    require(
        0 <= overlap <= caller("blocked")
        and queued >= 0
        and queued + caller("blocked") <= d["total_ns"] == d["read_ns"] + d["release_ns"],
        "overlapping states",
    )
    return (
        d["total_ns"],
        d["read_ns"],
        d["release_ns"],
        queued,
        overlap,
        d["release_cpu_ns"] + d["read_cpu_ns"],
    )


def summarize(group, rows):
    ordered = sorted(rows)
    n = len(ordered)
    require(n >= 128, "short capture")
    cut = ceil(0.99 * n) - 1
    for label, selected in (
        ("middle", ordered[n // 4 : 3 * n // 4]),
        ("top1pct", ordered[cut:]),
        ("ge_1ms", [x for x in ordered if x[0] >= 1000000]),
    ):
        values = [round(mean(col) / 1000, 3) for col in zip(*selected)] if selected else [""] * 6
        yield [
            group,
            label,
            n,
            ordered[cut][0] / 1000,
            len(selected),
            sum(2 * (row[3] + row[4]) >= row[0] for row in selected),
            *values,
        ]


def export(archive, index, repetitions):
    groups = {}
    with index.open() as fp:
        for item in csv.DictReader(fp):
            case = item["case"]
            group, rep = case.rsplit("-", 1)
            if rep not in repetitions:
                continue
            require(Path(case).name == case and item["lost"] == "0", "invalid trace")
            path = archive / case / "waves.csv"
            require(
                hashlib.sha256(path.read_bytes()).hexdigest() == item["source_csv_sha256"],
                "trace digest mismatch",
            )
            with path.open() as source:
                rows = [interval({k: int(v) for k, v in row.items()}) for row in csv.DictReader(source)]
            require(len(rows) == int(item["waves"]), "missing waves")
            series = groups.setdefault(group, {})
            require(rep not in series, "duplicate repetition")
            series[rep] = rows
    require(groups and all(set(series) == repetitions for series in groups.values()), "unmatched repetitions")
    out = csv.writer(sys.stdout, lineterminator="\n")
    out.writerow(
        [
            "case",
            "subset",
            "n",
            "p99_us",
            "selected",
            "ge_half",
            "total_us",
            "read_us",
            "release_us",
            "caller_queued_us",
            "blocked_with_reader_queued_us",
            "process_cpu_us",
        ]
    )
    for group, series in sorted(groups.items()):
        out.writerows(summarize(group, [row for series_rows in series.values() for row in series_rows]))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive", type=Path)
    p.add_argument("index", type=Path)
    p.add_argument("--repetitions", required=True)
    args = p.parse_args()
    export(args.archive, args.index, set(args.repetitions.split(",")))
