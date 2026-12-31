"""Run the C++ DS path with deterministic SHM row identities; no network or GPU timings."""

import argparse
import csv
from io import StringIO
from math import ceil
import os
from pathlib import Path
from statistics import median
import subprocess
import sys

from probe_pd import require

SWITCHES = (
    "FAST_ROWS",
    "DENSE_PLAN",
    "LINEAR_PLAN",
    "PHYSICAL_INDEX",
    "COMPACT_PLAN",
    "PARENT_SLOTS",
    "RADIX_SORT",
    "ROW_SORT",
    "CLIENT_RANGES",
)
ARMS = {
    "base": (0, 0, 0),
    "wide": (1, 0, 0),
    "spill": (0, 1, 0),
    "both": (1, 1, 0),
    "reuse": (0, 0, 512),
    "all": (1, 1, 512),
}
TIMERS = "cpu wall select lookup snapshot lock dedup build sort merge validate bind route issue_and_tags release".split()


def summarize(data, batch, chunk, steps, warm):
    rows = list(csv.DictReader(StringIO(data)))
    count = batch * 64 // chunk
    require(len(rows) == count * (steps + warm), "incomplete trace")
    for k, row in enumerate(rows):
        step, window = divmod(k, count)
        require(
            int(row["step"]) == step
            and int(row["start"]) == window * chunk
            and int(row["wrs"]) == chunk
            and 0 < int(row["posts"]) <= chunk
            and 0 <= int(row["identities"]) <= int(row["hits"]) <= int(row["parents"]) <= chunk
            and int(row["grant_checks"]) == int(row["parents"]),
            "bad indexed window",
        )
    steady = rows[count * warm :]
    result = {"windows": len(steady)}
    for key in TIMERS + ["parents", "hits", "identities", "posts", "wrs"]:
        values = sorted(int(row[key]) for row in steady)
        result[key] = median(values)
        if key in ("cpu", "wall"):
            result[key + "_p99"] = values[ceil(len(values) * 0.99) - 1]
    for key in ("minflt", "voluntary", "preempted"):
        result[key] = sum(int(row[key]) for row in steady)
    return result


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("binary", type=Path)
    cli.add_argument("--batch", type=int, default=256)
    cli.add_argument("--context", type=int, default=131072)
    cli.add_argument("--chunk", type=int, default=4096)
    cli.add_argument("--steps", type=int, default=128)
    cli.add_argument("--warm", type=int, default=16)
    cli.add_argument("--shared", type=int, default=1, choices=(0, 1))
    cli.add_argument("--arms", nargs="+", choices=ARMS, default=list(ARMS))
    cli.add_argument("--rounds", type=int, default=2)
    args = cli.parse_args()
    require(0 < args.steps and 0 <= args.warm and 0 < args.rounds, "empty series")
    fields = ("batch", "context", "chunk", "shared")
    writer = None
    for r in range(args.rounds):
        names = args.arms[r % len(args.arms) :] + args.arms[: r % len(args.arms)]
        for position, arm in enumerate(names + names[::-1]):
            wide, overflow, scratch = ARMS[arm]
            settings = dict.fromkeys(SWITCHES, 1)
            settings.update(
                WIDE_ORDINALS=wide, BIND_OVERFLOW=overflow, SCRATCH_KIB=scratch, SPARSE_MASK=0, ROW_MASK=0
            )
            env = {**os.environ, **{"DS_NATIVE_READ_" + k: str(v) for k, v in settings.items()}}
            cmd = [
                args.binary.resolve(),
                *map(str, (args.batch, args.context, args.chunk, args.steps + args.warm, args.shared)),
            ]
            data = subprocess.check_output(cmd, env=env, text=True)
            row = {k: getattr(args, k) for k in fields}
            row.update(round=r, position=position, arm=arm)
            row.update(summarize(data, args.batch, args.chunk, args.steps, args.warm))
            if writer is None:
                writer = csv.DictWriter(sys.stdout, fieldnames=row, lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)
            sys.stdout.flush()


if __name__ == "__main__":
    main()
