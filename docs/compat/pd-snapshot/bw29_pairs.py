"""Balanced, isolated SHM comparisons. Inputs name CPU roles, never a machine size."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

from probe_pd import require

CASES = {
    "notify": (("00", ()), ("11", ())),
    "cost": (
        ("00", ()),
        ("11", ()),
        ("11", ("--mask", 1)),
        ("11", ("--owner", 0)),
        ("11", ("--view", 1)),
        ("11", ("--profile-off",)),
    ),
    "stats": (("11", ()), ("11", ("--direct-stats", 1))),
    "optimized": (("00", ()), ("00", ("--mask", 1, "--direct-stats", 1))),
    "retirement": (
        ("00", ("--mask", 1, "--direct-stats", 1)),
        ("00", ("--mask", 1, "--direct-stats", 1, "--owner", 0)),
    ),
    "placement": (("11", ("--free",)), ("11", ("--collide",)), ("11", ())),
    "reuse": (("11", ()), ("11", ("--period", 1))),
    "snapshot": (("11", ("--trace",)), ("11", ("--trace", "--shared", 0)), ("11", ("--trace", "--mask", 1))),
}


def order(arms, rounds):
    for i in range(rounds):
        yield from ((i, j, arms[j]) for j in (range(len(arms)) if not i % 2 else reversed(range(len(arms)))))


def run(a):
    require(a.rounds % 2 == 0 and 2 <= a.rounds <= 16, "use full mirrored rounds")
    require(str(a.caller) not in a.readers.split(","), "default caller must be separate")
    script = Path(__file__).with_name("bw29_cpu.py")
    env = {k: v for k, v in os.environ.items() if not k.startswith("DS_NATIVE_READ_")}
    env.update(OPENBLAS_NUM_THREADS="1", MKL_NUM_THREADS="1", OMP_NUM_THREADS="1")
    if a.preset == "indexed":
        for key in ("ROW_MASK", "RADIX_SORT", "ROW_SORT", "PARENT_SLOTS", "SPAN_VIEW"):
            env["DS_NATIVE_READ_" + key] = "1"
    with a.output.open("x") as out:
        for i, j, (mode, flags) in order(CASES[a.case], a.rounds):
            cmd = [
                sys.executable,
                "-B",
                script,
                a.ds,
                a.binding,
                "--readers",
                a.readers,
                "--turns",
                a.turns,
                "--mode",
                mode,
                "--seed",
                a.seed,
                "--batch",
                a.batch,
            ]
            if a.preset == "indexed":
                cmd.extend(("--view", 1))
            if "--free" not in flags:
                cpu = a.readers.split(",")[0] if "--collide" in flags else a.caller
                cmd.extend(("--caller", cpu))
            cmd.extend(f for f in flags if f not in ("--free", "--collide"))
            row = json.loads(
                subprocess.check_output(list(map(str, cmd)), text=True, env=env, timeout=a.timeout)
            )
            require(row["probe"] == "none" and not row["io"] and row["n"] == a.turns, "invalid replay")
            print(json.dumps(dict(case=a.case, round=i, arm=j, preset=a.preset, **row)), file=out, flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("ds", type=Path)
    p.add_argument("binding", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--case", choices=CASES, required=True)
    p.add_argument("--preset", choices=("bw28", "indexed"), default="bw28")
    p.add_argument("--rounds", type=int, default=4)
    p.add_argument("--readers", required=True)
    p.add_argument("--caller", required=True, type=int)
    p.add_argument("--batch", type=int, default=16)
    p.add_argument("--turns", type=int, default=1024)
    p.add_argument("--seed", type=int, default=2027)
    p.add_argument("--timeout", type=int, default=180)
    args = p.parse_args()
    if args.case == "cost" and args.preset != "bw28":
        p.error("cost includes a span-view contrast, use --preset bw28")
    run(args)
