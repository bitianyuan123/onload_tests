"""BW10 raw READ experiments. One invocation prepares or runs exactly one endpoint."""
import argparse
import json
import os
from pathlib import Path
import shlex
import subprocess

from bw5_native import check


def params(*, threads=2, queues=4, depth=2048, chain=128, rows=8192, size=584,
           schedule="base", signal="each", group=2, jfs=8192, jfc=16384, mode="stream",
           profile="stock", stats=False):
    flags = ["--threads", threads, "--queues", queues, "--depth", depth, "--chain", chain,
             "--bytes", size, "--jfs", jfs, "--jfc", jfc, "--rows", rows, "--mode", mode]
    if signal != "plain":
        flags += ["--schedule", schedule, "--exclusive",
                  "--order-group" if signal == "each" else "--cqe-group", group]
    if mode == "batch":
        flags += ["--burst", 1, "--steps", 1024]
    if stats:
        flags.append("--queue-stats")
    return [profile, *map(str, flags)]


def cases(n=1):
    check(n in (1, 2, 4), "select 1, 2 or 4 raw devices")
    if n != 1:
        for t in (1, 2, 4):
            for schedule in ("base", "aiv"):
                for signal in ("each", "tail"):
                    yield (f"scale-{schedule}-{signal}-t{t}",
                           params(queues=4*n, threads=t*n, depth=2048*n,
                                  schedule=schedule, signal=signal))
        return
    for kind in ("aiv", "pull"):
        original = (dict(threads=2, chain=128, group=2, depth=2048) if kind == "aiv" else
                    dict(threads=1, chain=32, group=32, depth=4096))
        for schedule in ("base", kind):
            for signal in ("each", "tail"):
                label = f"{kind}-{schedule}-{signal}"
                for size in (584, 656, 1968):
                    yield f"{label}-{size}", params(**original, schedule=schedule, signal=signal, size=size)
                yield label+"-stats", params(**original, schedule=schedule, signal=signal, stats=True)
                if schedule != "base":
                    for rows, queues in ((8192, 4), (256, 2)):
                        args = original | dict(depth=original["depth"]*queues//4)
                        yield f"{label}-p99-{rows}", params(**args, mode="batch", rows=rows, queues=queues,
                                                            schedule=schedule, signal=signal)
    # Keep total depth and group size fixed when varying only SQ count or issuer count.
    for q in (1, 2, 4, 8):
        for t in (1, 2, 4, 8):
            if t <= q:
                yield f"sq-q{q}-t{t}", params(queues=q, threads=t, depth=4096)
    for d in (1024, 2048, 4096, 8192, 16384, 32768):
        yield f"depth-d{d}", params(depth=d)
    for chain in (16, 32, 64, 128, 256):
        yield f"chain-c{chain}", params(depth=4096, chain=chain, group=256//chain)
    for k in (1, 2, 4, 8, 16):
        for signal in ("each", "tail"):
            yield f"group-{signal}-g{k}", params(signal=signal, depth=8192, group=k)
    for jfs in (512, 1024, 2048, 4096, 8192):
        yield f"jfs-{jfs}", params(jfs=jfs)
    for jfc in (1024, 2048, 4096, 8192, 16384):
        yield f"jfc-{jfc}", params(jfs=1024, jfc=jfc)
    for schedule, chain, multiplier in (("aiv", 128, 2), ("pull", 32, 1)):
        for q in (2, 4, 8):
            for t in (1, 2, 4, 8):
                if t <= q:
                    k = 4096//(q*chain*multiplier)
                    yield f"{schedule}-q{q}-t{t}", params(schedule=schedule, threads=t, queues=q,
                                                         depth=4096, chain=chain, signal="tail", group=k)
    # Equal registered bytes for all write shapes, divisible by 1,5,9,13 SGEs.
    pool = ["--pool", str(4095 * 65536)]
    batch = ["write", *pool, "--mode", "batch", "--steps", "256", "--burst", "1", "--chain", "32",
             "--threads", "1", "--queues", "1", "--depth", "512"]
    yield "read-batch", ["stock", *batch[1:]]
    for g in (13, 64, 112):
        yield f"pack-r{g}", [*batch, "--pack-rows", str(g)]
    for g in (1, 5, 9, 13):
        yield f"write-batch-g{g}", [*batch, "--group", str(g)]
        yield f"write-g{g}", ["write", *pool, "--threads", "1", "--queues", "1", "--depth", "512", "--group", str(g), "--chain", "32"]


def main(catalog_fn=cases):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("action", choices=("list", "plan", "run"))
    ap.add_argument("paths", help="comma-separated path aliases")
    ap.add_argument("case", nargs="?")
    ap.add_argument("trial", nargs="?", type=int)
    ap.add_argument("--stats", action="store_true")
    ap.add_argument("--trace", action="store_true")
    ap.add_argument("--steps", type=int)
    ap.add_argument("--seed", type=int)
    ap.add_argument("--placement", choices=("first-touch","bind"))
    for knob in ("poll", "jfs", "jfc", "burst", "source-huge-mib", "dest-huge-mib", "source-reg-mib"):
        ap.add_argument("--"+knob, type=int)
    ap.add_argument("--perf", choices=("stat", "record", "cache", "spe"))
    ap.add_argument("--template", action="store_true")
    args = ap.parse_args()
    catalog = dict(catalog_fn(len(args.paths.split(","))))
    if args.action == "list":
        for name, flags in catalog.items():
            print(name, shlex.join(flags))
        return
    check(args.case in catalog and args.trial and args.trial > 0, "specify CASE TRIAL, use list first")
    extra = []
    if args.stats:
        extra.append("--queue-stats")
    if args.trace:
        extra.append("--trace")
    if args.perf:
        extra.extend(["--perf", args.perf])
    for knob in ("steps", "seed", "placement", "poll", "jfs", "jfc", "burst", "source_huge_mib", "dest_huge_mib", "source_reg_mib"):
        value = getattr(args, knob)
        if value is not None:
            extra.extend(["--"+knob.replace("_", "-"), str(value)])
    if args.template:
        extra.append("--wqe-replay")
    cmd = ["bash", str(Path(__file__).with_name("bw9_run.sh")), args.action, str(args.trial),
           args.paths, *catalog[args.case], *extra]
    if args.action == "plan":
        result = json.loads(subprocess.check_output(cmd))
        print(json.dumps(result | {"case": args.case}, separators=(",", ":")))
    else:
        os.execvp(cmd[0], cmd)


if __name__ == "__main__":
    main()
