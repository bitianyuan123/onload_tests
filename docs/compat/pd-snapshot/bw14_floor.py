"""Generate matched fixed-plan READs with progressively less host work. Preview by default."""
import argparse
import os

import bw14_multi
from bw5_native import check

ARMS = ("check", "stock", "ordered", "private", "encoded", "tail", "db2", "db4", "db8",
        "aiv", "aiv-shared", "pull", "pull-shared")


def options(a, env):
    n = len(a.paths.split(","))
    check(n in (1,2,4) and a.queues % a.threads == 0, "threads must divide queues on each context")
    check(a.rows % n == 0 and a.rows//n >= 128*a.queues, "insufficient per-context rows")
    check(a.rows//n * 4 <= a.slots, "insufficient source footprint")
    scheduled = a.arm.startswith(("pull", "aiv"))
    check(scheduled or not a.tail_only, "--tail-only is for AIV or Pull")
    chain = 32 if a.arm.startswith("pull") else 128
    if a.arm.startswith("db"):
        width = chain * int(a.arm[-1])
        check(a.depth >= a.queues*width, f"{a.arm} needs --depth >= {width*a.queues} per context")
        check(a.rows % (n*a.queues*width) == 0,
              f"use a multiple of {n*a.queues*width} rows to fill every doorbell")
    opts = ["--root",env["RAW"],"--probe",env["PROBE"],"--config",env["CFG_RAW"],
            "--port",env["PORT"],"--priority",env["PRIORITY"],"--side",env["SIDE"],
            "--workers",a.workers,"--paths",a.paths,"--trial",a.trial,"--mode","checked" if a.arm=="check" else "stream",
            "--threads",a.threads*n,"--queues",a.queues*n,"--depth",a.depth*n,"--rows",a.rows,
            "--chain",chain,"--steps",a.steps if a.steps is not None else (8 if a.arm=="check" else 8192),
            "--bytes",a.size,"--poll",a.poll,"--seed",2027,"--source-slots",a.slots,
            "--jfs",a.jfs,"--jfc",a.jfc,"--placement",a.placement]
    if not a.run:
        opts.append("--plan-only")
    if a.stats:
        opts.append("--queue-stats")
    if a.arm not in ("stock","check"):
        opts.append("--exclusive")
        if scheduled:
            mode = a.arm.partition("-")[0]
            quantum = (2 if mode=="aiv" else 1)*chain*a.queues
            check(a.depth % quantum == 0, "group must fit queue and pipeline depth")
            group = a.depth//quantum
            check(group in (1,2,4,8,16,32,64), "unsupported schedule group, adjust --depth")
            opts.extend(["--schedule",mode,"--cqe-group" if a.tail_only else "--order-group",group])
            if a.arm.endswith("-shared"):
                opts.append("--shared-jfc")
        else:
            if a.arm != "ordered":
                opts.append("--private-provider")
            if a.arm in ("ordered","private","encoded"):
                opts.extend(["--order-group",2])
            else:
                opts.extend(["--cqe-group",2])
            if a.arm not in ("ordered","private"):
                opts.append("--wqe-replay")
            if a.arm.startswith("db"):
                opts.extend(["--db-group",int(a.arm[-1])])
    return list(map(str,opts))


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("paths")
    p.add_argument("arm", choices=ARMS)
    p.add_argument("trial", type=int)
    p.add_argument("--workers", choices=("single","split"), default="single")
    p.add_argument("--placement", choices=("first-touch","bind"), default="first-touch")
    p.add_argument("--size", type=int, choices=(584,656), default=584)
    p.add_argument("--queues", type=int, choices=(1,2,4,8), default=4)
    p.add_argument("--threads", type=int, choices=(1,2,4,8), default=2)
    for key, default in (("depth",4096),("poll",64),("slots",65536),("rows",8192),
                         ("jfs",8192),("jfc",16384),("steps",None)):
        p.add_argument("--"+key,type=int,default=default)
    p.add_argument("--tail-only",action="store_true",help="AIV/Pull: request completion only at each SQ group tail")
    p.add_argument("--run",action="store_true")
    p.add_argument("--stats",action="store_true")
    return p


if __name__ == "__main__":
    os.umask(0o077)
    bw14_multi.main(options(parser().parse_args(),os.environ))
