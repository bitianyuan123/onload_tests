"""Fixed-plan CTP READ. Per-context resources, global row count, no traffic by default."""
import argparse
import json
import os

import bw14_multi
import bw17_layout as pages17
from bw5_native import check, sq_period


RESIDENT = {"resident":"tail", "static":"static"}
ENGINES = ("system", "private", "encoded", *RESIDENT)


def parser():
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("paths")
    p.add_argument("trial", type=int)
    p.add_argument("--schedule", choices=("aiv", "pull", "ring"), default="aiv")
    p.add_argument("--engine", choices=ENGINES, default="system")
    p.add_argument("--notify", choices=("plain", "each", "tail"), default="each")
    p.add_argument("--mode", choices=("batch", "stream", "checked"), default="stream")
    p.add_argument("--workers", choices=("single", "split"), default="single")
    p.add_argument("--placement", choices=("first-touch", "bind"), default="first-touch")
    p.add_argument("--size", type=int, choices=(584,656), default=584)
    p.add_argument("--queues", type=int, choices=(1,2,4,8), default=4)
    p.add_argument("--burst", type=int, choices=(2,4), help="stream plan repetitions per step")
    p.add_argument("--order-bits", type=int, choices=range(8),
                   help="system ring each only: 1 completion order, 2 placement, 4 checkpoint fence")
    p.add_argument("--stock-ring", action="store_true", help="ordinary system ring without exclusive policy")
    p.add_argument("--progress", action="store_true", help="sample each SQ during a long ring trial")
    p.add_argument("--linear-cq", action="store_true", help="check exact ordered WR IDs without a slot table")
    for key in ("threads", "db-group"):
        p.add_argument("--"+key, type=int, choices=(1,2,4,8), default=1 if key=="db-group" else None)
    p.add_argument("--chain", type=int, choices=(16,32,64,128,256))
    for key, default in (("depth",None),("group-wr",None),("poll",64),("slots",65536),("rows",8192),
                         ("seed",2027),("jfs",8192),("jfc",16384),("jfr",256),("jfs-sge",1),("steps",None)):
        p.add_argument("--"+key, type=int, default=default)
    for flag in ("source-reg-mib", "plan-banks", "refill-posts"):
        p.add_argument("--"+flag, type=int)
    p.add_argument("--dest-reg-mib", type=int)
    p.add_argument("--source-thp", choices=("off","on"))
    p.add_argument("--dest-thp", choices=("off","on"))
    for flag in ("source-huge-mib", "dest-huge-mib"):
        p.add_argument("--"+flag, type=int, choices=(2,32,512,1024))
    for flag in ("stats", "shared-jfc", "lock-free", "repeat-bank"):
        p.add_argument("--"+flag, action="store_true")
    pages17.add_options(p)
    action = p.add_mutually_exclusive_group()
    action.add_argument("--run", action="store_true")
    action.add_argument("--describe", action="store_true", help="offline geometry only, no config or hardware required")
    return p


def geometry(a):
    check(not (a.source_thp and a.source_huge_mib or a.dest_thp and a.dest_huge_mib),
          "choose THP or HugeTLB per endpoint")
    if a.order_bits is not None:
        check(a.schedule == "ring" and a.mode == "stream" and a.engine == "system" and a.notify == "each"
              and not a.linear_cq, "flag isolation requires system each ring without linear CQ")
    if a.dest_reg_mib is not None:
        check(512 <= a.dest_reg_mib <= 16384, "invalid destination registration")
    aliases = a.paths.split(",")
    n, j = len(aliases), a.queues
    check(n in (1,2,4) and all(aliases) and len(set(aliases)) == n, "use 1, 2 or 4 distinct aliases")
    pull, aiv = a.schedule == "pull", a.schedule == "aiv"
    t = a.threads or (1 if pull else min(2,j))
    chain = a.chain or (32 if pull else 128)
    check(j % t == 0 and (not aiv or chain == 128) and (not pull or chain == 32), "SQ ownership or post length")
    check(a.rows > 0 and a.rows % (n*j*chain) == 0, "assign whole posts to every SQ")
    span = a.rows//(n*j)
    stream = a.mode == "stream"
    check(not a.stock_ring or (a.engine=="system" and stream and a.schedule=="ring" and a.notify=="plain"
          and a.db_group==1 and not a.progress), "stock ring requires an unmodified system stream")
    check(stream or a.burst is None, "burst override is for streams")
    burst = (a.burst or 4) if stream else 1
    check(not a.progress or (a.schedule=="ring" and stream), "progress requires continuous ring")
    check(not a.linear_cq or (a.schedule=="ring" and stream and a.notify=="each"),
          "linear retirement requires ordered all-signaled ring")
    budget = a.depth if a.depth is not None else (4096 if pull else 2048)
    check(budget > 0 and budget % j == 0, "split the WR budget evenly")
    depth = min(budget//j, span) if not stream else budget//j
    check(not stream or depth <= span*(burst if a.schedule=="ring" else 1), "increase --rows to cover the requested stream depth")
    check(chain <= depth <= a.jfs <= a.jfc and (not aiv or depth < a.jfs), "inconsistent SQ/JFC capacity")
    check(a.jfs % chain == 0 and 1 <= a.jfs_sge <= 13 and 1 <= a.jfr <= 32768
          and not a.jfr & (a.jfr-1) and 1 <= a.poll <= 64, "resource configuration")
    check(span*j*burst <= a.slots, "insufficient source footprint")
    check(0 < a.seed < 2**32 and a.slots > 0 and not a.slots & (a.slots-1), "source geometry")
    check(a.workers=="single" or n>1, "split requires multiple contexts")
    check(not a.repeat_bank or (a.plan_banks or 0)>1, "repeat-bank requires multiple banks")
    if a.plan_banks is not None:
        check(1 <= a.plan_banks <= 64 and a.engine in ("system","private") and a.mode!="checked"
              and span*j*burst*a.plan_banks <= a.slots, "rotating bank footprint or replay mode")
    scheduled = aiv or pull
    check(not scheduled or (a.notify != "plain" and a.db_group == 1), "schedulers require ordered groups and one post per submit")
    check(not a.shared_jfc or (scheduled and a.engine=="system" and t < j), "shared send JFC requires stock scheduler and T<J")
    check(not a.shared_jfc or a.jfc >= depth*(j//t), "shared send JFC cannot cover every outstanding WR")
    if a.mode == "checked" or (not stream and not scheduled):
        check(not scheduled and a.engine=="system" and a.notify=="plain" and a.db_group==1,
              "use ring system plain for the checked control or unscheduled batch")
    waves = 2 if aiv and (stream or span > depth) else 1
    check(depth % waves == 0, "partial wave")
    default_group = depth//waves if scheduled else min(256,depth)
    group = a.group_wr if a.group_wr is not None else default_group
    if a.notify == "plain":
        check(a.group_wr is None, "plain has no ordered checkpoints")
        group = 0
    else:
        check(group % chain == 0 and group//chain in (1,2,4,8,16,32,64)
              and span % group == 0 and group <= depth, "partial or unsupported checkpoint group")
        check(not scheduled or group == depth//waves, "scheduler depth must match group and wave count")
    check(span % (chain*a.db_group) == 0 and chain*a.db_group <= depth, "incomplete submit")
    if a.engine in RESIDENT:
        check(a.notify=="tail", "resident SQ requires --notify tail")
        sq_period(a.rows//n, j, burst, group)
    if a.steps is not None:
        check(1 <= a.steps <= (262144 if stream else 4096) and a.steps*span*j*burst <= 1<<30,
              "steps or WR total exceeds the per-context limit")
    plan = {}
    if pages17.enabled(a):
        check(a.mode != "checked" and not a.repeat_bank and a.plan_banks in (None,1), "page test needs fixed replay")
        pages17.validate(a, a.rows//n, a.slots, a.size)
        check(a.slots <= (a.source_reg_mib or (2048 if a.source_huge_mib == 1024 else 512))*1024,
              "source registration too small")
        plan["page_plan"] = pages17.expected(a.slots, a.page_kib, a.page_count, a.unique_rows, a.page_order, a.seed)
    return dict(**plan, contexts=n, sqs=n*j, plan_period_per_sq=span*burst, issuers=n*t,
                chain=chain, group_wr=group, requested_budget_per_context=budget,
                budget_per_sq=depth, total_budget=n*j*depth, rows=a.rows, payload_bytes=a.rows*a.size,
                logical_posts=a.rows//chain, submits=a.rows//(chain*a.db_group),
                success_cqes=a.rows//group if a.notify=="tail" else a.rows,
                burst=burst)


def options(a, env):
    g = geometry(a)
    steps = a.steps if a.steps is not None else dict(checked=8, batch=256, stream=8192)[a.mode]
    opts = ["--root",env["RAW"],"--probe",env["PROBE"],"--config",env["CFG_RAW"],
            "--port",env["PORT"],"--priority",env["PRIORITY"],"--side",env["SIDE"],
            "--workers",a.workers,"--paths",a.paths,"--trial",a.trial,"--mode",a.mode,
            "--threads",g["issuers"],"--queues",g["sqs"],"--depth",g["total_budget"],"--rows",a.rows,
            "--chain",g["chain"],"--steps",steps,"--bytes",a.size,"--poll",a.poll,
            "--seed",a.seed,"--source-slots",a.slots,"--jfs",a.jfs,"--jfc",a.jfc,
            "--jfr",a.jfr,"--jfs-sge",a.jfs_sge,"--placement",a.placement]
    opts.extend(["--burst",g["burst"]])
    if pages17.enabled(a):
        opts.extend(["--source-stride",1024])
        for key in pages17.FIELDS:
            opts.extend(["--"+key.replace("_","-"),getattr(a,key)])
    if a.order_bits is not None:
        opts.extend(["--order-bits",a.order_bits])
    if a.progress:
        opts.append("--progress")
    if a.linear_cq:
        opts.append("--linear-cq")
    for key in ("source_reg_mib","dest_reg_mib","source_thp","dest_thp","source_huge_mib","dest_huge_mib","plan_banks","refill_posts"):
        if getattr(a,key) is not None:
            opts.extend(["--"+key.replace("_","-"),getattr(a,key)])
    if a.repeat_bank:
        opts.append("--repeat-bank")
    if not a.run:
        opts.append("--plan-only")
    if (a.mode == "stream" and not a.stock_ring) or a.schedule != "ring":
        opts.append("--exclusive")
    if a.schedule != "ring":
        opts.extend(["--schedule",a.schedule])
    if g["group_wr"]:
        opts.extend(["--cqe-group" if a.notify=="tail" else "--order-group",g["group_wr"]//g["chain"]])
    if a.engine in RESIDENT:
        opts.extend(["--sq-reuse",RESIDENT[a.engine]])
    for enabled, flag in ((a.engine!="system","--private-provider"), (a.engine in ("encoded",*RESIDENT),"--wqe-replay"),
                          (a.shared_jfc,"--shared-jfc"),(a.lock_free,"--lock-free"),(a.stats,"--queue-stats")):
        if enabled:
            opts.append(flag)
    if a.db_group != 1:
        opts.extend(["--db-group",a.db_group])
    return list(map(str,opts))


if __name__ == "__main__":
    os.umask(0o077)
    args = parser().parse_args()
    if args.describe:
        print(json.dumps(geometry(args), sort_keys=True))
    else:
        bw14_multi.main(options(args,os.environ))
