"""Run one endpoint of a B089 sparse or perftest experiment. Credentials and addresses stay local."""
import argparse
import bw17_layout as pages17
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import signal
from contextlib import ExitStack
import time

from urma_topology import perftest


SQ_REUSE = {"tail":1, "static":2}


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def arguments(argv=None):
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("--config", type=Path, required=True, help="local JSON with paths, cpus and optional bind/peer")
    p.add_argument("--side", choices=("A", "B"), required=True)
    p.add_argument("--binary", type=Path, required=True)
    p.add_argument("--tool", choices=("sparse", "perftest"), default="sparse")
    p.add_argument("--paths", required=True, help="comma-separated local aliases, one independent process per item")
    p.add_argument("--op", choices=("read", "write"), default="read")
    p.add_argument("--route", choices=("ctp", "rtp", "standalone", "iodie", "port"), default="ctp")
    p.add_argument("--out", type=Path)
    p.add_argument("--plan-only", action="store_true")
    p.add_argument("--lock-free", action="store_true")
    p.add_argument("--split", action="store_true")
    p.add_argument("--provider-perf", action="store_true")
    p.add_argument("--trace", action="store_true")
    p.add_argument("--issuers", type=int, help="round-robin SQ owners (default one thread per SQ)")
    p.add_argument("--stream", action="store_true", help="fixed-plan ring with a single timed interval")
    p.add_argument("--schedule", choices=("base", "aiv", "pull"), default="base")
    p.add_argument("--shared-jfc", action="store_true", help="one ordered READ send JFC per issuer")
    p.add_argument("--queue-stats", action="store_true", help="time-integrate outstanding WRs per SQ")
    p.add_argument("--order-bits", type=int, choices=range(8))
    p.add_argument("--exclusive", action="store_true", help="dedicated raw CTP SQ experiment, synthetic READ only")
    p.add_argument("--private-provider", action="store_true", help="use paired private provider on issuing endpoint")
    p.add_argument("--wqe-replay", action="store_true", help="pre-encode a fixed plan in the matched private provider")
    p.add_argument("--sq-reuse", choices=tuple(SQ_REUSE),
                   help="pre-fill a private SQ, refresh only tail WRIDs or leave all WRIDs fixed")
    for key in ("order-group", "cqe-group"):
        p.add_argument("--"+key, choices=(0,1,2,4,8,16,32,64), type=int, default=0,
                       help="ordered chains per SQ group, with all notifications or tail-only")
    p.add_argument("--db-group", choices=(1,2,4,8), type=int, default=1, help="template chains per doorbell")
    p.add_argument("--memory", action="store_true", help="record backing and first-plan host page footprint")
    p.add_argument("--dispatch", choices=("api","provider"), default="api")
    p.add_argument("--dest-reg-mib", type=int)
    p.add_argument("--source-thp", choices=("off","on"))
    p.add_argument("--dest-thp", choices=("off","on"))
    for name in ("source-huge-mib", "dest-huge-mib"):
        p.add_argument("--"+name, type=int, choices=(0,2,32,512,1024), default=0)
    p.add_argument("--placement", choices=("legacy","cpu","first-touch","bind"), default="legacy",
                   help="use per-alias path_cpus; first-touch before registration; bind also enforces path_nodes")
    p.add_argument("--source-order", choices=("input","sorted","mapped"), default="input",
                   help="reorder seeded READs once; sorted packs destinations, mapped preserves output order")
    pages17.add_options(p)
    p.add_argument("--source-stride", type=int, default=0)
    p.add_argument("--source-seed", type=int, default=0, help="nonzero selects a reproducible slot permutation")
    p.add_argument("--source-reg-mib", type=int, default=0, help="explicit B registration, up to 16384 MiB")
    p.add_argument("--plan-banks", type=int, default=1)
    p.add_argument("--repeat-bank", action="store_true")
    p.add_argument("--source-offset", type=int, default=0)
    p.add_argument("--refill-posts", type=int, default=0)
    p.add_argument("--progress", action="store_true")
    p.add_argument("--linear-cq", action="store_true")
    p.add_argument("--pack-rows", type=int, default=0)
    p.add_argument("--source-slots", type=int, default=0)
    p.add_argument("--replay", action="store_true", help="reuse one plan, verify before/after only")
    p.add_argument("--backoff", type=int, default=0, help="max relax instructions on repeated empty polls")
    p.add_argument("--priority", type=int, choices=range(16))
    p.add_argument("--perf", choices=("off", "stat", "record", "cache", "spe"), default="off")
    p.add_argument("--jfs-sge", type=int, choices=range(1,14), help="single-destination READ, vary JFS allocation only")
    p.add_argument("--jfr", type=int, help="shared receive depth for a CTP READ control")
    p.add_argument("--ds-jfs", action="store_true", help="match the DataSystem RM send queue request (B089 or B131 perftest)")
    p.add_argument("--reuse", action="store_true")
    p.add_argument("--pattern", choices=("sorted", "input", "strided", "packed"), default="sorted")
    for key, default in (("rows", 8192), ("bytes", 584), ("requests", 1), ("pages", 2048),
                         ("steps", 64), ("burst", 1), ("group", 1), ("gap", 0), ("depth", 512),
                         ("chain", 32), ("jfs", 1024), ("jfc", 4096), ("poll", 16), ("min-active", 1),
                         ("cq-mod", 1), ("jettys", 1), ("iterations", 1048576), ("port", 0),
                         ("start", 0), ("trial", 0), ("timeout", 240), ("pool", 109051904)):
        p.add_argument("--" + key, type=int, default=default)
    args = p.parse_args(argv)
    args.issuers = args.jettys if args.issuers is None else args.issuers
    args.private_provider |= args.wqe_replay
    args.replay |= args.stream
    args.reuse |= args.replay
    if args.dest_reg_mib is not None or args.source_thp or args.dest_thp:
        check(args.tool == "sparse" and args.op == "read" and args.placement in ("first-touch","bind")
              and args.reuse and args.source_slots, "page policies require fixed READs with observed placement")
        check(not (args.source_thp and args.source_huge_mib or args.dest_thp and args.dest_huge_mib),
              "conflicting THP and HugeTLB settings")
        check(args.dest_reg_mib is None or 1 <= args.dest_reg_mib <= 16384, "bad destination pool")
    args.memory |= bool(args.schedule != "base" or args.source_stride or args.source_slots or args.source_reg_mib or args.source_seed or args.source_huge_mib or
                        args.dest_huge_mib or args.stream or args.dispatch == "provider" or
                        args.placement in ("first-touch","bind") or args.source_order != "input" or args.issuers != args.jettys)
    return args


def thread_count(args):
    return args.issuers if args.tool == "sparse" and args.side == ("A" if args.op == "read" else "B") else 1


def registration(args, source):
    huge = args.source_huge_mib if source else args.dest_huge_mib
    minimum = max(2 * args.pool, huge * 2**20)
    reg = args.source_reg_mib if source else getattr(args, "dest_reg_mib", None)
    size = reg * 2**20 if reg else 2 * max(args.pool, huge * 2**20 if huge in (2, 1024) else 0)
    check(minimum <= size <= 16*2**30, "registration outside permitted probe bounds")
    check(not huge or size % (huge * 2**20) == 0, "align the registration to the requested HugeTLB page")
    return size


def source_layout(args):
    check(0 <= args.source_seed < 2**32 and (not args.source_seed or args.pattern == "strided"),
          "seed requires synthetic strided source")
    if args.pattern in ("sorted","input"):
        check(not (args.source_stride or args.source_slots), "cannot alter indexed layout")
        return args.requests * args.pages * 64, args.bytes
    check(args.pattern == "strided" or not args.source_stride, "packed rows have no gap")
    stride = args.source_stride or (args.bytes if args.pattern == "packed" else (args.bytes + 63) // 64 * 64)
    check(args.bytes <= stride <= 2**21 and stride <= args.pool, "invalid source stride")
    slots = args.source_slots or (1 << ((args.pool//stride).bit_length()-1))
    limit = registration(args,True) if args.source_slots and args.reuse else args.pool
    check(args.rows <= slots <= 2**24 and slots & (slots-1) == 0 and slots*stride + getattr(args, "source_offset", 0) <= limit, "invalid source slots")
    return slots, stride


def bank_options(args):
    banks = getattr(args, "plan_banks", 1)
    repeat = getattr(args, "repeat_bank", False)
    phase = getattr(args, "source_offset", 0)
    refill = getattr(args, "refill_posts", 0)
    return dict(plan_banks=banks, repeat_bank=repeat, source_offset=phase, refill_posts=refill)


def check_banks(args):
    check(1 <= args.plan_banks <= 64 and 0 <= args.source_offset < 64
          and (not args.repeat_bank or args.plan_banks > 1), "invalid bank geometry")
    if args.plan_banks > 1 or args.source_offset:
        check(args.tool == "sparse" and args.replay and args.memory and args.op == "read"
              and args.pattern == "strided" and args.source_slots and args.source_seed
              and args.source_order == "input" and args.group == 1
              and not (args.gap or args.split or args.pack_rows or args.wqe_replay),
              "rotating addresses need replay of seeded, discrete READs without templates")
        if args.plan_banks > 1:
            check(args.plan_banks <= args.steps and args.plan_banks * args.rows * args.burst <= args.source_slots,
                  "need room and steps for every source bank")
    if args.refill_posts:
        check(1 <= args.refill_posts <= 64 and args.tool == "sparse" and args.op == "read"
              and args.replay and args.schedule == "base" and args.issuers < args.jettys and args.db_group == 1
              and args.refill_posts % max(args.order_group, args.cqe_group, 1) == 0,
              "per-turn limit requires shared issuer and complete notification groups")


def sq_period(rows, jettys, burst, group):
    check(rows > 0 and jettys > 0 and burst > 0 and group >= 2 and rows % (jettys*group) == 0,
          "SQ reuse requires whole, multi-WR completion groups per SQ")
    period = rows//jettys * burst
    check(period <= 65536 and not period & (period-1), "the fixed plan must divide a 16-bit, power-of-two SQ ring")
    return period


def experiment(args):
    enabled = getattr(args, "exclusive", False)
    if getattr(args, "order_bits", None) is not None:
        check(enabled and args.stream and args.order_group and not args.cqe_group and args.schedule == "base"
              and not args.private_provider and not args.linear_cq, "invalid WR order diagnostic")
    if getattr(args,"linear_cq",False) or getattr(args,"progress",False):
        check(enabled and args.stream and getattr(args,"schedule","base") == "base" and args.rows % (args.jettys*args.chain) == 0
              and args.depth <= args.rows*args.burst, "ring diagnostics require equal streams and safe credits")
        check(not getattr(args,"linear_cq",False) or args.order_group, "linear CQ requires explicitly ordered completions")
    check(enabled or (not any(getattr(args, name, 0) for name in
          ("private_provider", "wqe_replay", "order_group", "cqe_group"))
          and getattr(args, "db_group", 1) == 1), "BW8 options require --exclusive")
    schedule = getattr(args, "schedule", "base")
    check(schedule in ("base", "aiv", "pull"), "unknown SQ scheduler")
    check(not getattr(args, "queue_stats", False) or args.tool == "sparse", "SQ timing requires sparse probe")
    if getattr(args, "shared_jfc", False):
        check(enabled and schedule != "base" and not args.private_provider and args.issuers < args.jettys,
              "shared JFC requires a stock ordered READ scheduler with multiple SQs per issuer")
        check(args.depth <= args.jfc * args.issuers, "shared send JFC cannot hold the outstanding budget")
    reuse = getattr(args, "sq_reuse", None)
    if reuse is not None:
        check(reuse in SQ_REUSE and enabled and args.private_provider and args.wqe_replay
              and args.replay and args.reuse and not getattr(args,"shared_jfc",False)
              and getattr(args,"plan_banks",1) == 1 and not getattr(args,"repeat_bank",False),
              "SQ reuse requires a fixed pre-encoded plan and exclusive private queues")
        period = sq_period(args.rows,args.jettys,args.burst,args.chain*args.cqe_group)
        check(0 < args.depth <= period*args.jettys, "SQ reuse budget exceeds the fixed plan period")
    if not enabled:
        check(schedule == "base", "KVAF schedules need exclusive SQs")
        return False
    if schedule != "base":
        group = args.order_group or args.cqe_group
        chain, waves = (128, 2) if schedule == "aiv" else (32, 1)
        check(schedule != "aiv" or args.depth < args.jfs * args.jettys, "AIV reserves one free SQ entry")
        if schedule == "aiv" and not args.stream and args.burst == 1 and args.rows == args.depth == args.jettys*chain*group:
            waves = 1
        check(group and args.chain == chain and args.db_group == 1 and args.replay
              and args.rows % (args.jettys*chain) == 0 and args.depth == args.jettys*chain*waves*group,
              "invalid KVAF schedule, group length or total depth")
    check(args.tool == "sparse" and (args.stream or schedule != "base") and args.route == "ctp" and args.op == "read"
          and args.dispatch == "api" and not (args.gap or args.split or args.provider_perf)
          and args.group == 1, "exclusive mode requires raw CTP READ with one SGE and a supported replay mode")
    check(not (args.order_group and args.cqe_group), "use only one completion policy")
    check(not args.wqe_replay or args.private_provider, "templates require the matching private provider")
    group = max(1, args.cqe_group, args.order_group, args.db_group)
    chains = math.ceil(args.rows/args.chain)
    cuts = [min(args.rows, chains*i//args.jettys*args.chain) for i in range(args.jettys+1)]
    span = max(end-start for start,end in zip(cuts,cuts[1:]))
    check(args.depth//args.jettys >= min(span, group*args.chain),
          "one queue cannot hold an entire group")
    return True


def private_env(cfg):
    root = Path(cfg["bw8_provider"]).resolve(strict=True)
    check(root.is_dir() and ":" not in str(root) and ";" not in str(root), "private provider directory")
    subprocess.run([sys.executable, "-B", str(Path(__file__).with_name("bw8_provider.py")),
                    "check", "--out", str(root)], stdout=subprocess.DEVNULL, check=True)
    lib = root / "lib"
    manifest = json.loads((root/"manifest.json").read_bytes())
    identity = {k: manifest[k] for k in ("provider_sha256", "core_sha256", "stock_provider_sha256", "patch_sha256")}
    check(all(re.fullmatch("[a-f0-9]{64}", digest) for digest in identity.values()), "private build identity")
    provider = lib / "urma" / "liburma-udma.so"
    check(hashlib.sha256(provider.read_bytes()).hexdigest() == identity["provider_sha256"], "changed provider")
    old = os.environ.get("LD_LIBRARY_PATH", "")
    return dict(LD_LIBRARY_PATH=str(lib) + (":" + old if old else ""), HS_BW8_PROVIDER_SO=str(provider)), identity


def cpu_schedule(args, cfg):
    aliases = args.paths.split(",")
    count = thread_count(args)
    check(1 <= len(aliases) <= 16 and 1 <= count <= 16, "invalid CPU count")
    if args.placement == "legacy":
        cpus = cfg["cpus"][:len(aliases) * count]
    else:
        cpus, offsets = [], Counter()
        for alias in aliases:
            cores = cfg.get("path_cpus", {}).get(alias)
            start = offsets[alias]
            check(isinstance(cores,list) and len(cores) >= start + count, "insufficient path_cpus for " + alias)
            cpus.extend(cores[start:start+count])
            offsets[alias] += count
            if args.placement == "bind":
                node = cfg.get("path_nodes", {}).get(alias)
                check(type(node) is int and 0 <= node < 1024, "missing or invalid path_nodes for " + alias)
    check(all(type(n) is int and 0 <= n < 1024 for n in cpus), "invalid CPU")
    check(len(cpus) == len(set(cpus)) == len(aliases)*count,
          "one distinct CPU per issuer thread and receiver stream")
    return cpus


def prepare(args, cfg):
    aliases = args.paths.split(",")
    check(0 < args.issuers <= args.jettys and args.jettys % args.issuers == 0, "issuers must divide Jettys")
    check(args.source_order == "input" or
          (args.replay and args.op == "read" and args.pattern == "strided" and args.source_seed
           and not args.split and not args.gap and args.group == 1), "reordering requires seeded strided replay READ")
    ncpu = thread_count(args)
    cpus = cpu_schedule(args, cfg)
    check(0 <= args.trial < 2**32, "invalid trial ID")
    check(1024 <= args.port <= 65536 - len(aliases) and 1 <= args.timeout <= 3600, "control port or timeout")
    check(1 <= args.chain <= 256 and args.chain <= args.jfs <= 15000 and args.jfs <= args.jfc <= 1048576,
          "chain or queue depth")
    check(args.jfs % args.chain == 0, "JFS must be a chain multiple to avoid perftest rounding")
    check(64 <= args.bytes <= 2**21 and 1 <= args.min_active <= 20, "unsupported payload or active count")
    issuer = args.side == ("A" if args.op == "read" else "B")
    if issuer and not args.plan_only:
        check(isinstance(cfg.get("peer"), str) and cfg["peer"], "issuer needs peer")
    bond = args.route in ("iodie", "port", "standalone")
    check(args.route in ("iodie", "port") or args.min_active == 1, "multiple members require balance")
    check(not args.memory or args.tool == "sparse", "memory controls require sparse")
    check(not args.stream or args.burst >= 2, "stream needs two or more immutable batches")
    check(args.dispatch == "api" or (not bond and not args.provider_perf and args.replay),
          "provider experiment requires raw replay and no provider instrumentation")
    experiment(args)
    if args.jfs_sge is not None or args.jfr is not None:
        check(args.tool == "sparse" and args.op == "read" and args.route == "ctp" and not args.ds_jfs
              and args.group == 1 and not (args.split or args.gap) and args.jfs_sge is not None
              and args.jfr is not None and 1 <= args.jfr <= 32768 and not args.jfr & (args.jfr-1),
              "use --jfs-sge and --jfr together for explicit CTP READ resources")
    if getattr(args, "ds_jfs", False):
        check(args.tool == "sparse" and args.op == "read" and args.route == "ctp"
              and args.pattern == "sorted" and args.group == 1 and args.priority is not None
              and not (args.split or args.lock_free or args.exclusive or args.stream or args.gap)
              and len(aliases) == 1, "DS JFS requires a single indexed CTP READ path")
    check_banks(args)
    if pages17.enabled(args):
        pages17.validate(args, args.rows, args.source_slots, args.bytes)
        check(args.op == "read" and args.tool == "sparse" and args.memory and args.replay
              and args.source_stride == 1024 and args.plan_banks == 1 and args.source_seed
              and args.source_order == "input" and args.pattern == "strided" and args.group == 1
              and not (args.split or args.gap or args.source_offset or args.pack_rows),
              "page control requires a fixed seeded single-SGE READ plan")
    huge = args.source_huge_mib if args.side == "B" else args.dest_huge_mib
    if args.memory:
        check(not args.source_reg_mib or (args.source_slots and args.reuse), "explicit registration needs fixed slots")
        registration(args,True)
        registration(args,False)
    if args.pack_rows:
        slots, stride = source_layout(args)
        check(args.tool == "sparse" and args.route == "ctp" and len(aliases) == 1
              and args.op == "write" and args.pattern == "strided" and args.memory and args.source_slots
              and args.source_seed and args.source_order == "input" and args.replay and not args.stream
              and not (args.split or args.gap or args.exclusive)
              and args.burst == args.issuers == args.jettys == args.group == 1
              and 1 <= args.pack_rows <= min(args.rows, 65536 // args.bytes)
              and ((slots * stride + 63) & ~63) + args.rows * args.bytes <= args.pool,
              "CPU pack requires one CTP replay WRITE lane and room for a contiguous source batch")
    sge = max(args.group, 1 + args.split)
    pattern = {"sorted": 2, "input": 1, "strided": 0, "packed": 0}[args.pattern]
    check(0 <= args.backoff <= 256 and (not args.replay or args.steps >= 2), "invalid backoff or replay")
    check(args.perf == "off" or (not args.provider_perf and not args.trace), "profile one layer at a time")
    if args.tool == "sparse":
        check(args.cq_mod == 1 and args.jettys in (1, 2, 4, 8), "sparse requires Q=1 and J=1/2/4/8")
        check(args.chain <= args.depth <= args.jfs*args.jettys and 1 <= args.poll <= 64, "sparse depth or poll")
        check(1 <= args.steps <= (262144 if args.stream else 4096) and 1 <= args.burst <= 64 and 1 <= args.rows <= 65536
              and args.burst * args.rows <= 262144 and args.burst * args.rows * args.steps <= 2**30, "window shape")
        check(1 <= args.group <= 13 and (args.group == 1 or args.op == "write")
              and (not args.split or args.op == "read" and args.bytes == 584), "invalid SGE direction")
        check(args.gap == 0 or (args.gap == 584 and pattern == 2 and args.op == "read" and not args.split
              and (args.requests, args.pages, args.rows) == (1, 2048, 8192)), "gap requires sorted BW4 large READ")
        check(1 <= args.requests <= 64 and args.rows % args.requests == 0 and 64 <= args.pages <= 4096
              and args.pages & (args.pages - 1) == 0, "logical shape")
        check(0 < args.pool <= 2**28 and args.pool % sge == 0, "perftest pool size / SGE")
        wrs = 4224 if args.gap else math.ceil(args.rows / (getattr(args,"pack_rows",0) or args.group))
        check(args.depth % args.jettys == 0 and args.depth >= args.chain * args.jettys
              and math.ceil(wrs/args.chain) >= args.jettys, "insufficient in-flight capacity or chains per lane")
        series_bytes = (args.rows + (3968 if args.gap else 0)) * args.bytes * args.burst
        check(series_bytes + 128 * args.burst <= args.pool, "receive window larger than pool")
        source_layout(args)
        if pattern:
            check(args.bytes == 584 and args.rows <= args.requests * args.pages * 64
                  and args.requests * args.pages * 64 * args.bytes <= args.pool, "BW4 working set exceeds pool")
        else:
            check(args.requests == 1, "synthetic probe needs one request")
        check(not issuer or len(aliases) == 1 or args.start or (args.op == "read" and getattr(args,"bw9_sync",False)),
              "concurrent issuers need a future --start Unix second or the local READ barrier")
    else:
        check(len(aliases) == 1 and args.group == 1 and not (args.split or args.gap or args.trace or args.provider_perf or args.reuse or args.backoff or args.perf != "off")
              and not args.start and args.burst == 1, "perftest is one unverified reference per run")
        check(1 <= args.jettys <= 16 and args.jfs <= args.iterations <= 100000000
              and args.iterations % args.chain == 0, "perftest iterations or Jettys")
        check(args.jettys * args.jfs <= args.jfc * args.cq_mod, "shared perftest JFC too small")
        check(args.cq_mod == 1 or (not bond and args.cq_mod == args.chain and args.bytes == 584),
              "moderation control only on independent raw 584 B streams")
        check(not bond or args.route in ("iodie", "standalone") and args.min_active == 1, "stock balance does not select PORT level")
    streams = []
    for index, name in enumerate(aliases):
        affinity = ",".join(map(str, cpus[index*ncpu:(index+1)*ncpu]))
        check(re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_-]{0,19}", name), "use short non-sensitive path aliases")
        dev, eid = cfg["paths"][name]
        check(re.fullmatch(r"bonding_dev_[a-zA-Z0-9_]+" if bond else r"udma[a-zA-Z0-9_]+", dev)
              and type(eid) is int and 0 <= eid <= 65535, "local device/EID incompatible with route")
        route = ["--ctp", "--aggr_mode", bond_mode(args)] if bond else ["--single_path"]
        if getattr(args,"ds_jfs",False):
            route = []
        if args.route == "ctp":
            route.append("--ctp")
        env = {}
        size, iterations = args.bytes, args.iterations
        if args.tool == "sparse":
            size = args.pool
            iterations = math.ceil(max(4096, args.jfs) / args.chain) * args.chain
            env = dict(TRIAL=args.trial, ROWS=args.rows, BYTES=args.bytes, REQUESTS=args.requests, PAGES=args.pages, PATTERN=pattern,
                       SCATTER=int(args.pattern != "packed"), STEPS=args.steps, GROUP=args.group, GAP=args.gap,
                       SPLIT=int(args.split), DEPTH=args.depth, POLL=args.poll, TRACE=int(args.trace),
                       BURST=args.burst, REUSE=int(args.reuse), REPLAY=int(args.replay), BACKOFF=args.backoff, WINDOWS=1)
            if getattr(args, "ds_jfs", False):
                env["DS_JFS"] = 1
            if args.jfs_sge is not None:
                env.update(JFS_CAP=args.jfs_sge, JFR_DEPTH=args.jfr)
            env["JETTYS"] = args.jettys
            env.update({k.upper(): int(v) for k,v in bank_options(args).items()})
            if args.pack_rows:
                env["PACK_ROWS"] = args.pack_rows
            if args.memory:
                env.update(MEMORY=1, SOURCE_SEED=args.source_seed, ISSUERS=args.issuers, STRIDE=args.source_stride, SLOTS=args.source_slots, HUGE_MIB=huge,
                           DISPATCH=int(args.dispatch == "provider"), STREAM=int(args.stream))
            if pages17.enabled(args):
                env.update(PAGE_KIB=args.page_kib, PAGE_COUNT=args.page_count, UNIQUE_ROWS=args.unique_rows,
                           PAGE_ORDER=pages17.ORDERS.index(args.page_order))
            if args.source_order != "input":
                env["SOURCE_ORDER"] = {"sorted":1, "mapped":2}[args.source_order]
            if args.placement in ("first-touch","bind"):
                env["PLACE_CPU"] = cpus[index*ncpu]
                if args.placement == "bind":
                    env["NUMA_NODE"] = cfg["path_nodes"][name]
            if args.shared_jfc:
                env.update(SHARED_JFC=1)
            if args.schedule != "base" or args.queue_stats:
                env.update(SCHEDULE=("base", "aiv", "pull").index(args.schedule),
                           QUEUE_STATS=int(args.queue_stats))
            if args.order_bits is not None:
                env["ORDER_BITS"] = args.order_bits
            if args.exclusive:
                env.update(LINEAR_CQ=int(args.linear_cq), PROGRESS=int(args.progress))
                env.update(BW8_EXCLUSIVE=1, WQE_REPLAY=int(args.wqe_replay), ORDER_GROUP=args.order_group,
                           CQE_GROUP=args.cqe_group, DB_GROUP=args.db_group,
                           SQ_REUSE=SQ_REUSE.get(getattr(args,"sq_reuse",None),0))
            if args.source_reg_mib and args.side == "B":
                env["REG_MIB"] = args.source_reg_mib
            if args.dest_reg_mib and args.side == "A":
                env["DEST_REG_MIB"] = args.dest_reg_mib
            thp = args.source_thp if args.side == "B" else args.dest_thp
            if thp:
                env["THP_POLICY"] = 2 if thp == "on" else 1
            if issuer and args.issuers > 1:
                env["CPUS"] = affinity
            if not pattern:
                del env["PAGES"]
            if issuer and args.provider_perf:
                env["PROVIDER_PERF"] = 1
            if issuer and args.start:
                env["START_NS"] = args.start * 10**9
            if bond:
                env.update(LEVEL=bond_level(args), MIN_ACTIVE=args.min_active)
        cmd = ["taskset", "-c", affinity, str(args.binary.resolve()), args.op + "_bw", "-d", dev,
               "--eid_idx", eid, "-s", size, "-n", iterations, "-p", 0, "-l", args.chain, "-Q", args.cq_mod,
               "-J", args.jettys, "-T", args.jfs, "-C", args.jfc, "--sge_num", sge, "-P", args.port + index, *route]
        if args.jfr is not None:
            cmd.extend(["-R", args.jfr])
        if args.tool == "perftest":
            cmd.append("-N")
        if huge:
            cmd.extend(["--hugepage_size", {2:"2MB",32:"ANY",512:"ANY",1024:"1GB"}[huge]])
        if args.priority is not None:
            cmd.extend(["--priority", args.priority])
        if args.lock_free:
            cmd.append("-L")
        if issuer:
            cmd.extend(["-S", cfg.get("peer", "PEER")])
        if cfg.get("bind"):
            cmd.extend(["--bind_ip", cfg["bind"]])
        streams.append((list(map(str, cmd)), {"HS_" + k: str(v) for k, v in env.items()}))
    return issuer, streams


def signature(args):
    keys = ["trial", "tool", "op", "route", "paths", "chain", "jfs", "jfc", "jettys", "bytes", "cq_mod", "lock_free", "priority"]
    if args.tool == "sparse":
        keys += ["rows", "requests", "pages", "pattern", "burst", "steps", "depth", "poll", "gap", "group",
                 "split", "reuse", "replay", "backoff", "perf", "trace", "provider_perf", "min_active", "pool"]
    else:
        keys.append("iterations")
    if getattr(args, "memory", False):
        keys += ["memory","stream","issuers","source_seed","source_reg_mib","source_stride","source_slots","source_huge_mib","dest_huge_mib","dispatch"]
    if pages17.enabled(args):
        keys.extend(pages17.FIELDS)
    keys += [k for k in ("source_thp","dest_thp","dest_reg_mib") if getattr(args,k,None) is not None]
    if getattr(args,"bw9_sync",False):
        keys.append("bw9_sync")
    if getattr(args,"placement","legacy") != "legacy":
        keys.append("placement")
    if getattr(args,"source_order","input") != "input":
        keys.append("source_order")
    for key in ("progress","linear_cq"):
        if getattr(args,key,False):
            keys.append(key)
    if getattr(args, "order_bits", None) is not None:
        keys.append("order_bits")
    if getattr(args,"exclusive",False):
        keys += ["exclusive","private_provider","wqe_replay","order_group","cqe_group","db_group"]
        if getattr(args,"sq_reuse",None) is not None:
            keys.append("sq_reuse")
    if getattr(args, "schedule", "base") != "base" or getattr(args, "queue_stats", False):
        keys += ["schedule", "queue_stats"]
    if getattr(args, "shared_jfc", False):
        keys += ["shared_jfc"]
    if getattr(args,"pack_rows",0):
        keys.append("pack_rows")
    if getattr(args, "jfs_sge", None) is not None:
        keys += ["jfs_sge", "jfr"]
    if getattr(args, "ds_jfs", False):
        keys.append("ds_jfs")
    plan = {k: getattr(args, k) for k in keys}
    for key, value in bank_options(args).items():
        if value != (1 if key == "plan_banks" else 0):
            plan[key] = value
    if args.tool == "sparse" and args.pattern in ("packed", "strided"):
        plan["pages"] = 0
    return plan


def bond_level(args):
    return {"iodie": "iodie", "port": "port", "standalone": "iodie"}.get(args.route, "none")


def bond_mode(args):
    return {"iodie": "balance", "port": "balance", "standalone": "standalone"}.get(args.route, "none")


def provider_stats(lines, args, result):
    check(lines.count("SPARSE_PERF_BEGIN") == lines.count("SPARSE_PERF_END") == 1, "missing provider report")
    rows = {}
    for line in lines[lines.index("SPARSE_PERF_BEGIN")+1:lines.index("SPARSE_PERF_END")]:
        columns = [f.strip() for f in line.split("|")]
        name = columns[0]
        if not name.startswith(("UB_", "BOND_")):
            continue
        check(len(columns) == 8 and name not in rows, "invalid provider entry")
        row = dict(zip(("samples", "avg_ns", "min_ns", "max_ns", "p90_ns", "p99_ns", "p9999_ns"),
                       map(int, columns[1:]), strict=True))
        check(row["samples"] > 0 and row["min_ns"] <= row["avg_ns"] <= row["max_ns"], "bad provider counters")
        rows[name] = row
    required = ["UB_"] if bond_mode(args) == "none" else ["UB_", "BOND_"]
    check(all(prefix+op in rows for prefix in required for op in ("JETTY_POST_SEND", "POLL_JFC")),
          "missing provider layer, check installed UMDK instrumentation")
    post = rows["UB_JETTY_POST_SEND"]["samples"]
    top = required[-1]
    return dict(records=rows, child_posts_per_post=post/result["posts"], wrs_per_child_post=result["wrs"]/post,
                post_coverage=rows[top+"JETTY_POST_SEND"]["samples"]/result["posts"],
                poll_coverage=rows[top+"POLL_JFC"]["samples"]/(result["polls"] + (1 if getattr(args, "stream", False) else args.steps)*args.jettys))


def verify_banks(r, args):
    opts = bank_options(args)
    for key, value in opts.items():
        check(r.get(key, 1 if key == "plan_banks" else 0) == value, "unconfirmed " + key)
    banks = opts["plan_banks"]
    check(r.get("bank_validation_steps", 0) == (banks if banks > 1 else 0), "missing bank postflight")
    if opts["refill_posts"] and "wrs" in r:
        check(1 <= r["peak_turn_posts"] <= opts["refill_posts"] and 0 <= r["refill_limit_hits"] <= r["posts"],
              "impossible per-turn refill accounting")


def verification(r, args):
    verify_banks(r, args)
    for key in ("progress","linear_cq"):
        check(r.get(key,0) == int(getattr(args,key,False)), "mismatched ring option: "+key)
    if "wrs" in r and r.get("progress"):
        from bw16_progress import validate
        validate(r, args.jettys, args.rows*args.burst*args.steps, args.depth, args.issuers)
    else:
        check("milestones" not in r, "unexpected progress instrumentation")
    shared = getattr(args, "shared_jfc", False)
    check(r.get("shared_jfc", 0) == shared, "unexpected send JFC policy")
    if shared or "send_jfc_owner" in r:
        owners = args.issuers if shared else args.jettys
        check(r.get("send_jfc_owner") == [i % owners for i in range(args.jettys)], "wrong send JFC owner")
    check(r.get("pack_rows",0) == getattr(args,"pack_rows",0), "wrong CPU pack factor")
    schedule = getattr(args, "schedule", "base")
    check(r.get("schedule", 0) == ("base", "aiv", "pull").index(schedule)
          and r.get("queue_stats", 0) == int(getattr(args, "queue_stats", False)),
          "unconfirmed SQ scheduling or timing policy")
    if experiment(args):
        expected_bits = getattr(args, "order_bits", None)
        check(r.get("order_bits") == expected_bits, "WR ordering flags differ from plan")
        check(r.get("exclusive") is True and r.get("wqe_replay") is args.wqe_replay
              and r.get("cqe_group") == args.cqe_group and r.get("order_group") == args.order_group
              and r.get("db_group") == args.db_group and r.get("per_wr_status") is (args.cqe_group == 0),
              "unconfirmed exclusive mode or completion policy")
    else:
        check(not any(r.get(k) for k in ("exclusive", "wqe_replay", "private_provider", "cqe_group", "order_group"))
              and r.get("db_group", 1) == 1 and r.get("per_wr_status", True) is True, "unexpected BW8 mode")
    check(r.get("issuers",args.jettys) == getattr(args,"issuers",args.jettys), "issuer count differs")
    check(r.get("stream", 0) == getattr(args,"stream",False), "unexpected stream mode")
    postflight = int(args.replay)
    if getattr(args,"sq_reuse",None) and "wqe_stats" in r:
        ring = (r["wqe_stats"] or {}).get("ring_slots")
        check(type(ring) is int and ring > 0, "missing physical SQ size")
        postflight = 2*ring//(args.rows*args.burst)
    check(r.get("verified") is (not args.replay) and r.get("final_verified") is True
          and r["replay"] == args.replay and r["backoff"] == args.backoff and r["warmup_steps"] == 4
          and r["verified_steps"] == (0 if args.replay else args.steps)
          and r["postflight_steps"] == postflight, "inconsistent verification or replay policy")
    for key in ("final_verify_ns", "postflight_verify_ns"):
        check(r[key] > 0 if args.replay and args.side == "A" else r[key] == 0, "wrong destination checks")


def group_accounting(args, r, windows, cuts):
    batches = args.steps * args.burst
    counts = [end-start for start,end in zip(cuts,cuts[1:])]
    observed = ([math.ceil(count/args.cqe_group)*batches for count in counts] if args.cqe_group
                else r["lane_wrs"])
    check(r.get("private_provider") is args.private_provider, "wrong loaded provider")
    bells = sum(math.ceil(n/args.db_group) for n in counts)
    if isinstance(windows, dict):
        windows = [windows]
    for data in [r, *windows]:
        divisor = 1 if data is r or getattr(args, "stream", False) else args.steps
        expected = [n // divisor for n in observed]
        check(data["lane_cqes"] == expected and data["cqes"] == sum(expected)
              and data["inferred_wrs"] == data["wrs"]-data["cqes"], "wrong SQ completion count")
        if args.trace and data is not r:
            check([lane["cqes"] for lane in data["lanes"]] == expected, "wrong traced SQ completion count")
        check(data["submit_calls"] == bells*batches // divisor, "wrong actual submission count")
    check(r["encode_ns"] > 0 if args.wqe_replay else r["encode_ns"] == 0, "invalid setup time")
    if not args.wqe_replay:
        check(r.get("wqe_stats") is None, "unexpected WQE counters")
        return
    stats = r["wqe_stats"]
    runs = (args.steps + r["warmup_steps"] + r["postflight_steps"]) * args.burst
    check(isinstance(stats, dict), "missing provider counters")
    reuse = getattr(args,"sq_reuse",None)
    fields = ("reuse","ring_slots","prefilled","owner_stores","wrid_stores")
    if reuse is None:
        check(not any(k in stats for k in fields), "unexpected resident SQ counters")
    else:
        check(all(type(stats.get(k)) is int for k in (*fields,"wraps")) and stats["reuse"] == SQ_REUSE[reuse],
              "missing or mismatched SQ reuse counters")
        group = args.chain * args.cqe_group
        period = sq_period(args.rows,args.jettys,args.burst,group)
        ring, remainder = divmod(stats["ring_slots"],args.jettys)
        check(not remainder and 0 < args.jfs <= ring <= 65536 and not ring & (ring-1) and ring % period == 0,
              "provider SQ ring cannot hold an integral number of fixed plans")
        check(r["postflight_steps"] == 2*ring//period, "incomplete physical SQ verification")
        wrs = args.rows * runs
        check(stats["prefilled"] == stats["ring_slots"] and stats["owner_stores"] == wrs
              and stats["wrid_stores"] == (wrs//group if reuse=="tail" else 0)
              and stats["wraps"] == wrs//args.jettys//ring * args.jettys,
              "resident SQ stores or wrap count mismatch")
    check(stats["prepared"] == args.rows*args.burst and stats["wrs"] == args.rows*runs
          and stats["posts"] == stats["doorbells"] == bells*runs and stats["wraps"] >= 0
          and stats["rejected"] == stats["deferred"] == 0, "incomplete template or doorbell accounting")


def validate_queues(args, result, cuts):
    lanes = result["sq_timing"]
    check(len(lanes) == args.jettys, "missing SQ timing")
    group = getattr(args, "order_group", 0) or getattr(args, "cqe_group", 0)
    for i, lane in enumerate(lanes):
        fields = ("sq", "active_ns", "initial_post_ns", "pending_wr_ns", "starved_ns", "max_starved_ns",
                  "starvations", "peak_wr", "group_tails", "max_group_skew_ns")
        check(all(type(lane[k]) is int and lane[k] >= 0 for k in fields), "invalid SQ counters")
        active = lane["active_ns"]
        if "retire_ns_wr" in lane:
            marks = lane["retire_ns_wr"]
            check(args.stream and 0 < len(marks) <= 16 and marks[-1][1] == result["lane_wrs"][i],
                  "missing final SQ progress")
            before = (-1, 0)
            for ns, retired in marks:
                check(before[0] < ns <= active and before[1] < retired, "non-monotonic SQ progress")
                before = (ns, retired)
        tails = math.ceil((cuts[i+1]-cuts[i])/group) * args.steps * args.burst if group else 0
        check(lane["sq"] == i and 0 < active <= result["active_ns"]
              and 0 < lane["peak_wr"] <= args.depth // args.jettys
              and lane["max_starved_ns"] <= lane["starved_ns"] <= active
              and lane["pending_wr_ns"] <= lane["peak_wr"] * (active-lane["starved_ns"]-lane["initial_post_ns"])
              and lane["group_tails"] == tails, "inconsistent SQ timing or checkpoint count")


def validate_lanes(w, args, issued):
    if not args.trace:
        check("lanes" not in w, "unexpected trace")
        return
    lanes = w["lanes"]
    check(len(lanes) == args.jettys, "missing SQ timeline")
    stream = getattr(args,"stream",False)
    shared = getattr(args,"issuers",args.jettys) < args.jettys
    shared_jfc = getattr(args, "shared_jfc", False)
    for i, lane in enumerate(lanes):
        owner = i % args.issuers if shared_jfc else i
        turns = lanes[owner]["polls"]
        if shared:
            check(lane["issuer"] == i % args.issuers, "wrong shared SQ issuer")
        if stream:
            check(lane["issuer"] == i % args.issuers and lane["polls"] == w["lane_turns"][i],
                  "wrong queue owner or service count")
            check(0 <= lane["crossed"] < args.steps and 0 <= lane["drains"] <= turns
                  and 0 <= lane["full_polls"] <= lane["polls"]
                  and lane["wrs"] <= lane["pending_sum"] <= turns * lane["peak"],
                  "invalid SQ service counters")
        check(0 <= lane["entry"] <= lane["first_cr"] <= lane["last_cr"] <= lane["exit"] <= w["elapsed_ns"]
              and lane["entry"] <= lane["last_post"] <= lane["last_cr"]
              and 0 < lane["peak"] <= args.depth // args.jettys
              and lane["wrs"] == (issued[i+1]-issued[i])*args.burst*(args.steps if getattr(args,"stream",False) else 1)
              and (lane["cpu_ns"] is None if shared else lane["cpu_ns"] >= 0)
              and (0 <= lane["empty"] < turns if i == owner else lane["empty"] == lane["polls"] == 0),
              "invalid SQ trace")
    for name, field in (("cpu_ns","issuer_cpu_ns"),("polls","polls"),("empty","empty_polls")):
        if shared and name == "cpu_ns":
            continue
        packing = w.get("pack_cpu_ns", 0) if name == "cpu_ns" else 0
        check(sum(l[name] for l in lanes) + packing == w[field], "inconsistent SQ counters")
    if stream:
        check(w["lane_begin_ns"] == w["start_ns"] + max(l["entry"] for l in lanes),
              "inconsistent lane intersection")
        check(sum(l["crossed"] for l in lanes) == w["crossings"], "wrong SQ crossing count")
    overlap = min(l["exit"] for l in lanes) - max(l["entry"] for l in lanes)
    check(w["all_lanes_ns"] == max(0,overlap), "inconsistent SQ overlap")


def verify_footprint(info, args, source, size):
    opts = bank_options(args)
    banks = opts["plan_banks"]
    if pages17.enabled(args):
        pages17.validate(args, args.rows, info["slots"], args.bytes)
        expected = pages17.expected(info["slots"], args.page_kib, args.page_count, args.unique_rows,
                                    args.page_order, args.source_seed)
        check(info.get("page_plan") == expected and info["stride"] == 1024 and banks == 1,
              "different page address sequence or working set")
        check("os_page_bytes" in info, "page mode without memory report")
    else:
        check("page_plan" not in info, "unexpected page plan")
    if "os_page_bytes" not in info and banks == 1 and not opts["source_offset"]:
        return
    page = info["os_page_bytes"]
    check(page > 0 and page & (page-1) == 0
          and all(info[k] == opts[k] for k in ("plan_banks","repeat_bank","source_offset")),
          "wrong page or bank metadata")
    if not (source and args.op == "read" and args.source_seed and args.replay):
        return
    fp = info["footprint"]
    rows = args.rows * args.burst
    unique = min(info["slots"], rows if opts["repeat_bank"] else rows * banks)
    if pages17.enabled(args):
        unique = args.unique_rows
        check(info["plan_pages"] == fp["kernel_pages"], "unconfirmed page footprint")
        if page == args.page_kib * 1024:
            check(fp["os_pages"] == args.page_count, "changed source OS page count")
    payload = unique * args.bytes
    check(fp["plan_rows"] == rows * banks and fp["unique_rows"] == unique
          and fp["unique_bytes"] == payload and payload <= fp["span_bytes"] <= size
          and 0 <= fp["aligned64_rows"] <= unique and 0 <= fp["cross64k_rows"] <= unique,
          "invalid source working set")
    for field, width in (("os_pages",page), ("kernel_pages",info["kernel_kib"]*1024), ("line64_count",64)):
        check(math.ceil(payload/width) <= fp[field] <= math.ceil(fp["span_bytes"]/width)+1,
              "invalid unique " + field)


def thp_coverage(info):
    check(all(type(info.get(k)) is int for k in ("buffer_bytes","vma_kib","vma_anon_huge_kib","has_anon_huge")),
          "missing VMA observations")
    vma, anon = info["vma_kib"], info["vma_anon_huge_kib"]
    check(vma*1024 >= info["buffer_bytes"] > 0 and 0 <= anon <= vma
          and info["has_anon_huge"] in (0,1) and (info["has_anon_huge"] or not anon),
          "invalid VMA size or THP observation")
    if info["hugetlb"]:
        return "hugetlb"
    if not info["has_anon_huge"]:
        return "unknown"
    if not anon:
        return "none"
    if anon == vma:
        return "full"
    return "partial" if vma*1024 == info["buffer_bytes"] else "unknown"


def verify_memory(lines, args, issuer):
    cases = [json.loads(line.split(" ",1)[1]) for line in lines if line.startswith("SPARSE_MEMORY ")]
    check(len(cases) == int(getattr(args,"memory",False)), "missing or unexpected memory information")
    if not cases:
        return {}
    info, = cases
    source = args.side == "B"
    huge = args.source_huge_mib if source else args.dest_huge_mib
    slots, stride = source_layout(args)
    size = slots * stride + getattr(args,"source_offset",0) if source else ((args.rows + (3968 if args.gap else 0))*args.bytes + 128)*args.burst
    check(info["role"] == ("source" if source else "destination") and info["region_bytes"] == size
          and info["buffer_bytes"] == registration(args,source) and info["slots"] == slots and info["stride"] == stride
          and info["seed"] == args.source_seed and info["dispatch"] == (issuer and args.dispatch == "provider"), "incorrect mapping or dispatch")
    check(info["kernel_kib"] > 0 and info["mmu_kib"] > 0 and info["vma_anon_huge_kib"] >= 0
          and info["hugetlb"] in (0,1) and info["page_crossings"] >= 0
          and 1 <= info["plan_pages"] <= math.ceil(size/(info["kernel_kib"]*1024))+1, "bad mapping counters")
    policy = getattr(args, "source_thp" if source else "dest_thp", None)
    check(info.get("thp_policy",0) == {None:0,"off":1,"on":2}[policy], "THP policy mismatch")
    if policy or "thp_coverage" in info or "vma_kib" in info:
        check(info.get("thp_coverage") == thp_coverage(info), "VMA coverage mismatch")
    if policy:
        check(not info["hugetlb"] and (policy == "on" or not info["vma_anon_huge_kib"]),
              "unexpected huge backing with explicit THP policy")
    check(not huge or (info["hugetlb"] and info["kernel_kib"] == huge * 1024), "hugetlb not observed")
    check(info.get("source_order","input") == getattr(args,"source_order","input"), "wrong source order")
    mode = getattr(args, "placement", "legacy")
    check(("placement" in info) == (mode in ("first-touch","bind")), "missing or unexpected placement")
    if "placement" in info:
        loc = info["placement"]
        check(loc["mode"] == mode and len(loc["cpus"]) == thread_count(args)
              and len(set(loc["cpus"])) == len(loc["cpus"]) and loc["cpu"] == loc["cpus"][0]
              and all(type(c) is int and 0 <= c < 1024 for c in loc["cpus"]) and loc["page_bytes"] > 0
              and loc["pages"] == math.ceil(info["buffer_bytes"]/loc["page_bytes"]),
              "missing registration pre-touch")
        if mode == "bind":
            check(loc["observed_node"] == loc["target_node"] >= 0 and loc["query_errno"] == 0,
                  "unconfirmed NUMA placement")
        else:
            check(loc["target_node"] == -1, "unexpected NUMA policy")
    verify_footprint(info, args, source, size)
    return {"memory":info}


def validate(args, text, issuer):
    if args.tool == "perftest":
        if not issuer:
            return {}, []
        data = perftest(text)
        for field, value in (("jettys", args.jettys), ("depth", args.jfs), ("chain", args.chain),
                             ("cq_mod", args.cq_mod), ("row_bytes", args.bytes),
                             ("reported_iterations", args.iterations * args.jettys)):
            check(data.get(field) == value, "perftest changed " + field)
        return data, []
    lines = text.splitlines()
    check(sum(l.startswith("SPARSE_ALIGN ") for l in lines) == int(issuer and getattr(args,"bw9_sync",False)),
          "unexpected or missing synchronization marker")
    check(lines.count("SPARSE_CLOSED") == 1 and not any("SPARSE_FAILURE" in l for l in lines),
          "probe failed or did not close")
    configs = [dict(i.split("=", 1) for i in l.split()[1:]) for l in lines if l.startswith("SPARSE_CONFIG ")]
    check(len(configs) == 1, "missing actual queue configuration")
    config = configs[0]
    priority = int(config["priority"])
    check(0 <= priority <= 15 and args.priority in (None, priority), "actual priority differs")
    pt_version = int(config.get("pt_version", 89))
    check(pt_version in (89,131), "unrecognized resource front-end")
    matched = getattr(args, "ds_jfs", False)
    if matched:
        check(config.get("ds_contract") == "23" or (pt_version == 89 and "ds_contract" not in config),
              "unknown or missing DS readback contract")
        order = int(config.get("order_type", "-1"))
        check(order == 0 or (pt_version == 131 and order == 2), "unsupported DS SQ ordering")
        expected = dict(ds_jfs=1, max_sge=13, max_rsge=1, inline_bytes=0, err_timeout=0,
                        order_type=order, outorder_comp=0, lock_free=0, multi_path=1, rnr_retry=7,
                        jfs=args.jfs, jfc=args.jfc, ctp=1)
        check(all(config.get(k) == str(v) for k, v in expected.items()),
              "DS send queue request was not honored")
    check(int(config.get("ds_jfs",0)) == int(matched), "unexpected DS send mode")
    check(int(config["ctp"]) == (args.route != "rtp")
          and int(config["multi_path"]) == (matched or (pt_version == 89 and bond_mode(args) != "none"))
          and config["level"] == bond_level(args) and config["bond_mode"] == bond_mode(args),
          "actual transport differs from requested route")
    check(int(config["jfs"]) >= args.jfs and int(config["jfc"]) >= args.jfc
          and int(config["max_sge"]) >= max(args.group, 1+args.split) and int(config["max_rsge"]) >= 1
          and int(config["lock_free"]) == args.lock_free, "unexpected queue capabilities")
    resources = {}
    if getattr(args, "jfs_sge", None) is not None:
        check(int(config["max_sge"]) == args.jfs_sge and int(config["max_rsge"]) == 1
              and int(config["jfr"]) == args.jfr and int(config["share_jfr"]) == 1
              and int(config["jfs"]) == args.jfs and int(config["jfc"]) == args.jfc,
              "requested and actual queue resources differ")
        resources = {k:int(config[k]) for k in ("jfs","jfc","max_sge","max_rsge","jfr","share_jfr",
                     "priority","multi_path","lock_free","inline_bytes","order_type","outorder_comp","err_timeout","rnr_retry")}
    if matched:
        if "ds_contract" in config:
            resources = {k: int(config[k]) for k in (*expected, "priority", "ds_contract")}
            resources["pt_version"] = pt_version
        tags = [l for l in lines if l.startswith("SPARSE_DS_ORDER ")]
        check(len(tags) == 1 and re.fullmatch(r"SPARSE_DS_ORDER [0-9a-f]{16}", tags[0]), "missing DS ordinal tag")
    results = [json.loads(l.partition(" ")[2]) for l in lines if l.startswith("SPARSE_RESULT ")]
    windows = [json.loads(l.partition(" ")[2]) for l in lines if l.startswith("SPARSE_WINDOW ")]
    segments = [json.loads(l.partition(" ")[2]) for l in lines if l.startswith("SPARSE_STREAM ")]
    stream = getattr(args,"stream",False)
    memory = verify_memory(lines, args, issuer)
    check(len(results) == int(issuer) and len(windows) == args.steps * issuer * (not stream)
          and len(segments) == issuer * stream, "wrong role or missing windows")
    if stream:
        windows = segments
    if not issuer:
        receivers = [json.loads(l.partition(" ")[2]) for l in lines if l.startswith("SPARSE_RECEIVER ")]
        check(len(receivers) == 1 and receivers[0]["steps"] == args.steps
              and receivers[0].get("trial", 0) == args.trial
              and receivers[0]["role"] == ("source" if args.op == "read" else "destination")
              and receivers[0]["bond_mode"] == bond_mode(args),
              "missing peer completion")
        peer = receivers[0] | memory
        verification(peer, args)
        peer["actual_priority"] = priority
        if resources:
            peer["resources"] = resources
        check(peer["jettys"] == args.jettys and peer["level"] == bond_level(args), "peer level mismatch")
        if peer["level"] != "none":
            check(args.min_active <= peer["active_ports"] <= peer["enabled_ports"], "insufficient peer membership")
        return peer, []
    r = results[0] | memory
    if memory:
        check(r.get("issuers",args.jettys) == args.issuers, "wrong number of SQ issuers")
        check((r["slots"],r["stride"]) == source_layout(args), "unexpected source shape")
    if stream:
        w, = windows
        for group in ("issuer","lane"):
            start = w[group + "_begin_ns"]
            check(w["start_ns"] <= start <= start + w["all_" + group + "s_ns"] <= w["start_ns"] + w["elapsed_ns"],
                  "group intersection outside stream")
        for field in ("all_issuers_ns","issuer_cpu_ns_list","lane_turns"):
            check(w[field] == r[field], "inconsistent service evidence")
        pollers = args.issuers if getattr(args, "shared_jfc", False) else args.jettys
        check(0 <= w["all_issuers_ns"] <= w["elapsed_ns"] and len(w["issuer_cpu_ns_list"]) == args.issuers
              and min(w["issuer_cpu_ns_list"]) >= 0 and sum(w["issuer_cpu_ns_list"]) == w["issuer_cpu_ns"]
              and len(w["lane_turns"]) == args.jettys and min(w["lane_turns"][:pollers]) > 0
              and not any(w["lane_turns"][pollers:])
              and sum(w["lane_turns"]) == w["polls"], "invalid issuer service accounting")
        check(args.replay and args.burst >= 2 and args.steps == w["steps"] and r["ring_slots"] == w["ring_slots"] == args.burst
              and 0 <= r["crossings"] == w["crossings"] <= (args.steps-1)*args.jettys
              and 0 <= r["slot_stalls"] == w["slot_stalls"] <= w["polls"], "invalid stream ring")
    verification(r, args)
    r["actual_priority"] = priority
    if resources:
        r["resources"] = resources
    check(r["backend"] == "urma" and r["perf_control"] == (args.perf != "off"), "mock or wrong profile")
    check(r.get("trial", 0) == args.trial, "wrong trial")
    for field in ("op", "group", "rows", "chain", "depth", "steps", "burst", "split", "gap", "requests",
                  "pages", "trace", "reuse"):
        check(r[field] == signature(args)[field], "unexpected probe " + field)
    check(r["pattern"] == {"sorted": 2, "input": 1, "strided": 0, "packed": 0}[args.pattern]
          and r["scatter"] == (args.pattern != "packed") and r["poll_batch"] == args.poll
          and r["row_bytes"] == args.bytes, "wrong access shape")
    check(r["level"] == bond_level(args) and r["bond_mode"] == bond_mode(args), "balance level mismatch")
    if r["level"] != "none":
        check(args.min_active <= r["active_ports"] <= r["enabled_ports"], "insufficient bond membership")
    check(args.depth <= args.jettys * min(r["jfs_depth"], r["jfc_depth"]) and 0 < r["peak"] <= args.depth, "queue limits")
    check(r["lock_free"] == args.lock_free, "actual locking policy differs")
    check(r["jfs_depth"] >= args.jfs and r["jfc_depth"] >= args.jfc, "queue depth reduced by provider")
    check(r["verified_series_ns"] >= r["series_ns"] == r["end_monotonic_ns"] - r["begin_monotonic_ns"],
          "inconsistent verified timing")
    check(r["completed"] == r["wrs"] and (getattr(args,"cqe_group",0) or r["cqes"] == r["wrs"]),
          "missing completion")
    check(r["jettys"] == args.jettys and r["lane_depth"] * args.jettys == args.depth, "wrong Jetty partition")
    if args.jettys > 1:
        for total in ("wrs", "posts"):
            per_lane = r["lane_" + total]
            check(len(per_lane) == args.jettys and min(per_lane) > 0 and sum(per_lane) == r[total],
                  "one or more inactive Jettys")
        check(0 <= r["overlap_windows"] <= args.steps and 0 <= r["all_lanes_ns"] <= r["active_ns"]
              and (stream or getattr(args,"issuers",args.jettys) < args.jettys or r["all_lanes_ns"] > 0), "invalid overlap on independent Jettys")
    useful = args.rows * args.bytes * args.burst
    wire = useful + (3968 * args.burst * 584 if args.gap else 0)
    wrs = 4224 if args.gap else math.ceil(args.rows / (getattr(args,"pack_rows",0) or args.group))
    posts = math.ceil(wrs / args.chain)
    batches = args.steps * args.burst
    cuts = [i*posts//args.jettys for i in range(args.jettys+1)]
    issued = [min(wrs, v*args.chain) for v in cuts]
    for field, bounds in (("lane_posts", cuts), ("lane_wrs", issued)):
        check(r[field] == [(b-a)*batches for a,b in zip(bounds, bounds[1:])], "uneven lane assignment")
    if getattr(args, "exclusive", False):
        group_accounting(args, r, windows, cuts)
    if getattr(args, "queue_stats", False):
        validate_queues(args, r, cuts)
    else:
        check(not r.get("sq_timing"), "unexpected SQ timing")
    if getattr(args, "pack_rows", 0):
        for w in windows:
            check(w["pack_ns"] > 0 and w["transport_ns"] > 0 and 0 <= w["pack_cpu_ns"] <= w["issuer_cpu_ns"]
                  and w["pack_bytes"] == useful and w["pack_ns"] + w["transport_ns"] == w["elapsed_ns"],
                  "missing packing cost or wrong byte count")
        for k in ("pack_ns", "pack_cpu_ns", "transport_ns", "pack_bytes"):
            check(r[k] == sum(w[k] for w in windows), "wrong pack total " + k)
        check(r["active_ns"] == r["pack_ns"] + r["transport_ns"], "unaccounted pack time")
    check(r["overlap_windows"] == sum(w["all_lanes_ns"] > 0 for w in windows), "wrong lane overlap")
    last = r["begin_monotonic_ns"]
    repeat = args.steps if stream else 1
    for i, w in enumerate(windows):
        validate_lanes(w, args, issued)
        check(0 <= w["backoff_events"] <= w["empty_polls"] <= w["polls"] and w["polls"] > 0
              and (args.backoff or not w["backoff_events"]), "bad poll accounting")
        phases = [w[k] for k in ("stamp_ns", "post_ns", "poll_ns", "reap_ns", "backoff_ns")]
        check(min(phases) >= 0 and sum(phases) <= getattr(args,"issuers",args.jettys) * w["elapsed_ns"] * int(args.trace),
              "invalid timing components")
        if args.replay:
            check(w["prepare_ns"] == w["verify_ns"] == w["sync_ns"] == 0, "unexpected replay work")
        check(w["index"] == i and w["start_ns"] >= last and w["elapsed_ns"] > 0, "invalid timing evidence")
        check((w["useful_bytes"], w["bytes"], w["wrs"], w["posts"]) ==
              (useful*repeat, wire*repeat, wrs * args.burst*repeat, posts * args.burst*repeat), "wrong window geometry")
        check(0 <= w["all_lanes_ns"] <= w["elapsed_ns"] and 0 <= w["dispatch_ns"] <= w["elapsed_ns"]-w["all_lanes_ns"],
              "invalid thread timing")
        last = w["start_ns"] + w["elapsed_ns"]
    check(last <= r["end_monotonic_ns"] and r["series_ns"] >= r["active_ns"], "inconsistent series clock")
    for key in ("bytes", "useful_bytes", "wrs", "posts", "active_ns", "issuer_cpu_ns", "polls",
                "empty_polls", "post_ns", "poll_ns", "reap_ns", "prepare_ns", "verify_ns", "sync_ns",
                "all_lanes_ns", "dispatch_ns", "stamp_ns", "backoff_ns", "backoff_events"):
        check(sum(w["elapsed_ns" if key == "active_ns" else key] for w in windows) == r[key],
              "window total mismatch for " + key)
    ordered = sorted(w["elapsed_ns"] for w in windows)
    for q in (50,99):
        check((None if stream else ordered[(len(ordered)*q-1)//100]) == r[f"p{q}_ns"], "wrong percentiles")
    if args.provider_perf:
        r["provider"] = provider_stats(lines, args, r)
    else:
        check("SPARSE_PERF_BEGIN" not in lines, "unexpected instrumentation")
    process = [line for line in lines if line.startswith("SPARSE_PROCESS ")]
    if process:
        check(len(process) == 1 and re.fullmatch(r"SPARSE_PROCESS cpu_ns=[0-9]+", process[0]),
              "invalid process CPU timing")
        r["process_cpu_ns"] = int(process[0].split("=")[1])
    return r, windows


def combined(records):
    events = Counter()
    totals = Counter()
    flow_rates = []
    durations = []
    for result, windows in records:
        for w in windows:
            events[w["start_ns"]] += 1
            events[w["start_ns"] + w["elapsed_ns"]] -= 1
            durations.append(w["elapsed_ns"])
        for field in ("wrs", "bytes", "useful_bytes", "posts", "polls", "empty_polls", "issuer_cpu_ns",
                      "post_ns", "poll_ns", "reap_ns", "sync_ns", "prepare_ns", "verify_ns"):
            totals[field] += result[field]
        for field in ("stamp_ns", "backoff_ns", "backoff_events", "dispatch_ns", "all_lanes_ns"):
            totals[field] += result[field]
        flow_rates.append(result["useful_bytes"] / result["series_ns"])
    first = min(r["begin_monotonic_ns"] for r, _ in records)
    last = max(r["end_monotonic_ns"] for r, _ in records)
    histogram = [0] * (len(records) + 1)
    active = 0
    prev = first
    for at, change in sorted(events.items()):
        histogram[active] += at - prev
        active += change
        check(0 <= active <= len(records), "bad overlap")
        prev = at
    histogram[0] += last - prev
    wall = last - first
    busy = wall - histogram[0]
    check(active == 0 and busy > 0 and sum(i*t for i,t in enumerate(histogram)) == sum(durations),
          "invalid concurrent clock")
    durations.sort()
    checked = max(r["begin_monotonic_ns"] + r["verified_series_ns"] for r, _ in records) - first
    data = dict(streams=len(records), series_transfer_GBps=totals["bytes"]/wall,
                mean_active_flows=sum(durations)/wall, all_active_series_fraction=histogram[-1]/wall,
                lane_overlap_fraction=totals["all_lanes_ns"]/sum(durations),
                empty_poll_fraction=totals["empty_polls"]/totals["polls"],
                issuer_busy_cores=totals["issuer_cpu_ns"]/busy,
                window_p95_ns=durations[(len(durations)*95-1)//100], verified_ns=checked, verified_GBps=totals["useful_bytes"]/checked, series_ns=wall, active_union_ns=busy, streams_active_ns=histogram,
                all_active_fraction=histogram[-1]/busy, duty=busy/wall, series_GBps=totals["useful_bytes"]/wall,
                useful_GBps=totals["useful_bytes"]/busy, transfer_GBps=totals["bytes"]/busy,
                million_wrs_per_second=totals["wrs"]*1000/busy, series_million_wrs_per_second=totals["wrs"]*1000/wall,
                cpu_ns_per_wr=totals["issuer_cpu_ns"]/totals["wrs"], wrs_per_post=totals["wrs"]/totals["posts"],
                window_p50_ns=durations[(len(durations)*50-1)//100], window_p99_ns=durations[(len(durations)*99-1)//100],
                per_stream_series_GBps=flow_rates, totals=dict(totals))

    if any(r.get("stream") for r,_ in records):
        check(all(r.get("stream") for r,_ in records), "mixed windows and streams")
        rates = [r["crossings"]/((r["steps"]-1)*r["jettys"]) for r,_ in records]
        for group in ("issuer","lane"):
            starts = [w[group+"_begin_ns"] for _,(w,) in records]
            ends = [w[group+"_begin_ns"] + w["all_"+group+"s_ns"] for _,(w,) in records]
            data["global_"+group+"_fraction"] = max(0,min(ends)-max(starts))/wall
        data.update(issuer_overlap_fraction=sum(r["all_issuers_ns"] for r,_ in records)/sum(durations),
                    window_p50_ns=None, window_p95_ns=None, window_p99_ns=None, min_crossing_fraction=min(rates),
                    slot_stalls=sum(r["slot_stalls"] for r,_ in records))
    if any(r.get("exclusive") for r,_ in records):
        check(all(r.get("exclusive") for r,_ in records), "mixed experimental modes")
        cr = sum(r["cqes"] for r,_ in records)
        data.update(observed_cr=cr, inferred_wrs=totals["wrs"]-cr, wrs_per_cr=totals["wrs"]/cr,
                    series_million_cr_per_second=cr*1000/wall)
        calls = sum(r["submit_calls"] for r,_ in records)
        data.update(submit_calls=calls, wrs_per_submit=totals["wrs"]/calls,
                    wrs_per_post=totals["wrs"]/calls, logical_chains=totals["posts"])
        if all(r["wqe_replay"] for r,_ in records):
            data.update(timed_template_doorbells=calls, wrs_per_doorbell=totals["wrs"]/calls)
    return data


def launch(args, command, env, out, index, issuer):
    with ExitStack() as stack:
        fds = ()
        if issuer and args.perf != "off":
            ctrl, sender = os.pipe()
            receiver, ack = os.pipe()
            fds = (ctrl, sender, receiver, ack)
            for fd in fds:
                stack.callback(os.close, fd)
            env.update(HS_PERF_CTL_FD=str(sender), HS_PERF_ACK_FD=str(receiver))
            mode = args.perf
            options = {
                "stat": ["-e", "task-clock,context-switches,cpu-migrations,cycles,instructions,cache-misses"],
                "record": ["-e", "cycles:u", "-F", "997", "--call-graph", "fp"],
                "cache": ["-e", "cache-misses:u", "-F", "499", "--call-graph", "fp"],
                "spe": ["-e", "arm_spe_0//"],
            }[mode]
            dest = args.out / f"perf-{index}.{'stat' if mode == 'stat' else 'data'}"
            command = ["perf", "stat" if mode == "stat" else "record", "-D", "-1", "--control", f"fd:{ctrl},{ack}", "-o", str(dest),
                       *options, "--", *command]
        return subprocess.Popen(command, env=env, stdout=out, stderr=subprocess.STDOUT,
                                pass_fds=fds, start_new_session=True)


def stop_group(p, sig):
    try:
        os.killpg(p.pid, sig)
    except ProcessLookupError:
        pass


def run(args, launcher=None):
    cfg = json.loads(args.config.read_text())
    if cfg.get("bw9_sync"):
        check(cfg["bw9_sync"] is True and args.op == "read" and args.tool == "sparse"
              and "," in args.paths, "invalid alignment configuration")
        args.bw9_sync = True
    issuer, streams = prepare(args, cfg)
    plan = signature(args)
    digest = hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()
    common = dict(config=plan, shape_sha256=digest, side=args.side, issuer=issuer)
    if launcher:
        common.update(launcher.describe(args,cfg))
    cpus = cpu_schedule(args, cfg)
    if args.placement != "legacy":
        count = thread_count(args)
        common["path_placement"] = [
            {"cpus":cpus[i*count:(i+1)*count], "target_node":int(opts.get("HS_NUMA_NODE",-1))}
            for i, (_,opts) in enumerate(streams)]
    if args.plan_only:
        buf = registration(args, args.side == "B")
        return dict(**common, status="preview", flows=len(streams), pool_per_process=args.pool if
                    args.tool == "sparse" else None,
                    buffer_per_process=buf if args.tool == "sparse" else None,
                    total_registered_bytes=buf*len(streams) if args.tool == "sparse" else None,
                    control_ports=[args.port, args.port + len(streams) - 1])
    check(args.binary.is_file() and args.out, "need executable and fresh output directory")
    check(set(cpus) <= os.sched_getaffinity(0), "CPUs outside local affinity")
    if issuer and args.start:
        check(0 < args.start - time.time() < min(300, args.timeout - 5), "start must be in the future and within timeout")
    if args.private_provider and issuer:
        env, common["private_build"] = private_env(cfg)
        streams = [(cmd, opts | env) for cmd, opts in streams]
    args.out.mkdir(mode=0o700)
    align = getattr(args,"bw9_sync",False)
    if issuer and args.tool == "sparse" and align:
        from bw9_sync import configure
        configure(args, streams, align)
    paths = [args.out / f"local-{i}.log" for i in range(len(streams))]
    procs = []
    until = time.monotonic() + args.timeout
    try:
        if launcher:
            launcher.launch(args,streams,paths,procs)
        else:
            for index, (command, overrides) in enumerate(streams):
                env = {k: v for k, v in os.environ.items() if not k.startswith("HS_")}
                with paths[index].open("xb") as out:
                    procs.append(launch(args, command, env | overrides, out, index, issuer))
        print("local child PIDs", *(proc.pid for proc in procs), flush=True)
        while any(p.poll() is None for p in procs):
            check(all(p.returncode in (0, None) for p in procs), "failed stream, inspect local logs")
            check(time.monotonic() < until, "experiment timed out")
            time.sleep(0.05)
        check(all(p.returncode == 0 for p in procs), "incomplete run")
    finally:
        for p in procs:
            if p.poll() is None:
                stop_group(p, signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                stop_group(p, signal.SIGKILL)
                p.wait()
    records = [validate(args, path.read_text(errors="replace"), issuer) for path in paths]
    if args.placement in ("first-touch","bind"):
        for (result,_),plan in zip(records,common["path_placement"],strict=True):
            observed = result["memory"]["placement"]
            check(observed["cpus"] == plan["cpus"] and observed["target_node"] == plan["target_node"],
                  "endpoint placement differs from plan")
    report = dict(**common, binary_sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(),
                  status="local_complete", peer_confirmation_required=True, flows=len(records))
    report["results"] = [item for item, _ in records]
    if issuer:
        if args.tool == "sparse":
            report["aggregate"] = combined(records)
            check(report["aggregate"]["all_active_fraction"] > 0, "streams never simultaneously active")
        else:
            report["content_verified"] = False
    if launcher:
        report.update(launcher.measured(args,report))
    with (args.out / "summary.json").open("x") as out:
        json.dump(report, out, separators=(",", ":"))
    return report


if __name__ == "__main__":
    os.umask(0o077)
    print(json.dumps(run(arguments()), separators=(",", ":")))
