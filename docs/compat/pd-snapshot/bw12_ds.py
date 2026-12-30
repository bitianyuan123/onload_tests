"""Configure one DS endpoint, or replay one READ per batch on the D process."""
import argparse
import json
import os
from pathlib import Path
import re
import shlex
import sys

from bw5_native import check

HERE = Path(__file__).resolve().parent
SHAPES = {"tiny": (1, 64, 128), "small": (4, 64, 128), "medium": (16, 64, 128),
          "half": (32, 64, 128), "kvaf": (1, 4096, 2048), "batch": (64, 64, 128),
          "large": (1, 8192, 2048), "large_random": (1, 8192, 4096), "wide": (64, 128, 256),
          "one200": (1, 200, 2048), "batch200": (16, 200, 2048),
          "small_deep": (4, 64, 4096), "shallow80": (80, 64, 128),
          "deep16": (16, 64, 4096), "deep64": (64, 64, 4096),
          "capacity": (64, 128, 4096), "capacity80": (80, 64, 4096),
          "fixed4": (4, 2048, 512), "fixed16": (16, 512, 128), "fixed32": (32, 256, 64),
          "fixed64": (64, 128, 64), "fixed128": (128, 64, 64), "fixed256": (256, 32, 64),
          "batch128": (128, 64, 128), "batch256": (256, 32, 128)}


def masks(value, n):
    items = value.split(",") if value else []
    check(len(items) == n and all(re.fullmatch("[0-9]+", x) for x in items), "one CPU per role")
    cpus = set(map(int, items))
    check(len(cpus) == n and cpus <= os.sched_getaffinity(0), "reused or excluded CPU")
    return cpus


def config(args, devices):
    aliases = args.paths.split(",")
    check(1 <= len(aliases) <= 4 and len(set(aliases)) == len(aliases), "duplicate or invalid path list")
    paths = [devices[x] for x in aliases]
    for dev, eid in paths:
        check(re.fullmatch(r"[A-Za-z0-9_.-]{1,63}", dev) and not dev.startswith("bond")
              and type(eid) is int and 0 <= eid <= 65535, "expected an explicit UDMA device and local EID index")
    rails = ",".join(f"{dev}:{eid}" for dev, eid in paths)
    n = len(paths)
    check(len(set(rails.split(","))) == n, "duplicate device/EID")
    j, t, width, depth = args.queues, args.threads, args.chain, args.depth
    independent = int(args.policy in ("independent", "pinned"))
    cross = int(args.policy != "serial" and n > 1)
    cap = n * j if independent else max(n, j)
    check(1 <= j <= 8 and 1 <= t <= min(cap, 8) and (t == 1) == (args.policy == "serial"),
          "supply a valid number of native threads for the policy")
    check(not independent or t >= max(2, n), "independent mode requires at least one issuer per rail")
    check(1 <= width <= 128 and 1 <= depth <= 64 and n*width <= args.budget <= 32768,
          "invalid chain, depth or total WR budget")
    check(256 <= args.jfs <= 65536 and not args.jfs & (args.jfs-1), "JFS must be a power of two")
    check(0 <= args.limit <= 65536 and 0 <= args.serial_max <= 65536 and 0 <= args.spin_us <= 1000,
          "invalid cutoff or spin")
    check(not args.limit or args.limit >= width, "compare SQ limits without shortening the chain")
    check(not independent or min(depth, args.budget//(n*width))*n >= t, "insufficient budget for all ranks")
    values = dict(DS_UB_DEV_NAME=paths[0][0], DS_UB_DEV_EID=paths[0][1],
                  DS_HISPARSE_UDMA_RAILS=rails, DS_HISPARSE_CLIENT_UDMA_RAILS=rails,
                  DS_URMA_STRICT_DEVICE=1, DS_URMA_PORT_EIDS=int(len({p[0] for p in paths}) != n),
                  DS_NATIVE_READ_JETTIES=j, DS_NATIVE_READ_SUBMITTERS=t, DS_NATIVE_READ_CHAIN=width,
                  DS_NATIVE_READ_PIPELINE=depth, DS_NATIVE_READ_JFS_DEPTH=args.jfs, DS_NATIVE_READ_WR_BUDGET=args.budget,
                  DS_NATIVE_READ_SQ_PIPELINE=independent, DS_NATIVE_READ_SQ_MIN_PIECES=0,
                  DS_NATIVE_READ_RAIL_PARALLEL=cross, DS_NATIVE_READ_TRACE=int(args.trace),
                  DS_NATIVE_READ_QUEUE_STATS=int(args.trace), DS_NATIVE_READ_PLAN_TRACE=int(args.trace),
                  DS_NATIVE_READ_SQ_WR_LIMIT=args.limit, DS_NATIVE_READ_SERIAL_MAX_PIECES=args.serial_max,
                  DS_NATIVE_READ_PIPELINE_SPIN_US=args.spin_us, DS_NATIVE_READ_ALIGN_ROWS=int(args.align_rows),
                  DS_NATIVE_READ_WR_METRICS=int(not args.no_wr_metrics), BW12_ROUTES=n, BW12_MODE=args.mode)
    issuer = args.role == ("D" if args.mode == "client" else "A")
    wait = getattr(args, "wait_spin_us", 0)
    check(0 <= wait <= 1000, "wait spin must be in [0,1000] us")
    mask = getattr(args, "row_mask", False)
    check(not mask or getattr(args, "fast_rows", False), "row mask requires --fast-rows")
    auto = getattr(args, "auto_fused", False)
    check(not (auto and getattr(args,"fused_plan", False)), "select either explicit or adaptive fusion")
    values.update(DS_NATIVE_READ_ROW_MASK=int(args.role=="D" and mask),
                  DS_NATIVE_READ_BOUND_PLAN=int(issuer and args.role=="D" and getattr(args, "bound_plan", False)),
                  DS_NATIVE_READ_FUSED_PLAN=(2 if auto else int(getattr(args, "fused_plan", False))) if issuer else 0,
                  DS_NATIVE_READ_CHAIN_ROUTES=int(issuer and getattr(args,"chain_routes",False)),
                  DS_NATIVE_READ_WAIT_SPIN_US=wait if issuer else 0,
                  DS_NATIVE_READ_LAZY_WAKE=int(issuer and getattr(args,"lazy_wake",False)),
                  DS_NATIVE_READ_WR_TEMPLATE=int(issuer and getattr(args,"wr_template",False)),
                  DS_NATIVE_READ_FAST_ROWS=int(args.role=="D" and getattr(args,"fast_rows",False)),
                  DS_NATIVE_READ_ROW_SORT=int(args.role=="D" and getattr(args,"row_sort",False)))
    shards = getattr(args, "jfc_shards", 1)
    batch, spin = getattr(args, "poll_batch", 0), getattr(args, "poll_spin", 0)
    runs, stats = getattr(args, "cqe_runs", False), getattr(args, "poll_stats", False)
    check(1 <= shards <= j and 0 <= batch <= 64 and spin in (0, 1, 2), "invalid completion geometry")
    check(shards == 1 or spin != 1, "global inflight spin cannot identify the active JFC")
    actual = shards if issuer else 1
    poll = masks(args.poll_cpus, n * actual) if args.poll_cpus else set()
    check(actual == 1 or poll, "sharded pollers require rail-ordered CPU lists")
    if poll:
        values["DS_URMA_POLL_CPUS"] = args.poll_cpus
    values.update(DS_NATIVE_READ_JFC_SHARDS=actual, DS_NATIVE_READ_CQE_RUNS=int(issuer and runs),
                  DS_URMA_POLL_BATCH=batch if issuer else 0, DS_URMA_POLL_SPIN=spin if issuer else 0,
                  DS_URMA_POLL_STATS=int(issuer and stats))
    teams = getattr(args, "pipeline_teams", 1)
    check(1 <= teams <= 8 and t * teams <= 32, "invalid issuer team or total thread count")
    check(teams == 1 or (issuer and args.policy == "pinned"), "multiple teams require a pinned issuer")
    values["DS_NATIVE_READ_PIPELINE_TEAMS"] = teams
    if issuer and args.policy == "pinned":
        cores = masks(args.issue_cpus, t * teams)
        check(poll and not cores & poll and (cores | poll) < os.sched_getaffinity(0),
              "separate issuance, poll and caller CPUs")
        values["DS_NATIVE_READ_PIPELINE_CPUS"] = args.issue_cpus
    else:
        check(not args.issue_cpus, "only the pinned issuer may specify --issue-cpus")
    return values


def setup(args):
    values = config(args, json.loads(args.config.read_text())["paths"])
    print("source " + shlex.quote(str(HERE / "bw5_env.sh")) + " || return 1")
    print("unset DS_NATIVE_READ_PIPELINE_CPUS DS_URMA_POLL_CPUS DS_URMA_BALANCE_LEVEL "
          "DS_URMA_MIN_ACTIVE_PORTS DS_URMA_REQUIRE_BALANCE")
    for k, v in values.items():
        print(f"export {k}={shlex.quote(str(v))}")


def command(args, env):
    requests, rows, pages = SHAPES[args.shape]
    mode = env["BW12_MODE"]
    check(mode in ("client","worker") and 1 <= int(env["BW12_ROUTES"]) <= 4, "source a verified profile")
    check(mode != "client" or env.get("BW5_TRUSTED") == "1", "direct read requires explicit trusted mode")
    check(1 <= args.windows <= 1024 and 1 <= args.cycle <= 64, "choose 1..1024 windows and 1..64 templates")
    check(not (args.shape.startswith("capacity") or args.shape in ("deep16", "deep64")) or args.memory_mib > 0, "capacity requires explicit --memory-mib")
    check(not args.pairs or requests == 1, "implicit slot 0 requires one request")
    cmd = [sys.executable, "-B", str(HERE/"indexed_bandwidth.py"), "--config", env["CFG5"], "--mode", mode,
           "--transport", "read", "--layout", args.layout, "--pattern", args.pattern, "--schedule", "batches",
           "--requests", requests, "--rows", rows, "--pages", pages, "--plan-rows", 8192, "--seed", args.seed,
           "--windows", args.windows, "--cycle-windows", min(args.cycle, args.windows), "--warmup", 4,
           "--template-mib", args.template_mib, "--memory-budget-mib", args.memory_mib, "--inline",
           "--submitters", 1, "--processes", 1, "--burst", 1, "--require-single-call", "--verify-compact",
           "--exact-rails", env["BW12_ROUTES"], "--require-issuer-config"]
    if mode == "client":
        cmd.append("--trusted-client")
    if getattr(args, "stage", "indexed") != "indexed":
        cmd.append("--" + args.stage)
    if args.prove:
        cmd += ["--require-parallel", "--require-jetties", env["DS_NATIVE_READ_JETTIES"]]
    if getattr(args, "seeded_scatter", False):
        cmd.append("--seeded-scatter")
    if args.pairs:
        cmd.append("--row-pairs")
    if args.action == "plan":
        cmd.append("--plan-only")
    else:
        check(not args.out.exists() and not args.out.with_suffix(".private").exists(), "refuse existing output")
        cmd += ["--output", str(args.out)]
    return list(map(str, cmd))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="action", required=True)
    a = sub.add_parser("env", help="emit a private shell fragment for a fresh endpoint")
    a.add_argument("--config", type=Path, required=True)
    a.add_argument("--paths", required=True)
    a.add_argument("--role", choices=["A","B","D"], required=True)
    a.add_argument("--mode", choices=["client","worker"], required=True)
    a.add_argument("--policy", choices=["serial","round","independent","pinned"], required=True)
    for name, default in (("queues", 2), ("threads", 1), ("chain", 128), ("depth", 8), ("budget", 4096),
                          ("jfs", 2048), ("limit", 0), ("serial-max", 0), ("spin-us", 32)):
        a.add_argument("--" + name, type=int, default=default)
    a.add_argument("--jfc-shards", type=int, default=1)
    a.add_argument("--poll-batch", type=int, default=0)
    a.add_argument("--poll-spin", type=int, choices=[0, 1, 2], default=0)
    a.add_argument("--poll-stats", action="store_true")
    a.add_argument("--wait-spin-us", type=int, default=0)
    for flag in ("row-mask","bound-plan","auto-fused","fused-plan","fast-rows","chain-routes","row-sort","lazy-wake","wr-template"):
        a.add_argument("--"+flag, action="store_true")
    a.add_argument("--cqe-runs", action="store_true")
    a.add_argument("--poll-cpus")
    a.add_argument("--issue-cpus", help="flat CPU list in team,rank order, distinct from poll and caller CPUs")
    a.add_argument("--pipeline-teams", type=int, default=1, help="1..8 pinned issuer teams, <=32 threads total")
    a.add_argument("--trace", action="store_true")
    a.add_argument("--align-rows", action="store_true")
    a.add_argument("--no-wr-metrics", action="store_true")
    for action in ("plan", "run"):
        a = sub.add_parser(action)
        a.add_argument("shape", choices=SHAPES)
        a.add_argument("--stage", choices=("indexed", "prepared", "plan-abba"), default="indexed")
        a.add_argument("--windows", type=int, default=64)
        a.add_argument("--cycle", type=int, default=64)
        a.add_argument("--seed", type=int, default=2026)
        a.add_argument("--seeded-scatter", action="store_true")
        a.add_argument("--memory-mib", type=int, default=0)
        a.add_argument("--template-mib", type=int, default=384)
        a.add_argument("--pairs", action="store_true")
        a.add_argument("--layout", choices=("interleaved", "stride640", "stride1024"), default="interleaved")
        a.add_argument("--pattern", choices=("scatter", "first128", "first512", "first2048", "random", "mixed", "hot", "contiguous"), default="scatter")
        a.add_argument("--prove", action="store_true")
        if action == "run":
            a.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    if args.action == "env":
        setup(args)
    else:
        cmd = command(args, os.environ)
        os.execv(cmd[0], cmd)


if __name__ == "__main__":
    main()
