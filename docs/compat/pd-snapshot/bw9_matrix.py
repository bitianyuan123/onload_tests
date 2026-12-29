"""Split one *global* sparse workload across independent local URMA contexts."""
import argparse
import json
import os
from pathlib import Path
import time

import bw5_native as native
from bw5_native import check
from bw9_sync import aligned_windows


def plan(argv=None):
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("--root", required=True, type=Path)
    p.add_argument("--probe", required=True, type=Path)
    p.add_argument("--trial", type=int, required=True)
    p.add_argument("--side", choices=("A", "B"), required=True)
    p.add_argument("--paths", required=True)
    p.add_argument("--mode", choices=("checked", "batch", "stream"), required=True)
    p.add_argument("--layout", choices=("random", "linear", "indexed", "input"), default="random")
    p.add_argument("--no-align", action="store_true", help="unmatched epochs, useful for measuring barrier cost")
    p.add_argument("--op", choices=("read","write"), default="read")
    p.add_argument("--route", choices=("ctp","rtp","standalone","iodie","port"), default="ctp")
    p.add_argument("--placement", choices=("legacy","cpu","first-touch","bind"), default="first-touch")
    for name, default in (("rows",8192), ("queues",4), ("threads",None), ("depth",2048),
                          ("bytes",584), ("chain",128), ("steps",None), ("burst",None),
                          ("group",1), ("lead",None), ("seed",1337)):
        p.add_argument("--"+name, type=int, default=default)
    v, extra = p.parse_known_args(argv)
    allowed = {"order-bits","page-kib","page-count","unique-rows","page-order","progress","linear-cq","config","port","priority","plan-only","schedule","plan-banks","repeat-bank","source-offset","refill-posts","pack-rows","pool","queue-stats","shared-jfc","poll","jfs","jfc","jfs-sge","jfr","trace","provider-perf","perf",
               "timeout","lock-free","exclusive","private-provider","wqe-replay","sq-reuse","backoff","split",
               "cqe-group","order-group","db-group","source-order","source-stride","source-slots",
               "source-reg-mib","dest-reg-mib","source-thp","dest-thp","source-huge-mib","dest-huge-mib","requests","pages","dispatch","min-active"}
    for key in extra:
        if key.startswith("-"):
            check(key.startswith("--") and key[2:].split("=")[0] in allowed, "unrecognized or reserved: "+key)
    flows = len(v.paths.split(","))
    threads = v.queues if v.threads is None else v.threads
    check(1 <= flows <= 16 and v.trial > 0 and (v.lead is None or 1 <= v.lead <= 295) and 1 <= v.group <= 13, "trial/paths/lead/group")
    check(all(k >= flows and not k % flows for k in (v.rows, v.queues, threads, v.depth)),
          "total rows, SQs, threads and depth must each divide evenly across processes")
    check(flows == 1 or v.layout not in ("indexed","input"),
          "indexed traces require one context to preserve request IDs and row selection")
    quantum = 65536 * v.group
    sync = flows > 1 and v.op == "read" and not v.no_align
    opts = dict(paths=v.paths, side=v.side, op=v.op, trial=v.trial, binary=v.probe, route=v.route,
                out=v.root/f"t{v.trial}-{v.side}", placement=v.placement, chain=v.chain,
                jettys=v.queues//flows, issuers=threads//flows, depth=v.depth//flows, rows=v.rows//flows,
                steps=v.steps if v.steps is not None else (2048 if v.mode == "stream" else 256),
                burst=v.burst if v.burst is not None else (4 if v.mode == "stream" else 1),
                bytes=v.bytes, group=v.group, pool=2**28//quantum*quantum, jfs=8192, jfc=16384,
                min_active=2 if v.route in ("iodie","port") else 1,
                pattern=dict(random="strided", linear="packed", indexed="sorted", input="input")[v.layout])
    if v.layout == "random":
        check(v.seed > 0, "random layout requires a positive seed")
        opts.update(source_seed=v.seed, source_stride=v.bytes)
    if flows > 1 and (not sync or v.lead) and v.side == ("A" if v.op == "read" else "B"):
        opts.update(start=int(time.time())+(v.lead or 15))
    flags = ["--memory"]
    if v.mode != "checked":
        flags.append("--stream" if v.mode == "stream" else "--replay")
    for key, value in opts.items():
        flags.extend(["--"+key.replace("_","-"),str(value)])
    args = native.arguments(flags + extra)
    check(args.priority is not None, "supply the verified transport priority")
    args.bw9_sync = sync
    return args


def totals(cfg):
    n = len(cfg["paths"].split(","))
    slots = cfg.get("source_slots") or 0
    return dict(contexts=n, rows=n*cfg["rows"], threads=n*cfg.get("issuers",cfg["jettys"]),
                indexed_requests=n*cfg["requests"] if cfg["pattern"] in ("sorted","input") else None,
                explicit_slots_per_pool=slots or None, explicit_slots_total=n*slots if slots else None,
                queues=n*cfg["jettys"], depth=n*cfg["depth"],
                bytes_per_epoch=n*cfg["rows"]*cfg["bytes"]*cfg["burst"])


def main():
    args = plan()
    check(not json.loads(args.config.read_text()).get("bw9_sync"), "matrix controls alignment, remove bw9_sync from config")
    if not args.plan_only:
        args.out.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    report = native.run(args)
    cfg = report["config"]
    if args.plan_only:
        print(json.dumps(dict(report, global_shape=totals(cfg)), sort_keys=True))
        return
    result = dict(shape_sha256=report["shape_sha256"], global_shape=totals(cfg), issuer=report["issuer"])
    if report["issuer"]:
        result["series_GBps"] = report["aggregate"]["series_GBps"]
        if args.bw9_sync:
            result["aligned"] = aligned_windows(args.out,cfg,report["flows"],True)
            (args.out/".bw9-sync").unlink()
    print(json.dumps(result, separators=(",",":")))


if __name__ == "__main__":
    os.umask(0o077)
    main()
