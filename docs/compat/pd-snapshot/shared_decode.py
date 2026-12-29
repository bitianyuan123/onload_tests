"""One D process, one SDK read session and several independent C4 request tickets."""

import argparse
import hashlib
import json
import os
import struct
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import perf_counter_ns as now, process_time_ns
from uuid import uuid4

from hisparse_onload import open_store
from cold_decode import role
from compare_extents import quantiles
from extent_decode import metadata
from probe_pd import PAGE, delta, require


def scalar_json(value):
    import numpy as np
    if isinstance(value, (np.bool_, np.integer, np.floating)):
        plain = value.item()
        if type(plain) in (bool, int, float):
            return plain
    raise TypeError(f"unexpected measurement type {type(value).__name__}")


def marker(rank, idx, row):
    return struct.pack("<IHH", idx, rank, row)


C4_STRIDES = {"interleaved": 584, "stride640": 640, "stride1024": 1024}


def payload(rank, idx, layout="c4"):
    tags = [marker(rank, idx, row) for row in range(64)]
    if layout in C4_STRIDES:
        padding = bytes(C4_STRIDES[layout] - 584)
        return b"".join(tag * 72 + marker(rank, idx, row + 64) + padding for row, tag in enumerate(tags))
    require(layout == "c4", "unsupported replay layout")
    scales = b"".join(marker(rank, idx, row + 64) for row in range(64))
    return b"".join(tag * 72 for tag in tags) + scales + bytes(64)


def prepare(p, d, args, journal, *, layout="c4", recorder=None, sources=None):
    def invoke(stage, fn, *values, **kwargs):
        return recorder.call(stage, fn, *values, **kwargs) if recorder else fn(*values, **kwargs)

    def assemble(start, refs, entries):
        entries.update((role(i), (owner.store, ref)) for i, ref in enumerate(refs, start))

    if sources is None:
        sources = []
    for rank in range(args.requests):
        ticket = uuid4().hex
        journal("ticket", ticket)
        owner = invoke("owner", p.private_request)
        entries = {}
        for start in range(0, args.pages, 64):
            pages = (recorder.extent(rank, start, layout) if recorder else
                     [payload(rank, i, layout) for i in range(start, start + 64)])
            refs = invoke("put_extent", owner.put_extent, role(start), pages)
            invoke("assemble", assemble, start, refs, entries)
            del pages
        meta = metadata(rank, args.pages)
        if layout in C4_STRIDES:
            meta.update(layout=f"C4/64/{layout}", page_bytes=64 * C4_STRIDES[layout])
        require(all(ref.size == meta["page_bytes"] for _, ref in entries.values()), "wrong storage page size")
        invoke("publish", p.publish_request, ticket, entries, meta)
        invoke("owner_close", owner.close)
        claim = invoke("claim", d.claim_request, ticket, uuid4().hex, expected_metadata=meta)
        reader = invoke("adopt", claim.adopt)
        if rank == 0 and args.mode == "client":
            token = d.native_read_recovery_ticket(claim.shards[role(0)])
            journal("recovery_hex", token.hex())
        require(invoke("prebind", reader.prepare_native_reads) == args.pages // 64, "missing physical grant")
        invoke("ack", claim.ack)
        invoke("finish", p.finish_request, ticket)
        sources.append((reader, claim.shards, ticket))
    return sources


def plan_step(args, sources, step):
    plans, expected = [], []
    for rank, (reader, table, _) in enumerate(sources):
        plan = []
        for i in range(args.rows):
            idx = (step * 17 + i * 67) % args.pages
            row = (step + rank + i * 13) % 64
            plan.append((reader, table[role(idx)], ((row * 576, 576), (36864 + row * 8, 8))))
            expected.append(marker(rank, idx, row) * 72 + marker(rank, idx, row + 64))
        plans.append(plan)
    return plans, expected


def acquire(store, plan):
    before = now()
    leases, stats = store.acquire_scoped_sparse_reads(plan)
    return leases, stats, before, now()


def measure(store, plans, pool):
    jobs, done, metrics = [], [], {}
    start, cpu = now(), process_time_ns()
    try:
        if pool is None:
            for plan in plans:
                done.append(acquire(store, plan))
        else:
            for plan in plans:
                jobs.append(pool.submit(acquire, store, plan))
            for job in jobs:
                done.append(job.result())
        wall, spent = now() - start, process_time_ns() - cpu
        metrics = dict(wall_ns=wall, cpu_ns=spent, service_ns=[end - b for _, _, b, end in done],
                       dispatch_ns=[begin - start for _, _, begin, _ in done],
                       bytes=sum(v["exact_bytes"] for _, v, _, _ in done),
                       calls=sum(v["native_calls"] for _, v, _, _ in done),
                       shards=sum(v.get("sparse_parallel_batches", 0) for _, v, _, _ in done))
        events = [(begin, 1) for _, _, begin, _ in done] + [(end, -1) for _, _, _, end in done]
        active = peak = 0
        for _, change in sorted(events):
            active += change
            peak = max(peak, active)
        metrics["sdk_peak"] = peak
        raw = [bytes(lease.view) for leases, *_ in done for lease in leases]
    finally:
        for job in jobs[len(done):]:
            if not job.cancel():
                try:
                    done.append(job.result())
                except Exception:
                    pass
        releasing = now()
        for leases, *_ in done:
            for lease in leases:
                lease.release()
        metrics["release_ns"] = now() - releasing
    return metrics, raw


def check_step(args, measured, counts, *, ranges_per_row=2):
    calls = measured["calls"]
    expected = 584 * args.rows * args.requests
    require(measured["bytes"] == counts.get("bytes") == expected, "read amplification")
    require(calls == counts.get("batches") and counts.get("intervals") == ranges_per_row * args.rows * args.requests,
            "packed read count changed")
    require(counts.get("wrs", 0) > 0 and counts["wrs"] == counts.get("completed"), "unresolved completion")
    require(not counts.get("binds") and not counts.get("refreshes"), "unexpected rebind")
    require(counts.get("rpc_calls", 0) == (0 if args.mode == "client" else calls), "unexpected RPC")
    if args.schedule == "sharded":
        require(calls == measured["shards"] and 1 < calls <= args.limit, "sharding did not activate")
    else:
        require(calls == (1 if args.schedule == "batch" else args.requests), "unexpected split")
    if args.limit > 1:
        require(counts.get("hot_batches") == calls, "unproven hot read")


def run(p, d, args, journal):
    sources = prepare(p, d, args, journal)
    before = d.native_read_stats()
    require(before["held_keys"] == args.requests * (args.pages // 64), "incomplete admission")
    output = hashlib.sha256()
    samples = []
    threaded = args.schedule == "threads"
    with ThreadPoolExecutor(min(args.requests, 8), thread_name_prefix="probe") as pool:
        for step in range(args.warmup + args.steps):
            setup = now()
            plans, expected = plan_step(args, sources, step)
            if args.schedule in ("batch", "sharded"):
                plans = [[item for plan in plans for item in plan]]
            setup_ns = now() - setup
            start = d.native_read_stats()
            measured, raw = measure(d, plans, pool if threaded else None)
            end = d.native_read_stats()
            counts = delta(start, end)
            require(raw == expected and not d.window_used, "wrong payload, order or outstanding lease")
            require(end.get("concurrency_limit") == args.limit and end.get("inflight") == 0,
                    "native concurrency counters unavailable or settings mismatch")
            check_step(args, measured, counts)
            if step >= args.warmup:
                output.update(b"".join(raw))
                samples.append(dict(measured, trace_setup_ns=setup_ns, native={k: v for k, v in counts.items() if v}))
    require(0 < end["peak_inflight"] <= args.limit, "invalid native in-flight peak")
    retire(p, d, sources)
    wall = [s["wall_ns"] for s in samples]
    return dict(mode=args.mode, schedule=args.schedule, limit=args.limit, minimum=args.minimum, requests=args.requests,
                pages=args.pages, rows=args.rows, warmup=args.warmup, steps=args.steps, peak=end["peak_inflight"],
                wall_ns=quantiles(wall), cpu_ns=quantiles([s["cpu_ns"] for s in samples]),
                service_ns=quantiles([n for s in samples for n in s["service_ns"]]),
                logical_bytes_per_second=sum(s["bytes"] for s in samples) * 1e9 / sum(wall),
                digest=output.hexdigest(), samples=samples, status="pass")


def retire(p, d, sources):
    for reader, _, _ in sources:
        reader.close()
    d.release_native_reads()
    final = d.native_read_stats()
    require(not any(final.get(k) for k in ("resident_keys", "pending_drops", "inflight", "held_keys", "grant_sets"))
            and not d.window_used and not p.window_used, "outstanding grants or receive windows")
    p.purge_requests_offline([ticket for _, _, ticket in sources])
    p.release_native_reads()


def run_config(args, execute):
    cfg = json.loads(args.config.read_text())
    require(cfg["owner"] != cfg["local"] and cfg["integrity_mode"] == "standard"
            and cfg["native_read_trusted"] is False and not cfg.get("durable")
            and cfg["window_bytes"] >= 64 * PAGE, "invalid B089 config")
    require(args.requests * args.pages // 64 <= int(os.getenv("DS_NATIVE_READ_WINDOW_KEYS", "32768")),
            "increase DS_NATIVE_READ_WINDOW_KEYS")
    cfg.update(namespace="shared-" + uuid4().hex, extent_pages=64, request_index_format="compact",
               native_read_mode=args.mode, native_read_trusted=args.trusted_client, native_commit_bind=False,
               native_read_prebind="all", native_read_prebind_bytes=0, profile=True)
    recovery = args.output.with_suffix(".private")
    with args.output.open("x") as dst, os.fdopen(os.open(recovery, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as log:
        def journal(kind, value):
            log.write(json.dumps([kind, value], default=scalar_json, allow_nan=False) + "\n")
            log.flush()
            os.fsync(log.fileno())

        journal("namespace", cfg["namespace"])
        p = open_store(dict(cfg, native_read_prebind="lazy"))
        d = open_store(cfg)
        result = execute(p, d, args, journal)
        json.dump(result, dst, separators=(",", ":"), default=scalar_json, allow_nan=False)
    recovery.unlink()
    return result


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=("worker", "client"), required=True)
    ap.add_argument("--trusted-client", action="store_true")
    ap.add_argument("--schedule", choices=("serial", "threads", "batch", "sharded"), required=True)
    ap.add_argument("--requests", type=int, default=4)
    ap.add_argument("--pages", type=int, choices=(64, 128, 256, 512), default=128)
    ap.add_argument("--rows", type=int, default=16)
    ap.add_argument("--steps", type=int, default=128)
    ap.add_argument("--warmup", type=int, default=8)
    ap.add_argument("--config", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()
    args.limit = int(os.getenv("DS_NATIVE_READ_CONCURRENCY", "1"))
    args.minimum = int(os.getenv("HISPARSE_NATIVE_READ_SHARD_BYTES", "0"))
    require((args.mode == "client") == args.trusted_client, "wrong trust mode")
    require(1 <= args.requests <= 16 and 1 <= args.rows <= min(args.pages, 128)
            and 1 <= args.warmup <= 128 and 1 <= args.steps <= 2048 and args.limit in (1, 2, 4, 8),
            "invalid workload")
    require((args.schedule == "sharded") == (args.minimum > 0) and args.minimum >= 0,
            "use a positive shard threshold only for the sharded schedule")
    result = run_config(args, run)
    print(args.schedule, args.limit, result["peak"], result["wall_ns"])


if __name__ == "__main__":
    main()
