"""B089 P/D capacity and exact C4 READ test with concurrent D processes."""

import argparse
import hashlib
import json
import multiprocessing as mp
import os
import resource
from math import ceil
from pathlib import Path
from time import perf_counter_ns as now
from uuid import uuid4

from hisparse_onload import open_store

from cold_decode import page, role
from probe_pd import PAGE, delta, require


def metadata(rank, count):
    return {"layout": "C4/64", "rank": rank, "pages": count, "page_bytes": PAGE}


def publish(store, ticket, rank, count, width):
    owner = store.private_request()
    entries = {}
    generated = 0
    start = now()
    batch = width if width > 1 else 64
    for i in range(0, count, batch):
        t = now()
        data = [page((rank << 40) + j) for j in range(i, min(count, i + batch))]
        generated += now() - t
        if width == 1 or len(data) == 1:
            refs = owner.put_batch((role(i + j), v) for j, v in enumerate(data))
        else:
            refs = owner.put_extent(role(i), data)
        for j, ref in enumerate(refs, i):
            entries[role(j)] = owner.store, ref
    written = now()
    store.publish_request(ticket, entries, metadata(rank, count))
    owner.close()
    profile = store.profile_snapshot()
    require(
        profile["pd_index_objects"] == ceil(count / width), "wrong grant cardinality"
    )
    return {
        "generate_ns": generated,
        "write_ns": written - start - generated,
        "publish_ns": now() - written,
        "index_bytes": profile["pd_index_bytes"],
        "objects": profile["pd_index_objects"],
    }


def selected(i, count, pattern):
    if pattern == "cold":
        return i * 128, i * 128 + 1
    if pattern == "adjacent":
        return i * 2, i * 2 + 1
    if pattern == "mixed":
        return 0, i + 1, count - 1 - i
    return i, count - 1 - i


def decode(store, ticket, rank, args, barrier):
    t0 = now()
    claim = store.claim_request(
        ticket, uuid4().hex, expected_metadata=metadata(rank, args.pages)
    )
    t1 = now()
    reader = claim.adopt()
    t2 = now()
    credential = None
    if args.mode == "client" and getattr(args, "output", None):
        credential = args.output.with_suffix(f".rank{rank}.private")
        token = store.native_read_recovery_ticket(claim.shards[role(0)])
        with os.fdopen(
            os.open(credential, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb"
        ) as f:
            f.write(token)
            f.flush()
            os.fsync(f.fileno())
    prepared_at = now()
    keys = reader.prepare_native_reads()
    t3 = now()
    if args.policy == "all":
        require(
            keys == ceil(args.pages / args.extent_pages), "incomplete extent prebind"
        )
    claim.ack()
    t4 = now()
    prepared = store.native_read_stats()
    require(prepared.get("held_keys", 0) == keys, "wrong physical lease count")
    barrier()
    tail = store.private_request()
    samples = []
    digest = hashlib.sha256()
    for j in range(args.steps):
        positions = selected(j, args.pages, args.pattern)
        seal = (j + 1) % 64 == 0
        write_ns = 0
        if seal:
            data = page((rank << 40) + args.pages + j)
            t = now()
            committed = tail.put(f"tail/{j}", data)
            write_ns = now() - t
        row = (j * 17) % 64
        spans = ((row * 576, 576), (36864 + row * 8, 8))
        prior = store.native_read_stats()
        t = now()
        plan = [(reader, claim.shards[role(i)], spans) for i in positions]
        if seal:
            plan.append((tail.store, committed, spans))
        lookup = now()
        leases, stats = store.acquire_scoped_sparse_reads(plan)
        ready = now()
        try:
            raw = [bytes(lease.view) for lease in leases]
        finally:
            releasing = now()
            for lease in leases:
                lease.release()
            released = now()
        diff = delta(prior, store.native_read_stats())
        expected = [page((rank << 40) + i) for i in positions]
        if seal:
            expected.append(data)
        require(len(raw) == len(expected), "missing data")
        for value, src in zip(raw, expected):
            require(value == b"".join(src[a : a + n] for a, n in spans), "row differs")
            digest.update(value)
        require(
            diff.get("bytes") == 584 * len(plan) == stats["exact_bytes"],
            "read amplification",
        )
        require(
            diff.get("wrs", 0) > 0 and diff["wrs"] == diff.get("completed"),
            "CQ not drained",
        )
        require(stats["native_calls"] == 1, "unexpected split")
        if args.policy == "all" and (not seal or args.commit_bind):
            require(
                not diff.get("binds") and not diff.get("refreshes"), "unexpected rebind"
            )
            require(
                diff.get("rpc_calls", 0) == int(args.mode == "worker"),
                "unexpected READ RPC",
            )
        samples.append(
            {
                "step": j + 1,
                "lookup_ns": lookup - t,
                "read_wall_ns": ready - lookup,
                "release_ns": released - releasing,
                "seal_ns": write_ns,
                "keys": stats["native_keys"],
                "native": {k: v for k, v in diff.items() if v},
            }
        )
    t = now()
    tail.close(batch_size=64)
    reader.close()
    final = store.native_read_stats()
    require(
        not any(
            final.get(k)
            for k in ("held_keys", "grant_sets", "resident_keys", "pending_drops")
        ),
        "unreleased native grants",
    )
    store.release_native_reads()
    require(not store.window_used, "read window leak")
    if credential:
        credential.unlink()
    return {
        "rank": rank,
        "prepared": keys,
        "claim_ns": t1 - t0,
        "adopt_ns": t2 - t1,
        "reserve_ns": prepared_at - t2,
        "prepare_ns": t3 - prepared_at,
        "ack_ns": t4 - t3,
        "close_ns": now() - t,
        "rss_peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "digest": digest.hexdigest(),
        "profile": store.profile_snapshot(),
        "native": store.native_read_stats(),
        "samples": samples,
    }


def receive(pipe, timeout):
    require(pipe.poll(timeout), "unresolved request, preserve recovery inventory")
    return pipe.recv()


def child(config, ticket, rank, args, pipe):
    def wait():
        pipe.send("ready")
        require(receive(pipe, args.timeout) == "go", "P did not retire")

    pipe.send(decode(open_store(config), ticket, rank, args, wait))


def run(args, cfg, output):
    ctx = mp.get_context("spawn")
    jobs = []
    journal = args.output.with_suffix(".private")
    fd = os.open(journal, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        for rank in range(args.concurrency):
            config = dict(cfg, namespace=cfg["namespace"] + "-" + uuid4().hex)
            p = open_store(
                dict(
                    config,
                    native_commit_bind=False,
                    native_read_prebind="lazy",
                    native_read_prebind_bytes=0,
                )
            )
            ticket = uuid4().hex
            os.write(fd, (json.dumps([config["namespace"], ticket]) + "\n").encode())
            os.fsync(fd)
            output["publish"].append(
                publish(p, ticket, rank, args.pages, args.extent_pages)
            )
            parent, peer = ctx.Pipe()
            d = ctx.Process(target=child, args=(config, ticket, rank, args, peer))
            jobs.append((d, parent, peer, p, ticket))
        for d, _, peer, _, _ in jobs:
            d.start()
            peer.close()
        for _, pipe, _, p, ticket in jobs:
            require(receive(pipe, args.timeout) == "ready", "D did not prepare")
            t = now()
            p.finish_request(ticket)
            output["retire_ns"].append(now() - t)
        t = now()
        for _, pipe, *_ in jobs:
            pipe.send("go")
        for d, pipe, _, _, _ in jobs:
            output["decode"].append(receive(pipe, args.timeout))
            d.join(timeout=30)
            require(d.exitcode == 0, "D failed")
        output["cohort_ns"] = now() - t
        for _, _, _, p, ticket in jobs:
            p.purge_requests_offline([ticket])
        journal.unlink()
    finally:
        os.close(fd)
        for d, pipe, peer, _, _ in jobs:
            pipe.close()
            peer.close()
            if d.pid and d.is_alive():
                d.join(timeout=5)
                if d.is_alive():
                    d.terminate()
                    d.join(timeout=5)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=["worker", "client"], required=True)
    ap.add_argument("--trusted-client", action="store_true")
    ap.add_argument("--commit-bind", action="store_true")
    ap.add_argument("--policy", choices=["all", "lazy", "prefetch"], default="all")
    ap.add_argument("--budget-mib", type=int, default=128)
    ap.add_argument("--steps", type=int, default=128)
    ap.add_argument("--extent-pages", type=int, required=True)
    ap.add_argument("--concurrency", type=int, default=1)
    ap.add_argument("--mib", type=int, default=64)
    ap.add_argument("--max-live-mib", type=int, required=True)
    ap.add_argument(
        "--pattern", choices=["mixed", "adjacent", "scatter", "cold"], default="mixed"
    )
    ap.add_argument("--timeout", type=int, default=3600)
    ap.add_argument("--config", type=Path, required=True)
    ap.add_argument("--output", type=Path, required=True)
    args = ap.parse_args()
    args.pages = ceil((args.mib << 20) / PAGE)
    if args.pattern == "cold":
        require(
            args.extent_pages <= 128 and args.pages >= 128 * args.steps,
            "cold needs a new parent per step",
        )
    live = args.concurrency * (args.pages + args.steps // 64) * PAGE
    require(
        1 <= args.concurrency <= 128
        and 64 <= args.steps <= 8192
        and args.pages > 2 * args.steps
        and 1 <= args.extent_pages <= 1024
        and args.timeout > 0
        and live <= args.max_live_mib << 20,
        "invalid or over-budget workload",
    )
    require(
        ceil(args.pages / args.extent_pages) + args.steps // 64
        <= int(os.getenv("DS_NATIVE_READ_WINDOW_KEYS", "32768")),
        "increase DS_NATIVE_READ_WINDOW_KEYS",
    )
    require(
        args.concurrency * (ceil(args.pages / args.extent_pages) + args.steps // 64)
        <= 1 << 20,
        "exceeds Worker export key ceiling",
    )
    require(
        (args.mode == "client") == args.trusted_client
        and (not args.commit_bind or args.trusted_client),
        "incorrect trust boundary",
    )
    cfg = json.loads(args.config.read_text())
    require(
        cfg.get("integrity_mode") == "standard"
        and cfg.get("native_read_trusted") is False
        and cfg["owner"] != cfg["local"]
        and cfg["window_bytes"] >= max(64, args.extent_pages) * PAGE,
        "use an untrusted B089 base config with adequate window",
    )
    budget = args.budget_mib << 20 if args.policy == "prefetch" else 0
    cfg.update(
        native_read_mode=args.mode,
        native_read_trusted=args.trusted_client,
        native_commit_bind=args.commit_bind,
        native_read_prebind=args.policy,
        native_read_prebind_bytes=budget,
        request_index_format="compact",
        extent_pages=args.extent_pages,
        profile=True,
    )
    result = {k: v for k, v in vars(args).items() if k not in ("config", "output")}
    result.update(
        status="incomplete", live_bytes=live, publish=[], retire_ns=[], decode=[]
    )
    with args.output.open("x") as f:
        try:
            run(args, cfg, result)
            result["status"] = "pass"
        finally:
            json.dump(result, f)
    print(args.mode, args.extent_pages, args.concurrency, live, result["status"])


if __name__ == "__main__":
    main()
