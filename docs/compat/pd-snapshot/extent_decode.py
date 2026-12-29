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
from time import process_time_ns as cpu
from uuid import uuid4

from hisparse_onload import open_store
from hisparse_onload.async_seal import commit_confirmed

from cold_decode import page, role
from probe_pd import PAGE, delta, require


def metadata(rank, count):
    return {"layout": "C4/64", "rank": rank, "pages": count, "page_bytes": PAGE}


def memory():
    fields = {}
    for line in Path("/proc/self/status").read_text().splitlines():
        key, _, rest = line.partition(":")
        if key in ("VmRSS", "RssAnon"):
            fields[key + "_kib"] = int(rest.split()[0])
    fields["peak_kib"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return fields


def check_index(profile, count, width, fmt):
    require(
        profile["pd_index_objects"] == ceil(count / width)
        and profile["pd_logical_pages"] == count
        and profile["pd_index_parts"] > 0,
        "wrong object, part or page count",
    )
    if width == 1:
        return "hsp2"
    require(
        fmt in ("hsp3", "hsp4") and profile.get(f"pd_{fmt}_indexes") == 1,
        "wrong index encoding",
    )
    # A single page at the end is an ObjectRef, never a slice.
    hashes = count - int(count % width == 1) if fmt == "hsp3" else 0
    require(
        profile["extent_page_hashes"] == hashes
        and profile["extent_page_hash_bytes"] == hashes * PAGE
        and profile["pd_index_page_digest_bytes"] == hashes * 32
        and bool(profile["extent_page_hash_ns"]) == bool(hashes),
        "unexpected slice hash or index volume",
    )
    return fmt


def publish(store, ticket, rank, count, width, fmt="hsp4"):
    rss = {"start": memory()}
    owner = store.private_request()
    entries = {}
    generated = generated_cpu = 0
    start, start_cpu = now(), cpu()
    batch = width if width > 1 else 64
    for i in range(0, count, batch):
        t, before_cpu = now(), cpu()
        data = [page((rank << 40) + j) for j in range(i, min(count, i + batch))]
        generated += now() - t
        generated_cpu += cpu() - before_cpu
        if width == 1 or len(data) == 1:
            refs = owner.put_batch((role(i + j), v) for j, v in enumerate(data))
        else:
            refs = owner.put_extent(role(i), data)
        for j, ref in enumerate(refs, i):
            entries[role(j)] = owner.store, ref
    written, written_cpu = now(), cpu()
    rss["written"] = memory()
    before, before_cpu = now(), cpu()
    store.publish_request(ticket, entries, metadata(rank, count))
    published = now()
    owner.close()
    closed, closed_cpu = now(), cpu()
    rss["published"] = memory()
    del entries, refs, data, owner
    rss["released"] = memory()
    profile = store.profile_snapshot()
    actual = check_index(profile, count, width, fmt)
    require(not store.window_used, "P write window leak")
    return {
        "index_format": actual,
        "generate_ns": generated,
        "write_ns": written - start - generated,
        "write_cpu_ns": written_cpu - start_cpu - generated_cpu,
        "publish_ns": closed - before,
        "publish_cpu_ns": closed_cpu - before_cpu,
        "publish_request_ns": published - before,
        "owner_close_ns": closed - published,
        "index_bytes": profile["pd_index_bytes"],
        "objects": profile["pd_index_objects"],
        "profile": profile,
        "memory": rss,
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
    rss = {"start": memory()}
    t0, c0 = now(), cpu()
    claim = store.claim_request(
        ticket, uuid4().hex, expected_metadata=metadata(rank, args.pages)
    )
    t1 = now()
    reader = claim.adopt()
    t2, c2 = now(), cpu()
    rss["adopted"] = memory()
    reserve_start = now()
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
    prepared_at, before_cpu = now(), cpu()
    keys = reader.prepare_native_reads()
    t3 = now()
    if args.policy == "all":
        require(
            keys == ceil(args.pages / args.extent_pages), "incomplete extent prebind"
        )
    claim.ack()
    t4, c4 = now(), cpu()
    rss["prepared"] = memory()
    prepared = store.native_read_stats()
    require(prepared.get("held_keys", 0) == keys, "wrong physical lease count")
    barrier()
    tail = store.private_request()
    samples = []
    digest = hashlib.sha256()
    for j in range(args.steps):
        positions = selected(j, args.pages, args.pattern)
        seal = (j + 1) % 64 == 0
        write_ns = write_cpu_ns = 0
        publication = {}
        if seal:
            data = page((rank << 40) + args.pages + j)
            op_id = f"tail/{j}"
            before = store.native_read_stats()
            t, c = now(), cpu()
            if hasattr(tail.store, "begin_decode_write"):
                lease = tail.store.begin_decode_write(op_id, memoryview(data))
                try:
                    committed = commit_confirmed(tail.store, lease, op_id, PAGE)
                except BaseException:
                    tail.store.abort(lease)
                    raise
            else:
                committed = tail.put(op_id, data)
            write_ns, write_cpu_ns = now() - t, cpu() - c
            publication = delta(before, store.native_read_stats())
        row = (j * 17) % 64
        spans = ((row * 576, 576), (36864 + row * 8, 8))
        prior = store.native_read_stats()
        cpu_start = cpu()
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
        read_cpu_ns = cpu() - cpu_start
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
                "payload_copy_ns": releasing - ready,
                "lookup_to_release_cpu_ns": read_cpu_ns,
                "release_ns": released - releasing,
                "seal_ns": write_ns,
                "seal_cpu_ns": write_cpu_ns,
                "publication": {k: v for k, v in publication.items() if v},
                "keys": stats["native_keys"],
                "native": {k: v for k, v in diff.items() if v or k in ("rpc_calls", "binds")},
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
    close_ns = now() - t
    rss["closed"] = memory()
    del plan, reader, claim, tail, leases
    rss["released"] = memory()
    if credential:
        credential.unlink()
    return {
        "rank": rank,
        "prepared": keys,
        "claim_ns": t1 - t0,
        "adopt_ns": t2 - t1,
        "reserve_ns": prepared_at - reserve_start,
        "prepare_ns": t3 - prepared_at,
        "ack_ns": t4 - t3,
        "close_ns": close_ns,
        "memory": rss,
        "handoff_ns": t2 - t0 + t4 - prepared_at,
        "handoff_cpu_ns": c2 - c0 + c4 - before_cpu,
        "rss_peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        "digest": digest.hexdigest(),
        "profile": store.profile_snapshot(),
        "before_release": final,
        "window_used": store.window_used,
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

    store = open_store(config)
    pipe.send("connected")
    require(receive(pipe, args.timeout) == "claim", "no D start signal")
    pipe.send(decode(store, ticket, rank, args, wait))


def retire(p, ticket):
    t = now()
    p.finish_request(ticket)
    return now() - t


def purge(p, ticket):
    t = now()
    p.purge_requests_offline([ticket])
    return now() - t


def producer(config, ticket, rank, args, pipe):
    store = open_store(config)
    pipe.send("connected")
    require(receive(pipe, args.timeout) == "publish", "no P start signal")
    pipe.send(
        publish(store, ticket, rank, args.pages, args.extent_pages, args.index_format)
    )
    for phase in (retire, purge):
        require(receive(pipe, args.timeout) == phase.__name__, "wrong P phase")
        pipe.send(phase(store, ticket))


def signal(jobs, command):
    for _, pipe, _ in jobs:
        pipe.send(command)


def replies(jobs, timeout):
    return [receive(pipe, timeout) for _, pipe, _ in jobs]


def start_all(jobs, timeout):
    for proc, _, peer in jobs:
        proc.start()
        peer.close()
    require(all(v == "connected" for v in replies(jobs, timeout)), "connection failed")


def join_all(jobs):
    for proc, _, _ in jobs:
        proc.join(timeout=30)
        require(proc.exitcode == 0, "child failed")


def run(args, cfg, output):
    ctx = mp.get_context("spawn")
    writers, readers, serial = [], [], []
    journal = args.output.with_suffix(".private")
    fd = os.open(journal, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)

    def job(target, config, ticket, rank):
        parent, peer = ctx.Pipe()
        proc = ctx.Process(target=target, args=(config, ticket, rank, args, peer))
        return proc, parent, peer

    def finish(phase):
        if writers:
            signal(writers, phase.__name__)
            return replies(writers, args.timeout)
        return [phase(p, ticket) for p, ticket in serial]

    try:
        for rank in range(args.concurrency):
            config = dict(cfg, namespace=cfg["namespace"] + "-" + uuid4().hex)
            pcfg = dict(
                config,
                native_commit_bind=False,
                native_read_prebind="lazy",
                native_read_prebind_bytes=0,
            )
            ticket = uuid4().hex
            os.write(fd, (json.dumps([config["namespace"], ticket]) + "\n").encode())
            os.fsync(fd)
            if getattr(args, "parallel_publish", False):
                writers.append(job(producer, pcfg, ticket, rank))
            else:
                p = open_store(pcfg)
                serial.append((p, ticket))
                output["publish"].append(
                    publish(
                        p,
                        ticket,
                        rank,
                        args.pages,
                        args.extent_pages,
                        getattr(args, "index_format", "hsp4"),
                    )
                )
            readers.append(job(child, config, ticket, rank))
        if writers:
            start_all(writers, args.timeout)
            t = now()
            signal(writers, "publish")
            output["publish"] = replies(writers, args.timeout)
            output["publish_cohort_ns"] = now() - t
        start_all(readers, args.timeout)
        t = now()
        signal(readers, "claim")
        require(
            all(v == "ready" for v in replies(readers, args.timeout)),
            "D did not prepare",
        )
        output["handoff_cohort_ns"] = now() - t
        output["retire_ns"] = finish(retire)
        t = now()
        signal(readers, "go")
        output["decode"] = replies(readers, args.timeout)
        join_all(readers)
        output["cohort_ns"] = now() - t
        output["purge_ns"] = finish(purge)
        join_all(writers)
        journal.unlink()
    finally:
        os.close(fd)
        for d, pipe, peer in readers + writers:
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
    ap.add_argument("--index-format", choices=["hsp3", "hsp4"], default="hsp4")
    ap.add_argument(
        "--parallel-publish", action="store_true", help="spawn one concurrent P per D"
    )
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
    require(
        args.extent_pages != 1 or args.index_format != "hsp3",
        "no HSP3 for single objects",
    )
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
        request_index_format="hsp3" if args.index_format == "hsp3" else "compact",
        extent_pages=args.extent_pages,
        profile=True,
    )
    result = {k: v for k, v in vars(args).items() if k not in ("config", "output")}
    if args.extent_pages == 1:
        result["index_format"] = "hsp2"
    result.update(
        status="incomplete", live_bytes=live, publish=[], retire_ns=[], decode=[],
        seal_source="frozen_sdk",
        confirm_created=os.getenv("HISPARSE_CONFIRM_CREATED", "1") == "1",
        decode_identity=os.getenv("HISPARSE_DECODE_IDENTITY", "0") == "1",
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
