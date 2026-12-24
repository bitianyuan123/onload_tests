"""Measure real DS admission, a new source page per step and private C4 seals."""

import argparse
import hashlib
import json
import multiprocessing as mp
from pathlib import Path
from random import Random
from time import perf_counter_ns
from uuid import uuid4

from hisparse_onload import open_store

from probe_pd import PAGE, delta, recv, require


def page(i):
    return Random(98077 + i).randbytes(PAGE)


def role(i):
    return f"source/0/{i}"


def meta(steps):
    return {"schema": "cold-c4/1", "page_rows": 64, "history_pages": steps + 1}


def publish(store, ticket, steps):
    owner = store.private_request()
    refs = owner.put_batch((role(i), page(i)) for i in range(steps + 1))
    entries = {role(i): (owner.store, ref) for i, ref in enumerate(refs)}
    t = perf_counter_ns()
    store.publish_request(ticket, entries, meta(steps))
    elapsed = perf_counter_ns() - t
    owner.close()
    return {
        "publish_ns": elapsed,
        "index_bytes": store.profile_snapshot()["pd_index_bytes"],
    }


def observe(store, ticket, steps, retire):
    t0 = perf_counter_ns()
    claim = store.claim_request(ticket, uuid4().hex, expected_metadata=meta(steps))
    t1 = perf_counter_ns()
    reader = claim.adopt()
    t2 = perf_counter_ns()
    keys = reader.prepare_native_reads(role(i) for i in range(steps + 1))
    t3 = perf_counter_ns()
    claim.ack()
    t4 = perf_counter_ns()
    pre = store.native_read_stats()
    if keys:
        require(
            pre.get("held_keys") == keys and pre.get("grant_sets") == 1,
            "missing physical grants",
        )
    retire()
    history = [claim.shards[role(i)] for i in range(steps + 1)]
    tail = store.private_request()
    seal = None
    samples = []
    digest = hashlib.sha256()
    policy = store.native_read_prebind
    if policy == "all":
        require(keys == steps + 1, "incomplete prebind set")
    for step in range(1, steps + 1):
        sealed = step % 64 == 0
        commit_ns = 0
        publish_counts = {}
        if sealed:
            seal = page(steps + step)
            prior = store.native_read_stats()
            start = perf_counter_ns()
            committed = tail.put(f"new/{step}", seal)
            commit_ns = perf_counter_ns() - start
            publishing = delta(prior, store.native_read_stats())
            publish_counts = {"seal_" + k: v for k, v in publishing.items() if v}
            if store.native_commit_bind:
                require(
                    publishing.get("commit_bind_installed") == 1
                    and (publishing.get("commit_bind_verified_bytes", 0)
                         + publishing.get("commit_bind_created_bytes", 0)) == PAGE
                    and not any(
                        publishing.get(k)
                        for k in (
                            "commit_bind_declined",
                            "commit_bind_unconfirmed",
                            "commit_bind_cleanup_pending",
                            "bind_rpc_calls",
                            "drop_calls",
                            "rotations",
                        )
                    ),
                    "seal did not return a clean verified grant",
                )
        row = step % 64
        parts = ((row * 576, 576), (36864 + row * 8, 8))
        plan = [(reader, history[i], parts) for i in (0, step)]
        expected = [page(0), page(step)]
        if sealed:
            plan.append((tail.store, committed, parts))
            expected.append(seal)
        before = store.native_read_stats()
        start = perf_counter_ns()
        leases, stats = store.acquire_scoped_sparse_reads(plan)
        read_ns = perf_counter_ns() - start
        try:
            require(
                stats["native_calls"] == 1 and len(leases) == len(plan),
                "split or missing batch",
            )
            for buf, src in zip(leases, expected, strict=True):
                actual = bytes(buf.view)
                require(
                    actual == b"".join(src[p : p + n] for p, n in parts), "wrong row"
                )
                digest.update(actual)
        finally:
            releasing = perf_counter_ns()
            for buf in leases:
                buf.release()
            lease_release_ns = perf_counter_ns() - releasing
        counts = delta(before, store.native_read_stats())
        require(counts.get("bytes") == len(plan) * 584, "read amplification")
        require(
            counts.get("wrs", 0) > 0 and counts["wrs"] == counts.get("completed"),
            "undrained READ",
        )
        require(counts.get("intervals") == len(plan) * 2, "lost interval")
        require(not counts.get("rotations"), "unstable window")
        if policy == "all" and store.native_read_mode == "client":
            require(not counts.get("refreshes"), "handshake during fully prepared read")
        bound_tail = sealed and store.native_commit_bind
        expected_cold = (
            int(step >= keys)
            + int(step == 1 and not keys)
            + int(sealed and not bound_tail)
        )
        require(
            counts.get("binds", 0) == expected_cold, f"wrong cold count at step {step}"
        )
        calls = int(store.native_read_mode == "worker" or expected_cold > 0)
        require(counts.get("rpc_calls", 0) == calls, f"unexpected RPC at step {step}")
        samples.append(
            dict(
                step=step,
                seal=sealed,
                commit_wall_ns=commit_ns,
                read_wall_ns=read_ns,
                lease_release_ns=lease_release_ns,
                **publish_counts,
                **counts,
            )
        )
    profile = store.profile_snapshot()
    if store.native_commit_bind:
        require(
            profile.get("write_commit_bind_keys", 0) == steps // 64
            and not profile.get("write_commit_bind_misses"),
            "missing in-response grants",
        )
    after = store.native_read_stats()
    t = perf_counter_ns()
    tail.close(batch_size=64)
    reader.close()
    released = store.native_read_stats()
    require(
        not released.get("held_keys")
        and not released.get("grant_sets")
        and not released.get("pending_drops"),
        "leaked prepared group",
    )
    require(not released.get("resident_keys"), "incremental reclaim left private pins")
    require(
        released.get("dropped_keys") == steps + 1 + steps // 64,
        "incomplete incremental release",
    )
    store.release_native_reads()
    close_ns = perf_counter_ns() - t
    closed = store.native_read_stats()
    require(
        delta(released, closed).get("close_rpc_calls") == 1, "missing session close"
    )
    require(store.window_used == 0, "outstanding lease")
    return {
        "claim_ns": t1 - t0,
        "adopt_ns": t2 - t1,
        "prepare_ns": t3 - t2,
        "ack_ns": t4 - t3,
        "close_ns": close_ns,
        "prepared": keys,
        "pre": pre,
        "after": after,
        "released": released,
        "closed": closed,
        "samples": samples,
        "digest": digest.hexdigest(),
        "profile": profile,
    }


def decode(config, ticket, steps, pipe):
    store = open_store(config)

    def retire():
        pipe.send("acked")
        require(recv(pipe) == "retired", "P did not retire")

    pipe.send(observe(store, ticket, steps, retire))


def run(config, steps):
    producer = open_store(
        dict(
            config,
            native_commit_bind=False,
            native_read_prebind="lazy",
            native_read_prebind_bytes=0,
        )
    )
    ticket = uuid4().hex
    published = publish(producer, ticket, steps)
    ctx = mp.get_context("spawn")
    parent, child = ctx.Pipe()
    d = ctx.Process(target=decode, args=(config, ticket, steps, child))
    d.start()
    child.close()
    try:
        require(
            recv(parent) == "acked" and producer.request_status(ticket) == "acked",
            "no ack",
        )
        producer.finish_request(ticket)
        parent.send("retired")
        result = recv(parent)
        d.join(timeout=30)
        require(d.exitcode == 0, "D failed")
        producer.purge_requests_offline([ticket])
        return dict(**published, **result)
    finally:
        parent.close()
        d.join(timeout=5)
        if d.is_alive():
            d.terminate()
            d.join(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--mode", choices=("worker", "client"), required=True)
    parser.add_argument("--trusted-client", action="store_true")
    parser.add_argument("--policy", choices=("lazy", "prefetch", "all"), required=True)
    parser.add_argument("--budget-pages", type=int, default=32)
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--commit-bind", action="store_true")
    parser.add_argument("--format", choices=("compact", "json"), default="compact")
    args = parser.parse_args()
    require(
        (args.mode == "client") == args.trusted_client,
        "explicit trusted Client opt-in required",
    )
    require(
        not args.commit_bind or args.trusted_client, "commit-and-bind requires Client"
    )
    require(
        64 <= args.steps <= 1024 and 0 < args.budget_pages <= args.steps, "invalid size"
    )
    cfg = json.loads(args.config.read_text())
    require(
        cfg.get("integrity_mode") == "standard"
        and cfg.get("native_read_trusted") is False
        and cfg["owner"] != cfg["local"],
        "use the untrusted B089 base config",
    )
    budget = args.budget_pages * PAGE if args.policy == "prefetch" else 0
    cfg.update(
        native_read_mode=args.mode,
        native_read_trusted=args.trusted_client,
        profile=True,
        namespace=cfg["namespace"] + "-" + uuid4().hex,
        native_commit_bind=args.commit_bind,
        native_read_prebind=args.policy,
        native_read_prebind_bytes=budget,
        request_index_format=args.format,
    )
    out = {
        "status": "incomplete",
        "mode": args.mode,
        "policy": args.policy,
        "budget_bytes": budget,
        "commit_bind": args.commit_bind,
        "index_format": args.format,
        "steps": args.steps,
    }
    with args.output.open("x") as f:
        try:
            out.update(run(cfg, args.steps))
            out["status"] = "pass"
        finally:
            json.dump(out, f)
    print(
        json.dumps(
            {k: out[k] for k in ("mode", "policy", "prepared", "digest", "status")}
        )
    )


if __name__ == "__main__":
    main()
