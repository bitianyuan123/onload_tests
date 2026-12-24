"""Two independent processes, one DS ticket, no payload or object keys over IPC."""

import argparse
import json
import multiprocessing as mp
from pathlib import Path
from random import Random
from time import perf_counter_ns
from uuid import uuid4

from hisparse_onload import open_store

META = {"schema": "pd-probe/1", "generation": 1, "valid_rows": [64, 64, 64, 22]}
ROLES = tuple(f"source/{q}" for q in range(4))
PAGE = 37440


def require(test, reason):
    if not test:
        raise RuntimeError(reason)


def delta(before, after):
    return {
        k: after.get(k, 0) - before.get(k, 0)
        for k in sorted(before.keys() | after.keys())
    }


def history(q):
    return Random(83201 + q).randbytes(PAGE)


def publish(store, ticket):
    owners = [store.private_request() for _ in ROLES]
    entries = {}
    for q, owner in enumerate(owners):
        entries[ROLES[q]] = owner.store, owner.put("kv", history(q))
    start = perf_counter_ns()
    store.publish_request(ticket, entries, META)
    elapsed = perf_counter_ns() - start
    for owner in owners:
        owner.close()
    return elapsed


def read_steps(store, claim, reader, mode, steps):
    pages = [history(q) for q in range(len(ROLES))]
    refs = [claim.shards[role] for role in ROLES]
    require(
        all(r.size == PAGE and ".m.data3." in r.key for r in refs),
        "unexpected object layout",
    )
    samples = []
    before = store.native_read_stats()
    for step in range(steps + 1):
        inputs, expected = [], []
        for q, count in enumerate(META["valid_rows"]):
            row = (step * 7 + 3 * q) % count
            ranges = ((row * 576, 576), (64 * 576 + row * 8, 8))
            inputs.append((reader, refs[q], ranges))
            expected.append(b"".join(pages[q][a : a + n] for a, n in ranges))
        start = perf_counter_ns()
        leases, stats = store.acquire_scoped_sparse_reads(inputs)
        end = perf_counter_ns()
        try:
            require(
                [bytes(lease.view) for lease in leases] == expected,
                "selected row differs",
            )
            require(stats["native_calls"] == 1, "fragmented SDK read")
        finally:
            for lease in leases:
                lease.release()
        if step:
            samples.append(end - start)
        else:
            cold = store.native_read_stats()
            cold_ns = end - start
    hot = delta(cold, store.native_read_stats())
    require(hot.get("bytes") == steps * 4 * 584, "hot read amplification")
    require(
        hot.get("completed") == hot.get("wrs") and hot.get("wrs", 0) > 0, "missing CQE"
    )
    require(
        hot.get("rpc_calls") == (0 if mode == "client" else steps),
        "unexpected hot RPC count",
    )
    require(
        hot.get("binds") == 0 and hot.get("batches") == steps,
        "binding churn or split batches",
    )
    require(hot.get("intervals") == steps * 8, "wrong B089 binary or lost intervals")
    return {
        "cold": delta(before, cold),
        "hot": hot,
        "first_read_ns": cold_ns,
        "hot_read_ns": samples,
    }


def recv(pipe):
    if not pipe.poll(180):
        raise TimeoutError("peer unavailable, retain unresolved ticket")
    return pipe.recv()


def decode(config, ticket, steps, pipe):
    store = open_store(config)
    start = perf_counter_ns()
    claim = store.claim_request(ticket, uuid4().hex, expected_metadata=META)
    reader = claim.adopt()
    reader.prepare_native_reads(ROLES)
    claim.ack()
    admitted = perf_counter_ns() - start
    pipe.send("acked")
    require(recv(pipe) == "retired", "producer did not retire")
    result = read_steps(store, claim, reader, config["native_read_mode"], steps)
    reader.close()
    store.release_native_reads()
    require(
        not store.window_used and not store.native_read_stats().get("resident_keys"),
        "live grant",
    )
    pipe.send(dict(result, claim_adopt_ack_ns=admitted, status="pass"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--mode", choices=("worker", "client"), required=True)
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--trusted-client", action="store_true")
    args = parser.parse_args()
    require(
        (args.mode == "client") == args.trusted_client,
        "opt in only for the trusted client",
    )
    require(1 <= args.steps <= 1024, "invalid step count")
    config = json.loads(args.config.read_text())
    require(
        config.get("integrity_mode") == "standard"
        and not config.get("native_read_trusted"),
        "use a standard untrusted base config",
    )
    require(config["owner"] != config["local"], "expected two different Workers")
    config.update(
        native_read_mode=args.mode,
        native_read_trusted=args.trusted_client,
        profile=True,
        namespace=config["namespace"] + "-" + uuid4().hex,
    )
    ticket = uuid4().hex
    result = {"mode": args.mode, "steps": args.steps, "status": "incomplete"}
    with args.output.open("x") as f:
        try:
            p = open_store(config)
            result["publish_index_ns"] = publish(p, ticket)
            ctx = mp.get_context("spawn")
            parent, child = ctx.Pipe()
            decoder = ctx.Process(
                target=decode, args=(config, ticket, args.steps, child)
            )
            decoder.start()
            child.close()
            try:
                require(
                    recv(parent) == "acked" and p.request_status(ticket) == "acked",
                    "no receipt",
                )
                start = perf_counter_ns()
                p.finish_request(ticket)
                result["retire_ns"] = perf_counter_ns() - start
                p.release_native_reads()
                parent.send("retired")
                report = recv(parent)
                decoder.join(timeout=30)
                require(
                    decoder.exitcode == 0 and report["status"] == "pass",
                    "decoder failed",
                )
                result.update(report)
            finally:
                parent.close()
                decoder.join(timeout=5)
                if decoder.is_alive():
                    decoder.terminate()
                    decoder.join(timeout=5)
        finally:
            json.dump(result, f, indent=2)
            f.write("\n")
    print(json.dumps({k: result[k] for k in ("mode", "steps", "hot", "status")}))


if __name__ == "__main__":
    main()
