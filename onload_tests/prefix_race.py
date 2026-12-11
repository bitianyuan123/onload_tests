"""Race two independent SDK clients publishing one complete KV/indexer page."""

import argparse
import json
import multiprocessing
import os
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from hisparse_onload import open_store


def publish(config, key, index_bytes, barrier):
    store = open_store(config)
    values = {"kv": b"same KV bytes", "index": index_bytes}
    with store.prefix_candidate(key, roles=values) as candidate:
        shards = {
            role: store.put(candidate.shard_id(role), data)
            for role, data in values.items()
        }
        barrier.wait(timeout=30)
        winner = candidate.publish(shards, required_roles=values.keys())
        return (
            {role: ref.op_id for role, ref in shards.items()},
            {role: ref.op_id for role, ref in winner.items()},
            candidate.publish_op_id,
        )


@dataclass
class PublishedPage:
    key: str
    publish_op: str
    winner: dict
    loser: dict
    index: bytes


def prepare(config_a, config_b):
    pages = []
    ctx = multiprocessing.get_context("spawn")
    with ctx.Manager() as manager, ProcessPoolExecutor(2, mp_context=ctx) as clients:
        for same in (True, False):
            key = uuid4().hex
            indices = [b"index A", b"index A" if same else b"index B"]
            barrier = manager.Barrier(2)
            futures = [
                clients.submit(publish, cfg, key, index, barrier)
                for cfg, index in zip((config_a, config_b), indices, strict=True)
            ]
            results = [future.result(timeout=90) for future in futures]
            candidates = [candidate for candidate, _, _ in results]
            winners = [winner for _, winner, _ in results]
            if winners[0] != winners[1] or winners[0] not in candidates:
                raise AssertionError("clients did not see the same complete candidate")
            selected = candidates.index(winners[0])
            pages.append(
                PublishedPage(
                    key,
                    results[selected][2],
                    winners[0],
                    candidates[1 - selected],
                    indices[selected],
                )
            )
    return pages


def verify(config, pages):
    reader = open_store(config)
    for page in pages:
        with reader.retain(page.key) as held:
            if dict(held) != reader.query_commit(page.publish_op):
                raise AssertionError("publication receipt disagrees with directory")
            for role, expected in (("index", page.index), ("kv", b"same KV bytes")):
                if held[role].op_id != page.winner[role]:
                    raise AssertionError(
                        f"directory contains the wrong {role} reference"
                    )
                with reader.acquire_read(held[role]) as lease:
                    if bytes(lease.view) != expected:
                        raise AssertionError(f"winner has incorrect {role} bytes")
        for op_id in page.loser.values():
            if reader.query_commit(op_id) is not None:
                raise AssertionError("losing candidate retained its shard receipt")
        reader.purge_offline([page.publish_op, *page.winner.values()])
        if reader.resolve([page.key]) != [None]:
            raise AssertionError("quiescent test directory survived cleanup")
    print(
        f"two-process publish: verified {len(pages)} complete pages and retired losers",
        flush=True,
    )


def _exit_after_first_shard(config, key, report):
    store = open_store(config)
    with store.prefix_candidate(key, roles=("kv", "index")) as candidate:
        ref = store.put(candidate.shard_id("kv"), b"partial")
        report.send(ref.op_id)
        report.close()
        os._exit(17)


def verify_interrupted_writer(config, directory):
    journal_config = dict(config, candidate_journal_dir=str(directory))
    key = uuid4().hex
    ctx = multiprocessing.get_context("spawn")
    incoming, outgoing = ctx.Pipe(duplex=False)
    with incoming, outgoing:
        child = ctx.Process(
            target=_exit_after_first_shard, args=(journal_config, key, outgoing)
        )
        child.start()
        child.join(timeout=60)
        if child.is_alive():
            child.terminate()
            child.join()
            raise TimeoutError("writer failed to reach its confirmed first shard")
        if child.exitcode != 17:
            raise RuntimeError(f"interrupted writer exited with {child.exitcode}")
        orphan_id = incoming.recv()

    store = open_store(journal_config)
    if store.query_commit(orphan_id) is None or store.resolve([key]) != [None]:
        raise AssertionError("interrupted writer should own one unpublished shard")
    with store.prefix_candidate(key, roles=("kv", "index")) as candidate:
        shards = {
            role: store.put(candidate.shard_id(role), role.encode())
            for role in ("kv", "index")
        }
        winner = candidate.publish(shards, required_roles=shards.keys())
    (journal,) = directory.glob("*.candidate.json")
    store.reconcile_journal_offline(journal)
    if store.query_commit(orphan_id) is not None or journal.exists():
        raise AssertionError("interrupted candidate was not retired")
    if store.query_commit(candidate.publish_op_id) != winner:
        raise AssertionError("retiring an interrupted writer changed the winner")
    with store.retain(key) as held:
        for role, ref in held.items():
            with store.acquire_read(ref) as lease:
                if bytes(lease.view) != role.encode():
                    raise AssertionError(f"reconciliation damaged {role}")
    store.purge_offline(
        [candidate.publish_op_id, *(ref.op_id for ref in winner.values())]
    )
    print(
        "interrupted writer: journal reconciled, complete winner remained readable",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config-a", required=True, type=Path)
    parser.add_argument("--config-b", required=True, type=Path)
    args = parser.parse_args()
    consumer = json.loads(args.config_a.read_text())
    verify(consumer, prepare(consumer, json.loads(args.config_b.read_text())))
