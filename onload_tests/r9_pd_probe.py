"""Verify one P/D handoff and repeated C4 gathers. No synthetic timing as model latency."""

import argparse
import json
from contextlib import nullcontext
from hashlib import sha256
from pathlib import Path
from time import perf_counter_ns
from uuid import uuid4

from hisparse_onload import DrainError, PageTransfer, ReadPolicy, open_store
from hisparse_onload.batch_groups import gather_scoped
from hisparse_onload.ops import _quarantined
from hisparse_onload.pd import claim_request, publish_request
from hisparse_onload.testing import load_test_sdk

from .portable_onload_probe import aligned_gpu_storage
from .read_replay import check, configure
from .staged_c4_probe import _C4


def _page(q):
    view = bytearray(_C4.page_bytes)
    for i in range(min(64, 214 - 64 * q)):
        token = i + q * 64
        view[i * 576 : (i + 1) * 576] = bytes([token]) * 576
        view[36864 + i * 8 : 36872 + i * 8] = bytes([255 - token]) * 8
    return bytes(view)


def _resolve(table, token):
    if not 0 <= token < 214:
        raise IndexError("token outside committed rows")
    page, row = divmod(token, 64)
    return (*table[page], row)


def _open(mode, base, overlay):
    if base is None:
        from .r9_client_loopback import setup
        from .r9_pull_loopback import direct_mock

        link, consumer = setup(mode, source="prepared")
        producer = load_test_sdk().HiSparseStore(
            link.kv, 4 << 20, namespace="ds-client-loopback", integrity_mode="standard"
        )
        return producer, consumer, direct_mock(), link.kv
    cfg = json.loads(base.read_bytes())
    cfg.update(
        namespace=cfg["namespace"] + "/pd-" + uuid4().hex,
        profile=True,
        integrity_mode="standard",
        rh2d_mode="staged",
    )
    check(
        not cfg.get("durable") and not set(cfg) & {"host_cache", "row_cache", "worker_read", "read_transport"},
        "use an unmodified, volatile DS base config",
    )
    client = configure(cfg, "pull-host" if mode == "staged" else "pull-gpu", overlay)
    check(client["read_transport"]["provider"] == "datasystem", "expected native DataSystem client READ")
    return open_store(cfg, host_only=True), open_store(dict(client, rh2d_mode=mode)), nullcontext(), None


def run(mode, steps=128, *, base=None, overlay=None):
    check(type(steps) is int and steps > 0 and mode in ("staged", "required"), "invalid probe arguments")
    producer, consumer, dma, fixture = _open(mode, base, overlay)
    tx = PageTransfer(consumer, read_policy=ReadPolicy("exact"), profile=True)
    ticket = uuid4().hex
    inventory, keys, private, refs = [], [], {}, []
    metadata = dict(layout="c4-64-576-8", valid=[64, 64, 64, 22], length=214)
    for q in range(4):
        owner = producer if q < 2 else producer.private_request()
        kv_name, index_name = f"kv{q}", f"index{q}"
        data = owner.put(kv_name, _page(q))
        index = owner.put(index_name, bytes([q + 1]) * 512)
        refs.append(data)
        if q < 2:
            key = f"page{q}"
            producer.publish_manifest(
                key, {"kv": data, "index": index}, op_id=key, required_roles=("kv", "index")
            )
            keys.append(key)
            inventory.extend((kv_name, index_name, key))
        else:
            private[kv_name], private[index_name] = (owner, data), (owner, index)

    start = perf_counter_ns()
    sender = publish_request(producer, ticket, metadata=metadata, public_keys=keys, private=private)
    published = perf_counter_ns()
    calls = {}
    if fixture is not None:
        from unittest.mock import Mock

        for name in ("get", "query_object_sizes", "exist", "increase_refs", "get_object_locations"):
            calls[name] = Mock(wraps=getattr(fixture, name))
            setattr(fixture, name, calls[name])
    claim = claim_request(consumer, ticket, uuid4().hex)
    check(claim.metadata == metadata and claim.public_keys == tuple(keys), "wrong P/D request")
    table = []
    for q in range(4):
        public = q < len(keys)
        reader = consumer if public else claim.store_for(f"kv{q}")
        page = claim.public[keys[q]] if public else claim.shards
        ref = page["kv" if public else f"kv{q}"]
        check(ref == refs[q], "P/D replaced a main KV object")
        index = page["index" if public else f"index{q}"]
        with reader.acquire_read(index) as lease:
            check(bytes(lease.view) == bytes([q + 1]) * 512, "indexer mismatch")
        table.append((tx.for_store(reader), ref))
    ready = perf_counter_ns()
    release = window = None
    try:
        if fixture is None:
            import torch

            window = aligned_gpu_storage(_C4.page_bytes)
            dst = window[: _C4.page_bytes]
            stream = torch.cuda.current_stream(dst.device)
            dst.fill_(255)
            stream.synchronize()
        else:
            window = dst = bytearray([255]) * _C4.page_bytes
            stream = None
        allocated = perf_counter_ns()
        release = tx.retain_scoped_reads((scoped.store, ref) for scoped, ref in table)
        authorized = perf_counter_ns()
        if fixture is None and mode == "required":
            tx.pull.bind.prepare_gpu(window, stream=stream)
    except DrainError:
        _quarantined.append((producer, consumer, sender, claim, release, tx, table, window))
        raise
    except BaseException:
        if release is not None:
            release()
        tx.close_reads()
        claim.abort()
        sender.close()
        sender.purge_offline()
        producer.purge_offline(inventory)
        raise
    admitted = perf_counter_ns()
    claim.ack()
    check(sender.poll(), "P still awaits acknowledgement")
    handed = perf_counter_ns()
    if calls:
        main_keys = {r.key for r in refs}
        check(
            not any(main_keys.intersection(call.args[0]) for call in calls["get"].call_args_list),
            "D materialized main KV at admission",
        )
    for counter in calls.values():
        counter.reset_mock()
    before = tx.stats()
    controls = None if fixture is None else (list(fixture.events), list(fixture.gets), list(fixture.lookups))
    expected = bytearray([255]) * _C4.page_bytes
    digest = sha256()
    try:
        with dma:
            for step in range(steps):
                token = (5, 80, 174, 213)[step % 4]
                scoped, ref, row = _resolve(table, token)
                scoped.gather(ref, dst, _C4, _C4, [(row, 0)], stream=stream)
                expected[:576] = bytes([token]) * 576
                expected[36864:36872] = bytes([255 - token]) * 8
                observed = dst if fixture is not None else dst.cpu().numpy().tobytes()
                check(observed == expected, "C4 row, scale or sentinel differs")
                digest.update(observed)
            requests = []
            for i, token in enumerate((5, 80, 174, 213)):
                scoped, ref, row = _resolve(table, token)
                requests.append((scoped, "pd", (ref, dst, _C4, _C4, [(row, i)])))
                expected[576 * i : 576 * (i + 1)] = bytes([token]) * 576
                expected[36864 + 8 * i : 36872 + 8 * i] = bytes([255 - token]) * 8
            gather_scoped(requests, stream=stream)
            observed = dst if fixture is not None else dst.cpu().numpy().tobytes()
            check(observed == expected, "mixed-domain gather differs")
            digest.update(observed)
    except DrainError:
        _quarantined.append((producer, consumer, sender, claim, release, tx, table, window))
        raise
    after = tx.stats()
    if controls is not None:
        check(controls == (fixture.events, fixture.gets, fixture.lookups), "control traffic during READ replay")
    steady_calls = {k: m.call_count for k, m in calls.items()}
    check(not any(steady_calls.values()), "repeated SDK metadata access")
    for k in ("pull_ds_prepare_calls", "pull_ds_release_calls", "pull_demand_prepare_calls"):
        check(before.get(k, 0) == after.get(k, 0), "unexpected foreground control")
    check(
        after["pull_unique_bytes"] - before.get("pull_unique_bytes", 0) == (steps + 4) * 584,
        "read amplification",
    )
    teardown = perf_counter_ns()
    release()
    claim.release()
    tx.close_reads()
    final = tx.stats()
    check(
        final["pull_ds_granted"] == final["pull_ds_released"] == 4
        and not final["pull_ds_live_registered_bytes"],
        "unreleased READ grants",
    )
    sender.purge_offline()
    producer.purge_offline(inventory)
    if fixture is not None:
        check(not fixture.objects and not any(fixture.refcounts.values()), "object or logical pin leak")
    return dict(
        mode=mode,
        simulated=fixture is not None,
        steps=steps,
        status="verified",
        digest=digest.hexdigest(),
        original_kv_refs=len(table),
        index_bytes=2048,
        single_row_bytes=steps * 584,
        mixed_bytes=4 * 584,
        publish_ns=published - start,
        resolve_and_index_ns=ready - published,
        prepare_ns=admitted - ready,
        destination_init_ns=allocated - ready,
        retain_reads_ns=authorized - allocated,
        gpu_map_ns=admitted - authorized if fixture is None and mode == "required" else 0,
        transfer_ownership_ns=handed - admitted,
        retire_and_purge_ns=perf_counter_ns() - teardown,
        simulated_steady_sdk_calls=steady_calls,
        transfer={k: v for k, v in final.items() if k.startswith("pull_")},
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", required=True, choices=("staged", "required"))
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--base", type=Path)
    parser.add_argument("--overlay", type=Path)
    args = parser.parse_args()
    if bool(args.base) != bool(args.overlay):
        parser.error("provide both DS configs, or omit both for the CPU fixture")
    print(json.dumps(run(**vars(args)), sort_keys=True))


if __name__ == "__main__":
    main()
