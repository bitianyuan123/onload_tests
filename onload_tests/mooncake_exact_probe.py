"""Compare verified and exact C4 reads using native Mooncake TCP with one memory owner."""

import argparse
from contextlib import ExitStack
from hashlib import sha256
import json
import os
from pathlib import Path
import random
from time import perf_counter_ns, sleep, thread_time_ns
from unittest.mock import patch
from uuid import uuid4

from hisparse_onload import PageTransfer, ReadPolicy, open_store
from .mooncake_probe import _master
from .owner_hint_bench import _latency
from .sparse_layouts import _example


def _cases(mode):
    yield "whole", ReadPolicy("page")
    yield "auto8", ReadPolicy("auto", max_ranges=8)
    yield "auto32", ReadPolicy("auto", max_ranges=32)
    if mode == "standard":
        yield "gap24", ReadPolicy("auto", max_ranges=32, merge_gap_bytes=24)
        yield "exact", ReadPolicy("exact")


def _trace(pages):
    src, dst, (pairs,) = _example("c4-strided")
    for i in range(len(pages)):
        expected = bytearray([0xA5]) * dst.page_bytes
        for row, slot in pairs:
            offset = slot * 584
            expected[offset:offset + 576] = pages[i][row * 576:(row + 1) * 576]
            scale = 36864 + row * 8
            expected[offset + 576:offset + 584] = pages[i][scale:scale + 8]
        yield src, dst, pairs, expected


def _run(reader, refs, trace, label, policy, *, steps, warmup, pause_ms):
    transfer = PageTransfer(reader, profile=True, read_policy=policy)
    wall, cpu = [], []
    digest = sha256()
    for step in range(-warmup, steps):
        if step == 0:
            baseline = reader.profile_snapshot()
        if pause_ms and step == steps // 2:
            sleep(pause_ms / 1000)
        items, results = [], []
        for page in (step % 4, (step + 1) % 4):
            src, dst, pairs, expected = trace[page]
            output = bytearray([0xA5]) * len(expected)
            items.append((refs[page], output, src, dst, pairs))
            results.append((output, expected))
        before = thread_time_ns()
        start = perf_counter_ns()
        transfer.gather_batch(items)
        elapsed = perf_counter_ns() - start
        active = thread_time_ns() - before
        for output, expected in results:
            if output != expected or reader.window_used:
                raise AssertionError("C4 output, guards or lease lifetime mismatch")
            if step >= 0:
                digest.update(output)
        if step >= 0:
            wall.append(elapsed)
            cpu.append(active)
    delta = {k: v - baseline.get(k, 0) for k, v in reader.profile_snapshot().items()
             if k.startswith(("mooncake_range_", "mooncake_snapshot_", "read_", "sparse_"))
             or k == "materialized_bytes"}
    selected = 2 * 16 * (576 + 8) * steps
    materialized = delta["materialized_bytes"]
    if delta.get("sparse_copy_bytes") or delta["read_native_calls"] != steps:
        raise AssertionError("expected one native read per batch with no SDK assembly")
    if label == "whole" and materialized != 2 * 37440 * steps:
        raise AssertionError("wrong full-read baseline")
    if label == "exact" and (materialized != selected or delta.get("mooncake_range_bytes") != selected
                             or delta.get("mooncake_range_fragments") != steps * 64):
        raise AssertionError("exact read overfetch or missing ranges")
    return dict(policy=label, selected_bytes=selected, amplification=materialized / selected,
                output_sha256=digest.hexdigest(), wall_ns=_latency(wall), thread_cpu_ns=_latency(cpu), sdk=delta)


def compare(config, producer_setup, reader_setup, *, mode, steps, warmup, pause_ms, snapshot_keys, rounds):
    options = dict(ranges="required", snapshot_keys=snapshot_keys, snapshot_cover_factor=2 if snapshot_keys else 1)
    cfg = dict(config, integrity_mode=mode, mooncake_options=options)
    with patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="576" if mode == "strict" else "0"), ExitStack() as active:
        producer = open_store(dict(cfg, mooncake=producer_setup))
        active.callback(producer.close)
        reader = open_store(dict(cfg, mooncake=reader_setup))
        active.callback(reader.close)
        pages = [random.Random(8312 + i).randbytes(37440) for i in range(4)]
        trace = list(_trace(pages))
        roles = [f"kv-{i}" for i in range(4)]
        start = perf_counter_ns()
        objects = producer.put_batch(zip(roles, pages))
        producer.publish_manifest("page", dict(zip(roles, objects)), op_id="pub")
        publish_ns = perf_counter_ns() - start
        start = perf_counter_ns()
        reports = []
        with reader.resolve_snapshot(["page"]).retain("page") as held:
            refs = [held[k] for k in roles]
            if refs != objects or any(r.chunk_bytes != (576 if mode == "strict" else 0) for r in refs):
                raise AssertionError("incorrect metadata or integrity mode")
            if snapshot_keys and reader.prepare_read_ranges(refs) != len(refs):
                raise AssertionError("unable to prepare range snapshot")
            admission_ns = perf_counter_ns() - start
            cases = list(_cases(mode))
            for trial in range(rounds):
                order = cases[::-1] if trial % 2 else cases
                for label, policy in order:
                    result = _run(reader, refs, trace, label, policy, steps=steps, warmup=warmup, pause_ms=pause_ms)
                    reports.append(dict(trial=trial, **result))
        stats = producer.profile_snapshot()
        if reader.profile_snapshot()["mooncake_logical_holds"]:
            raise AssertionError("unreleased read protection")
        producer.purge_offline([*roles, "pub"])
        return dict(mode=mode, snapshot_keys=snapshot_keys, publish_ns=publish_ns, admission_ns=admission_ns,
                    write={k: v for k, v in stats.items() if k.startswith("write_")}, reports=reports)


def probe(binary, *, steps=64, warmup=8, pause_ms=300, snapshots=True, rounds=2):
    if not (1 <= steps <= 100000 and 0 <= warmup <= 10000 and 0 <= pause_ms <= 60000 and 1 <= rounds <= 12):
        raise ValueError("invalid experiment limits")
    env = dict(MC_STORE_MEMCPY="0", HISPARSE_NATIVE_NX_BATCH="1", HISPARSE_CHUNK_INDEX_MAX_BPS="0",
               HISPARSE_READ_PROMOTE_RANGES="0", HISPARSE_READ_PROMOTE_BUDGET_BYTES="0")
    reports = []
    with patch.dict(os.environ, env), _master(binary) as address:
        setup = dict(local_hostname="127.0.0.1", metadata_server="P2PHANDSHAKE", local_buffer_size=4 << 20,
                     protocol="tcp", rdma_devices="", master_server_addr=address)
        for mode in ("strict", "standard"):
            cfg = dict(backend="mooncake", namespace="exact-probe-" + uuid4().hex, window_bytes=1 << 20, profile=True)
            reports.append(compare(cfg, dict(setup, global_segment_size=16 << 20), dict(setup, global_segment_size=0),
                                   mode=mode, steps=steps, warmup=warmup, pause_ms=pause_ms,
                                   snapshot_keys=4 if snapshots else 0, rounds=rounds))
    if len({r["output_sha256"] for report in reports for r in report["reports"]}) != 1:
        raise AssertionError("C4 output mismatch across configurations")
    return dict(status="VERIFIED", transport="loopback TCP", route="staged", layout="C4 stride 4",
                steps=steps, warmup=warmup, pause_ms=pause_ms, results=reports)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master-bin", type=Path, required=True)
    parser.add_argument("--steps", type=int, default=64)
    parser.add_argument("--warmup", type=int, default=8)
    parser.add_argument("--pause-ms", type=int, default=300)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--no-snapshots", dest="snapshots", action="store_false")
    args = vars(parser.parse_args())
    print(json.dumps(probe(args.pop("master_bin"), **args), sort_keys=True))
