"""Replay changing sparse key subsets against a private Mooncake TCP master."""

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

from hisparse_onload import open_store
from .mooncake_probe import _master
from .owner_hint_bench import _latency


def run_trace(reader, refs, pages, *, mode, steps, warmup, seed, pause_ms, pattern="rotating"):
    schedule = list(range(8))
    random.Random(seed).shuffle(schedule)
    ranges = ((0, 576), (1728, 576), (4608, 576))
    digest = sha256()
    start = perf_counter_ns()
    if mode == "cover" and reader.prepare_read_ranges(refs) != len(refs):
        raise RuntimeError("snapshot admission failed")
    admission_ns = perf_counter_ns() - start
    cpu, wall = [], []
    for step in range(-warmup, steps):
        cursor = step if pattern == "rotating" else 0
        chosen = (schedule[cursor % 8], schedule[(cursor + 1) % 8])
        items = [(refs[i], ranges) for i in chosen]
        if pause_ms and step == steps // 2:
            sleep(pause_ms / 1000)
        before = thread_time_ns()
        start = perf_counter_ns()
        leases, stats = reader.acquire_sparse_reads(items)
        elapsed = perf_counter_ns() - start
        consumed = thread_time_ns() - before
        try:
            if (stats["native_keys"], stats["native_calls"], stats["sparse_ranges"], stats["sparse_copy_bytes"],
                    stats["materialized_bytes"]) != (2, 1, 6, 0, 3456):
                raise AssertionError("unexpected range accounting")
            for index, lease in zip(chosen, leases, strict=True):
                expected = b"".join(pages[index][pos:pos+n] for pos, n in ranges)
                if lease.view != expected or tuple(lease.ranges) != ranges or not lease.view.readonly:
                    raise AssertionError("target bytes, offsets or ownership mismatch")
                if step >= 0:
                    digest.update(lease.view)
        finally:
            for lease in leases:
                lease.release()
        if step >= 0:
            cpu.append(consumed)
            wall.append(elapsed)
    stats = reader.profile_snapshot()
    if (reader.window_used or stats["mooncake_snapshot_pending_keys"] or stats["mooncake_snapshot_keys"] > 8
            or stats["mooncake_range_bytes"] != (warmup + steps) * 3456):
        raise AssertionError("snapshot, window or materialization accounting mismatch")
    return dict(mode=mode, pattern=pattern, steps=steps, warmup=warmup, seed=seed, pause_ms=pause_ms,
                selected_bytes=steps * 3456, output_sha256=digest.hexdigest(), admission_ns=admission_ns,
                wall_ns=_latency(wall), thread_cpu_ns=_latency(cpu),
                with_warmup={k: v for k, v in stats.items() if k.startswith(("mooncake_snapshot_", "mooncake_range_"))})


def probe(binary, *, steps=128, warmup=16, seed=917, pause_ms=300, rounds=3, pattern="rotating"):
    if pattern not in ("fixed", "rotating"):
        raise ValueError("unknown snapshot pattern")
    if (not 1 <= steps <= 100000 or not 0 <= warmup <= 10000 or not 0 <= pause_ms <= 60000
            or not 1 <= rounds <= 12):
        raise ValueError("invalid snapshot experiment size")
    env = dict(HISPARSE_SPARSE_CHUNK_BYTES="576", HISPARSE_CHUNK_INDEX_MAX_BPS="0", MC_STORE_MEMCPY="0",
               HISPARSE_READ_PROMOTE_RANGES="0", HISPARSE_READ_PROMOTE_BUDGET_BYTES="0")
    reports = []
    with patch.dict(os.environ, env), _master(binary) as address, ExitStack() as stack:
        namespace = "snapshot-probe-" + uuid4().hex
        setup = dict(local_hostname="127.0.0.1", metadata_server="P2PHANDSHAKE", local_buffer_size=4 << 20,
                     protocol="tcp", rdma_devices="", master_server_addr=address)
        cfg = dict(namespace=namespace, backend="mooncake", window_bytes=1 << 20, profile=True)
        producer = open_store(dict(cfg, mooncake=dict(setup, global_segment_size=16 << 20)))
        stack.callback(producer.close)
        pages = [bytes((i + j) % 251 for j in range(16 * 576)) for i in range(8)]
        names = [f"payload-{i}" for i in range(8)]
        refs = producer.put_batch(zip(names, pages))
        modes = ["uncached", "exact", "cover"]
        for trial in range(rounds):
            order = modes if trial % 6 < 3 else modes[::-1]
            offset = trial % 3
            for mode in order[offset:] + order[:offset]:
                opts = dict(ranges="required", snapshot_keys=0 if mode == "uncached" else 8,
                            snapshot_cover_factor=4 if mode == "cover" else 1)
                reader = open_store(dict(cfg, mooncake=dict(setup, global_segment_size=0), mooncake_options=opts))
                report = run_trace(reader, refs, pages, mode=mode, steps=steps, warmup=warmup, seed=seed,
                                   pause_ms=pause_ms, pattern=pattern)
                reader.close()
                reports.append(dict(trial=trial, **report))
        producer.purge_offline(names)
    if len({r["output_sha256"] for r in reports}) != 1:
        raise AssertionError("different sparse outputs")
    return dict(status="VERIFIED", protocol="tcp", reports=reports)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master-bin", type=Path, required=True)
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--warmup", type=int, default=16)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--seed", type=int, default=917)
    parser.add_argument("--pause-ms", type=int, default=300)
    parser.add_argument("--pattern", choices=("fixed", "rotating"), default="rotating")
    args = vars(parser.parse_args())
    print(json.dumps(probe(args.pop("master_bin"), **args), sort_keys=True))
