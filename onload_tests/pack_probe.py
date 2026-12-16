"""Check packed CUDA copies or replay the R2 layout on CPU without contacting a worker."""

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
from threading import Lock
from time import perf_counter_ns
from unittest.mock import patch

import torch

from hisparse_onload import PageTransfer, RowLayout, ops, packed_reads
from .fixture import fixture_store
from .replay_workload import ReplaySpec, _quantiles, run_replay


def _capabilities():
    lib = ops._native()
    binary = getattr(lib, "_name", None)
    digest = hashlib.sha256(Path(binary).read_bytes()).hexdigest() if binary and Path(binary).is_file() else None
    return dict(cuda=torch.cuda.is_available(), copy_library_loaded=lib is not None,
                copy_library_sha256=digest,
                scatter_exported=hasattr(lib, "hisparse_copy_device"),
                mapping_exported=hasattr(lib, "hisparse_map_host") and hasattr(lib, "hisparse_unmap_host"))


def _exercise(targets, max_copies, iterations, reuse_bytes, native):
    layout = RowLayout.linear(4, 256)
    store = fixture_store(1 << 20)
    refs = [store.put(str(i), b"".join(bytes([i * 4 + j]) * 256 for j in range(4))) for i in range(3)]
    opts = dict(HISPARSE_PACK_READS="1", HISPARSE_BATCH_ACQUIRE="1", HISPARSE_MAP_HOST="0",
                HISPARSE_PACK_MAX_COPIES=str(max_copies), HISPARSE_PACK_REUSE_BYTES=str(reuse_bytes))
    elapsed = []
    stream = torch.cuda.Stream()
    with patch.dict(os.environ, opts), torch.cuda.stream(stream):
        transfer = PageTransfer(store, profile=True)
        dst = torch.empty(10 * 256, dtype=torch.uint8, device="cuda")
        view = dst[256:-256]
        expected = torch.empty_like(dst, device="cpu")
        for n in range(iterations):
            dst.fill_(241)
            expected.fill_(241)
            items = []
            for i, target in enumerate(targets):
                row = (i + n) % 4
                items.append((refs[i], view, layout, layout, [(row, target)]))
                expected.narrow(0, (1 + target) * 256, 256).fill_(4 * i + row)
            start = perf_counter_ns()
            transfer.gather_batch(items, stream=stream)
            elapsed.append(perf_counter_ns() - start)
            if not torch.equal(dst.cpu(), expected) or store.window_used:
                raise AssertionError("packed CUDA copy, sentinel or lease failure")
        counters = {k: v for k, v in transfer.stats().items() if k.startswith("read_pack_")}
    segmented = max_copies > 0
    sparse = max(targets) - min(targets) + 1 != len(targets)
    scatter = sparse and native and not segmented
    packed = not sparse or segmented or scatter
    checks = dict(read_pack_batches=int(packed), read_pack_scatter_batches=int(scatter),
                  read_pack_segmented_batches=int(segmented), read_pack_fences=int(packed),
                  read_pack_h2d_calls=len(targets) if segmented else int(packed),
                  read_pack_fallback_batches=int(not packed), read_pack_fallback_no_scatter=int(not packed))
    if any(counters.get(k, 0) != v * iterations for k, v in checks.items()):
        raise AssertionError("packed path did not execute as requested")
    reusable = packed and reuse_bytes >= len(targets) * (256 + 24 * int(scatter))
    if (counters.get("read_pack_reuse_misses", 0) != int(reusable)
            or counters.get("read_pack_reuse_hits", 0) != int(reusable) * (iterations - 1)):
        raise AssertionError("packed scratch was not reused as requested")
    budget = ops.pinned_budget_stats()
    ops.clear_pack_cache()
    drained = ops.pinned_budget_stats()
    if budget["reserved_bytes"] or drained["idle_pack_bytes"] or drained["idle_event_slots"]:
        raise AssertionError("scratch was not drained")
    times = _quantiles(elapsed)
    if iterations < 256:
        times.pop("p99")
    return dict(counters=counters, pinned_budget=budget, host_call_ns=times, samples=iterations)


def cuda_probe(iterations, require_scatter, reuse_bytes):
    capabilities = _capabilities()
    if not capabilities["cuda"]:
        return 77, dict(status="NO_CUDA", **capabilities)
    native = capabilities["scatter_exported"]
    ops.clear_pack_cache()
    result = dict(**capabilities, reuse_bytes=reuse_bytes, source="fixture", destination="cuda")
    for name, targets, limit in (("contiguous", (3, 1, 2), 0), ("native", (6, 1, 4), 0),
                                  ("segmented", (6, 1, 4), 3)):
        result[name] = _exercise(targets, limit, iterations, reuse_bytes, native)
    if require_scatter and not native:
        return 77, dict(status="NO_NATIVE_SCATTER", **result)
    return 0, dict(status="OK", **result)


def layout_probe(workers, seed):
    from .replay_kv import KVShape
    from .resident_kv import TimedReplay

    shape = KVShape(16, 2, 32, "float16", "linear")
    spec = ReplaySpec(requests=32, steps=80, layers=4, context_rows=512, topk=8, hot_rows=16,
                      pattern="hotspot", hotspot_fraction=0.9, seed=seed)
    lock, histogram, totals = Lock(), Counter(), Counter()
    limit = min(ops._pinned_quota.limit, int(os.getenv("HISPARSE_STAGING_BYTES", "4194304")))

    def observe(transfer, leases, items, stream, admissions):
        dst = items[0][1]
        stats = {}
        if any(item[1] is not dst for item in items):
            plan = None
            stats["read_pack_fallback_destinations"] = 1
        else:
            plan = packed_reads._plan(leases, items, dst.nbytes, limit, counters=stats)
        with lock:
            totals.update(stats)
            if plan is not None:
                histogram[len(plan.runs)] += 1
                kind = "contiguous" if len(plan.runs) == 1 else "scatter"
                totals[kind + "_eligible_pages"] += len(items)
                totals[kind + "_eligible_bytes"] += plan.payload
                totals["max_wire_bytes"] = max(totals["max_wire_bytes"], plan.wire_bytes)
        return None

    opts = dict(HISPARSE_PROFILE="1", HISPARSE_PACK_READS="1", HISPARSE_BATCH_ACQUIRE="1",
                HISPARSE_CACHE_BATCH="1", HISPARSE_MAP_HOST="0", HISPARSE_CACHE_OBSERVE="1",
                HISPARSE_CACHE_OVERLAP="0", HISPARSE_ASYNC_SEAL_DEPTH="0", HISPARSE_PRIVATE_TAIL_BYTES="0",
                HISPARSE_SCOPED_READS="0", HISPARSE_ASYNC_WRITE_BYTES="0", HISPARSE_ASYNC_CLOSE_DEPTH="0",
                HISPARSE_REPLAY_BATCH_INDEX="0", HISPARSE_PUBLISH_WORKERS="1")
    with patch.dict(os.environ, opts), patch.object(packed_reads, "gather_packed", observe):
        kv = TimedReplay(shape, context_rows=spec.context_rows, layers=spec.layers, hot_rows=spec.hot_rows,
                         store=fixture_store(8 << 20), warmup_steps=8, verify=False, io_workers=workers,
                         cache_bytes=262144, admission_hits=2, group_lookahead=False)
        try:
            replay = run_replay(spec, kv, max_active=4, batch_size=4)
        finally:
            kv.close()
        data = kv.stats()
    return dict(status="PLANS_ONLY", device="cpu", seed=seed, io_workers=workers, source="fixture",
                trace_id=replay["trace_id"], batch_schedule_id=replay["batch_schedule_id"],
                selected_bytes=data["selected_onload_bytes"], cold_pages=data["transfer"]["host_cache_miss_pages"],
                staging_limit=limit, runs_histogram=histogram, counts=totals)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--require-scatter", action="store_true")
    mode.add_argument("--layout-only", action="store_true")
    parser.add_argument("--io-workers", type=int, choices=(1, 2), default=1)
    parser.add_argument("--seed", type=int, default=86243)
    parser.add_argument("--iterations", type=int, default=32)
    parser.add_argument("--reuse-bytes", type=int, default=1 << 20)
    args = parser.parse_args(argv)
    if not (1 <= args.iterations <= 4096 and 0 <= args.reuse_bytes):
        parser.error("require 1 to 4096 iterations and nonnegative reuse budget")
    try:
        if args.layout_only:
            status, result = 0, layout_probe(args.io_workers, args.seed)
        else:
            status, result = cuda_probe(args.iterations, args.require_scatter, args.reuse_bytes)
    except (RuntimeError, AssertionError, ImportError, AttributeError, OSError, ValueError, BufferError) as error:
        status, result = 1, dict(status="FAILED", error_type=type(error).__name__)
    print(json.dumps(result, allow_nan=False))
    return status


if __name__ == "__main__":
    raise SystemExit(main())
