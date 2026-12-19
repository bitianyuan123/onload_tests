"""Compare staged sparse SDK reads over the same disjoint chunks on distinct DataSystem workers."""

import argparse
from contextlib import closing, ExitStack
import hashlib
import json
from pathlib import Path
import random
import struct
from time import perf_counter_ns, thread_time_ns

from hisparse_onload.sparse_reads import ReadPolicy, choose_ranges
from .owner_hint_bench import _latency, _plan
from .sparse_probe import ProbeError, Unsupported, _expect, _placement, _verify_mode
from .worker_metadata_probe import _open_probe_store


def _open(config, owner_id, consumer_id, chunk, packed):
    store = _open_probe_store(dict(config, packed_intervals=packed), owner_id, consumer_id, chunk)
    if not getattr(store._reader, "supports_read_intervals", lambda: False)():
        raise Unsupported("interval binding unavailable")
    _verify_mode(store, packed)
    return store


def _verify(scope, leases, expectations, materialized):
    with ExitStack() as stack:
        for lease in leases:
            stack.callback(lease.release)
        if len(leases) != len(expectations) or scope.window_used != materialized:
            raise ProbeError("incorrect lease count or SDK window reservation")
        for lease, (page, ranges) in zip(leases, expectations, strict=True):
            if tuple(lease.ranges) != ranges or not lease.view.readonly:
                raise ProbeError("invalid source offsets or mutable lease")
            cursor = 0
            for offset, size in ranges:
                if lease.view[cursor:cursor + size] != page[offset:offset + size]:
                    raise ProbeError("incorrect compact bytes")
                cursor += size
            if lease.view.nbytes != cursor:
                raise ProbeError("wrong compact lease size")
    if scope.window_used:
        raise ProbeError("undrained SDK window")


def probe(config, owner_id, consumer_id, *, mode="packed", objects=4, batch=4, ranges=3,
          chunk_bytes=576, warmup=4, iterations=32, seed=917, check_every=1):
    options = dict(objects=objects, batch=batch, ranges=ranges, chunk_bytes=chunk_bytes, warmup=warmup,
                   iterations=iterations, seed=seed, check_every=check_every)
    for name, low, high in (("objects", 1, 4096), ("batch", 1, objects), ("ranges", 2, 256),
                            ("chunk_bytes", 1, 65536), ("warmup", 0, 100000), ("iterations", 1, 1000000),
                            ("seed", 0, (1 << 63) - 1), ("check_every", 1, 1000000)):
        if type(options[name]) is not int or not low <= options[name] <= high:
            raise ProbeError(f"{name} must be an integer in {low}..{high}")
    if mode not in ("legacy", "packed", "merged"):
        raise ProbeError("choose legacy, packed or merged")
    page_bytes = max(16, 2 * ranges) * chunk_bytes
    selected = batch * ranges * chunk_bytes
    requested = batch * (2 * ranges - 1) * chunk_bytes if mode == "merged" else selected
    if objects * page_bytes > 128 << 20 or batch * ranges > 10000 or requested > 64 << 20:
        raise ProbeError("reduce the fixture to 128 MiB, 10000 intervals and 64 MiB per batch")
    store = _open(config, owner_id, consumer_id, chunk_bytes, mode == "packed")
    required = max(page_bytes, requested * (2 if mode == "legacy" else 1))
    if required > store.window_bytes:
        raise ProbeError("window cannot hold the fixture page and the selected mode's read buffers")
    policy = ReadPolicy("sparse", merge_gap_bytes=chunk_bytes)
    rng = random.Random(seed)
    identity = hashlib.sha256(json.dumps(options, sort_keys=True).encode())
    calls = ranges if mode == "legacy" else 1
    bins = {k: [] for k in ("wall_ns", "thread_cpu_ns", "native_ns", "checksum_ns", "sparse_copy_ns")}
    checks = 0
    with closing(store.private_request()) as request:
        scope = request.store
        if scope.packed_intervals is not (mode == "packed"):
            raise ProbeError("private request lost the selected interval mode")
        pages = [rng.randbytes(page_bytes) for _ in range(objects)]
        refs = [request.put(f"page-{i}", data) for i, data in enumerate(pages)]
        if any(ref.chunk_bytes != chunk_bytes for ref in refs) or len({r.key for r in refs}) != objects:
            raise ProbeError("expected distinct indexed objects")
        for data in pages:
            identity.update(data)
        _placement(scope, refs, owner_id, consumer_id, initial=True)
        checks += 1
        for step in range(warmup + iterations):
            plan = list(_plan(step, rng, objects, batch, ranges, "disjoint", chunk_bytes))
            for item in plan:
                identity.update(struct.pack("<III", *item))
            items, expected = [], []
            for pos in range(0, len(plan), ranges):
                obj = plan[pos][0]
                group = tuple((off, size) for _, off, size in plan[pos:pos + ranges])
                if mode == "merged":
                    merged = choose_ranges(scope, refs[obj], group, policy, granularity=chunk_bytes)
                    if merged != ((group[0][0], (2 * ranges - 1) * chunk_bytes),):
                        raise ProbeError("unexpected gap merging policy")
                    group = merged
                items.append((refs[obj], group))
                expected.append((pages[obj], group))

            cpu = thread_time_ns()
            start = perf_counter_ns()
            leases, stats = scope.acquire_sparse_reads(items)
            wall = perf_counter_ns() - start
            cpu = thread_time_ns() - cpu
            _verify(scope, leases, expected, requested)
            _expect(stats, native_calls=calls, native_keys=batch * calls, materialized_bytes=requested,
                    sparse_ranges=batch * (1 if mode == "merged" else ranges), sparse_pages=batch,
                    sparse_fallback_pages=0, sparse_selected_bytes=requested,
                    sparse_copy_bytes=selected if mode == "legacy" else 0,
                    sparse_contiguous_bytes=selected if mode == "packed" else 0)
            if step >= warmup:
                bins["wall_ns"].append(wall)
                bins["thread_cpu_ns"].append(cpu)
                for key in ("native_ns", "checksum_ns", "sparse_copy_ns"):
                    bins[key].append(stats[key])
            if (step + 1) % check_every == 0 or step + 1 in (warmup, warmup + iterations):
                _placement(scope, refs, owner_id, consumer_id, initial=True)
                checks += 1
    if store.window_used or store.peak_window_bytes != required:
        raise ProbeError("unexpected peak window or unreleased reservation")
    return dict(status="VERIFIED", evidence="staged_sdk_acquire_sparse_reads", mode=mode, workload=options,
                workload_sha256=identity.hexdigest(), page_bytes=page_bytes, native_calls_per_iteration=calls,
                native_keys_per_iteration=batch * calls, timed_native_calls=iterations * calls,
                selected_bytes_per_iteration=selected, materialized_bytes_per_iteration=requested,
                sdk_copy_bytes_per_iteration=selected if mode == "legacy" else 0,
                timed_selected_bytes=iterations * selected, timed_materialized_bytes=iterations * requested,
                verified_logical_ranges=(warmup + iterations) * batch * ranges, placement_checks=checks,
                consumer_replicas_observed=0, window_bytes=store.window_bytes, peak_window_bytes=store.peak_window_bytes,
                window_used=store.window_used, quantile="nearest_rank", hint_activation="unverified",
                **{k: _latency(values) for k, values in bins.items()})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    parser.add_argument("--mode", choices=("legacy", "packed", "merged"), default="packed")
    for name, value in (("objects", 4), ("batch", 4), ("ranges", 3), ("chunk-bytes", 576),
                        ("warmup", 4), ("iterations", 32), ("seed", 917), ("check-every", 1)):
        parser.add_argument("--" + name, type=int, default=value)
    parser.add_argument("--output", type=Path)
    args = vars(parser.parse_args(argv))
    output, config = args.pop("output"), args.pop("config")
    if output and output.exists():
        parser.error("choose a new path for the report")
    try:
        report = probe(json.loads(config.read_bytes()), **args)
        status = 0
    except Unsupported:
        report, status = dict(status="BLOCKED", reason="missing interval capability"), 77
    except Exception as exc:
        report, status = dict(status="FAILED", reason=str(exc) if isinstance(exc, ProbeError) else type(exc).__name__), 1
    line = json.dumps(report, sort_keys=True, allow_nan=False)
    if output:
        with output.open("x", encoding="utf-8") as out:
            print(line, file=out)
    else:
        print(line)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
