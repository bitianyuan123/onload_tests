"""Measure verified staged KVClient interval reads without parsing logs or inferring hint activation."""

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import random
import struct
from time import perf_counter_ns, thread_time_ns

from hisparse_onload.sparse_reads import ReadPolicy, choose_ranges
from .sparse_probe import ProbeError, Unsupported, _packed_requested, _placement, _verify_mode
from .worker_metadata_probe import _open_probe_store


def _latency(times):
    ordered = sorted(times)
    n = len(ordered)
    return dict(samples=n, mean=sum(ordered) / n,
                **{f"p{q}": ordered[(q*n - 1) // 100] for q in (50, 95, 99)})


def _plan(step, rng, objects, batch, ranges, pattern, chunk_bytes):
    for i in range(batch):
        obj = (step * batch + i) % objects
        if pattern == "contiguous":
            yield obj, rng.randrange(17 - ranges) * chunk_bytes, ranges * chunk_bytes
        else:
            first = rng.randrange(max(2, 18 - 2 * ranges))
            for j in range(ranges):
                yield obj, (first + 2 * j) * chunk_bytes, chunk_bytes


def bench(config, owner_id, consumer_id, *, objects=4, batch=4, ranges=1, pattern="contiguous",
          chunk_bytes=576, warmup=8, iterations=100, seed=917, check_every=1, merge_gaps=False):
    options = dict(objects=objects, batch=batch, ranges=ranges, pattern=pattern, chunk_bytes=chunk_bytes,
                   warmup=warmup, iterations=iterations, seed=seed, check_every=check_every)
    for name, low, high in (("objects", 1, 4096), ("batch", 1, objects), ("ranges", 1, 8),
                            ("chunk_bytes", 1, 65536), ("warmup", 0, 100000), ("iterations", 1, 1000000),
                            ("seed", 0, (1 << 63) - 1), ("check_every", 1, 1000000)):
        if type(options[name]) is not int or not low <= options[name] <= high:
            raise ProbeError(f"{name} must be an integer in {low}..{high}")
    if pattern not in ("contiguous", "disjoint"):
        raise ProbeError("expected contiguous or disjoint")
    if type(merge_gaps) is not bool or (merge_gaps and (pattern != "disjoint" or ranges < 2)):
        raise ProbeError("gap merging requires two or more disjoint ranges")
    policy = ReadPolicy("sparse", merge_gap_bytes=chunk_bytes if merge_gaps else 0)
    page_bytes, selected = 16 * chunk_bytes, batch * ranges * chunk_bytes
    if objects * page_bytes > 128 << 20:
        raise ProbeError("reduce the local verification fixture below 128 MiB")
    packed = _packed_requested(config)
    packed_get = packed and pattern == "disjoint" and ranges > 1 and not merge_gaps
    if packed_get and (batch * ranges > 10000 or selected > 64 << 20):
        raise ProbeError("packed batch exceeds 10000 intervals or 64 MiB")
    store = _open_probe_store(config, owner_id, consumer_id, chunk_bytes)
    _verify_mode(store, packed)
    requested = batch * (2 * ranges - 1) * chunk_bytes if merge_gaps else selected
    if max(page_bytes, requested) > store.window_bytes:
        raise ProbeError("window must hold one object and accommodate the selected batch")
    rng = random.Random(seed)
    workload = hashlib.sha256(json.dumps(options, sort_keys=True).encode())
    rounds = 1 if pattern == "contiguous" or packed_get or merge_gaps else ranges
    wall, cpu = [], []
    checks = 0
    with closing(store.private_request()) as request:
        _verify_mode(request.store, packed)
        reader = request.store._reader
        if not getattr(reader, "supports_read_intervals", lambda: False)():
            raise Unsupported("missing interval binding")
        pages = [rng.randbytes(page_bytes) for _ in range(objects)]
        refs = [request.put(f"page-{i}", data) for i, data in enumerate(pages)]
        if any(getattr(ref, "chunk_bytes", 0) != chunk_bytes for ref in refs):
            raise ProbeError("indexed objects required")
        for data in pages:
            workload.update(data)

        def check():
            _placement(request.store, refs, owner_id, consumer_id, initial=True)

        check()
        checks += 1
        for step in range(warmup + iterations):
            plan = list(_plan(step, rng, objects, batch, ranges, pattern, chunk_bytes))
            for item in plan:
                workload.update(struct.pack("<III", *item))
            if merge_gaps:
                merged = []
                for pos in range(0, len(plan), ranges):
                    obj = plan[pos][0]
                    group = [(off, size) for _, off, size in plan[pos:pos + ranges]]
                    result = choose_ranges(request.store, refs[obj], group, policy, granularity=chunk_bytes)
                    if result != ((group[0][0], (2 * ranges - 1) * chunk_bytes),):
                        raise ProbeError("unexpected interval coverage after gap merging")
                    merged.append((obj, *result[0]))
                plan = merged
            intervals = [(refs[i].key, pos, size) for i, pos, size in plan]
            c0 = thread_time_ns()
            t0 = perf_counter_ns()
            buffers = reader.read_intervals(intervals)
            elapsed = perf_counter_ns() - t0
            thread = thread_time_ns() - c0
            if buffers.native_calls != rounds or len(buffers) != len(plan):
                raise ProbeError("unexpected native calls or range count")
            if any(bytes(buf.immutable_data()) != pages[i][pos:pos+size]
                   for buf, (i, pos, size) in zip(buffers, plan, strict=True)):
                raise ProbeError("incorrect interval content")
            if packed_get:
                if not callable(getattr(buffers, "compact_view", None)):
                    raise ProbeError("missing packed byte view")
                for pos in range(0, len(plan), ranges):
                    with memoryview(buffers.compact_view(pos, ranges)) as view:
                        group = plan[pos:pos + ranges]
                        if not view.readonly or view != b"".join(pages[i][s:s+n] for i, s, n in group):
                            raise ProbeError("incorrect packed interval content")
            del buffers
            if step >= warmup:
                wall.append(elapsed)
                cpu.append(thread)
            if (step + 1) % check_every == 0 or step + 1 in (warmup, warmup + iterations):
                check()
                checks += 1
    if store.window_used:
        raise ProbeError("undrained SDK window")
    return dict(status="VERIFIED", evidence="sdk_read_intervals_only", hint_activation="unverified",
                workload=options, workload_sha256=workload.hexdigest(), window_bytes=store.window_bytes,
                packed_intervals=packed, packed_get=packed_get,
                merge_gaps=merge_gaps, requested_bytes_per_call=requested, timed_requested_bytes=iterations * requested,
                page_bytes=page_bytes, selected_bytes_per_call=selected, timed_selected_bytes=iterations * selected,
                native_calls_per_iteration=rounds, timed_native_calls=iterations * rounds,
                verified_ranges=len(plan) * (iterations + warmup), placement_checks=checks,
                consumer_replicas_observed=0, window_used=store.window_used,
                wall_ns=_latency(wall), thread_cpu_ns=_latency(cpu), quantile="nearest_rank")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    parser.add_argument("--merge-gaps", action="store_true")
    parser.add_argument("--pattern", choices=("contiguous", "disjoint"), default="contiguous")
    for name, value in (("objects", 4), ("batch", 4), ("ranges", 1), ("chunk-bytes", 576),
                        ("warmup", 8), ("iterations", 100), ("seed", 917), ("check-every", 1)):
        parser.add_argument("--" + name, type=int, default=value)
    parser.add_argument("--output", type=Path)
    args = vars(parser.parse_args(argv))
    output, config = args.pop("output"), args.pop("config")
    if output and output.exists():
        parser.error("choose a new path for the report")
    try:
        report = bench(json.loads(config.read_bytes()), **args)
        status = 0
    except Unsupported:
        report, status = dict(status="BLOCKED", reason="missing interval binding"), 77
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
