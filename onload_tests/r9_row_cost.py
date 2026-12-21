"""Time a guarded C4 gather after HBM filtering. All transports run on the CPU."""

import argparse
from collections import Counter
import cProfile
import gc
from hashlib import sha256
import json
import os
from pathlib import Path
from time import perf_counter_ns, thread_time_ns
from unittest.mock import patch

import numpy as np

from hisparse_onload import PageTransfer, ReadPolicy, ops
from hisparse_onload.testing import load_test_sdk
from .owner_hint_bench import _latency
from .r9_pull_loopback import _C4, Loopback, PoolKV
from .staged_c4_probe import _PackedKV

_PATTERNS = ("hot", "partial", "rotate", "burst", "spread")
_ROWS = 32
_WIDTH = 584
_CAPACITY = 65536


def _cold_rows(pattern, step):
    if step == 0 or pattern == "rotate":
        return range(_ROWS)
    if pattern == "hot":
        return range(0)
    if pattern == "partial":
        return range(3, _ROWS, 4)
    if pattern == "burst":
        return range(_ROWS if step % 20 == 0 else 0)
    phase = (step - 1) % 20
    return range(phase * _ROWS // 20, (phase + 1) * _ROWS // 20)


def _batch(refs, data, dst, step, pattern, move_targets, cold):
    dst[:] = bytes([0xa5 if step % 2 else 0x5a]) * len(dst)
    expected, items = dst.copy(), []
    for i, ref in enumerate(refs):
        pairs = []
        for j in range(4):
            offset = j
            if pattern == "rotate":
                offset += step * 4
            elif pattern == "partial" and j == 3:
                offset += step % 61
            elif pattern in ("burst", "spread") and step and 4 * i + j in cold:
                offset += 4 * (1 + (step - 1) // 20 % 15)
            row = (11 * i + offset) % 64
            target = 1 + 2 * ((4 * i + j + (step if move_targets else 0)) % _ROWS)
            pairs.append((row, target))
            for segment in _C4.segments:
                a = segment.offset + row * segment.stride
                b = segment.offset + target * segment.stride
                expected[b:b+segment.length] = data[i][a:a+segment.length]
        items.append((ref, dst, _C4, _C4, pairs))
    return items, expected


def _open(mode, cache, planes, adaptive=None):
    sdk = load_test_sdk()
    client = PoolKV() if mode == "pull" else _PackedKV()
    kw = dict(namespace="row-cost", integrity_mode="standard", profile=True)
    owner = reader = sdk.HiSparseStore(client, 4 << 20, packed_intervals=mode == "packed", **kw)
    link = None
    if mode == "pull":
        reader = sdk.HiSparseStore(client, 4 << 20, **kw)
        link = Loopback(client, owner, staging=np.zeros(_CAPACITY, np.uint8))
        reader._hisparse_pull, reader._hisparse_pull_foreground = link.tx, True
    config = dict(capacity_bytes=_CAPACITY, slot_bytes=_WIDTH) if cache == "rows" else None
    if adaptive is not None:
        config["adaptive"] = adaptive
    if planes:
        config["slot_segments"] = [576, 8]
    with patch("hisparse_onload.row_cache.allocate_slab", lambda n: np.zeros(n, np.uint8)):
        tx = PageTransfer(reader, read_policy=ReadPolicy("exact"), profile=True, row_cache=config)
    return owner, client, tx, link


def _profile(profiler):
    result = {}
    for entry in profiler.getstats():
        code = entry.code
        if isinstance(code, str):
            if code != "<built-in method builtins.hash>":
                continue
            name = "hash"
        else:
            name = code.co_name
            if name != "__hash__" and Path(code.co_filename).name not in (
                    "row_io.py", "row_directory.py", "row_cache.py", "ops.py", "layout.py", "pull_transport.py"):
                continue
            if name.startswith("<"):
                continue
            if name != "__hash__":
                name = Path(code.co_filename).stem + "." + name
        values = result.setdefault(name, [0, 0, 0])
        values[0] += entry.callcount
        values[1] += round(entry.inlinetime * 1e9)
        values[2] += round(entry.totaltime * 1e9)
    return {k: v for k, v in sorted(result.items(), key=lambda item: -item[1][1])[:15]}


def _quantiles(samples):
    result = _latency(samples)
    result["mean"] = round(result["mean"], 1)
    result["max"] = max(samples)
    return result


def run(mode, pattern, cache, *, steps=256, warmup=16, move_targets=False, planes=False, profile=False, adaptive=None):
    if (mode not in ("packed", "pull") or pattern not in _PATTERNS or cache not in ("off", "rows")
            or steps < 1 or warmup < 0 or ((planes or adaptive is not None) and cache != "rows")):
        raise ValueError("invalid staged row experiment")
    owner, client, tx, link = _open(mode, cache, planes, adaptive)
    data = [np.random.default_rng(i).bytes(_C4.page_bytes) for i in range(8)]
    refs = [owner.put(f"c4-{i}", raw) for i, raw in enumerate(data)]
    release = tx.retain_read_cache(refs)
    controls = link.counters.copy() if link else {}
    dst, digest = bytearray(_C4.page_bytes), sha256()
    wall, cpu, misses = [], [], []
    history = Counter()
    profiler = cProfile.Profile() if profile else None
    for step in range(1 + warmup + steps):
        cold = _cold_rows(pattern, step)
        items, expected = _batch(refs, data, dst, step, pattern, move_targets, cold)
        measuring = step > warmup
        if step == warmup + 1:
            start_tx, start_sdk = tx.stats(), owner.profile_snapshot()
            last_hits = start_tx.get("row_unique_hits", 0)
            start_gc = [g["collections"] for g in gc.get_stats()]
        if measuring and profiler:
            profiler.enable()
        start = perf_counter_ns()
        thread = thread_time_ns()
        tx.gather_batch(items)
        busy = thread_time_ns() - thread
        elapsed = perf_counter_ns() - start
        if measuring and profiler:
            profiler.disable()
        if step == 0:
            first = elapsed
        if measuring:
            wall.append(elapsed)
            cpu.append(busy)
            cumulative = tx._counts.get("row_unique_hits", 0)
            actual_cold = _ROWS - (cumulative - last_hits)
            last_hits = cumulative
            if adaptive is None and actual_cold != (len(cold) if cache == "rows" else _ROWS):
                raise AssertionError(f"unexpected cold batch at step {step}")
            misses.append(actual_cold)
            history.update((i, source) for i, item in enumerate(items) for source, _ in item[-1])
        if dst != expected:
            raise AssertionError(f"wrong C4 value, scale or guard at step {step}")
        digest.update(dst)
    collections = [g["collections"] - before for g, before in zip(gc.get_stats(), start_gc)]
    diff = {k: v - start_tx.get(k, 0) for k, v in tx.stats().items() if type(v) is int}
    if link:
        if any(link.counters[k] != controls[k] for k in ("prepare", "imports", "retire")):
            raise AssertionError("unexpected steady READ control work")
        if (owner.profile_snapshot() != start_sdk or
                diff.get("pull_staged_wrs", 0) != diff.get("pull_staged_completions", 0)):
            raise AssertionError("unexpected owner work or unmatched CQ")
        cold = diff.get("pull_staged_bytes", 0)
    else:
        cold = owner.profile_snapshot().get("materialized_bytes", 0) - start_sdk.get("materialized_bytes", 0)
        if cache == "rows" and cold != diff.get("row_sdk_copy_bytes", 0):
            raise AssertionError("packed materialization mismatch")
    hits = diff.get("row_unique_hits", 0)
    if (hits + sum(misses) != _ROWS * steps or cold != sum(misses) * _WIDTH
            or diff.get("row_full_hit_batches", 0) != misses.count(0)):
        raise AssertionError(f"incorrect hit or byte count: hits={hits}, cold={cold}")
    if diff.get("row_planar_batches", 0) != (steps if planes else 0):
        raise AssertionError("cache planes do not match the requested layout")
    if "row_direct_slot_bytes" in diff and diff["row_direct_slot_bytes"] != cold:
        raise AssertionError("direct slot byte mismatch")
    native_batches = diff.get("row_native_batches", 0)
    if cache == "rows" and os.getenv("HISPARSE_ROW_ENGINE") == "native" and native_batches != steps:
        raise AssertionError("native engine not active throughout steady state")
    if release:
        release()
    drained = tx.stats()
    if any(drained.get(k, 0) for k in ("row_resident", "row_resident_pages", "row_inflight", "row_history_entries")):
        raise AssertionError("retired row retained")
    tx.close_reads()
    owner.purge_offline([ref.op_id for ref in refs])
    if client.objects or owner.window_used or tx.store.window_used:
        raise AssertionError("leaked object or read window")
    library = ops._native()
    slow = sorted(range(steps), key=wall.__getitem__, reverse=True)[:steps // 100 + 1]
    result = dict(mode=mode, pattern=pattern, cache=cache, warmup=warmup, steps=steps,
                  source_histogram_sha256=sha256(repr(sorted(history.items())).encode()).hexdigest(),
                  full_hits=misses.count(0), p99_tail_n=len(slow), p99_tail_cold=sum(bool(misses[i]) for i in slow),
                  wall_by_cold_rows_ns={n: _quantiles([t for t, m in zip(wall, misses) if n == m])
                                        for n in sorted(set(misses))},
                  move_targets=move_targets, planes=planes, first_ns=first, steady_wall_ns=_quantiles(wall),
                  steady_thread_ns=_quantiles(cpu), gc_collections=collections, cold_bytes=cold, hits=hits,
                  output_sha256=digest.hexdigest(), physical_transport_verified=False, released=True,
                  library_sha256=sha256(Path(library._name).read_bytes()).hexdigest() if library else None,
                  env_engine=os.getenv("HISPARSE_ROW_ENGINE"), native_batches=native_batches,
                  queue={k: diff.get("pull_staged_" + k, 0) for k in ("wrs", "sges", "posts", "completions")},
                  adaptive=adaptive,
                  policy_counts={k: v for k, v in diff.items() if k.startswith("row_policy_")},
                  planner=os.getenv("HISPARSE_READ_PLANNER", "python"),
                  native_read_batches=diff.get("pull_staged_native_plans", 0),
                  native_unpack_calls=diff.get("row_native_unpack_calls", 0),
                  evictions=diff.get("row_evictions", 0),
                  per_batch_ns={k: round(v/steps, 1) for k, v in diff.items()
                                if k.endswith("_ns") and k.startswith(("row_", "pull_")) and v})
    if profiler:
        result["profile_calls_self_cumulative_ns"] = _profile(profiler)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", nargs="+", choices=("packed", "pull"), default=["pull"])
    parser.add_argument("--pattern", nargs="+", choices=_PATTERNS, default=_PATTERNS)
    parser.add_argument("--cache", nargs="+", choices=("off", "rows"), default=["off", "rows"])
    parser.add_argument("--steps", type=int, default=256)
    parser.add_argument("--warmup", type=int, default=16)
    parser.add_argument("--move-targets", action="store_true")
    parser.add_argument("--profile", action="store_true")
    parser.add_argument("--planes", action="store_true", help="split value and scale in the row slab")
    parser.add_argument("--adaptive", type=json.loads, help="row policy mapping for row arms")
    parser.add_argument("--tag", default="local")
    args = parser.parse_args(argv)
    digests = {}
    for pattern in args.pattern:
        for mode in args.mode:
            for cache in args.cache:
                report = run(mode, pattern, cache, steps=args.steps, warmup=args.warmup,
                             move_targets=args.move_targets, profile=args.profile, planes=args.planes and cache == "rows",
                             adaptive=args.adaptive if cache == "rows" else None)
                if digests.setdefault(pattern, report["output_sha256"]) != report["output_sha256"]:
                    raise AssertionError("different outputs on the same workload")
                print(json.dumps(dict(report, tag=args.tag), sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
