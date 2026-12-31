"""Replay local Runtime captures or separately labelled top-k diffs on the same SDK geometry."""

import argparse
import itertools
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from hashlib import sha256
from mmap import PAGESIZE
from pathlib import Path
from statistics import mean, median
from time import perf_counter_ns, process_time_ns
from types import SimpleNamespace

import numpy as np
from hisparse_onload.row_batch import _stripe

import bw23_trace as driver
from bw20_linear import LAYOUT, WIDTH, verify
from bw20_report import metrics, pct
from bw20_runtime import Case, trace
from bw23_windows import waves
from probe_pd import delta, require

PATTERNS = ("reuse90", "scatter", "reuse50", "reuse75")
CHUNK = 4096
STRIPE = 32


def logical_step(top, previous, context):
    batch, k = top.shape
    rank = np.arange(batch, dtype=np.int32)[:, None]
    src = top + 64 + rank * (context + 128)
    dst = 64 + rank * k + np.arange(k, dtype=np.int32)
    pairs = np.stack((src, dst), axis=-1).reshape(-1, 2)
    if previous is not None:
        pairs = pairs[np.isin(pairs[:, 0], previous, assume_unique=True, invert=True)]
    return src.ravel(), pairs


def lengths(count):
    # Call the production splitter, including its 32-row alignment and final remainder.
    _, width = _stripe(np.empty((count, 2), np.int32), CHUNK, STRIPE)
    return [min(width, count - i) for i in range(0, count, width)]


def make(case, path):
    chunks, offsets, ends = [], [0], [0]
    previous = None
    for top in trace(case):
        previous, pairs = logical_step(top, previous, case.context)
        striped, width = _stripe(pairs, CHUNK, STRIPE)
        chunks.append(striped)
        for first in range(0, len(pairs), width):
            offsets.append(offsets[-1] + min(width, len(pairs) - first))
        ends.append(len(offsets) - 1)
    with path.open("xb") as f:
        np.savez(
            f,
            logical=np.int32(1),
            batch=case.batch,
            context=case.context,
            capacity=64 + case.batch * case.topk,
            rows=np.concatenate(chunks),
            offsets=np.array(offsets, np.int64),
            ends=np.array(ends, np.int64),
        )


def max_ranges(rows, context):
    # Every 64-page extent starts a new key, including at a request boundary.
    rank, pos = np.divmod(rows[:, 0] - 64, context + 128)
    ids = np.unique(rank * context + pos)
    runs = np.r_[True, (np.diff(ids) != 1) | (ids[1:] % 4096 == 0)]
    _, counts = np.unique(ids[runs] // 4096, return_counts=True)
    return int(counts.max())


def inspect(path, case, report=None):
    batch, context, capacity, pairs, offsets, ends, _ = driver.read_trace(path)
    require(
        (case.batch, case.context, case.mode, case.pattern in PATTERNS) == (batch, context, "remote", True)
        and case.topk == case.hot_rows == 1024
        and case.row_bytes == WIDTH
        and case.steps == 128
        and not case.cache_pages
        and not case.verify_rows,
        "expected 128-step remote 656B full verification",
    )
    digest = sha256(path.read_bytes()).hexdigest()
    with np.load(path, allow_pickle=False) as z:
        require(("logical" in z) == (report is None), "logical and captured inputs cannot be interchanged")
    if report is not None:
        require(
            report["observed"] and report["info"]["pairs_digest"] == digest,
            "missing Runtime capture provenance",
        )
        metrics(report, case)
    maxima = [max_ranges(pairs[i:j], context) for i, j in itertools.pairwise(offsets)]
    previous = None
    differing_steps = 0
    for step, top in enumerate(trace(case)):
        previous, expected = logical_step(top, previous, context)
        left, right = ends[step : step + 2]
        selected = pairs[offsets[left] : offsets[right]]
        require(
            len(selected) and np.isin(selected[:, 0], previous, assume_unique=True).all(),
            "history miss outside requested top-k",
        )
        differing_steps += int(not np.array_equal(np.sort(selected[:, 0]), np.sort(expected[:, 0])))
        sizes = np.diff(offsets[left : right + 1]).tolist()
        require(sizes == lengths(len(selected)), "window split differs from Runtime 4096/32")
        if report is not None:
            ranks = (selected[:, 0] - 64) // (context + 128)
            require(
                np.bincount(ranks, minlength=batch).tolist() == report["samples"][step]["misses_by_request"],
                "per-request miss mismatch",
            )
        else:
            require(
                np.array_equal(selected, _stripe(expected, CHUNK, STRIPE)[0]), "logical pair order changed"
            )
    return {
        "origin": "runtime" if report is not None else "logical",
        "digest": digest,
        "case": asdict(case),
        "capacity": capacity,
        "rows": len(pairs),
        "bytes": len(pairs) * WIDTH,
        "differing_steps": differing_steps,
        "runtime_sha": report["runtime_sha"] if report else None,
        "steps": case.steps,
        "first_max_ranges_per_extent": max(maxima[: ends[1]]),
        "max_ranges_per_extent": max(maxima),
        "windows_over_256": sum(v > 256 for v in maxima),
        "windows": np.diff(ends).tolist(),
        "step_rows": np.diff(offsets[ends]).tolist(),
    }


def check(lease, part, truth):
    verify(lease, part, truth, expected_pages=len(np.unique(part[:, 0] // 64)))


def single(store, tables, bounds, capacity, pairs, tags):
    begin, cpu = perf_counter_ns(), process_time_ns()
    lease = store.acquire_indexed_rows(pairs, tables, LAYOUT, LAYOUT, bounds, capacity)
    require(lease is not None, "single window declined")
    try:
        elapsed, used = perf_counter_ns() - begin, process_time_ns() - cpu
        check(lease, pairs, tags)
    finally:
        start, ticks = perf_counter_ns(), process_time_ns()
        lease.release()
    return {
        "ns": elapsed,
        "cpu_ns": used,
        "release_ns": perf_counter_ns() - start,
        "release_cpu_ns": process_time_ns() - ticks,
        "peak": 1,
    }


def replay(store, index, work):
    _, _, capacity, pairs, offsets, ends, tags = work
    workers = int(os.environ["BW23_WAVE"])
    threads = int(os.environ["DS_NATIVE_READ_ASYNC_THREADS"])
    threshold = int(os.getenv("HISPARSE_INDEX_NATIVE_MIN_WINDOWS", "4"))
    refill = bool(int(os.getenv("BW26_SHAPE_REFILL", "0")))
    require(threads in (0, workers) and 2 <= workers <= 8 and threshold >= 1, "mismatched executor width")
    table_stats = index._table.storage_stats()
    before = store.profile_snapshot()
    tables, bounds = [{0: index}], [capacity * WIDTH]
    samples = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for left, right in itertools.pairwise(ends):
            lo, hi = offsets[left], offsets[right]
            n, count = int(hi - lo), int(right - left)
            chunk = int(offsets[left + 1] - lo)
            require(
                np.array_equal(offsets[left:right], np.arange(lo, hi, chunk)), "nonuniform source windows"
            )
            native = threads and count >= max(2, threshold)
            use_refill = bool(refill and native and count > workers)
            if count == 1:
                timings = [single(store, tables, bounds, capacity, pairs[lo:hi], tags[lo:hi])]
            else:
                if use_refill:
                    require(n * WIDTH <= store.window_bytes, "refill requires room to hold all step leases")
                calls, timings = waves(
                    store,
                    tables,
                    LAYOUT,
                    bounds,
                    capacity,
                    pairs[lo:hi],
                    tags[lo:hi],
                    chunk,
                    pool,
                    workers,
                    check,
                    native=bool(native),
                    refill=use_refill,
                )
                require(len(calls) == count, "missing window")
            require(not store.window_used, "lease leak")
            samples.append(
                dict(
                    rows=n,
                    calls=count,
                    peak=max(t["peak"] for t in timings),
                    refill=use_refill,
                    executor="direct" if count == 1 else ("native" if native else "python"),
                    **{
                        k: sum(t[k] for t in timings)
                        for k in ("ns", "release_ns", "cpu_ns", "release_cpu_ns")
                    },
                )
            )
    counters = delta(before, store.profile_snapshot())
    issued = sum(r["calls"] for r in samples if r["executor"] == "native")
    require(
        counters["read_index_bytes"] == len(pairs) * WIDTH
        and counters["read_index_batches"] == len(offsets) - 1
        and counters.get("read_index_async_calls", 0)
        == counters.get("read_index_async_retired", 0)
        == counters.get("read_index_async_owner", 0)
        == issued,
        "incomplete native retirement or amplification",
    )
    stats = {k: v for k, v in counters.items() if k.startswith("read_index_")}
    require(table_stats == index._table.storage_stats(), "immutable page table changed")
    stats["table"] = table_stats
    stats["executor"] = {"workers": workers, "threads": threads, "threshold": threshold, "refill": refill}
    return samples, stats


def run(a):
    digest = sha256(a.trace.read_bytes()).hexdigest()
    manifest = json.loads(a.manifest.read_text())
    require(manifest["digest"] == digest, "trace changed")
    if a.binding:
        import bw21_shm as shm

        sys.path.insert(0, str(a.binding.resolve()))
        import rows_memory

        work = driver.read_trace(a.trace)
        b, n = work[:2]
        require(b * n * WIDTH <= 768 << 20, "SHM fixture exceeds local safety bound")
        fixture = SimpleNamespace(
            batch=b,
            context=n,
            history_bytes=b * n * WIDTH,
            pitch=((CHUNK * WIDTH + PAGESIZE - 1) // PAGESIZE) * PAGESIZE,
        )
        with shm.admitted(a.ds.resolve(), rows_memory, fixture, slots=min(8, max(manifest["windows"]))) as (
            d,
            table,
            _,
        ):
            samples, sdk = replay(d, table, work)
        doc = {"digest": digest, "samples": samples, "sdk": sdk, "native": {}, "transport": "SHM"}
    else:
        require(a.config is not None, "use --config for remote READ")
        pending = a.out.with_suffix(".pending")
        driver.main([str(a.trace), "--config", str(a.config), "--out", str(pending)], replay_fn=replay)
        doc = json.loads(pending.read_text())
        doc["transport"] = "URMA"
    doc.update(profile=os.environ["BW26_SHAPE_PROFILE"], origin=manifest["origin"])
    with a.out.open("x") as output:
        json.dump(doc, output, allow_nan=False)
    if not a.binding:
        pending.unlink()


def summarize(samples):
    t = [s["ns"] + s["release_ns"] for s in samples]
    n = sum(s["rows"] for s in samples)
    return {
        "mean_us": mean(t) / 1e3,
        "p99_us": pct(t, 99) / 1e3 if len(t) > 1 else None,
        "GBps": n * WIDTH / sum(t),
        "cpu_ns_per_row": sum(r["cpu_ns"] + r["release_cpu_ns"] for r in samples) / n,
        "peak_jobs": max(r["peak"] for r in samples),
        "executors": sorted({r["executor"] for r in samples}),
    }


def audit(out):
    require(
        not list(out.glob("*.private")) and not list(out.glob("*.pending")), "unfinished admission or cleanup"
    )
    m = json.loads((out / "input.json").read_text())
    require(
        m["steps"] == 128
        and 0 < m["first_max_ranges_per_extent"] <= m["max_ranges_per_extent"] <= CHUNK
        and 0 <= m["windows_over_256"] <= sum(m["windows"])
        and (m["max_ranges_per_extent"] > 256) == bool(m["windows_over_256"]),
        "invalid range statistics",
    )
    require(
        m["origin"] in ("logical", "runtime")
        and m["bytes"] == sum(m["step_rows"]) * WIDTH == m["rows"] * WIDTH
        and (m["origin"] == "runtime") == bool(m["runtime_sha"]),
        "bad input manifest",
    )
    if m["origin"] == "logical":
        require(inspect(out / "logical.npz", Case(**m["case"])) == m, "logical trace or manifest changed")
    docs = [json.loads((out / f"{i}.json").read_text()) for i in range(4)]
    require(
        len({d["transport"] for d in docs}) == 1 and len({d["profile"] for d in docs}) == 2,
        "incompatible runs",
    )
    order = "".join("A" if d["profile"] == "bw23" else "B" for d in docs)
    require(order in ("ABBA", "BAAB"), "need paired opposite orders")
    summary = []
    for d in docs:
        rows, sdk, native = d["samples"], d["sdk"], d["native"]
        tested = set(d["profile"].split("+"))
        config = sdk["executor"]
        require(
            config["workers"] in (2, 4, 8)
            and config["workers"] == docs[0]["sdk"]["executor"]["workers"]
            and config["threads"] == (config["workers"] if "native" in tested else 0)
            and config["threshold"] >= 1,
            "mismatched reader controls",
        )
        for flag, key in (
            ("tail", "sparse_tail"),
            ("compact", "compact_chunks"),
            ("scope", "batch_scope"),
            ("shared", "shared_snapshot"),
            ("wide", "wide_directory"),
        ):
            require(sdk["table"][key] == int(flag in tested), "table option inactive: " + flag)
        if m["windows_over_256"]:
            require(sdk["table"]["client_ranges"] == 1, "extended client ranges disabled")
        issued = 0
        for r in rows:
            n = r["calls"]
            use_native = config["threads"] and n >= max(2, config["threshold"])
            expected = "direct" if n == 1 else ("native" if use_native else "python")
            require(
                r["executor"] == expected
                and 1 <= r["peak"] <= min(n, config["workers"])
                and r["ns"] > 0
                and min(r["cpu_ns"], r["release_ns"], r["release_cpu_ns"]) >= 0
                and r["refill"] == bool(config["refill"] and use_native and n > config["workers"]),
                "executor, overlap or timing mismatch",
            )
            if use_native:
                issued += n
        require(
            sdk.get("read_index_async_calls", 0)
            == sdk.get("read_index_async_retired", 0)
            == sdk.get("read_index_async_owner", 0)
            == issued
            and sdk["read_index_batches"] == sum(m["windows"]),
            "owner retirement mismatch",
        )
        require(
            d["origin"] == m["origin"]
            and d["digest"] == m["digest"]
            and [r["calls"] for r in rows] == m["windows"]
            and [r["rows"] for r in rows] == m["step_rows"]
            and len(rows) == 128
            and sdk["read_index_bytes"] == m["bytes"],
            "workload mismatch",
        )
        if d["transport"] == "URMA":
            require(
                native["wrs"] == native["completed"] > 0
                and native["bytes"] == m["bytes"]
                and native["physical_index_batches"] > 0
                and native["linear_plan_batches"] > 0
                and not any(
                    native.get(k)
                    for k in (
                        "rpc_calls",
                        "read_rpc_calls",
                        "rpc_write_batches",
                        "binds",
                        "bind_rpc_calls",
                        "refreshes",
                        "physical_index_fallbacks",
                    )
                ),
                "unexpected control calls or transfer mismatch",
            )
        else:
            require(d["transport"] == "SHM" and not native, "unrecognized transport")
        summary.append(
            {
                "profile": d["profile"],
                "transport": d["transport"],
                "steps": len(rows),
                "bytes": sdk["read_index_bytes"],
                "cold": summarize(rows[:1]),
                "steady": summarize(rows[1:]),
                "executor": sdk["executor"],
                "table": sdk["table"],
                "counters": {
                    k: native.get(k)
                    for k in (
                        "wrs",
                        "completed",
                        "bytes",
                        "posts",
                        "physical_index_batches",
                        "linear_plan_batches",
                        "issuer_team_dedicated",
                        "issuer_team_busy",
                        "credit_stalls",
                        "peak_outstanding_wrs",
                    )
                },
            }
        )
    p, q, r, s = summary if order == "ABBA" else [summary[i] for i in (1, 0, 3, 2)]
    require(
        p["executor"] == s["executor"] and q["executor"] == r["executor"], "executor changed across pairs"
    )
    ratio = {
        k: median((q["steady"][k] / p["steady"][k], r["steady"][k] / s["steady"][k]))
        for k in ("mean_us", "p99_us", "cpu_ns_per_row")
    }
    return {
        "status": "diagnostic",
        "origin": m["origin"],
        "transport": docs[0]["transport"],
        "order": order,
        "pattern": m["case"]["pattern"],
        "batch": m["case"]["batch"],
        "rows": m["rows"],
        "bytes": m["bytes"],
        "windows": sum(m["windows"]),
        "steps": m["steps"],
        "windows_over_256": m["windows_over_256"],
        "first_max_ranges_per_extent": m["first_max_ranges_per_extent"],
        "max_ranges_per_extent": m["max_ranges_per_extent"],
        "differing_steps": m["differing_steps"],
        "runtime_sha": m["runtime_sha"],
        "digest": m["digest"],
        "ratios": ratio,
        "runs": summary,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    cmd = p.add_subparsers(dest="action", required=True)
    mk = cmd.add_parser("make")
    mk.add_argument("trace", type=Path)
    mk.add_argument("pattern", choices=PATTERNS)
    mk.add_argument("batch", type=int, choices=(1, 4, 8, 16, 32, 64, 128, 256))
    mk.add_argument("seed", type=int)
    source = cmd.add_parser("captured")
    source.add_argument("trace", type=Path)
    source.add_argument("report", type=Path)
    test = cmd.add_parser("run")
    test.add_argument("trace", type=Path)
    test.add_argument("--manifest", type=Path, required=True)
    test.add_argument("--out", type=Path, required=True)
    test.add_argument("--config", type=Path)
    test.add_argument("--ds", type=Path)
    test.add_argument("--binding", type=Path)
    cmd.add_parser("audit").add_argument("out", type=Path)
    a = p.parse_args()
    if a.action == "make":
        c = Case("remote", a.batch, 16384, 1024, 1024, a.pattern, a.seed, 0)
        make(c, a.trace)
        result = inspect(a.trace, c)
    elif a.action == "captured":
        doc = json.loads(a.report.read_text())
        result = inspect(a.trace, Case(**doc["case"]), doc)
    elif a.action == "run":
        require(not a.out.exists() and bool(a.binding) == bool(a.ds), "invalid SHM inputs or existing result")
        run(a)
        return
    else:
        result = audit(a.out)
    print(json.dumps(result, allow_nan=False))


if __name__ == "__main__":
    main()
