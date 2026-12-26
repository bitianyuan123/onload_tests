"""Measure one B089 indexed READ session. Verify every returned C4 row after each timed burst."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import time
from threading import Barrier
from time import perf_counter_ns as now, process_time_ns as cpu

import numpy as np

from compare_extents import quantiles
from probe_pd import delta, require
from row_decode import DESTINATION, LAYOUTS, PATTERNS, access_spec, materialize, packed_bytes, row_indexes, trace
from shared_decode import marker, prepare, retire, run_config

ROW = 584
PEAKS = ("rails", "peak_inflight", "peak_chains", "peak_outstanding_wrs", "peak_depth", "peak_active_reads",
         "peak_selected_jetties", "peak_jetties", "jetty_limit", "peak_posters",
         "peak_keys", "concurrency_limit", "pipeline_cap", "chain_limit")


def counters(args):
    ports = {}
    for direction in ("rx", "tx"):
        for arg in getattr(args, direction + "_bytes"):
            label, _, path = arg.partition("=")
            require(re.fullmatch(r"[A-Za-z0-9_-]{1,32}", label) and Path(path).is_absolute(),
                    "expected --rx-bytes or --tx-bytes NAME=/absolute/file containing a monotonic byte count")
            key = direction + "_" + label
            source = Path(path).resolve(strict=True)
            require(key not in ports and source not in ports.values(), "duplicate physical port counter")
            ports[key] = source
    return ports


def snapshot(ports):
    values = {}
    for key, path in ports.items():
        start = now()
        raw = path.read_text().strip()
        require(raw.isdecimal(), "expected a nonnegative byte counter")
        values[key] = int(raw), (start + now()) // 2
    return values


def traffic(before, after):
    require(before.keys() == after.keys(), "changed counter set")
    result = {}
    for port, (value, first) in before.items():
        last, end = after[port]
        require(last >= value and end > first, "counter reset or invalid clock")
        result[port] = dict(bytes=last - value, ns=end - first)
    return result


@dataclass
class Task:
    step: int
    rows: np.ndarray
    expected: bytes
    spec: dict
    started: int = 0
    finished: int = 0
    lease: object = None


def inputs(args, step):
    if args.rows <= args.pages or args.pattern != "scatter":
        return trace(args.pages, args.requests, args.rows, step, args.pattern)
    # Keep the short replay's page stride. On wrap choose the next unused row in that page.
    rows = np.empty((args.requests * args.rows, 3), np.int64)
    expected = []
    for slot in range(args.requests):
        for i in range(args.rows):
            page = (step * 17 + i * 67) % args.pages
            row = (step + slot + i * 13 + (i // args.pages) * 31) % 64
            pos = slot * args.rows + i
            rows[pos] = slot, page * 64 + row, pos
            expected.append(marker(slot, page, row) * 72 + marker(slot, page, row + 64))
    return rows, b"".join(expected)


def chunks(rows, args):
    limit = 256 if args.layout == "interleaved" else 128
    counts, start = Counter(), 0
    for i, (slot, logical, _) in enumerate(rows.tolist()):
        key = (slot, logical // 4096)
        if i - start == args.plan_rows or (args.pattern != "contiguous" and counts[key] == limit):
            yield start, i
            counts.clear()
            start = i
        counts[key] += 1
    yield start, len(rows)


def plans(args, first, digest):
    jobs = [[] for _ in range(args.submitters)]
    for step in range(args.burst):
        rows, expected = inputs(args, first + step)
        digest.update(rows)
        digest.update(expected)
        parts = np.array_split(rows, args.submitters) if args.schedule == "split" else [rows]
        for slot, part in enumerate(parts):
            lane = slot if args.schedule == "split" else step % args.submitters
            for start, end in chunks(part, args):
                selected = part[start:end].copy()
                offset = int(selected[0, 2]) * ROW
                selected[:, 2] -= selected[0, 2]
                spec = access_spec(selected, args.layout)
                require(args.pattern in ("hot", "mixed") or spec["unique_rows"] == len(selected),
                        "unexpected duplicate in trace")
                jobs[lane].append(Task(step, selected, expected[offset:offset + len(selected) * ROW], spec))
    return jobs


def issue(store, indexes, source, jobs, barrier):
    barrier.wait(timeout=30)
    for task in jobs:
        n = len(task.rows)
        task.started = now()
        task.lease = store.acquire_indexed_rows(task.rows, indexes, source, DESTINATION, [ROW * n], n)
        task.finished = now()
        require(task.lease is not None, "indexed read declined; check row plan or receive-window size")


def measure(pool, store, indexes, jobs, ports, layout, sync=None):
    tasks = [item for lane in jobs for item in lane]
    barrier = Barrier(len(jobs) + 1)
    futures = []
    with ExitStack() as cleanup:
        try:
            for lane in jobs:
                futures.append(pool.submit(issue, store, indexes, LAYOUTS[layout], lane, barrier))
            if sync is not None:
                sync.wait()
            before = snapshot(ports)
            if sync is not None:
                sync.wait()
            spent = cpu()
            barrier.wait(timeout=30)
            wait(futures)
            spent = cpu() - spent
            if sync is not None:
                sync.wait()
            after = snapshot(ports)
            for job in futures:
                job.result()
        finally:
            barrier.abort()
            if futures:
                wait(futures)
            for task in tasks:
                if task.lease is not None:
                    cleanup.callback(task.lease.release)
        for task in tasks:
            raw = packed_bytes(task.lease, len(task.expected), task.spec["unique_bytes"])
            require(raw == task.expected, "indexed C4 data mismatch")
        start = min(t.started for t in tasks)
        finish = max(t.finished for t in tasks)
        require(finish > start, "invalid observation window")
        steps = {}
        for t in tasks:
            first, last = steps.get(t.step, (t.started, t.finished))
            steps[t.step] = min(first, t.started), max(last, t.finished)
        record = dict(elapsed_ns=finish - start, process_cpu_ns=spent, ports=traffic(before, after),
                      logical_bytes=sum(len(t.expected) for t in tasks),
                      batch_ns=[steps[i][1] - steps[i][0] for i in range(len(steps))],
                      call_step=[t.step for t in tasks], call_start_ns=[t.started - start for t in tasks],
                      call_ns=[t.finished - t.started for t in tasks])
        record["start_ns"] = start
    for task in tasks:
        task.lease = None
    return record


def check(args, tasks, native, sdk, state):
    logical = ROW * args.burst * args.requests * args.rows
    size = sum(t.spec["unique_bytes"] for t in tasks)
    calls = len(tasks)
    if getattr(args, "require_single_call", False):
        require(calls == 1, "logical input was split into multiple indexed calls")
    require(state.get("concurrency_limit") == args.limit and not state.get("inflight"),
            "wrong native concurrency or pending READ")
    require(1 <= state["peak_inflight"] <= args.limit, "impossible session concurrency")
    writes = native.get("rpc_write_batches", 0)
    transport = getattr(args, "transport", "read")
    require(0 <= writes <= calls and (not writes or args.mode == "worker"), "unexpected remote WRITE issuer")
    require(transport == "auto" or writes == (calls if transport == "write" else 0), "wrong transfer path")
    if writes:
        require(native.get("rpc_write_ns", 0) > 0 and native.get("rpc_write_spans", 0) > 0,
                "missing remote WRITE evidence")
    if transport != "auto":
        depth, chain = (1, args.write_chain) if writes else (args.depth, args.chain)
        require(state["chain_limit"] == chain and state["pipeline_cap"] == depth, "issuer pipeline or chain mismatch")
    maximum = max(args.chain, args.write_chain) if writes else args.chain
    require(sdk.get("read_index_batches") == sdk.get("read_native_calls") == calls == native.get("batches")
            and native.get(f"event_mode_{args.events}_batches", 0) == calls - writes, "indexed route or event mode mismatch")
    require(native.get("bytes") == sdk.get("read_index_bytes") == sdk.get(f"read_native_{args.mode}_bytes") == size
            and sdk.get("read_index_misses", 0) * ROW == logical, "wrong READ coverage or amplification")
    for key, field in (("intervals", "intervals"), ("keys", "parent_keys"), ("pages", "unique_pages")):
        require(sdk["read_index_" + key] == sum(t.spec[field] for t in tasks), "wrong indexed " + key)
    require(native.get("intervals") == sdk["read_index_intervals"], "transport interval count mismatch")
    require(0 < native.get("posts", 0) <= native.get("wrs", 0) <= maximum * native["posts"]
            and native["wrs"] == native.get("completed"), "incomplete WR or invalid chain")
    require(not native.get("binds") and not native.get("refreshes")
            and native.get("rpc_calls", 0) == (calls if args.mode == "worker" else 0), "unexpected RPC or rebind")
    require(native.get("trace_batches", 0) == (calls - writes) * args.traced
            and native.get("auto_batches", 0) == (calls - writes) * args.adaptive, "issuer trace or AUTO mismatch")
    rails = [native.get(f"rail_{i}_bytes", 0) for i in range(4)]
    require(sum(rails) == size, "logical rail accounting mismatch")
    if getattr(args, "jetties", 0) and not writes:
        require(state.get("jetty_limit") == args.jetties, "issuer Jetty setting mismatch")
        selected = native.get("selected_jetty_sum", 0)
        observed = native.get("observed_jetty_sum", 0)
        require(calls <= selected <= calls * args.jetties and calls <= observed <= calls * args.jetties,
                "invalid selected or observed SQ count")
        require(args.posters > 1 or not native.get("parallel_posts"), "unexpected parallel submission")
    if getattr(args, "require_jetties", 0):
        require(native.get("observed_jetty_sum", 0) >= calls * args.require_jetties,
                "insufficient mean distinct Jettys in this timed window")
    if getattr(args, "wr_budget", 0) and not writes:
        require(0 < state.get("peak_outstanding_wrs", 0) <= args.wr_budget,
                "missing or exceeded per-call WR budget")
    if args.require_rails:
        require(sum(v > 0 for v in rails) >= args.require_rails, "requested logical rails not observed")


def check_burst(counts, posters):
    groups = counts.get("parallel_post_groups", 0)
    posts = counts.get("parallel_posts", 0)
    require(groups > 0 and groups * posters < posts <= counts["posts"],
            "no conclusive evidence for multiple posts per parallel task")


def totals(samples):
    elapsed = sum(s["elapsed_ns"] for s in samples)
    counts = Counter()
    for sample in samples:
        counts.update(sample["native"])
    ports = {}
    for name in samples[0]["ports"]:
        size = sum(s["ports"][name]["bytes"] for s in samples)
        ns = sum(s["ports"][name]["ns"] for s in samples)
        ports[name] = dict(bytes=size, ns=ns, GBps=size / ns)
    timeline = {}
    if all("start_ns" in sample for sample in samples):
        first = samples[0]["start_ns"]
        end = first
        for sample in samples:
            require(sample["start_ns"] >= end and sample["elapsed_ns"] > 0, "overlapping measurement windows")
            end = sample["start_ns"] + sample["elapsed_ns"]
        timeline = dict(series_ns=end - first, duty_cycle=elapsed / (end - first),
                        series_GBps=counts["bytes"] / (end - first))
    return dict(**timeline, elapsed_ns=elapsed, process_cpu_ns=sum(s["process_cpu_ns"] for s in samples),
                logical_GBps=sum(s["logical_bytes"] for s in samples) / elapsed,
                GBps=counts["bytes"] / elapsed, million_wrs_per_second=counts["wrs"] * 1e3 / elapsed,
                million_posts_per_second=counts["posts"] * 1e3 / elapsed,
                batch_ns=quantiles([v for s in samples for v in s["batch_ns"]]),
                call_ns=quantiles([v for s in samples for v in s["call_ns"]]),
                totals=dict(counts), ports=ports)


def run(p, d, args, journal):
    require(d.supports_native_index(), "B089 indexed SDK required")
    require(args.burst * args.requests * args.rows * ROW <= d.window_bytes,
            "increase window_bytes or reduce burst (all leases in a window are verified after timing)")
    ports = counters(args)
    snapshot(ports)
    sources = []
    try:
        prepare(p, d, args, journal, layout=args.layout, sources=sources)
        return replay(d, args, sources, ports)
    finally:
        if sources:
            retire(p, d, sources)


def wait_for_capture(epoch, lead, timeout):
    remaining = epoch - time.time()
    require(lead <= remaining <= timeout, "missed capture window or excessive lead time")
    if remaining > 0:
        time.sleep(remaining)


def templates(args, digest):
    cycle = getattr(args, "cycle_windows", 0)
    if not cycle:
        return []
    require(1 <= cycle <= min(64, args.windows)
            and cycle * args.requests * args.rows * args.burst * ROW <= (128 << 20),
            "cycle exceeds template memory or window budget")
    digest.update(f"cycle={cycle},windows={args.windows}".encode())
    return [plans(args, i * args.burst, digest) for i in range(cycle)]


def replay(d, args, sources, ports):
    require(d.native_read_stats()["held_keys"] == args.requests * args.pages // 64, "incomplete admission")
    tables, _ = materialize(sources, args.pages, "local")
    samples = []
    digest = hashlib.sha256()
    cycle = templates(args, digest)
    capture = getattr(args, "capture_at", 0)
    clock = {}
    with row_indexes(d, "indexed", tables) as (indexes, setup), ThreadPoolExecutor(args.submitters) as pool:
        for window in range(-args.warmup, args.windows):
            if window == 0:
                if capture:
                    wait_for_capture(capture + 0.1, args.bin_seconds + 0.25, 300)
                clock["begin_wall_ns"] = time.time_ns()
                clock["begin_monotonic_ns"] = now()
            jobs = (cycle[window % len(cycle)] if cycle else
                    plans(args, abs(window) * args.burst, digest if window >= 0 else hashlib.sha256()))
            before, profile = d.native_read_stats(), d.profile_snapshot()
            sample = measure(pool, d, indexes, jobs, ports, args.layout, getattr(args, "sync", None))
            state = d.native_read_stats()
            require(not d.window_used, "leaked receive window")
            sdk, stats = delta(profile, d.profile_snapshot()), delta(before, state)
            check(args, [t for lane in jobs for t in lane], stats, sdk, state)
            if window >= 0:
                sample["native"] = {k: v for k, v in stats.items() if v and k not in PEAKS}
                sample["sdk_ns"] = {k: v for k, v in sdk.items() if k.startswith("read_index_") and k.endswith("_ns")}
                samples.append(sample)
        clock["end_monotonic_ns"] = now()
        clock["end_wall_ns"] = time.time_ns()
        if capture:
            deadline = capture + args.bins * args.bin_seconds
            require(clock["end_wall_ns"] <= (deadline - 0.1) * 1e9, "series exceeds physical counter window")
            wait_for_capture(deadline + args.bin_seconds + 0.15, 0, 7300)
    result = totals(samples)
    result["clock"] = clock
    if getattr(args, "require_burst", False):
        check_burst(result["totals"], args.posters)
    if args.require_parallel:
        require(result["totals"].get("parallel_overlap_groups", 0) > 0,
                "no overlapping native PostNativeReads calls during timed windows")
    if args.require_overlap:
        require(result["totals"].get("trace_overlap_batches", 0) > 0, "no measured issuer overlap")
    run_keys = ("mode", "transport", "write_chain", "layout", "pattern", "requests", "pages", "rows", "submitters", "schedule", "burst",
                "plan_rows", "limit", "warmup", "windows", "chain", "depth", "events", "traced", "adaptive")
    policies = ("JFS_DEPTH", "REFILL", "GROUP_WAIT", "DST_SGE", "C4_PLANES", "STRIPE_BYTES", "COMPACT_PLAN",
                "PROFILE", "WR_METRICS", "READY_FIRST", "REQUIRE_REGISTERED", "JETTIES",
                "JETTY_AUTO", "JETTY_RUNS", "JETTY_BYTES", "SUBMITTERS", "RAIL_PARALLEL", "ORDERED",
                "POST_BURST", "ALIGN_ROWS", "WR_BUDGET")
    result["client_settings"] = {key: int(os.environ["DS_NATIVE_READ_" + key]) for key in policies
                                 if os.getenv("DS_NATIVE_READ_" + key)}
    for key in ("POLL_SPIN", "POLL_SPIN_US", "POLL_BATCH", "POLL_STATS", "MIN_ACTIVE_PORTS",
                "STRICT_DEVICE", "REQUIRE_BALANCE", "BALANCE_LEVEL", "CLIENT_HUGEPAGE_MB", "PORT_EIDS"):
        val = os.getenv("DS_URMA_" + key)
        if val is not None:
            result["client_settings"]["URMA_" + key] = val
    result.update(status="pass", config={k: getattr(args, k) for k in run_keys}, trace_sha256=digest.hexdigest(),
                  lifetime_peaks={k: state.get(k, 0) for k in PEAKS}, index=setup, samples=samples)
    result["config"]["cycle_windows"] = len(cycle)
    return result


def synchronized_totals(streams):
    reference = streams[0]
    for stream in streams:
        require(stream["status"] == "pass" and len(stream["samples"]) == reference["config"]["windows"]
                and stream["trace_sha256"] == reference["trace_sha256"]
                and stream["config"] == reference["config"]
                and stream["client_settings"] == reference["client_settings"], "inconsistent process traces")
    windows = []
    burst = reference["config"]["burst"]
    for samples in zip(*(s["samples"] for s in streams), strict=True):
        require(all(not s["ports"] for s in samples[1:]), "duplicated physical counters")
        first = min(s["start_ns"] for s in samples)
        last = max(s["start_ns"] + s["elapsed_ns"] for s in samples)
        latest = max(s["start_ns"] for s in samples)
        earliest = min(s["start_ns"] + s["elapsed_ns"] for s in samples)
        counts = Counter()
        for s in samples:
            counts.update(s["native"])
        windows.append(dict(start_ns=first, elapsed_ns=last - first, start_skew_ns=latest - first,
                            common_ns=max(0, earliest - latest), ports=samples[0]["ports"],
                            process_cpu_ns=sum(s["process_cpu_ns"] for s in samples),
                            logical_bytes=sum(s["logical_bytes"] for s in samples),
                            batch_ns=[v for s in samples for v in s["batch_ns"]],
                            call_start_ns=[s["start_ns"] - first + v for s in samples for v in s["call_start_ns"]],
                            call_step=[i * burst + v for i, s in enumerate(samples) for v in s["call_step"]],
                            call_ns=[v for s in samples for v in s["call_ns"]], native=dict(counts)))
    return dict(status="pass", processes=len(streams), config=reference["config"],
                clock=[s.get("clock", {}) for s in streams],
                client_settings=reference["client_settings"], trace_sha256=reference["trace_sha256"],
                lifetime_peaks=[s["lifetime_peaks"] for s in streams],
                common_windows=sum(s["common_ns"] > 0 for s in windows),
                start_skew_ns=quantiles([s["start_skew_ns"] for s in windows]),
                samples=windows, **totals(windows))


def stream_worker(args, rank, barrier, path):
    args.output = path
    args.sync = barrier
    if rank:
        args.rx_bytes = args.tx_bytes = []
    try:
        run_config(args, run)
    except BaseException:
        barrier.abort()
        raise


def run_streams(args):
    from multiprocessing import get_context

    ctx = get_context("spawn")
    barrier = ctx.Barrier(args.processes, timeout=180)
    paths = [args.output.with_suffix(f".s{i}.json") for i in range(args.processes)]
    require(not any(p.exists() or p.with_suffix(".private").exists() for p in paths),
            "stream output or recovery file already exists")
    with args.output.open("x") as dest:
        workers = []
        try:
            for rank, path in enumerate(paths):
                proc = ctx.Process(target=stream_worker, args=(args, rank, barrier, path))
                proc.start()
                workers.append(proc)
        except BaseException:
            barrier.abort()
            raise
        finally:
            for proc in workers:
                proc.join()
        require(all(p.exitcode == 0 for p in workers), "failed stream, inspect recovery files")
        result = synchronized_totals([json.loads(p.read_text()) for p in paths])
        json.dump(result, dest, separators=(",", ":"))
        return result

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("worker", "client"), required=True)
    parser.add_argument("--trusted-client", action="store_true")
    parser.add_argument("--transport", choices=("read", "write", "auto"), default="read",
                        help="check the path selected by A at startup, never change a running worker")
    parser.add_argument("--write-chain", type=int, choices=range(1, 33), default=20)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--layout", choices=LAYOUTS, default="interleaved")
    parser.add_argument("--pattern", choices=PATTERNS, default="scatter")
    parser.add_argument("--schedule", choices=("split", "batches"), default="split")
    parser.add_argument("--requests", type=int, default=4)
    parser.add_argument("--pages", type=int, default=128)
    parser.add_argument("--rows", type=int, default=64)
    parser.add_argument("--processes", type=int, choices=range(1, 9), default=1,
                        help="independent D processes on this host, each with its own session and workload")
    parser.add_argument("--submitters", type=int, choices=range(1, 9), default=1)
    parser.add_argument("--plan-rows", type=int, default=4096)
    parser.add_argument("--cycle-windows", type=int, default=0, help="precompute and repeat a bounded trace bank")
    parser.add_argument("--capture-at", type=int, default=0, help="first active epoch of urma_topology sample")
    parser.add_argument("--bins", type=int, default=8)
    parser.add_argument("--bin-seconds", type=int, default=1)
    parser.add_argument("--require-single-call", action="store_true")
    parser.add_argument("--windows", type=int, default=64)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--burst", type=int, default=1)
    parser.add_argument("--require-jetties", type=int, choices=range(1, 9),
                        help="minimum mean distinct outstanding SQ count per call in every window")
    parser.add_argument("--require-burst", action="store_true", help="require more posts than single-post tasks allow")
    parser.add_argument("--require-parallel", action="store_true", help="require timed C++ post overlap")
    parser.add_argument("--require-overlap", action="store_true")
    parser.add_argument("--require-rails", type=int, choices=range(1, 5))
    for direction in ("rx", "tx"):
        parser.add_argument(f"--{direction}-bytes", action="append", default=[], metavar="PORT=/path/to/counter")
    args = parser.parse_args()
    require((args.mode == "client") == args.trusted_client, "wrong trust setting")
    require(args.transport == "read" or (args.mode == "worker" and not args.require_overlap),
            "RPC WRITE requires a Worker and does not report READ overlap")
    args.jetties = int(os.getenv("DS_NATIVE_READ_JETTIES", "0"))
    args.posters = int(os.getenv("DS_NATIVE_READ_SUBMITTERS", "1"))
    args.wr_budget = int(os.getenv("DS_NATIVE_READ_WR_BUDGET", "0"))
    post_burst = int(os.getenv("DS_NATIVE_READ_POST_BURST", "1"))
    require(0 <= args.wr_budget <= 8192 and 1 <= post_burst <= 8 and (post_burst == 1 or args.posters > 1),
            "invalid WR budget or native post burst")
    require(not args.require_burst or (post_burst > 1 and args.transport == "read"),
            "enable parallel READ and POST_BURST before requiring its effect")
    parallel_rails = os.getenv("DS_NATIVE_READ_RAIL_PARALLEL") == "1"
    require(not parallel_rails or (args.require_rails or 0) >= 2, "parallel rails require --require-rails")
    require(0 <= args.jetties <= 8 and 1 <= args.posters <= max(1, args.jetties,
            args.require_rails if parallel_rails else 1), "invalid queue or poster limit")
    require(not args.require_single_call or args.burst == args.submitters == args.processes == 1,
            "single-call proof requires one caller, one process and one batch")
    require(3 <= args.bins <= 120 and 1 <= args.bin_seconds <= 60 and args.capture_at >= 0,
            "invalid capture schedule")
    require(not args.require_parallel or (args.posters > 1 and args.transport == "read"),
            "parallel post proof requires READ and multiple CPU submitters")
    require(not args.require_jetties or (args.jetties >= args.require_jetties and args.transport == "read"),
            "configure sufficient issuer Jettys for the READ check")
    args.limit = int(os.getenv("DS_NATIVE_READ_CONCURRENCY", "1"))
    args.chain = int(os.getenv("DS_NATIVE_READ_CHAIN", "16"))
    args.depth = int(os.getenv("DS_NATIVE_READ_PIPELINE", "4"))
    args.events = int(os.getenv("DS_NATIVE_READ_EVENTS", "0"))
    args.traced = int(os.getenv("DS_NATIVE_READ_TRACE", "0"))
    args.adaptive = int(os.getenv("DS_NATIVE_READ_AUTO", "0"))
    require(args.traced in (0, 1) and args.adaptive in (0, 1), "invalid TRACE or AUTO mode")
    require(1 <= args.limit <= 8 and 1 <= args.chain <= 32 and 1 <= args.depth <= 64 and 0 <= args.events <= 3,
            "invalid native settings")
    require(not args.require_overlap or os.getenv("DS_NATIVE_READ_TRACE") == "1", "overlap evidence needs TRACE=1")
    require(1 <= args.requests <= 256 and 64 <= args.pages <= 8192 and args.pages & (args.pages - 1) == 0
            and 1 <= args.rows <= args.pages * 64 and args.requests * args.rows <= 65536,
            "use power-of-two pages and at most 65536 rows per logical batch")
    require(1 <= args.windows <= 1024 and 1 <= args.warmup <= 64 and 1 <= args.burst <= 64
            and args.requests * args.rows * args.burst <= 262144 and 1 <= args.plan_rows <= (10000 if args.layout == "interleaved" else 5000),
            "invalid measurement dimensions")
    require((args.requests * args.rows if args.schedule == "split" else args.burst) >= args.submitters,
            "not enough work for all submitters")
    for name, value in (("CHAIN", args.chain), ("PIPELINE", args.depth), ("EVENTS", args.events)):
        os.environ["DS_NATIVE_READ_" + name] = str(value)
    result = run_config(args, run) if args.processes == 1 else run_streams(args)
    summary = ("config", "GBps", "series_GBps", "duty_cycle", "batch_ns", "call_ns", "ports", "lifetime_peaks", "processes", "common_windows",
               "start_skew_ns")
    print(json.dumps({k: result[k] for k in summary if k in result}))


if __name__ == "__main__":
    main()
