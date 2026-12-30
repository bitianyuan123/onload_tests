"""Measure one B089 indexed READ session. Verify every returned C4 row after each timed burst."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager, nullcontext
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time
import traceback
from threading import Barrier
from time import perf_counter_ns as now, process_time_ns as cpu

import numpy as np

from bw14_prepared import paired_replay, prepared, validate as validate_prepared
from compare_extents import quantiles
from probe_pd import delta, require
from row_decode import DESTINATION, LAYOUTS, PATTERNS, Lifecycle, access_spec, materialize, packed_bytes, row_indexes, trace
from shared_decode import C4_STRIDES, marker, prepare, retire, run_config, scalar_json

ROW = 584
MAX_READ_CHAIN = 128
MAX_WR_BUDGET = 4 * 64 * MAX_READ_CHAIN
ISSUER = ("issuer_wr_budget", "issuer_submitters", "issuer_rail_parallel")
HARNESS_TIMES = ("prepare_ns", "verify_release_ns", "dispatch_ns", "join_ns", "verify_ns", "release_ns",
                 "pre_stats_ns", "post_stats_ns", "sync_ports_ns")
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
    expected: object
    spec: dict
    started: int = 0
    finished: int = 0
    lease: object = None
    expected_spans: object = None
    pairs: object = None


WORKING_PAGES = {f"first{p}": p for p in (128, 512, 2048)}


def scatter_rotation(args, step):
    if not getattr(args, "seeded_scatter", False):
        return None
    # Training has page-row == slot (mod 2) at i=0. Flip page parity only,
    # so no held-out window can be a cyclic shift of the training replay.
    rng = np.random.Generator(np.random.PCG64([args.seed, step]))
    return (2 * rng.integers(args.pages // 2, size=args.requests) + 1,
            2 * rng.integers(32, size=args.requests))


def inputs(args, step):
    if args.pattern in WORKING_PAGES:
        pages = WORKING_PAGES[args.pattern]
        require(args.pages >= pages >= args.rows, "invalid fixed working set")
        return trace(pages, args.requests, args.rows, step, "scatter")
    if args.pattern == "random":
        rows = np.empty((args.requests * args.rows, 3), np.int64)
        rows[:, 2] = np.arange(len(rows))
        tags = np.empty((len(rows), 73), dtype="<u8")
        for slot in range(args.requests):
            rng = np.random.Generator(np.random.PCG64([args.seed, step, slot]))
            pos = rng.choice(args.pages * 64, size=args.rows, replace=False)
            seg = slice(slot * args.rows, (slot + 1) * args.rows)
            rows[seg, 0] = slot
            rows[seg, 1] = pos
            tags[seg] = ((pos >> 6) | (slot << 32) | ((pos % 64) << 48))[:, None]
        tags[:, -1] += 64 << 48
        return rows, tags.tobytes()
    rotation = scatter_rotation(args, step)
    if rotation is None and (args.rows <= args.pages or args.pattern != "scatter"):
        return trace(args.pages, args.requests, args.rows, step, args.pattern)
    # Keep the short replay's page stride. On wrap choose the next unused row in that page.
    rows = np.empty((args.requests * args.rows, 3), np.int64)
    expected = []
    for slot in range(args.requests):
        for i in range(args.rows):
            page = (step * 17 + i * 67) % args.pages
            row = (step + slot + i * 13 + (i // args.pages) * 31) % 64
            if rotation is not None:
                page = (page + int(rotation[0][slot])) % args.pages
                row = (row + int(rotation[1][slot])) % 64
            pos = slot * args.rows + i
            rows[pos] = slot, page * 64 + row, pos
            expected.append(marker(slot, page, row) * 72 + marker(slot, page, row + 64))
    return rows, b"".join(expected)


def chunks(rows, args):
    limit = 256 if args.layout in C4_STRIDES else 128
    split = args.pattern != "contiguous" or C4_STRIDES.get(args.layout, ROW) != ROW
    counts, start = Counter(), 0
    for i, (slot, logical, _) in enumerate(rows.tolist()):
        key = (slot, logical // 4096)
        if i - start == args.plan_rows or (split and counts[key] == limit):
            yield start, i
            counts.clear()
            start = i
        counts[key] += 1
    yield start, len(rows)


def gap_oracle(rows, gap_bytes, percent):
    # Extents are emitted in first-use order. Only gaps within an individual full page are eligible.
    parents = {}
    for slot, logical, _ in rows.tolist():
        parents.setdefault((slot, logical // 4096), set()).add(logical)
    eligible = {1: [], 2: []}
    unique = 0
    for (slot, _), positions in parents.items():
        previous = -1
        for logical in sorted(positions):
            width = logical - previous - 1
            if width in eligible and logical // 64 == previous // 64:
                eligible[width].append((unique, slot, previous + 1))
            previous = logical
            unique += 1
    budget = unique * percent // 100
    chosen = []
    for width in range(1, gap_bytes // ROW + 1):
        for idx, slot, pos in eligible[width][:budget // width]:
            chosen.append((idx, slot, pos, width))
            budget -= width
    holes = []
    for idx, slot, pos, width in sorted(chosen):
        for i in range(width):
            holes.append(((idx + len(holes)) * ROW, slot, pos + i))
    return dict(holes=holes, saved_intervals=len(chosen), gap1=len(eligible[1]), gap2=len(eligible[2]))


def extra_rows(holes):
    for offset, slot, pos in holes:
        page, row = divmod(pos, 64)
        yield offset, marker(slot, page, row) * 72 + marker(slot, page, row + 64)


def prepare_compact_check(task):
    # Reconstruct wire order independently. Keep just one expected payload per replay template.
    parents = {}
    logical = task.rows.tolist()
    for slot, pos, dst in logical:
        parents.setdefault((slot, pos // 4096), {}).setdefault(pos, dst)
    order = [target for group in parents.values() for _, target in sorted(group.items())]
    count = len(order) + len(task.spec["holes"])
    data = np.empty(count, dtype="V584")
    chosen = np.ones(count, bool)
    for offset, block in extra_rows(task.spec["holes"]):
        idx = offset // ROW
        require(offset % ROW == 0 and 0 < idx < count - 1 and chosen[idx], "bad gap placement")
        chosen[idx] = False
        data[idx] = block
    data[chosen] = np.frombuffer(task.expected, dtype=data.dtype)[order]
    targets = {(logical[dst][0], logical[dst][1]): i * ROW for dst, i in zip(order, np.flatnonzero(chosen))}
    spans = np.empty((len(logical), 2, 3), np.int64)
    spans[:, 0, 0] = [targets[(slot, pos)] for slot, pos, _ in logical]
    spans[:, 0, 1] = np.arange(len(logical)) * ROW
    spans[:, 0, 2] = 576
    spans[:, 1, :2] = spans[:, 0, :2] + 576
    spans[:, 1, 2] = 8
    task.expected_spans = spans.reshape(-1)
    task.expected = data
    del task.spec["holes"]


def verify_payload(task):
    if task.expected_spans is not None:
        require(np.array_equal(np.frombuffer(task.lease.spans, np.int64), task.expected_spans),
                "wrong compact source or destination")
        require(np.array_equal(np.frombuffer(task.lease.view, np.uint64), np.frombuffer(task.expected, np.uint64)),
                "indexed wire data mismatch")
    else:
        raw = packed_bytes(task.lease, len(task.expected), task.spec["unique_bytes"],
                           extra=extra_rows(task.spec.get("holes", ())))
        require(raw == task.expected, "indexed C4 data mismatch")


def compact_scatter(args, step, batch, digest):
    n = args.rows * args.requests
    if n > args.plan_rows:
        return None
    dst = np.arange(n, dtype=np.int64)
    slot, i = np.divmod(dst, args.rows)
    pages = WORKING_PAGES.get(args.pattern, args.pages)
    page = (step * 17 + i * 67) % pages
    row = (step + slot + i * 13 + (i // pages) * 31) % 64
    rotation = scatter_rotation(args, step)
    if rotation is not None:
        page = (page + rotation[0][slot]) % pages
        row = (row + rotation[1][slot]) % 64
    logical = page * 64 + row
    keys = (slot << 32) | (page >> 6)
    _, first, group, counts = np.unique(keys, return_index=True, return_inverse=True, return_counts=True)
    if counts.max() > 256:
        return None

    # Every extent keeps its first-use position and sorts just its own rows.
    order = np.lexsort((logical, first[group.reshape(-1)]))
    same_parent = np.diff(keys[order]) == 0
    same_page = same_parent & (np.diff(page[order]) == 0)
    delta = np.diff(logical[order])
    require(not np.any(same_parent & (delta == 0)), "unexpected duplicate in trace")
    tight = args.layout == "interleaved"
    intervals = n - (np.count_nonzero(same_parent & (delta == 1)) if tight else 0)
    spec = dict(requested_rows=n, unique_rows=n, unique_pages=n - np.count_nonzero(same_page),
                parent_keys=len(counts), intervals=intervals, unique_bytes=n * ROW, plane_eligible=tight and intervals == n,
                batch_unique_bytes=n * ROW, extra_bytes=0, saved_intervals=0,
                gap1=np.count_nonzero(same_page & (delta == 2)) if tight else 0,
                gap2=np.count_nonzero(same_page & (delta == 3)) if tight else 0)
    rows = np.column_stack((slot, logical, dst))
    tags = np.empty((n, ROW // 8), dtype="<u8")
    tags[:] = (page | (slot << 32) | (row << 48))[:, None]
    tags[:, -1] += 64 << 48
    digest.update(rows)
    digest.update(tags)
    spans = np.empty((n, 2, 3), np.int64)
    spans[order, 0, 0] = dst * ROW
    spans[:, 0, 1] = dst * ROW
    spans[:, 0, 2] = 576
    spans[:, 1, :2] = spans[:, 0, :2] + 576
    spans[:, 1, 2] = 8
    return Task(batch, rows, tags.view("V584").reshape(-1)[order], spec, expected_spans=spans.reshape(-1))


def plans(args, first, digest, *, vectorized=True):
    if args.pattern in WORKING_PAGES:
        require(args.pages >= WORKING_PAGES[args.pattern] >= args.rows and not getattr(args, "seeded_scatter", False),
                "invalid working set or holdout on a training-only pattern")
    jobs = [[] for _ in range(args.submitters)]
    compact = (vectorized and getattr(args, "verify_compact", False) and args.layout in C4_STRIDES
               and args.schedule == "batches" and args.pattern in ("scatter", *WORKING_PAGES) and not getattr(args, "gap", 0))
    for step in range(args.burst):
        if compact:
            task = compact_scatter(args, first + step, step, digest)
            if task is not None:
                jobs[step % args.submitters].append(task)
                continue
        rows, expected = inputs(args, first + step)
        digest.update(rows)
        digest.update(expected)
        useful = (len({(s, pos) for s, pos, _ in rows.tolist()}) * ROW
                  if args.pattern in ("hot", "mixed") else len(expected))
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
                if args.layout == "interleaved":
                    spec.update(gap_oracle(selected, getattr(args, "gap", 0), getattr(args, "extra_pct", 0)))
                elif args.layout in C4_STRIDES:
                    spec.update(holes=[], saved_intervals=0, gap1=0, gap2=0)
                spec["batch_unique_bytes"], useful = useful, 0
                spec["extra_bytes"] = len(spec.get("holes", ())) * ROW
                task = Task(step, selected, expected[offset:offset + len(selected) * ROW], spec)
                if getattr(args, "verify_compact", False):
                    prepare_compact_check(task)
                jobs[lane].append(task)
    if getattr(args, "row_pairs", False):
        for lane in jobs:
            for task in lane:
                require(not task.rows[:, 0].any(), "row pairs require a single source table")
                task.pairs = np.ascontiguousarray(task.rows[:, 1:])
    return jobs


def issue(store, indexes, source, jobs, barrier):
    if barrier is not None:
        barrier.wait(timeout=30)
    for task in jobs:
        n = len(task.rows)
        task.started = now()
        values = task.rows if task.pairs is None else task.pairs
        task.lease = store.acquire_indexed_rows(values, indexes, source, DESTINATION, [ROW * n], n)
        task.finished = now()
        require(task.lease is not None, "indexed read declined; check row plan or receive-window size")


def measure(pool, store, indexes, jobs, ports, layout, sync=None):
    tasks = [item for lane in jobs for item in lane]
    require(pool is not None or len(jobs) == 1, "inline mode needs one submitter")
    barrier = Barrier(len(jobs) + 1) if pool is not None else None
    futures = []
    with ExitStack() as cleanup:
        try:
            # Other ranks may still be admitting requests. Do not start the local 30s barrier yet.
            start_sync = now()
            if sync is not None:
                sync.wait()
            sync_ports = now() - start_sync
            if pool is not None:
                for lane in jobs:
                    futures.append(pool.submit(issue, store, indexes, LAYOUTS[layout], lane, barrier))
            start_sync = now()
            before = snapshot(ports)
            if sync is not None:
                sync.wait()
            sync_ports += now() - start_sync
            spent = cpu()
            released = now()
            if barrier is None:
                issue(store, indexes, LAYOUTS[layout], jobs[0], None)
            else:
                barrier.wait(timeout=30)
                wait(futures)
            joined = now()
            spent = cpu() - spent
            if sync is not None:
                sync.wait()
            after = snapshot(ports)
            sync_ports += now() - joined
            for job in futures:
                job.result()
        finally:
            if barrier is not None:
                barrier.abort()
            if futures:
                wait(futures)
            for task in tasks:
                if task.lease is not None:
                    cleanup.callback(task.lease.release)
        verifying = now()
        for task in tasks:
            verify_payload(task)
        verify_ns = now() - verifying
        start = min(t.started for t in tasks)
        finish = max(t.finished for t in tasks)
        require(finish > start, "invalid observation window")
        steps = {}
        for t in tasks:
            first, last = steps.get(t.step, (t.started, t.finished))
            steps[t.step] = min(first, t.started), max(last, t.finished)
        record = dict(elapsed_ns=finish - start, process_cpu_ns=spent, ports=traffic(before, after),
                      logical_bytes=sum(len(t.rows) * ROW for t in tasks),
                      batch_ns=[steps[i][1] - steps[i][0] for i in range(len(steps))],
                      call_step=[t.step for t in tasks], call_start_ns=[t.started - start for t in tasks],
                      call_ns=[t.finished - t.started for t in tasks])
        record.update(start_ns=start, dispatch_ns=start - released, join_ns=joined - finish,
                      verify_ns=verify_ns, sync_ports_ns=sync_ports)
        releasing = now()
    released_at = now()
    record["release_ns"] = released_at - releasing
    record["verify_release_ns"] = released_at - verifying
    for task in tasks:
        task.lease = None
    return record


def oracle(tasks):
    fields = ("batch_unique_bytes", "unique_bytes", "extra_bytes", "saved_intervals", "intervals",
              "unique_pages", "parent_keys", "gap1", "gap2")
    return {k: sum(t.spec.get(k, 0) for t in tasks) for k in fields}


def check_credits(native, fair, early):
    calls = native["batches"] - native.get("rpc_write_batches", 0)
    require(native.get("fair_batches", 0) == calls * fair, "fair-share issuer mismatch")
    if fair and calls:
        require(0 <= native.get("fair_limited_batches", 0) <= calls
                and min(native.get(k, 0) for k in ("fair_readers_sum", "fair_depth_sum", "fair_capacity_sum")) >= calls,
                "missing fair-share evidence")
    expected = early * native["posts"] if calls else 0
    require(native.get("early_credit_posts", 0) == expected, "early-credit issuer mismatch")


def check_issuer(state, budget, posters, parallel, required=False):
    if not required and not any(k in state for k in ISSUER):
        return
    expected = dict(zip(ISSUER, (budget, posters, parallel)))
    observed = {k: state.get(k) for k in ISSUER}
    require(observed == expected, f"issuer setting mismatch expected={expected} observed={observed}, "
            "check A startup and D launch environments and rebuild both DS binaries")


def check(args, tasks, native, sdk, state):
    logical = ROW * args.burst * args.requests * args.rows
    expected = oracle(tasks)
    size = expected["unique_bytes"] + expected["extra_bytes"]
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
    if not writes:
        check_issuer(state, getattr(args, "wr_budget", 0), getattr(args, "posters", 1),
                     getattr(args, "parallel_rails", 0), getattr(args, "require_issuer_config", False))
    if transport != "auto":
        depth, chain = (getattr(args, "write_depth", 1), args.write_chain) if writes else (args.depth, args.chain)
        require(state["chain_limit"] == chain and state["pipeline_cap"] == depth,
                f"issuer pipeline or chain mismatch expected={(depth, chain)} "
                f"observed={(state['pipeline_cap'], state['chain_limit'])}")
    if writes and transport == "write" and hasattr(args, "write_depth"):
        require(1 <= state.get("peak_depth", 0) <= args.write_depth,
                "missing or impossible per-rail WRITE high water mark")
    maximum = args.chain
    if writes:
        maximum = args.write_chain if writes == calls else max(args.chain, args.write_chain)
    if getattr(args, "prepared", False):
        require(not sdk.get("read_index_batches") and native.get("batches") == calls == 1
                and native.get(f"event_mode_{args.events}_batches", 0) == 1 and native.get("bytes") == size
                and native.get("intervals") == expected["intervals"], "wrong prepared transfer")
    else:
        require(sdk.get("read_index_batches") == sdk.get("read_native_calls") == calls == native.get("batches")
                and native.get(f"event_mode_{args.events}_batches", 0) == calls - writes, "indexed route or event mode mismatch")
        require(native.get("bytes") == sdk.get("read_index_bytes") == sdk.get(f"read_native_{args.mode}_bytes") == size
                and sdk.get("read_index_misses", 0) * ROW == logical, "wrong READ coverage or amplification")
        require(sdk["read_index_intervals"] == expected["intervals"] - expected["saved_intervals"],
                "wrong indexed intervals")
        for key, field in (("keys", "parent_keys"), ("pages", "unique_pages")):
            require(sdk["read_index_" + key] == expected[field], "wrong indexed " + key)
        if getattr(args, "gap", 0) or "read_index_unique_bytes" in sdk:
            for field in ("unique_bytes", "extra_bytes", "saved_intervals"):
                require(sdk.get("read_index_" + field, 0) == expected[field], "wrong indexed " + field)
        require(not sdk.get("read_index_exact_retries"), "short window changed the READ policy")
        if getattr(args, "plan_trace", 0):
            for phase in ("copy", "select", "snapshot", "lock_wait", "dedup", "build", "sort", "merge"):
                require(sdk.get("read_index_" + phase + "_ns", -1) >= 0, "missing phase " + phase)
            require(sdk["read_index_sort_ns"] + sdk["read_index_merge_ns"] <= sdk["read_index_build_ns"]
                    and sdk["read_index_lock_wait_ns"] <= sdk["read_index_snapshot_ns"], "invalid nested timing")
        require(native.get("intervals") == sdk["read_index_intervals"], "transport interval count mismatch")
    require(0 < native.get("posts", 0) <= native.get("wrs", 0) <= maximum * native["posts"]
            and native["wrs"] == native.get("completed"), "incomplete WR or invalid chain")
    require(not native.get("binds") and not native.get("refreshes")
            and native.get("rpc_calls", 0) == (calls if args.mode == "worker" else 0), "unexpected RPC or rebind")
    require(native.get("trace_batches", 0) == (calls - writes) * args.traced
            and native.get("auto_batches", 0) == (calls - writes) * args.adaptive, "issuer trace or AUTO mismatch")
    check_credits(native, getattr(args, "fair_share", 0), getattr(args, "early_credit", 0))
    rails = [native.get(f"rail_{i}_bytes", 0) for i in range(4)]
    require(sum(rails) == size, "logical rail accounting mismatch")
    if getattr(args, "jetties", 0) and not writes:
        require(state.get("jetty_limit") == args.jetties, "issuer Jetty setting mismatch")
        selected = native.get("selected_jetty_sum", 0)
        observed = native.get("observed_jetty_sum", 0)
        require(calls <= selected <= calls * args.jetties and calls <= observed <= calls * args.jetties,
                "invalid selected or observed SQ count")
    if not writes:
        require(getattr(args, "posters", 1) > 1 or not native.get("parallel_posts"),
                f"unexpected parallel submission posts={native.get('parallel_posts')}, check A and D SUBMITTERS")
    if getattr(args, "require_jetties", 0):
        require(native.get("observed_jetty_sum", 0) >= calls * args.require_jetties,
                "insufficient mean distinct Jettys in this timed window")
    if getattr(args, "wr_budget", 0) and not writes:
        require(0 < state.get("peak_outstanding_wrs", 0) <= args.wr_budget,
                f"missing or exceeded per-call WR budget requested={args.wr_budget} "
                f"peak={state.get('peak_outstanding_wrs')} chain={args.chain} rails={state.get('rails')}")
    if args.require_rails:
        require(sum(v > 0 for v in rails) >= args.require_rails, "requested logical rails not observed")
    if getattr(args, "exact_rails", None):
        n = args.exact_rails
        require(state.get("rails") == n and all(v > 0 for v in rails[:n]) and not any(rails[n:]),
                "actual issuer rail count or byte distribution differs from --exact-rails")
    return expected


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


class Admission(Lifecycle):
    def __init__(self, args):
        super().__init__()
        self.args = args

    def call(self, stage, func, *values, **kwargs):
        self.args.stage = stage
        return super().call(stage, func, *values, **kwargs)


def run(p, d, args, journal):
    args.stage = "preflight"
    require(d.supports_native_index(), "B089 indexed SDK required")
    require(not getattr(args, "row_pairs", False) or getattr(d, "supports_indexed_pairs", lambda: False)(),
            "row pairs require matching DS Python and C++ bindings")
    require(args.burst * args.requests * args.rows * ROW <= d.window_bytes,
            "increase window_bytes or reduce burst (all leases in a window are verified after timing)")
    ports = counters(args)
    snapshot(ports)
    sources = []
    admission = Admission(args)
    try:
        prepare(p, d, args, journal, layout=args.layout, sources=sources, recorder=admission)
        with submit_affinity(args):
            args.stage = "materialize"
            if getattr(args, "plan_abba", False):
                result = paired_replay(replay, d, args, sources, ports)
            else:
                result = replay(d, args, sources, ports)
    finally:
        if sources:
            phase = args.stage
            admission.call("retire", retire, p, d, sources)
            args.stage = phase
    result["admission"] = admission.summary(args)
    return result


def wait_for_capture(epoch, lead, timeout):
    remaining = epoch - time.time()
    require(lead <= remaining <= timeout, "missed capture window or excessive lead time")
    if remaining > 0:
        time.sleep(remaining)


def template_payload(args):
    if not getattr(args, "verify_compact", False):
        return ROW
    return ROW + (ROW * args.extra_pct + 99) // 100 + 48


def check_template_budget(args):
    cycle = args.cycle_windows
    require(0 <= cycle <= min(64, args.windows)
            and cycle * args.requests * args.rows * args.burst * template_payload(args) <= (getattr(args, "template_mib", 128) << 20),
            "cycle exceeds template memory or window budget")


def templates(args, digest):
    cycle = getattr(args, "cycle_windows", 0)
    if not cycle:
        return []
    check_template_budget(args)
    digest.update(f"cycle={cycle},windows={args.windows}".encode())
    return [plans(args, i * args.burst, digest) for i in range(cycle)]


def control_counters(before, after):
    keys = ("rpc_calls", "read_rpc_calls", "bind_rpc_calls", "prepare_rpc_calls", "binds",
            "refreshes", "rpc_write_batches", "batches", "wrs", "completed", "bytes")
    return {name: {k: snapshot.get(k) for k in keys}
            for name, snapshot in (("before", before), ("after", after))}


def replay(d, args, sources, ports):
    require(d.native_read_stats()["held_keys"] == args.requests * args.pages // 64, "incomplete admission")
    tables, table_stats = materialize(sources, args.pages, "local")
    samples = []
    digest = hashlib.sha256()
    args.stage = "templates"
    start = now()
    cycle = templates(args, digest)
    clock = {"template_build_ns": now() - start, "client_pid": os.getpid()}
    capture = getattr(args, "capture_at", 0)
    sample_idle = bool(os.getenv("BW18_CPU_IDLE_MS"))
    if sample_idle:
        from bw18_cpu import idle
        require(not capture and not getattr(args, "plan_abba", False) and args.processes == 1,
                "CPU idle measurement needs one independent series")
    args.stage = "index"
    inline = getattr(args, "inline", False)
    executor = nullcontext(None) if inline else ThreadPoolExecutor(args.submitters)
    with (row_indexes(d, "indexed", tables) as (indexes, setup), executor as pool,
          prepared(d, indexes, cycle, args, clock) as reader):
        for window in range(-args.warmup, args.windows):
            args.window = window
            args.stage = "prepare"
            if window == 0:
                if capture:
                    wait_for_capture(capture + 0.1, args.bin_seconds + 0.25, 300)
                if sample_idle:
                    idle(clock, "before")
                clock["begin_wall_ns"] = time.time_ns()
                clock["begin_monotonic_ns"] = now()
                cpu_start = cpu()
            start = now()
            jobs = (cycle[abs(window) % len(cycle)] if cycle else
                    plans(args, abs(window) * args.burst, digest if window >= 0 else hashlib.sha256()))
            tasks = [task for lane in jobs for task in lane]
            require(sum(t.spec["unique_bytes"] + t.spec["extra_bytes"] for t in tasks) <= d.window_bytes,
                    "increase window_bytes to hold this burst including extra rows")
            prepare_ns = now() - start
            args.stage = "pre_stats"
            start = now()
            before, profile = d.native_read_stats(), d.profile_snapshot()
            pre_stats_ns = now() - start
            args.stage = "measure"
            sample = measure(pool, reader, indexes, jobs, ports, args.layout, getattr(args, "sync", None))
            start = now()
            args.stage = "post_stats"
            state = d.native_read_stats()
            require(not d.window_used, "leaked receive window")
            sdk, stats = delta(profile, d.profile_snapshot()), delta(before, state)
            args.stage = "check"
            sample["oracle"] = check(args, tasks, stats, sdk, state)
            if window >= 0:
                if window == 0:
                    first_stats = before
                sample["post_stats_ns"] = now() - start
                sample["pre_stats_ns"] = pre_stats_ns
                sample["prepare_ns"] = prepare_ns
                sample["native"] = {k: v for k, v in stats.items() if v and k not in PEAKS + ISSUER}
                sample["sdk_ns"] = {k: v for k, v in sdk.items() if k.startswith("read_index_") and k.endswith("_ns")}
                samples.append(sample)
        clock["timed_series_cpu_ns"] = cpu() - cpu_start
        clock["end_monotonic_ns"] = now()
        clock["end_wall_ns"] = time.time_ns()
        if sample_idle:
            idle(clock, "after")
        if capture:
            deadline = capture + args.bins * args.bin_seconds
            require(clock["end_wall_ns"] <= (deadline - 0.1) * 1e9, "series exceeds physical counter window")
            wait_for_capture(deadline + args.bin_seconds + 0.15, 0, 7300)
    args.stage = "aggregate"
    result = totals(samples)
    result["clock"] = clock
    result["client_counter_bounds"] = control_counters(first_stats, state)
    result["workload"] = workload(samples, 1, args.burst)
    if getattr(args, "require_burst", False):
        check_burst(result["totals"], args.posters)
    if args.require_parallel:
        require(result["totals"].get("parallel_overlap_groups", 0) > 0,
                "no overlapping native PostNativeReads calls during timed windows")
    if args.require_overlap:
        require(result["totals"].get("trace_overlap_batches", 0) > 0, "no measured issuer overlap")
    run_keys = ("mode", "transport", "write_chain", "layout", "pattern", "requests", "pages", "rows", "submitters", "schedule", "burst",
                "plan_rows", "limit", "warmup", "windows", "chain", "depth", "events", "traced", "adaptive")
    if getattr(args, "transport", "read") == "write" and hasattr(args, "write_depth"):
        run_keys += ("write_depth",)
    policies = ("PHYSICAL_INDEX", "LINEAR_PLAN", "PLAN_THREADS", "PIPELINE_TEAMS", "BATCH_PIN", "BATCH_PIN_MIN",
                "GROUP_BLOCK", "CQ_FOLD", "ROW_MASK", "BOUND_PLAN", "FUSED_PLAN", "FAST_ROWS", "CHAIN_ROUTES", "WAIT_SPIN_US", "ROW_SORT", "SQ_WR_LIMIT", "SERIAL_MAX_PIECES", "SQ_PIPELINE", "SQ_MIN_PIECES", "QUEUE_STATS", "WR_TEMPLATE", "ISSUER_LIMIT", "ISSUER_MIN_PIECES", "LAZY_WAKE", "REAP_BURST", "BATCH_METRICS",
                "FAIR_SHARE", "EARLY_CREDIT", "JFS_DEPTH", "REFILL", "GROUP_WAIT", "DST_SGE", "C4_PLANES", "STRIPE_BYTES", "COMPACT_PLAN",
                "PROFILE", "WR_METRICS", "READY_FIRST", "REQUIRE_REGISTERED", "JETTIES",
                "JETTY_AUTO", "JETTY_RUNS", "JETTY_BYTES", "SUBMITTERS", "RAIL_PARALLEL", "ORDERED", "ORDER_BITS",
                "POST_BURST", "ALIGN_ROWS", "WR_BUDGET", "RADIX_SORT", "DENSE_PLAN", "SPAN_VIEW",
                "COALESCE_GAP", "MAX_EXTRA_PCT", "PLAN_TRACE")
    result["client_settings"] = {key: int(os.environ["DS_NATIVE_READ_" + key]) for key in policies
                                 if os.getenv("DS_NATIVE_READ_" + key)}
    result["client_settings"]["PIPELINE_PINNED"] = int("DS_NATIVE_READ_PIPELINE_CPUS" in os.environ)
    result["client_settings"]["PIPELINE_SPIN_US"] = int(os.getenv("DS_NATIVE_READ_PIPELINE_SPIN_US", "32"))
    result["client_settings"]["JFC_SHARDS"] = int(os.getenv("DS_NATIVE_READ_JFC_SHARDS", "1"))
    result["client_settings"]["CQE_RUNS"] = int(os.getenv("DS_NATIVE_READ_CQE_RUNS", "0"))
    result["client_settings"]["ROW_PAIRS"] = int(getattr(args, "row_pairs", False))
    for key in ("POLL_SPIN", "POLL_SPIN_US", "POLL_BATCH", "POLL_STATS", "MIN_ACTIVE_PORTS",
                "STRICT_DEVICE", "REQUIRE_BALANCE", "BALANCE_LEVEL", "CLIENT_HUGEPAGE_MB", "CLIENT_THP", "CLIENT_NUMA_NODE", "PORT_EIDS"):
        val = os.getenv("DS_URMA_" + key)
        if val is not None:
            result["client_settings"]["URMA_" + key] = val
    result.update(status="pass", config={k: getattr(args, k) for k in run_keys}, trace_sha256=digest.hexdigest(),
                  lifetime_peaks={k: state[k] for k in PEAKS + ISSUER if k in state}, index=table_stats | setup, samples=samples)
    if getattr(args, "prepared", False):
        result["config"]["prepared"] = True
    if os.getenv("BW14_MATCH"):
        match = os.environ["BW14_MATCH"]
        require(re.fullmatch("[A-Za-z][A-Za-z0-9_-]{0,19}/[a-z0-9]{1,12}", match), "bad match key")
        result["bw14_match"] = match
        if os.getenv("BW18_ISSUER"):
            policy = json.loads(os.environ["BW18_ISSUER"])
            require(policy.keys() == {"cqe_runs","chain_routes","wait_spin_us","lazy_wake","wr_template"}
                    and all(type(v) is int and 0 <= v <= (1000 if k == "wait_spin_us" else 1)
                            for k,v in policy.items()), "bad issuer policy")
            result["bw18_issuer"] = policy
    if os.getenv("DS_NATIVE_READ_SCOPE"):
        result["client_settings"]["SCOPE"] = int(os.environ["DS_NATIVE_READ_SCOPE"])
    if getattr(args, "seeded_scatter", False):
        result["config"]["seeded_scatter"] = True
    result["config"].update(cycle_windows=len(cycle), seed=args.seed, gap=args.gap, extra_pct=args.extra_pct,
                            memory_floor=getattr(args, "memory_floor", {}),
                            plan_trace=args.plan_trace, verify_compact=args.verify_compact, evidence_version=2,
                            require_issuer_config=getattr(args, "require_issuer_config", False),
                            inline=inline, exact_rails=getattr(args, "exact_rails", None),
                            poll_cpus=getattr(args, "poll_cpus", []), process_cpus=getattr(args, "process_cpus", []))
    return result


def active_processes(sample, processes, burst):
    # An envelope from first to last call may include arbitrarily long idle gaps.
    events = []
    for step, start, length in zip(sample["call_step"], sample["call_start_ns"], sample["call_ns"], strict=True):
        require(0 <= step < burst * processes and 0 <= start < start + length <= sample["elapsed_ns"],
                "invalid call boundaries")
        rank = step // burst
        events.extend(((start, rank, 1), (start + length, rank, -1)))
    hist = [0] * (processes + 1)
    active = [0] * processes
    last = concurrent = 0
    for tick, rank, change in sorted(events):
        hist[concurrent] += tick - last
        before = active[rank]
        active[rank] += change
        concurrent += int(active[rank] > 0) - int(before > 0)
        last = tick
    require(events and hist[0] < last and min(x[0] for x in events) == 0 and last == sample["elapsed_ns"],
            "incomplete call timestamps")
    return hist


def workload(samples, processes, burst):
    elapsed = sum(w["elapsed_ns"] for w in samples)
    series = samples[-1]["start_ns"] + samples[-1]["elapsed_ns"] - samples[0]["start_ns"]
    hist = [0] * (processes + 1)
    common = 0
    counts = Counter()
    for sample in samples:
        durations = active_processes(sample, processes, burst)
        hist = [a + b for a, b in zip(hist, durations)]
        common += int(durations[-1] > 0)
        counts.update(sample["oracle"])
    native = sum(w["native"]["bytes"] for w in samples)
    logical = sum(w["logical_bytes"] for w in samples)
    useful = counts["batch_unique_bytes"]
    require(0 < useful <= counts["unique_bytes"] <= logical and
            counts["unique_bytes"] + counts["extra_bytes"] == native, "inconsistent payload evidence")
    return dict(**counts, logical_bytes=logical, transfer_bytes=native, useful_GBps=useful / elapsed,
                useful_series_GBps=useful / series, sdk_process_ns=hist, all_process_windows=common,
                all_process_fraction=hist[-1] / elapsed, transfer_per_useful=native / useful,
                transfer_per_call_unique=native / counts["unique_bytes"],
                window_ns=quantiles([w["elapsed_ns"] for w in samples]))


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
        if reference["config"].get("evidence_version") == 2:
            for field in ("oracle", "sdk_ns"):
                merged = Counter()
                for s in samples:
                    merged.update(s[field])
                windows[-1][field] = dict(merged)
            for field in HARNESS_TIMES:
                if field in samples[0]:
                    windows[-1][field] = sum(s[field] for s in samples)
            if "exact_rails" in reference["config"]:
                windows[-1]["rank_bytes"] = [[s["native"].get(f"rail_{i}_bytes", 0) for i in range(4)]
                                             for s in samples]
    result = dict(status="pass", processes=len(streams), config=reference["config"],
                clock=[s.get("clock", {}) for s in streams],
                admission=[s.get("admission", {}) for s in streams], index=[s.get("index", {}) for s in streams],
                client_settings=reference["client_settings"], trace_sha256=reference["trace_sha256"],
                lifetime_peaks=[s["lifetime_peaks"] for s in streams],
                common_windows=sum(s["common_ns"] > 0 for s in windows),
                start_skew_ns=quantiles([s["start_skew_ns"] for s in windows]),
                samples=windows, **totals(windows))
    if reference["config"].get("evidence_version") == 2:
        result["workload"] = workload(windows, len(streams), burst)
    return result


def cpu_groups(groups, count):
    if not groups:
        return []
    require(len(groups) == count, "one --process-cpus list per process")
    cpus = [[int(c) for c in group.split(",")] for group in groups]
    all_cpus = [c for group in cpus for c in group]
    require(len(set(all_cpus)) == len(all_cpus) and set(all_cpus) <= os.sched_getaffinity(0),
            "CPU groups must be disjoint and in the local affinity mask")
    return cpus


def poll_groups(args):
    if not args.poll_cpus:
        return []
    groups = cpu_groups(args.poll_cpus, args.processes)
    require(args.process_cpus and args.exact_rails and
            all(len(p) == args.exact_rails and set(p) < set(m) for p, m in zip(groups, args.process_cpus)),
            "each D poller needs one CPU per rail and spare process CPUs")
    return groups


@contextmanager
def submit_affinity(args):
    if not getattr(args, "poll_cpus", None):
        yield
        return
    full = os.sched_getaffinity(0)
    senders = full - set(args.poll_cpus[args.rank])
    try:
        os.sched_setaffinity(0, senders)
        require(os.sched_getaffinity(0) == senders, "D submitter affinity rejected")
        yield
    finally:
        os.sched_setaffinity(0, full)


def pin_process(args, rank):
    args.rank = rank
    if getattr(args, "poll_cpus", None) and args.mode == "client":
        os.environ["DS_URMA_POLL_CPUS"] = ",".join(map(str, args.poll_cpus[rank]))
    if getattr(args, "process_cpus", None):
        cpus = set(args.process_cpus[rank])
        os.sched_setaffinity(0, cpus)
        require(os.sched_getaffinity(0) == cpus, "D process CPU mask rejected")


def failure_record(args, rank, error):
    frames = traceback.extract_tb(error.__traceback__)[-6:]
    record = dict(rank=rank, stage=getattr(args, "stage", "startup"), window=getattr(args, "window", None),
                  error=type(error).__name__, stack=[f"{Path(f.filename).name}.{f.name}:{f.lineno}" for f in frames])
    if frames and frames[-1].name == "require" and any(f.name in ("check", "check_issuer") for f in frames):
        record["check"] = str(error)[:512]
    return record


def run_rank(args, rank, barrier=None):
    try:
        args.stage = "affinity"
        pin_process(args, rank)
        args.stage = "open_store"
        return run_config(args, run)
    except BaseException as error:
        if barrier is not None:
            barrier.abort()
        print("BW9_FAILURE", json.dumps(failure_record(args, rank, error), default=scalar_json), file=sys.stderr, flush=True)
        raise


def stream_worker(args, rank, barrier, path):
    args.output = path
    args.sync = barrier
    if rank:
        args.rx_bytes = args.tx_bytes = []
    run_rank(args, rank, barrier)


def memory_floor(args, window_bytes):
    kv = args.requests * args.pages * LAYOUTS[args.layout][1]
    rows = args.requests * args.rows * args.burst
    row_bytes = 24 + (16 if getattr(args, "row_pairs", False) else 0)
    bank = max(1, args.cycle_windows) * rows * (template_payload(args) + row_bytes)
    total = (kv + window_bytes + bank) * args.processes
    require(window_bytes >= rows * ROW, "receive window too small for a complete logical burst")
    require(args.memory_budget_mib >= 0 and (args.processes <= 8 or args.memory_budget_mib or getattr(args, "plan_only", False)),
            "p>8 needs an explicit combined host memory budget")
    if args.memory_budget_mib:
        require(total <= args.memory_budget_mib << 20, f"combined host memory budget below replay floor of {total} bytes")
    return dict(remote_kv_bytes=kv * args.processes, local_window_bytes=window_bytes * args.processes,
                local_template_floor=bank * args.processes, combined_floor_bytes=total)


def preview(args, window_bytes):
    digest = hashlib.sha256()
    jobs = plans(args, 0, digest)
    tasks = [t for lane in jobs for t in lane]
    spec = oracle(tasks)
    require(not args.require_single_call or len(tasks) == 1, "logical input was split into multiple indexed calls")
    size = spec["unique_bytes"] + spec["extra_bytes"]
    require(size <= window_bytes, "increase window_bytes for bounded READ")
    return dict(status="plan_only", memory_floor=args.memory_floor, inline=getattr(args,"inline",False),
                exact_rails=getattr(args,"exact_rails",None), first_process_window=spec,
                first_process_transfer_bytes=size, first_process_logical_bytes=args.requests*args.burst*args.rows*ROW,
                first_process_calls=len(tasks), calls_by_python_submitter=[len(lane) for lane in jobs],
                native_submitters=args.posters, chain=getattr(args, "chain", None),
                per_call_wr_budget=getattr(args, "wr_budget", 0), rail_parallel=getattr(args, "parallel_rails", 0),
                first_process_trace_sha256=digest.hexdigest())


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
        failures = {i: p.exitcode for i, p in enumerate(workers) if p.exitcode != 0}
        require(not failures, f"failed stream exit codes={failures}, inspect BW9_FAILURE and local recovery files")
        result = synchronized_totals([json.loads(p.read_text()) for p in paths])
        if getattr(args, "require_concurrent", False):
            require(result["workload"]["all_process_windows"] == args.windows,
                    "not every window had simultaneous SDK calls from all processes")
        json.dump(result, dest, separators=(",", ":"), default=scalar_json, allow_nan=False)
        return result

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("worker", "client"), required=True)
    parser.add_argument("--trusted-client", action="store_true")
    parser.add_argument("--transport", choices=("read", "write", "auto"), default="read",
                        help="check the path selected by A at startup, never change a running worker")
    parser.add_argument("--write-chain", type=int, choices=range(1, 65), default=20)
    parser.add_argument("--write-depth", type=int, choices=range(1, 9), default=1,
                        help="expected B Worker per-rail packed WRITE pipeline cap")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--row-pairs", action="store_true", help="vLLM [source,destination] input; requires slot zero")
    parser.add_argument("--verify-compact", action="store_true",
                        help="verify all interleaved wire bytes and both span addresses using precomputed arrays")
    parser.add_argument("--plan-only", action="store_true",
                        help="compute the first window and memory floor offline without opening a DS client")
    parser.add_argument("--layout", choices=LAYOUTS, default="interleaved")
    parser.add_argument("--pattern", choices=(*PATTERNS, "random", *WORKING_PAGES), default="scatter")
    parser.add_argument("--seed", type=int, default=2026, help="PCG64 seed for random or seeded scatter")
    parser.add_argument("--seeded-scatter", action="store_true")
    parser.add_argument("--template-mib", type=int, default=128, help="per-process trace bank expected row payload limit")
    parser.add_argument("--require-issuer-config", action="store_true", help="require WR and parallelism ACK settings")
    parser.add_argument("--require-concurrent", action="store_true", help="require all process SDK calls to overlap in each window")
    parser.add_argument("--schedule", choices=("split", "batches"), default="split")
    parser.add_argument("--requests", type=int, default=4)
    parser.add_argument("--pages", type=int, default=128)
    parser.add_argument("--rows", type=int, default=64)
    parser.add_argument("--processes", type=int, choices=range(1, 17), default=1,
                        help="independent D processes on this host, each with its own session and workload")
    stage = parser.add_mutually_exclusive_group()
    stage.add_argument("--prepared", action="store_true", help="reuse one live native index snapshot, re-read each window")
    stage.add_argument("--plan-abba", action="store_true", help="prepared/indexed/indexed/prepared in one session")
    parser.add_argument("--inline", action="store_true", help="direct call on D main thread without a Python pool")
    parser.add_argument("--exact-rails", type=int, choices=range(1, 5), help="check issuer and every timed process window")
    parser.add_argument("--poll-cpus", action="append", default=[], help="D direct poller CPUs per process")
    parser.add_argument("--process-cpus", action="append", default=[], help="D CPU ids, one comma list per process")
    parser.add_argument("--memory-budget-mib", type=int, default=0,
                        help="combined host budget for remote KV, local windows and replay bank; required for p>8")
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
    require(not args.seeded_scatter or (args.pattern == "scatter" and args.pages >= 2 and args.pages % 2 == 0),
            "seeded scatter needs an even page count and the scatter pattern")
    require((args.mode == "client") == args.trusted_client, "wrong trust setting")
    require(not args.row_pairs or args.requests == 1, "row pairs assume a single global slot zero")
    require(args.transport == "write" or args.write_depth == 1, "--write-depth requires forced WRITE")
    require(not args.require_issuer_config or args.transport == "read", "issuer setting proof requires READ")
    require(args.transport == "read" or (args.mode == "worker" and not args.require_overlap),
            "RPC WRITE requires a Worker and does not report READ overlap")
    require(not args.verify_compact or (args.layout in C4_STRIDES and
            os.getenv("DS_NATIVE_READ_C4_PLANES", "0") == "0"), "compact check requires interleaved, no C4 planes")
    args.process_cpus = cpu_groups(args.process_cpus, args.processes)
    args.poll_cpus = poll_groups(args)
    require(not args.inline or args.submitters == 1, "inline requires one submitter")
    if args.exact_rails:
        require(not args.require_rails or args.require_rails <= args.exact_rails, "conflicting rail limits")
        args.require_rails = args.exact_rails
    args.fair_share = int(os.getenv("DS_NATIVE_READ_FAIR_SHARE", "0"))
    args.early_credit = int(os.getenv("DS_NATIVE_READ_EARLY_CREDIT", "0"))
    require(args.early_credit in (0, 1) and args.fair_share in (0, 1)
            and (not args.early_credit or (args.transport == "read" and os.getenv("DS_NATIVE_READ_DST_SGE", "1") == "1")),
            "B089 early admission requires single-destination READ")
    args.gap = int(os.getenv("DS_NATIVE_READ_COALESCE_GAP", "0"))
    args.extra_pct = int(os.getenv("DS_NATIVE_READ_MAX_EXTRA_PCT", "0"))
    args.plan_trace = int(os.getenv("DS_NATIVE_READ_PLAN_TRACE", "0"))
    require(args.plan_trace in (0, 1) and 0 <= args.seed < 2**32 and 1 <= args.template_mib <= 1024,
            "invalid plan trace, seed or payload budget")
    require(not args.require_concurrent or args.processes > 1, "concurrent proof requires multiple processes")
    require((args.gap == args.extra_pct == 0) or
            (args.gap in (ROW, 2 * ROW) and 1 <= args.extra_pct <= 50 and args.layout == "interleaved"
             and os.getenv("DS_NATIVE_READ_C4_PLANES", "0") == "0"
             and os.getenv("DS_NATIVE_READ_COMPACT_PLAN", "1") == "1"),
            "bounded gaps require interleaved C4, no planes, GAP 584/1168 and MAX_EXTRA_PCT 1..50")
    args.jetties = int(os.getenv("DS_NATIVE_READ_JETTIES", "0"))
    for key in ("SQ_WR_LIMIT", "SERIAL_MAX_PIECES"):
        require(0 <= int(os.getenv("DS_NATIVE_READ_" + key, "0")) <= 65536, "invalid " + key)
    args.posters = int(os.getenv("DS_NATIVE_READ_SUBMITTERS", "1"))
    args.wr_budget = int(os.getenv("DS_NATIVE_READ_WR_BUDGET", "0"))
    post_burst = int(os.getenv("DS_NATIVE_READ_POST_BURST", "1"))
    require(0 <= args.wr_budget <= MAX_WR_BUDGET and 1 <= post_burst <= 8 and (post_burst == 1 or args.posters > 1),
            "invalid WR budget or native post burst")
    require(not args.require_burst or (post_burst > 1 and args.transport == "read"),
            "enable parallel READ and POST_BURST before requiring its effect")
    args.parallel_rails = int(os.getenv("DS_NATIVE_READ_RAIL_PARALLEL", "0"))
    require(args.parallel_rails in (0, 1), "invalid RAIL_PARALLEL")
    parallel_rails = args.parallel_rails
    require(not parallel_rails or (args.require_rails or 0) >= 2, "parallel rails require --require-rails")
    pipeline = int(os.getenv("DS_NATIVE_READ_SQ_PIPELINE", "0"))
    routes = args.require_rails if parallel_rails else 1
    limit = routes * args.jetties if parallel_rails and pipeline else max(1, args.jetties, routes)
    require(pipeline in (0, 1) and 0 <= args.jetties <= 8 and 1 <= args.posters <= min(8, limit)
            and (not pipeline or args.posters >= max(2, routes)), "invalid queue or poster limit")
    require(not args.require_single_call or args.burst == args.submitters == args.processes == 1,
            "single-call proof requires one caller, one process and one batch")
    require(3 <= args.bins <= 120 and 1 <= args.bin_seconds <= 60 and args.capture_at >= 0,
            "invalid capture schedule")
    require(not args.require_parallel or (args.posters > 1 and args.transport == "read"),
            "parallel post proof requires READ and multiple CPU submitters")
    require(not args.require_jetties or (args.jetties >= args.require_jetties and args.transport == "read"),
            "configure sufficient issuer Jettys for the READ check")
    args.limit = int(os.getenv("DS_NATIVE_READ_CONCURRENCY", "1"))
    args.chain = int(os.getenv("DS_NATIVE_READ_CHAIN", "32"))
    args.depth = int(os.getenv("DS_NATIVE_READ_PIPELINE", "4"))
    args.events = int(os.getenv("DS_NATIVE_READ_EVENTS", "0"))
    args.traced = int(os.getenv("DS_NATIVE_READ_TRACE", "0"))
    args.adaptive = int(os.getenv("DS_NATIVE_READ_AUTO", "0"))
    require(args.traced in (0, 1) and args.adaptive in (0, 1), "invalid TRACE or AUTO mode")
    require(1 <= args.limit <= 8 and 1 <= args.chain <= MAX_READ_CHAIN and 1 <= args.depth <= 64 and 0 <= args.events <= 3,
            "invalid native settings")
    require(not args.wr_budget or args.transport != "read" or
            args.wr_budget >= args.chain * (args.require_rails or 1),
            "WR budget must cover at least one complete chain per required active rail")
    require(not args.require_overlap or os.getenv("DS_NATIVE_READ_TRACE") == "1", "overlap evidence needs TRACE=1")
    require(1 <= args.requests <= 256 and 64 <= args.pages <= 8192 and args.pages & (args.pages - 1) == 0
            and 1 <= args.rows <= args.pages * 64 and args.requests * args.rows <= 65536,
            "use power-of-two pages and at most 65536 rows per logical batch")
    require(1 <= args.windows <= 1024 and 1 <= args.warmup <= 64 and 1 <= args.burst <= 64
            and args.requests * args.rows * args.burst <= 262144 and 1 <= args.plan_rows <= (10000 if args.layout in C4_STRIDES else 5000),
            "invalid measurement dimensions")
    require((args.requests * args.rows if args.schedule == "split" else args.burst) >= args.submitters,
            "not enough work for all submitters")
    for name, value in (("CHAIN", args.chain), ("PIPELINE", args.depth), ("EVENTS", args.events)):
        os.environ["DS_NATIVE_READ_" + name] = str(value)
    if args.prepared or args.plan_abba:
        validate_prepared(args)
    check_template_budget(args)
    window_bytes = json.loads(args.config.read_text())["window_bytes"]
    args.memory_floor = memory_floor(args, window_bytes)
    if args.plan_only:
        print(json.dumps(preview(args, window_bytes), default=scalar_json, allow_nan=False))
        return
    require(args.output, "a measurement requires --output")
    result = run_rank(args, 0) if args.processes == 1 else run_streams(args)
    if args.plan_abba:
        print(json.dumps({"experiment": result["experiment"], "GBps": [x["GBps"] for x in result["blocks"]]}))
        return
    summary = ("config", "workload", "GBps", "series_GBps", "duty_cycle", "batch_ns", "call_ns", "ports", "lifetime_peaks", "processes", "common_windows",
               "start_skew_ns")
    print(json.dumps({k: result[k] for k in summary if k in result}, default=scalar_json, allow_nan=False))


if __name__ == "__main__":
    main()
