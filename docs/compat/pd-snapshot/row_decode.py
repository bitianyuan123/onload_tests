"""Compare B089 grouped reads with compact native row plans on the same C4 miss stream."""

import argparse
from collections import Counter
from contextlib import ExitStack, contextmanager
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
from sys import getsizeof
from time import perf_counter_ns as now, process_time_ns as cpu
from types import SimpleNamespace

import numpy as np

from adaptive_decode import SHAPES
from cold_decode import role
from compare_extents import quantiles
from probe_pd import PAGE, delta, require
from replay_gc import ReplayGC, coincidence, policy
from row_tails import access_summary, amortization, check_event_mode, check_events, slow_windows, tail, validate_trace
from shared_decode import C4_STRIDES, check_step, marker, payload, prepare, retire, run_config

ARMS = ("grouped", "native_rows", "indexed")
PAIRS = {"grouped": ("grouped", "native_rows"), "indexed": ("native_rows", "indexed")}
TABLES = ("local", "compact")
PATTERNS = ("scatter", "contiguous", "hot", "mixed")
SOURCE = (64, PAGE, [(0, 576, 576), (36864, 8, 8)])
LAYOUTS = {
    "c4": SOURCE,
    **{key: (64, 64 * s, [(0, s, 576), (576, s, 8)]) for key, s in C4_STRIDES.items()},
}
DESTINATION = (1, 584, [(0, 576, 576), (576, 8, 8)])
TIMINGS = ("wall_ns", "cpu_ns", "plan_ns", "acquire_ns", "release_ns", "release_cpu_ns",
           "wall_plus_release_ns", "cpu_plus_release_ns")


WRITE = ("owner", "repack", "put_extent", "assemble", "publish", "owner_close")
HANDOFF = ("claim", "adopt", "prebind", "ack", "finish")


def interleave(source, stride=584):
    rows = np.empty((len(source), 64, stride), np.uint8)
    if stride > 584:
        rows[:, :, 584:] = 0
    rows[:, :, :576] = source[:, :36864].reshape(-1, 64, 576)
    rows[:, :, 576:584] = source[:, 36864:37376].reshape(-1, 64, 8)
    return rows.reshape(len(source), -1)


class Lifecycle:
    def __init__(self):
        self.calls = Counter()
        self.times = Counter()
        self.input = hashlib.sha256()

    def call(self, stage, func, *args, **kwargs):
        start_cpu, start = cpu(), now()
        result = func(*args, **kwargs)
        wall, spent = now() - start, cpu() - start_cpu
        self.calls[stage] += 1
        self.times[stage + "_ns"] += wall
        self.times[stage + "_cpu_ns"] += spent
        return result

    def extent(self, rank, start, layout):
        raw = b"".join(payload(rank, i) for i in range(start, start + 64))
        self.input.update(raw)
        source = np.frombuffer(raw, np.uint8).reshape(64, PAGE)
        return self.call("repack", interleave, source, C4_STRIDES[layout]) if layout in C4_STRIDES else source

    def summary(self, args):
        pages = args.requests * args.pages
        data = dict(input_sha256=self.input.hexdigest(), requests=args.requests, pages=pages,
                    source_bytes=pages * PAGE, stored_bytes=pages * LAYOUTS[args.layout][1], calls=dict(self.calls))
        for suffix in ("_ns", "_cpu_ns"):
            for stage in (*WRITE, *HANDOFF, "retire"):
                data[stage + suffix] = self.times[stage + suffix]
            for group, stages in (("write", WRITE), ("handoff", HANDOFF)):
                data[group + suffix] = sum(data[k + suffix] for k in stages)
        return data


@lru_cache(maxsize=1)
def canonical_digest():
    digest = hashlib.sha256()
    for slot in range(4):
        for page in range(128):
            digest.update(payload(slot, page))
    return digest.hexdigest()


def check_lifecycle(info):
    if "pattern" not in info and "lifecycle" not in info:
        return
    check_admission(info, info["lifecycle"])
    require(info["lifecycle"]["input_sha256"] == canonical_digest(), "wrong four-request source payload")


def check_admission(info, data):
    n, pages = info["requests"], info["requests"] * info["pages"]
    calls = dict.fromkeys((*WRITE, *HANDOFF), n)
    calls.update(put_extent=pages // 64, assemble=pages // 64, retire=1)
    if info["layout"] in C4_STRIDES:
        calls["repack"] = pages // 64
    else:
        del calls["repack"]
    require(data["requests"] == n and data["pages"] == pages and data["source_bytes"] == pages * PAGE
            and data["stored_bytes"] == pages * info["page_bytes"] and calls == data["calls"]
            and len(bytes.fromhex(data["input_sha256"])) == 32, "incomplete write or P/D transfer")
    for suffix in ("_ns", "_cpu_ns"):
        for stage in (*WRITE, *HANDOFF, "retire"):
            value = data[stage + suffix]
            require(value >= 0 and (stage in calls or value == 0)
                    and (suffix == "_cpu_ns" or stage not in calls or value > 0), "invalid stage timing")
        for group, stages in (("write", WRITE), ("handoff", HANDOFF)):
            require(data[group + suffix] == sum(data[s + suffix] for s in stages), "lifecycle timing mismatch")


def trace(pages, requests, misses, step, pattern="scatter"):
    require(pattern in PATTERNS, "invalid replay pattern")
    cycle = step // len(SHAPES)
    rows = np.empty((requests * misses, 3), dtype=np.int64)
    expected = []
    for slot in range(requests):
        for i in range(misses):
            page = (step * 17 + i * 67) % pages
            row = (step + slot + i * 13) % 64
            if pattern != "scatter":
                start = (step * 337 + slot * 1019) % (pages * 64 - misses + 1)
                hot = (slot * 61 + ((i * 5 + cycle) % max(1, misses // 4)) * 257) % (pages * 64)
                if pattern == "contiguous":
                    page, row = divmod(start + i, 64)
                elif pattern == "hot" or cycle % 4 == 0 or i < misses // 2:
                    page, row = divmod(hot, 64)
                elif i < 3 * misses // 4:
                    page, row = divmod(start + i, 64)
            dst = slot * misses + i
            rows[dst] = (slot, page * 64 + row, dst)
            expected.append(marker(slot, page, row) * 72 + marker(slot, page, row + 64))
    return rows, b"".join(expected)


def access_spec(rows, layout):
    height, size, segments = LAYOUTS[layout]
    distinct = {(s, pos) for s, pos, _ in rows.tolist()}
    pages, keys, parts = set(), set(), []
    for slot, logical in distinct:
        page, r = divmod(logical, height)
        parent, offset = divmod(page, 64)
        pages.add((slot, page))
        keys.add((slot, parent))
        for base, stride, length in segments:
            start = offset * size + base + stride * r
            parts.append((slot, parent, start, start + length))
    previous, intervals = None, 0
    for slot, parent, start, end in sorted(parts):
        intervals += previous != (slot, parent, start)
        previous = slot, parent, end
    return dict(requested_rows=len(rows), unique_rows=len(distinct), unique_pages=len(pages), parent_keys=len(keys),
                intervals=intervals, unique_bytes=len(distinct) * 584,
                plane_eligible=layout == "interleaved" and intervals == len(distinct))


def check_binding(info, samples):
    if "pattern" not in info:
        require(all("access" not in s and "row_input_sha256" not in s for s in samples), "missing trace mode")
        return
    require(info["pattern"] in PATTERNS and info["pages"] == 128 and info["requests"] == 4
            and info["warmup"] == 2 * len(SHAPES), "invalid replay geometry")
    inputs, outputs = hashlib.sha256(), hashlib.sha256()
    for i, sample in enumerate(samples):
        n, count = SHAPES[i % len(SHAPES)]
        rows, expected = trace(info["pages"], n, count, i + info["warmup"], info["pattern"])
        require(sample.get("row_input_sha256") == hashlib.sha256(rows).hexdigest()
                and sample.get("access") == access_spec(rows, info["layout"]), "step differs from replay trace")
        inputs.update(rows)
        outputs.update(expected)
    require((info["inputs"], info["digest"]) == (inputs.hexdigest(), outputs.hexdigest()),
            "logical input or output digest differs from replay trace")


def materialize(sources, pages, table):
    require(table in TABLES, "invalid page table mode")
    if table == "compact":
        return sources, dict(materialize_ns=0, materialize_cpu_ns=0, materialized_pages=0,
                             materialized_shallow_bytes=0)
    started_cpu, started = cpu(), now()
    local = [(scope, tuple(refs[role(i)] for i in range(pages)), ticket) for scope, refs, ticket in sources]
    elapsed, spent = now() - started, cpu() - started_cpu
    shallow = sum(getsizeof(refs) + sum(map(getsizeof, refs)) for _, refs, _ in local)
    return local, dict(materialize_ns=elapsed, materialize_cpu_ns=spent, materialized_pages=len(local) * pages,
                       materialized_shallow_bytes=shallow)


@contextmanager
def row_indexes(d, arm, sources):
    stats = dict(indexed_pages=0, index_slots=0, index_chunk_bytes=0, index_build_ns=0, index_build_cpu_ns=0,
                 index_clear_ns=0, index_clear_cpu_ns=0)
    if arm != "indexed":
        yield None, stats
        return
    require(callable(getattr(d, "new_row_index", None)) and callable(getattr(d, "acquire_indexed_rows", None)),
            "updated B089 row index bindings required")
    slots = {}
    started_cpu, started = cpu(), now()
    try:
        full = (1 << SOURCE[0]) - 1
        for slot, (owner, refs, _) in enumerate(sources):
            require(isinstance(refs, tuple) and refs, "indexed reads require local page tables")
            index = slots[slot] = d.new_row_index(SOURCE[0])
            for page, ref in enumerate(refs):
                require(index.set(page, owner, ref, full) is True, "index rejected a committed page")
            if callable(getattr(index, "flush", None)):
                index.flush()
            stats["indexed_pages"] += len(refs)
        stats.update(index_slots=len(slots), index_build_ns=now() - started, index_build_cpu_ns=cpu() - started_cpu)
        stats["index_chunk_bytes"] = sum(index.storage_bytes for index in slots.values())
        require(stats["index_chunk_bytes"] > 0, "empty index storage")
        yield [slots], stats
    finally:
        started_cpu, started = cpu(), now()
        for index in slots.values():
            index.clear()
        slots.clear()
        stats.update(index_clear_ns=now() - started, index_clear_cpu_ns=cpu() - started_cpu)


def grouped_plan(sources, rows, local, layout="c4"):
    plan = [None] * len(rows)
    for slot, logical, dst in rows.tolist():
        scope, table, _ = sources[slot]
        page, row = divmod(logical, 64)
        ranges = ((row * 576, 576), (36864 + row * 8, 8)) if layout == "c4" else ((row * C4_STRIDES[layout], 584),)
        plan[dst] = (scope, table[page if local else role(page)], ranges)
    return plan


def grouped_pages(sources, rows, local, layout):
    pages = {}
    for slot, pos, dst in rows.tolist():
        page, row = divmod(pos, 64)
        pages.setdefault((slot, page), {}).setdefault(row, []).append(dst)
    plan, copies = [], []
    for index, ((slot, page), requested) in enumerate(pages.items()):
        scope, table, _ = sources[slot]
        pieces = sorted((base + r * stride, length, r, shift)
                        for r in requested for (base, stride, length), shift in zip(LAYOUTS[layout][2], (0, 576)))
        plan.append((scope, table[page if local else role(page)], tuple((offset, length) for offset, length, *_ in pieces)))
        source = 0
        for _, length, r, shift in pieces:
            copies.extend((index, source, d * 584 + shift, length) for d in requested[r])
            source += length
    return plan, copies


def packed_bytes(lease, size, unique_size=None, *, extra=()):
    unique_size = size if unique_size is None else unique_size
    holes = iter(extra)
    hole = next(holes, None)
    if hole is None:
        require(len(lease.view) == unique_size, "unexpected compact payload size")
    spans = np.frombuffer(lease.spans, np.int64).reshape(-1, 3).tolist()
    selected = 0
    for column, expected in enumerate((len(lease.view), size)):
        end = 0
        previous = None
        for span in sorted(spans, key=lambda s: s[column]):
            if column == 0 and unique_size < size and previous == (span[0], span[2]):
                continue
            if column == 0:
                while hole is not None and hole[0] == end:
                    block = hole[1]
                    require(0 < end < end + len(block) < expected and lease.view[end:end + len(block)] == block,
                            "unexpected gap row or location")
                    end += len(block)
                    hole = next(holes, None)
                selected += span[2]
            require(span[column] == end and 0 < span[2] <= expected - end, "invalid source or destination span")
            end += span[2]
            previous = span[0], span[2]
        require(end == expected, "incomplete source or destination coverage")
    require(selected == unique_size and hole is None, "unexpected gap coverage")
    result = bytearray(size)
    for src, dst, length in spans:
        result[dst:dst + length] = lease.view[src:src + length]
    return result


def measure(d, arm, sources, rows, local, indexes=None, observer=None, layout="c4", access=None):
    source = LAYOUTS[layout]
    n = len(rows)
    leases = ()
    try:
        start_cpu, start = cpu(), now()
        if arm == "grouped":
            if access is None:
                plan, copies = grouped_plan(sources, rows, local, layout), None
            else:
                plan, copies = grouped_pages(sources, rows, local, layout)
            ready = now()
            leases, _ = d.acquire_scoped_sparse_reads(plan)
        elif arm == "indexed":
            ready = start
            lease = d.acquire_indexed_rows(rows, indexes, source, DESTINATION, [584 * n], n)
            require(lease is not None, "indexed row plan declined before transport")
            leases = (lease,)
        else:
            selection = d.select_native_rows(rows, 64, n)
            pages = [(sources[slot][0], sources[slot][1][page if local else role(page)])
                     for slot, page, *_ in selection.pages]
            ready = now()
            lease = d.acquire_native_rows(selection, pages, source, DESTINATION, [584 * n])
            require(lease is not None, "native row plan declined before transport")
            leases = (lease,)
        stop, spent = now(), cpu() - start_cpu
        if arm == "grouped":
            require(len(leases) == len(plan), "missing grouped lease")
            if copies is None:
                raw = b"".join(bytes(lease.view) for lease in leases)
            else:
                require(sum(len(l.view) for l in leases) == access["unique_bytes"], "wrong grouped payload size")
                raw = bytearray(n * 584)
                for index, src, dst, length in copies:
                    raw[dst:dst + length] = leases[index].view[src:src + length]
        else:
            raw = packed_bytes(leases[0], 584 * n, access["unique_bytes"] if access else None)
    finally:
        releasing_cpu, releasing = cpu(), now()
        for lease in leases:
            lease.release()
        released, released_cpu = now() - releasing, cpu() - releasing_cpu
    sample = dict(wall_ns=stop - start, cpu_ns=spent, plan_ns=ready - start, acquire_ns=stop - ready,
                  release_ns=released, release_cpu_ns=released_cpu, wall_plus_release_ns=stop - start + released,
                  cpu_plus_release_ns=spent + released_cpu)
    if observer is not None:
        observer.record(sample, start, ready, stop, releasing, releasing + released)
    return sample, raw


def check_sdk(arm, mode, requests, misses, sdk, ranges_per_row=2, access=None):
    count = requests * misses
    pages = access["unique_pages"] if access else count
    size = access["unique_bytes"] if access else count * 584
    intervals = access["intervals"] if access else count * ranges_per_row
    indexed = arm == "indexed"
    packed = arm != "grouped"
    require(sdk.get("read_native_group_calls", 0) == int(not packed)
            and sdk.get("read_native_row_batches", 0) == int(packed)
            and sdk.get("read_index_batches", 0) == int(indexed), "grouped, row or indexed path fell back")
    if indexed:
        require(sdk.get("read_index_pages") == pages and sdk.get("read_index_bytes") == size
                and sdk.get("read_index_intervals") == intervals and sdk.get("read_index_misses") == count
                and sdk.get("read_index_scopes") == requests
                and 0 < sdk.get("read_index_keys", 0) <= 2 * requests, "wrong indexed plan")
    elif packed:
        require(sdk.get("read_native_row_pages") == pages and sdk.get("read_native_row_bytes") == size
                and sdk.get("read_native_row_intervals") == intervals, "wrong compact plan")
    else:
        require(sdk.get("read_native_group_ranges") == intervals, "wrong grouped plan")
    if access:
        keys = "read_index_keys" if indexed else ("read_native_row_keys" if packed else "read_native_group_keys")
        require(sdk.get(keys) == access["parent_keys"] and sdk.get(f"read_native_{mode}_bytes") == size
                and sdk.get(f"read_native_{mode}_ranges") == intervals, "wrong parent or transport coverage")
    require(sdk.get(f"read_native_{mode}_calls") == 1 and sdk.get("read_native_ns", 0) > 0,
            "missing SDK profile or wrong initiator")


def check(args, sample):
    n, misses = SHAPES[sample["step"] % len(SHAPES)]
    require((n, misses) == (sample["requests"], sample["rows"]), "changed trace")
    require(sample["table"] == args.table, "changed table within a run")
    layout = getattr(args, "layout", "c4")
    require(layout in LAYOUTS and sample.get("layout", "c4") == layout
            and getattr(args, "page_bytes", PAGE) == LAYOUTS[layout][1], "inconsistent C4 storage layout")
    ranges_per_row = 2 if layout == "c4" else 1
    sdk, native = sample["sdk"], sample["native"]
    access = sample.get("access")
    intervals = access["intervals"] if access else ranges_per_row * n * misses
    if access:
        require(sample["bytes"] == n * misses * 584 and access["requested_rows"] == n * misses
                and native.get("bytes") == access["unique_bytes"] and native.get("intervals") == intervals,
                "wrong physical or logical row coverage")
        require(sample["calls"] == native.get("batches") == 1 and native.get("wrs", 0) > 0
                and native["wrs"] == native.get("completed") and 0 < native.get("posts", 0) <= native["wrs"]
                and native["wrs"] <= native["posts"] * sample["chain"], "incomplete READ or impossible chain")
        require(not native.get("binds") and not native.get("refreshes")
                and native.get("rpc_calls", 0) == int(args.mode == "worker"), "unexpected RPC or rebind")
    else:
        check_step(SimpleNamespace(mode=args.mode, schedule="batch", requests=n, rows=misses, limit=1),
                   sample, native, ranges_per_row=ranges_per_row)
    check_sdk(args.arm, args.mode, n, misses, sdk, ranges_per_row, access)
    if getattr(args, "check_compact_plan", False):
        expected = int(args.compact_plan and args.arm != "grouped")
        require(native.get("compact_plan_batches", 0) == expected
                and native.get("compact_plan_ranges", 0) == intervals * expected
                and bool(native.get("compact_plan_keys", 0)) == bool(expected)
                and (not access or native.get("compact_plan_keys", 0) == access["parent_keys"] * expected),
                "compact plan counters differ from requested mode")
    planes = getattr(args, "planes", False)
    if planes:
        require(layout == "interleaved" and args.arm != "grouped" and args.compact_plan and args.dst_sge == 2,
                "two-plane destination requires interleaved compact row READ and DST_SGE=2")
    planes = planes and (not access or access["plane_eligible"])
    require(native.get("c4_plane_batches", 0) == int(planes), "unexpected C4 destination plan")
    if layout in C4_STRIDES:
        require(native.get("dst_sges") == native["wrs"] * (2 if planes else 1),
                "unexpected interleaved destination SGE count")
    depth, chain = getattr(args, "depth", 4), getattr(args, "chain", 16)
    require(1 <= depth <= 64 and 1 <= chain <= 128 and sample["cap"] == depth and sample["chain"] == chain
            and not native.get("auto_batches") and 0 < sample["peak_chains"] <= depth * sample["peak_rails"],
            "wrong READ depth or chain, check issuer startup environment")
    if hasattr(args, "issuer_trace"):
        if hasattr(args, "pattern"):
            check_event_mode(native, args.events, args.mode)
        validate_trace(native, args.issuer_trace, True)
        if args.issuer_trace and hasattr(args, "events"):
            check_events(native, args.events, args.metrics, large=(n, misses) == (4, 64) and chain > 1)
    require(native.get("profile_batches", 0) == int(args.profile), "wrong DS_NATIVE_READ_PROFILE")
    if args.profile:
        route = "client_proxy_rpc_ns" if args.mode == "worker" else "client_direct_execute_ns"
        stages = ("build", "admit", "capacity", "proxy_rpc", "proxy_map",
                  "direct_lookup", "direct_alloc", "direct_execute", "finish")
        total = sum(native.get(f"client_{stage}_ns", 0) for stage in stages)
        require(0 < native.get(route, 0) <= total == native.get("client_total_ns"), "missing SDK route timings")
    require(sample["wall_ns"] == sample["plan_ns"] + sample["acquire_ns"]
            and sample["wall_plus_release_ns"] == sample["wall_ns"] + sample["release_ns"]
            and sample["cpu_plus_release_ns"] == sample["cpu_ns"] + sample["release_cpu_ns"], "timing mismatch")


def run(p, d, args, journal):
    require(callable(getattr(d, "supports_native_rows", None)) and d.supports_native_rows(),
            "native rows unavailable in this B089 wheel or configuration")
    opened_ns = now()
    config = policy()
    observer = None
    lifecycle = Lifecycle()
    sources = prepare(p, d, args, journal, layout=args.layout, recorder=lifecycle)
    require(d.native_read_stats()["held_keys"] == args.requests * args.pages // 64, "incomplete admission")
    tables, admission = materialize(sources, args.pages, args.table)
    admitted = d.native_read_stats()
    with row_indexes(d, args.arm, tables) as (indexes, setup):
        built = delta(admitted, d.native_read_stats())
        require(not any(built.get(k) for k in ("bytes", "binds", "batches", "wrs", "rpc_calls", "held_keys")),
                "index installation changed grants or transferred data")
        inputs, payloads, raw = hashlib.sha256(), hashlib.sha256(), hashlib.sha256()
        enough_posts = False
        with args.output.with_suffix(".jsonl").open("xb") as dst, ExitStack() as sampling:
            for step in range(-args.warmup, args.steps):
                if step == 0 and (config["trace"] or config["override"]):
                    probe = sampling.enter_context(ReplayGC(config, ("plan", "acquire", None, "release")))
                    if config["trace"]:
                        observer = probe
                n, misses = SHAPES[step % len(SHAPES)]
                rows, expected = trace(args.pages, n, misses, step + args.warmup, args.pattern)
                access = access_spec(rows, args.layout)
                before, snapshot = d.native_read_stats(), d.profile_snapshot()
                sample, actual = measure(d, args.arm, tables, rows, args.table == "local", indexes, observer, args.layout,
                                         access if args.pattern != "scatter" else None)
                end = d.native_read_stats()
                sdk, native = delta(snapshot, d.profile_snapshot()), delta(before, end)
                require(expected == actual and not d.window_used, "wrong C4 bytes, order or outstanding lease")
                require(end["peak_inflight"] == end["concurrency_limit"] == 1 and not end["inflight"],
                        "unexpected host concurrency")
                sample.update(step=step, requests=n, rows=misses, table=args.table, bytes=len(actual),
                              layout=args.layout, access=access, row_input_sha256=hashlib.sha256(rows).hexdigest(),
                              calls=sdk.get("read_native_calls", 0),
                              cap=end.get("pipeline_cap"), chain=end.get("chain_limit"), peak_chains=end["peak_chains"],
                              peak_rails=end["rails"], sdk={k: v for k, v in sdk.items() if v},
                              native={k: v for k, v in native.items() if v or k in ("rpc_calls", "binds")})
                check(args, sample)
                enough_posts |= native["posts"] > end["rails"]
                if step >= 0:
                    inputs.update(rows.tobytes())
                    payloads.update(actual)
                    line = (json.dumps(sample, separators=(",", ":")) + "\n").encode()
                    dst.write(line)
                    raw.update(line)
    lifecycle.call("retire", retire, p, d, sources)
    if args.depth > 1 and (args.pattern == "scatter" or enough_posts):
        require(end["peak_chains"] > end["rails"], "no evidence for multiple chains per rail")
    return dict(status="pass", arm=args.arm, mode=args.mode, profile=args.profile, pages=args.pages,
                opened_ns=opened_ns, retired_ns=now(), closed_stats=d.native_read_stats(), window_used=d.window_used,
                pattern=args.pattern, lifecycle=lifecycle.summary(args), multiple_chains_possible=enough_posts,
                layout=args.layout, page_bytes=LAYOUTS[args.layout][1], chain=args.chain, depth=args.depth,
                issuer_trace=args.issuer_trace, planes=args.planes, dst_sge=args.dst_sge,
                events=args.events, metrics=args.metrics,
                gc_policy=config, gc_summary=observer.summary() if observer else None,
                compact_plan=args.compact_plan, check_compact_plan=args.check_compact_plan,
                warmup=args.warmup, steps=args.steps, inputs=inputs.hexdigest(), digest=payloads.hexdigest(),
                raw_sha256=raw.hexdigest(), requests=args.requests, table=args.table, **admission, **setup)


def counters(group, key):
    names = sorted({name for sample in group for name in sample[key]})
    series = {k: [s[key].get(k, 0) for s in group] for k in names}
    return dict(total={k: sum(v) for k, v in series.items()},
                ns={k: quantiles(v) for k, v in series.items() if k.endswith("_ns")})


def check_pair(reference, candidate):
    require(reference["table"] == candidate["table"], "different page table modes")
    require(reference.get("gc_policy") == candidate.get("gc_policy"), "different GC settings")
    require(all(candidate.get(k) == reference.get(k) for k in ("compact_plan", "check_compact_plan")),
            "different compact plan settings")
    keys = ("layout", "page_bytes", "chain", "depth", "issuer_trace", "planes", "dst_sge", "events", "metrics", "pattern")
    require(all(candidate.get(k) == reference.get(k) for k in keys),
            "different storage layout or issuer policy")
    require(all(candidate[k] == reference[k]
                for k in ("mode", "profile", "steps", "warmup", "requests", "pages", "inputs", "digest")),
            "unpaired run")
    require(candidate.get("lifecycle", {}).get("input_sha256") == reference.get("lifecycle", {}).get("input_sha256"),
            "unpaired canonical C4 prefill")


def compare(directory, pair="grouped"):
    records, samples = {}, {}
    baseline, candidate = PAIRS[pair]
    for arm in (baseline, candidate):
        info = json.loads((directory / f"{arm}.json").read_text())
        raw = (directory / f"{arm}.jsonl").read_bytes()
        group = [json.loads(line) for line in raw.splitlines()]
        require(info["status"] == "pass" and info["arm"] == arm and info["steps"] == len(group)
                and len(group) >= len(SHAPES) and len(group) % len(SHAPES) == 0
                and info["raw_sha256"] == hashlib.sha256(raw).hexdigest(), "incomplete or altered run")
        args = SimpleNamespace(**info)
        check_lifecycle(info)
        check_binding(info, group)
        expected = args.pages * args.requests if args.table == "local" else 0
        require(args.table in TABLES and args.materialized_pages == expected
                and (args.materialize_ns > 0) == (expected > 0)
                and (args.materialized_shallow_bytes > 0) == (expected > 0), "invalid materialization record")
        if arm == "indexed":
            require(args.table == "local" and args.index_slots == args.requests
                    and args.indexed_pages == expected and args.index_chunk_bytes > 0
                    and args.index_build_ns > 0 and args.index_clear_ns > 0,
                    "invalid index lifetime")
        traced = info.get("gc_policy", {}).get("trace", False)
        require(traced == bool(info.get("gc_summary")), "missing GC summary")
        if traced:
            require(info["gc_summary"]["steps"] == len(group), "partial GC coverage")
        for step, sample in enumerate(group):
            require(step == sample["step"], "missing sample")
            require(traced == ("gc" in sample), "inconsistent per-step GC coverage")
            check(args, sample)
        records[arm], samples[arm] = info, group
    reference = records[baseline]
    check_pair(reference, records[candidate])
    delta_key = "paired_indexed_minus_native_ns" if pair == "indexed" else "paired_native_minus_grouped_ns"
    result = {}
    for index, (n, rows) in enumerate(SHAPES):
        by_arm = {a: group[index::len(SHAPES)] for a, group in samples.items()}
        entry = {}
        for arm, group in by_arm.items():
            timings = {k: dict(quantiles([s[k] for s in group]), total=sum(s[k] for s in group)) for k in TIMINGS}
            entry[arm] = dict(n=len(group), **timings, sdk=counters(group, "sdk"), native=counters(group, "native"))
            if "access" in group[0]:
                entry[arm]["access"] = access_summary(group, records[arm]["planes"])
            entry[arm]["tail"] = tail(group, by_arm[candidate if arm == baseline else baseline])
            if "gc" in group[0]:
                entry[arm]["gc_coincidence"] = coincidence(group, "wall_ns")
        pairs = list(zip(by_arm[candidate], by_arm[baseline], strict=True))
        entry[delta_key] = {k: quantiles([a[k] - b[k] for a, b in pairs]) for k in TIMINGS}
        result[f"{n}x{rows}"] = entry
    for arm, info in records.items():
        active = sum(s["wall_plus_release_ns"] for s in samples[arm])
        info["slow_windows"] = slow_windows(samples[arm], SHAPES)
        info["read_release_sum_ns"] = active
        info["with_setup_sum_ns"] = (active + info["materialize_ns"] + info.get("index_build_ns", 0)
                                     + info.get("index_clear_ns", 0))
    return dict(table=reference["table"], baseline=baseline, candidate=candidate, delta_key=delta_key,
                amortization=amortization(records, samples, baseline, candidate),
                full_512=reference["steps"] == 512 * len(SHAPES), runs=records, by_shape=result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    pair = sub.add_parser("compare")
    pair.add_argument("directory", type=Path)
    pair.add_argument("--pair", choices=PAIRS, default="grouped")
    pair.add_argument("--require-512", action="store_true")
    one = sub.add_parser("run")
    one.add_argument("--arm", choices=ARMS, required=True)
    one.add_argument("--mode", choices=("worker", "client"), required=True)
    one.add_argument("--trusted-client", action="store_true")
    one.add_argument("--cycles", type=int, required=True)
    one.add_argument("--config", type=Path, required=True)
    one.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "compare":
        report = compare(args.directory, args.pair)
        require(not args.require_512 or report["full_512"], "expected 512 samples per shape")
        print(json.dumps(report, separators=(",", ":")))
        return
    require((args.mode == "client") == args.trusted_client, "wrong trust mode")
    require(1 <= args.cycles <= 512 and args.output.name == f"{args.arm}.json", "invalid cycles or filename")
    require(not args.output.with_suffix(".jsonl").exists(), "use a fresh output directory")
    require(os.getenv("HISPARSE_NATIVE_READ_SHARD_BYTES", "0") == "0"
            and os.getenv("DS_NATIVE_READ_PROFILE", "0") in ("0", "1"), "wrong sharding or profile mode")
    compact = os.getenv("DS_NATIVE_READ_COMPACT_PLAN", "1")
    verify_compact = os.getenv("HISPARSE_CHECK_COMPACT_PLAN", "0")
    require(compact in ("0", "1") and verify_compact in ("0", "1"), "expected 0 or 1 for compact plan settings")
    args.compact_plan = compact == "1"
    args.check_compact_plan = verify_compact == "1"
    args.layout = os.getenv("HISPARSE_ROWS_LAYOUT", "c4")
    args.pattern = os.getenv("HISPARSE_ROWS_PATTERN", "scatter")
    require(args.pattern in PATTERNS, "invalid HISPARSE_ROWS_PATTERN")
    args.depth = int(os.getenv("DS_NATIVE_READ_PIPELINE", "4"))
    args.chain = int(os.getenv("DS_NATIVE_READ_CHAIN", "32"))
    issuer = os.getenv("DS_NATIVE_READ_TRACE", "0")
    require(args.layout in LAYOUTS and 1 <= args.depth <= 64 and 1 <= args.chain <= 128 and issuer in ("0", "1"),
            "invalid HISPARSE_ROWS_LAYOUT, DS_NATIVE_READ_PIPELINE, CHAIN or TRACE")
    args.issuer_trace = issuer == "1"
    args.page_bytes = LAYOUTS[args.layout][1]
    args.events = int(os.getenv("DS_NATIVE_READ_EVENTS", "0"))
    args.metrics = int(os.getenv("DS_NATIVE_READ_WR_METRICS", "1"))
    require(args.events in (0, 1, 2, 3) and args.metrics in (0, 1), "invalid native READ events or WR metrics")
    planes = os.getenv("DS_NATIVE_READ_C4_PLANES", "0")
    args.dst_sge = int(os.getenv("DS_NATIVE_READ_DST_SGE", "1"))
    require(planes in ("0", "1") and args.dst_sge in (1, 2), "invalid C4_PLANES or DST_SGE")
    args.planes = planes == "1"
    if args.planes:
        require(args.layout == "interleaved" and args.compact_plan and args.arm != "grouped" and args.dst_sge == 2,
                "use interleaved compact rows and DST_SGE=2 with C4_PLANES=1")
    args.table = os.getenv("HISPARSE_ROWS_TABLE", "local")
    require(args.table in TABLES, "HISPARSE_ROWS_TABLE must be local or compact")
    require(args.arm != "indexed" or args.table == "local", "indexed requires HISPARSE_ROWS_TABLE=local")
    args.requests, args.pages = 4, 128
    args.warmup, args.steps = 2 * len(SHAPES), args.cycles * len(SHAPES)
    args.profile = os.getenv("DS_NATIVE_READ_PROFILE", "0") == "1"
    result = run_config(args, run)
    print(args.mode, args.arm, args.table, result["digest"], args.steps, result["materialize_ns"])


if __name__ == "__main__":
    main()
