"""Single D process, one 64x656 native row index, real P/D claims, no GPU or H2D."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import argparse
import bw23_windows
import csv
import json
import os
from dataclasses import asdict, dataclass
from functools import lru_cache
from hashlib import sha256
from math import ceil
from pathlib import Path
from time import perf_counter_ns as now, time_ns
from time import process_time_ns as cpu
from uuid import uuid4

import numpy as np
from hisparse_onload import open_store

from bw20_runtime_backend import history
from bw20_sources import remote_claim
from indexed_bandwidth import check_issuer
from probe_pd import delta, require
from shared_decode import retire, scalar_json

BATCHES = (1, 4, 16, 64, 128, 256)
WIDTH = 656
LAYOUT = (64, WIDTH * 64, ((0, WIDTH, WIDTH),))
WARMUP = 4
POLICY = (
    "COMPACT_PLAN",
    "DENSE_PLAN",
    "FAST_ROWS",
    "PHYSICAL_INDEX",
    "LINEAR_PLAN",
    "PLAN_THREADS",
    "ROW_MASK",
    "CONCURRENCY",
    "BOUND_PLAN",
    "FUSED_PLAN",
    "CHAIN",
    "PIPELINE",
    "STRIPE_BYTES",
    "WR_BUDGET",
    "JFS_DEPTH",
    "EVENTS",
    "JETTIES",
    "SUBMITTERS",
    "RAIL_PARALLEL",
    "SQ_PIPELINE",
    "JFC_SHARDS",
    "GROUP_WAIT",
    "CHAIN_ROUTES",
    "BATCH_PIN",
    "BATCH_PIN_MIN",
    "GROUP_BLOCK",
    "CQ_FOLD",
    "REAP_BURST",
    "PROFILE",
    "TRACE",
    "PLAN_TRACE",
    "SQ_RING",
    "CREDIT_SHARDS",
    "SQ_MIN_PIECES",
    "SQ_WR_LIMIT",
    "SERIAL_MAX_PIECES",
    "PIPELINE_SPIN_US",
    "WAIT_SPIN_US",
    "LAZY_WAKE",
    "WR_TEMPLATE",
    "ALIGN_ROWS",
    "WR_METRICS",
    "ROW_SORT",
    "CQE_RUNS",
    "POST_BURST",
    "SPAN_VIEW",
    "ASYNC_THREADS",
    "COMPACT_CHUNKS",
    "BATCH_SCOPE",
    "SHARED_SNAPSHOT",
)


@dataclass(frozen=True)
class Shape:
    batch: int
    context: int
    seed: int
    windows: int
    chunk: int

    @property
    def rows(self):
        return self.batch * 64

    @property
    def keys(self):
        return self.batch * self.context // 4096

    @property
    def slices(self):
        return [min(self.chunk, self.rows - i) for i in range(0, self.rows, self.chunk)]

    def plan(self, cfg, budget_mib, keys):
        require(
            self.batch in BATCHES
            and self.context in (16384, 131072)
            and 0 <= self.seed < 2**32
            and 128 <= self.windows <= 1024
            and 64 <= self.chunk <= 8192
            and not self.chunk % 64,
            "invalid linear workload",
        )
        require(self.keys <= keys, "increase DS_NATIVE_READ_WINDOW_KEYS after sourcing the endpoint profile")
        require(
            cfg["window_bytes"] >= WIDTH * max(4096, max(self.slices)),
            "increase window_bytes for linear READ",
        )
        payload = self.batch * self.context * WIDTH
        floor = payload + 2 * cfg["window_bytes"] + 3 * WIDTH * max(self.slices)
        require(floor <= budget_mib << 20, "combined budget below payload and scratch floor")
        return dict(
            **asdict(self),
            rows=self.rows,
            width=WIDTH,
            keys=self.keys,
            history_B=payload,
            combined_floor_B=floor,
            indexed_calls=len(self.slices),
            bytes_per_window=WIDTH * self.rows,
        )


def window(shape, step):
    # Reserve the null block and two private tail blocks per request as in the Runtime.
    dst = np.arange(shape.rows, dtype=np.int64)
    rank, i = np.divmod(dst, 64)
    page = (shape.seed + step * 17 + rank * 31 + i * 67) % (shape.context // 64)
    pos = page * 64 + (shape.seed + step + rank + i * 13) % 64
    src = 64 + rank * (shape.context + 128) + pos
    pairs = np.column_stack((src, dst + 64)).astype(np.int32)
    return pairs, ((rank << 22) | pos).astype(np.uint32)


def window_signatures(shape):
    """Fingerprint complete ordered windows, independently of duration and filenames."""
    digest = sha256()
    signatures = set()
    for step in range(shape.windows):
        pairs, _ = window(shape, step)
        digest.update(pairs)
        signatures.add(sha256(pairs).digest())
    return digest.hexdigest(), signatures


def verify(lease, pairs, tags, *, expected_pages=None):
    n = len(tags)
    spans = np.frombuffer(lease.spans, dtype=np.int64).reshape(-1, 3)
    require(
        lease.indexed_pages == (n if expected_pages is None else expected_pages) and lease.indexed_count == n
        and lease.copied == len(lease.view) == n * WIDTH
        and len(spans) == n
        and np.all(spans[:, 2] == WIDTH)
        and np.array_equal(spans[:, 1], pairs[:, 1] * WIDTH)
        and np.array_equal(np.sort(spans[:, 0]), np.arange(n) * WIDTH),
        "wrong linear READ map",
    )
    wire = np.frombuffer(lease.view, dtype=np.uint32).reshape(n, WIDTH // 4)
    expected = np.empty(n, np.uint32)
    expected[spans[:, 0] // WIDTH] = tags * np.uint32(1664525) + np.uint32(1013904223)
    pattern = np.arange(WIDTH // 4, dtype=np.uint32) * np.uint32(2654435761)
    verified = np.all((wire ^ expected[:, None]) == pattern)
    del wire
    require(verified, "wrong linear row bytes")


def executor(shape, settings):
    if settings.get("WAVE", 1) == 1 or (len(shape.slices) == 1 and settings.get("SINGLE_DIRECT")):
        return "direct"
    return "native" if len(shape.slices) > 1 and settings.get("ASYNC_THREADS", 0) else "python"


def sample(d, index, shape, pairs, tags, pool=None, workers=1, asynchronous=False, *, diag_io_only=False, timeline=None):
    native, profile = d.native_read_stats(), d.profile_snapshot()
    calls = []
    check_bytes = (lambda *_: None) if diag_io_only else verify
    capacity = shape.rows + 64
    tables = [{0: index}]
    waves = []
    if pool is not None or asynchronous:
        calls, waves = bw23_windows.waves(
            d, tables, LAYOUT, [capacity * WIDTH], capacity, pairs, tags, shape.chunk, pool, workers, check_bytes,
            native=asynchronous, timeline=timeline, refill=asynchronous and os.getenv("BW25_REFILL") == "1",
        )
    for start in range(0, 0 if waves else shape.rows, shape.chunk):
        part = pairs[start : start + shape.chunk]
        c = cpu()
        begin = now()
        lease = d.acquire_indexed_rows(part, tables, LAYOUT, LAYOUT, [capacity * WIDTH], capacity)
        end = now()
        spent = cpu() - c
        require(lease is not None, "linear READ declined")
        try:
            check_bytes(lease, part, tags[start : start + len(part)])
        finally:
            checked = now()
            release_cpu = cpu()
            lease.release()
        calls.append(
            {
                "rows": len(part),
                "ns": end - begin,
                "cpu_ns": spent,
                "verify_ns": checked - end,
                "release_ns": now() - checked,
                "release_cpu_ns": cpu() - release_cpu,
            }
        )
        if timeline is not None:
            timeline.append((begin, end, checked, checked + calls[-1]["release_ns"]))
    final = d.native_read_stats()
    require(
        not d.window_used and not final.get("inflight") and final["held_keys"] == shape.keys,
        "outstanding window or changed admission",
    )
    sdk = delta(profile, d.profile_snapshot())
    stats = delta(native, final)
    return {
        "calls": calls,
        "waves": waves,
        "native": {k: v for k, v in stats.items() if v},
        "sdk": {k: v for k, v in sdk.items() if k.startswith("read_index_")},
    }


def check_producer(stats, shape, settings):
    width = settings.get("PD_EXTENTS", 0)
    if not width:
        require(not stats.get("pd_extent_groups"), "unexpected grouped uploads")
        return
    width = min(width, min(64 << 20, settings["window_bytes"]) // (WIDTH * 4096))
    parents = shape.context // 4096
    require(width > 0 and stats.get("pd_extent_parents") == shape.keys
            and stats.get("pd_extent_groups") == shape.batch * ceil(parents / width)
            and stats.get("pd_extent_borrowed_bytes") == shape.keys * 4096 * WIDTH,
            "missing or partial frozen P/D batches")
    full = parents - int(parents % width == 1)
    expected = full * shape.batch if settings.get("PD_HASH_WORKERS", 0) > 1 and width > 1 else 0
    require(stats.get("pd_parallel_hash_parents", 0) == expected, "unexpected parallel hash activity")


def check_inline(native, settings, calls):
    width = settings.get("CALLER_SQS", 0)
    batches = native.get("caller_sq_batches", 0)
    shared = native.get("caller_sq_shared", 0)
    lanes = native.get("caller_sq_lanes", 0)
    fallback = native.get("caller_sq_fallbacks", 0)
    if width:
        require(width in (1, 2, 4) and calls > 0 and batches == calls and lanes == calls * width
                and 0 <= shared <= batches and not fallback and not native.get("issuer_team_batches", 0)
                and not native.get("issuer_team_busy", 0)
                and not native.get("issuer_team_dedicated", 0), "incomplete caller-driven SQ coverage")
    else:
        require(not any((batches, shared, lanes, fallback)), "unexpected caller-driven SQ")


def check_sample(s, shape, settings):
    n, sdk = s["native"], s["sdk"]
    k = len(shape.slices)
    check_inline(n, settings, k)
    waves = s.get("waves", [])
    workers = settings.get("WAVE", 1)
    mode = executor(shape, settings)
    asynchronous = mode == "native"
    require(sdk.get("read_index_async_calls", 0) == sdk.get("read_index_async_retired", 0)
            == (k if asynchronous else 0), "unmatched async submission or retirement")
    if asynchronous:
        require(sdk.get("read_index_fused_calls") == k
                and sdk.get("read_index_async_owner", 0) == settings.get("OWNER_RETIRE", 1) * k
                and sdk.get("read_index_async_cpu_ns") == sum(c["cpu_ns"] for c in s["calls"])
                and sdk.get("read_index_async_submit_ns", 0) > 0 and sdk.get("read_index_async_wait_ns", 0) > 0,
                "incomplete native asynchronous timings or wrong release mode")
    if mode != "direct":
        width = k if asynchronous and settings.get("REFILL") else workers
        require(len(waves) == ceil(k / width), "incomplete concurrent window ledger")
        index = 0
        for w in waves:
            jobs = w["jobs"]
            require(w.get("executor", "python") == mode and 0 < w["ns"] and w["cpu_ns"] >= 0 and w["release_ns"] > 0
                    and len(jobs) == w["count"] == min(width, k - index)
                    and all(0 <= a < b <= w["ns"] and b-a == s["calls"][index+j]["ns"]
                            for j, (a, b) in enumerate(jobs))
                    and w["peak"] <= workers and w["peak"] == max(sum(c <= a < d for c, d in jobs) for a, _ in jobs),
                    "invalid concurrent timings")
            index += w["count"]
    else:
        require(not waves, "unexpected concurrent timings")
    require(
        [v["rows"] for v in s["calls"]] == shape.slices
        and all(
            set(v) - {"release_cpu_ns"} == {"ns", "cpu_ns", "verify_ns", "release_ns", "rows"}
            and all(type(t) is int and (t > 0 or (t == 0 and (key == "release_cpu_ns" or
                    (waves and key == "release_ns")))) for key, t in v.items())
            and (not waves or not v["release_ns"])
            for v in s["calls"]
        ),
        "invalid READ sample",
    )
    require(
        n["batches"] == n["compact_plan_batches"] == sdk["read_index_batches"] == k
        and n["completed"] == n["wrs"] >= n["posts"] > 0
        and sdk["read_index_pages"] == sdk["read_index_misses"] == shape.rows
        and n["bytes"] == sdk["read_index_bytes"] == WIDTH * shape.rows
        and not any(
            n.get(key)
            for key in ("binds", "refreshes", "rpc_calls", "rpc_write_batches", "physical_index_fallbacks")
        )
        and not sdk.get("read_index_exact_retries"),
        "incomplete linear READ or synchronous control work",
    )
    rails = [n.get(f"rail_{i}_bytes", 0) for i in range(4)]
    require(
        sum(rails) == n["bytes"]
        and all(x > 0 for x in rails[: settings["rails"]])
        and not any(rails[settings["rails"] :]),
        "unproven rail usage",
    )
    require(
        n.get("physical_index_batches", 0) == settings["PHYSICAL_INDEX"] * k
        and n.get("linear_plan_batches", 0) == settings["LINEAR_PLAN"] * k,
        "wrong row plan or physical lookup",
    )
    if settings.get("FUSED_ACQUIRE") and not asynchronous:
        require(sdk.get("read_index_fused_calls") == k, "fused acquire declined")
    shards = [min(settings["PLAN_THREADS"], count // 1024) for count in shape.slices]
    active = [s for s in shards if s >= 2]
    planned, shards = n.get("parallel_plan_batches", 0), n.get("parallel_plan_shards", 0)
    if mode == "direct":
        require(planned == len(active) and shards == sum(active), "unexpected parallel planning")
    else:
        require(0 <= planned <= len(active) and 2 * planned <= shards <= sum(sorted(active, reverse=True)[:planned]),
                "invalid concurrent planner counters")
    require(
        0 < sdk["read_index_plan_ns"] + sdk["read_index_native_ns"] <= sum(c["ns"] for c in s["calls"]),
        "bad SDK timing",
    )


def run_stores(p, d, shape, journal, settings):
    started = now()
    started_cpu = cpu()
    sources = []
    for rank in range(shape.batch):
        sources.append(
            remote_claim(p, d, rank, shape.context, WIDTH, history, journal, first_remote=not rank)
        )
    require(
        d.native_read_stats()["held_keys"] == shape.keys and d.supports_indexed_pairs(),
        "incomplete admission",
    )
    admit = now()
    admit_cpu = cpu()
    producer = {k: v for k, v in p.profile_snapshot().items() if k.startswith(("pd_", "write_", "extent"))}
    index = d.new_row_index(64)
    trace = sha256()
    samples = []
    workers = settings.get("WAVE", 1)
    mode = executor(shape, settings)
    pool = ThreadPoolExecutor(workers, thread_name_prefix="hs-read") if mode == "python" else None
    placement = ExitStack()
    read_stats = getattr(index._table, "storage_stats", None)
    try:
        for rank, (reader, refs, _) in enumerate(sources):
            base = 1 + rank * (shape.context // 64 + 2)
            require(len(refs) == shape.context // 64, "incomplete history")
            if getattr(index, "batch_history", False):
                installed = index.install_history(range(base, base + len(refs)), reader, refs, [(1 << 64) - 1] * len(refs))
                require(installed, "history batch declined")
            else:
                for i, ref in enumerate(refs):
                    require(index.set(base + i, reader, ref, (1 << 64) - 1), "unindexed history page")
        built, built_cpu = now(), cpu()
        table_before = dict(read_stats()) if read_stats else {}
        size = table_before["storage_bytes"] if table_before else index.storage_bytes
        diagnostic = float(os.getenv("BW23_DIAG_SECONDS", "0"))
        require(0 <= diagnostic <= 120 and (not diagnostic or os.getenv("BW23_WINDOW_DIR")),
                "diagnostic loop requires a separate window directory")
        io_only = int(os.getenv("BW24_DIAG_IO_ONLY", "0"))
        require(io_only in (0, 1) and (not io_only or diagnostic), "IO diagnostic needs a private diagnostic window")
        timeline = [] if diagnostic else None
        if timeline is not None:
            from time import get_clock_info
            require(get_clock_info("perf_counter").implementation == get_clock_info("monotonic").implementation,
                    "trace requires a shared monotonic clock")
        replay = [window(shape, i) for i in range(min(shape.windows, 128))] if io_only else []
        for step in range(-WARMUP, shape.windows):
            if not step:
                if settings.get("CALLER_CPU", -1) >= 0:
                    from bw29_placement import placed
                    require(mode == "native", "caller affinity needs warm native lanes")
                    cpus = tuple(map(int, os.environ["DS_NATIVE_READ_ASYNC_CPUS"].split(",")))
                    require(len(cpus) == workers, "unexpected number of pinned readers")
                    placement.enter_context(placed(settings["CALLER_CPU"], cpus))
                start_marker = bw23_windows.mark()
                if diagnostic:
                    deadline = now() + diagnostic * 1e9
                    turn = 0
                    while now() < deadline:
                        x, y = replay[turn % len(replay)] if io_only else window(shape, turn)
                        probe = sample(d, index, shape, x, y, pool, workers, mode == "native", diag_io_only=io_only, timeline=timeline)
                        check_sample(probe, shape, settings)
                        turn += 1
                    if io_only:
                        bw23_windows.mark(start_marker)
                timed, timed_cpu = now(), cpu()
            pairs, tags = window(shape, step)
            result = sample(d, index, shape, pairs, tags, pool, workers, mode == "native")
            check_sample(result, shape, settings)
            if step >= 0:
                trace.update(pairs)
                samples.append(result)
        end, end_cpu = now(), cpu()
        if not io_only:
            bw23_windows.mark(start_marker)
        if timeline is not None:
            timeline_path = Path(os.environ["BW23_WINDOW_DIR"]) / "phases.private"
            with timeline_path.open("x") as f:
                json.dump(dict(pid=os.getpid(), shape=asdict(shape), io_only=io_only, turns=turn,
                               clock="CLOCK_MONOTONIC", spans=timeline), f, separators=(",", ":"))
        state = d.native_read_stats()
        table_after = dict(read_stats()) if read_stats else {}
        check_issuer(state, settings["WR_BUDGET"], settings["SUBMITTERS"], settings["RAIL_PARALLEL"], True)
        require(
            state["rails"] == settings["rails"]
            and state["chain_limit"] == settings["CHAIN"]
            and state["pipeline_cap"] == settings["PIPELINE"],
            "wrong issuer geometry",
        )
    finally:
        try:
            placement.close()
        finally:
            retiring, retiring_cpu = now(), cpu()
            if pool is not None:
                pool.shutdown()
            index.clear()
            retire(p, d, sources)
            retired, retired_cpu = now(), cpu()
    return {
        "schema": "bw20-linear-656",
        "session_peaks": {k:v for k,v in state.items() if k.startswith("peak_")},
        "diag_seconds": diagnostic,
        "diag_io_only": io_only,
        "observed": bool(os.getenv("BW23_WINDOW_DIR")),
        "shape": asdict(shape),
        "settings": settings,
        "samples": samples,
        "trace": trace.hexdigest(),
        "admit_ns": admit - started,
        "producer": producer,
        "build_ns": built - admit,
        "index_bytes": size,
        "history_batches": getattr(index, "history_batches", 0),
        "index_before": table_before,
        "index_after": table_after,
        "executor": mode,
        "profile_label": os.getenv("BW24_LABEL"),
        "series_ns": end - timed,
        "series_cpu_ns": end_cpu - timed_cpu,
        "admit_cpu_ns": admit_cpu - started_cpu,
        "build_cpu_ns": built_cpu - admit_cpu,
        "post_stats_ns": retiring - end,
        "retire_ns": retired - retiring,
        "retire_cpu_ns": retired_cpu - retiring_cpu,
        "pid": os.getpid(),
    }


def audit(data, shape):
    settings, samples = data["settings"], data["samples"]
    check_producer(data.get("producer", {}), shape, settings)
    require(data.get("history_batches", 0) == (shape.keys if settings.get("INSTALL_SLICES") else 0),
            "history batch count does not match extent count")
    require(
        data["schema"] == "bw20-linear-656"
        and data["shape"] == asdict(shape)
        and len(samples) == shape.windows
        and 1 <= settings["rails"] <= 4
        and data["pid"] > 0
        and min(data[k] for k in ("admit_ns", "build_ns", "index_bytes", "retire_ns")) > 0,
        "bad linear ledger",
    )
    trace = sha256()
    durations, full, release_cpu = [], [], []
    for step, s in enumerate(samples):
        trace.update(window(shape, step)[0])
        check_sample(s, shape, settings)
        units = s.get("waves") or s["calls"]
        durations.append(sum(c["ns"] for c in units))
        full.append(durations[-1] + sum(c["release_ns"] for c in units))
        for unit in units:
            if "release_cpu_ns" in unit:
                value = unit["release_cpu_ns"]
                require(type(value) is int and value >= 0, "invalid release CPU time")
                release_cpu.append(value)
    require(
        trace.hexdigest() == data["trace"] and data["series_ns"] >=
        sum(full) + sum(c["verify_ns"] for s in samples for c in s["calls"]),
        "invalid replay trace or clock",
    )
    units = [c for s in samples for c in (s.get("waves") or s["calls"])]
    require(len(release_cpu) in (0, len(units)), "incomplete release CPU timing")
    elapsed = sum(durations)
    cpu_ns = sum(c["cpu_ns"] for c in units)
    cpu_total = cpu_ns + sum(release_cpu) if release_cpu else None
    if "series_cpu_ns" in data:
        require(data["series_cpu_ns"] >= (cpu_total or cpu_ns), "CPU total shorter than timed sections")
    durations.sort()
    total = WIDTH * shape.rows * shape.windows

    def native(k):
        return sum(s["native"].get(k, 0) for s in samples)

    def us(k):
        return sum(s["sdk"]["read_index_" + k + "_ns"] for s in samples) / shape.windows / 1000

    return dict(
        **asdict(shape),
        width=WIDTH,
        calls_per_batch=len(shape.slices),
        useful_B=total,
        p50_us=durations[(shape.windows - 1) // 2] / 1000,
        p99_us=durations[ceil(shape.windows * 0.99) - 1] / 1000,
        call_GBps=total / elapsed,
        series_GBps=total / data["series_ns"],
        series_cpu_us=data["series_cpu_ns"] / shape.windows / 1000 if "series_cpu_ns" in data else None,
        outside_read_cpu_us=(data["series_cpu_ns"] - cpu_total) / shape.windows / 1000
        if "series_cpu_ns" in data and cpu_total is not None else None,
        plan_us=us("plan"),
        native_us=us("native"),
        cpu_us=cpu_ns / shape.windows / 1000,
        release_cpu_us=sum(release_cpu) / shape.windows / 1000 if release_cpu else None,
        read_release_cpu_us=cpu_total / shape.windows / 1000 if release_cpu else None,
        cpu_ns_per_row=cpu_total / (shape.windows * shape.rows) if release_cpu else None,
        read_release_us=sum(full) / shape.windows / 1000,
        read_release_p99_us=sorted(full)[ceil(.99 * shape.windows) - 1] / 1000,
        read_release_GBps=total / sum(full),
        executor=executor(shape, settings),
        index_bytes=data["index_bytes"],
        admit_ns=data["admit_ns"],
        build_ns=data["build_ns"],
        retire_ns=data["retire_ns"],
        admit_cpu_ns=data.get("admit_cpu_ns"),
        build_cpu_ns=data.get("build_cpu_ns"),
        retire_cpu_ns=data.get("retire_cpu_ns"),
        wr=native("wrs"),
        posts=native("posts"),
        wave=settings.get("WAVE", 1),
        max_overlap=max((w["peak"] for s in samples for w in s.get("waves", [])), default=1),
        concurrent_physical=native("physical_index_concurrent_batches"),
        identity_hits=native("physical_index_identity_hits"),
        physical_keys=native("physical_index_keys"),
        physical_hits=native("physical_index_hits"),
        linear_plans=native("linear_plan_batches"),
        parallel_batches=native("parallel_plan_batches"),
        rail_B=[native(f"rail_{r}_bytes") for r in range(settings["rails"])],
        verify_us=sum(c["verify_ns"] for s in samples for c in s["calls"]) / shape.windows / 1000,
        release_us=sum(c["release_ns"] for s in samples for c in (s.get("waves") or s["calls"])) / shape.windows / 1000,
        parallel_shards=native("parallel_plan_shards"),
        trace=data["trace"],
    )


@lru_cache(maxsize=1)
def sdk_images():
    from yr.datasystem import hisparse
    from yr.datasystem.lib import libds_client_py

    def fingerprint(module):
        digest = sha256()
        with Path(module.__file__).open("rb") as stream:
            for block in iter(lambda: stream.read(1 << 20), b""):
                digest.update(block)
        return digest.hexdigest()

    return dict(python_sdk_sha256=fingerprint(hisparse), pybind_sha256=fingerprint(libds_client_py))


def measure(cfg, path, shape, settings):
    cfg = dict(
        cfg,
        namespace="linear-" + uuid4().hex,
        extent_pages=64,
        request_index_format="compact",
        native_read_mode="client",
        native_read_trusted=True,
        native_read_prebind="all",
        native_read_prebind_bytes=0,
        native_commit_bind=False,
        profile=True,
    )
    secret = path.with_suffix(".private")
    with os.fdopen(os.open(secret, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as fp:

        def journal(kind, value):
            fp.write(json.dumps([kind, value]) + "\n")
            fp.flush()
            os.fsync(fp.fileno())

        journal("namespace", cfg["namespace"])
        p = open_store(dict(cfg, native_read_prebind="lazy"))
        d = open_store(cfg)
        from bw20_runtime import builds
        start = time_ns()
        data = run_stores(p, d, shape, journal, settings)
        data.update(builds={**builds(("DS_B089", "ONLOAD")), **sdk_images()}, start=start, stop=time_ns())
    secret.unlink()
    with path.open("x") as fp:
        json.dump(data, fp, allow_nan=False, default=scalar_json)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "run", "audit"))
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--batch", type=int, nargs="+", default=BATCHES, choices=BATCHES)
    parser.add_argument("--context", type=int, default=16384)
    parser.add_argument("--windows", type=int, default=128)
    parser.add_argument("--chunk", type=int, default=8192)
    parser.add_argument("--memory-mib", type=int, required=True)
    parser.add_argument("--seed", type=int, default=2027)
    a = parser.parse_args()
    cfg = json.loads(a.config.read_text())
    require(
        cfg["owner"] != cfg["local"]
        and cfg.get("native_read_trusted") is False
        and cfg.get("integrity_mode") == "standard"
        and not cfg.get("durable")
        and cfg.get("backend", "datasystem") == "datasystem",
        "need untrusted B089 base configuration",
    )
    shapes = [Shape(b, a.context, a.seed, a.windows, a.chunk) for b in a.batch]
    require(len(set(a.batch)) == len(a.batch), "duplicate batch size")
    keys = int(os.getenv("DS_NATIVE_READ_WINDOW_KEYS", "32768")) if a.action != "audit" else 32768
    plans = [s.plan(cfg, a.memory_mib, keys) for s in shapes]
    if a.action == "plan":
        print(json.dumps(plans))
        return
    settings = {}
    if a.action == "run":
        require(
            os.getenv("BW5_TRUSTED") == "1" and os.getenv("BW12_MODE") == "client", "need trusted D launcher"
        )
        settings = {
            k: int(os.getenv("DS_NATIVE_READ_" + k, "1" if k == "PLAN_THREADS" else "0")) for k in POLICY
        }
        for key in ("QUEUE_STATS", "SCOPE", "ISSUER_LIMIT"):
            settings[key] = int(os.getenv("DS_NATIVE_READ_"+key, "0"))
        settings["WIDE_DIRECTORY"] = int(os.getenv("DS_NATIVE_READ_WIDE_DIRECTORY",
                                                    str(settings["COMPACT_CHUNKS"])))
        settings["OVERLAP_PUBLISH"] = int(os.getenv("DS_NATIVE_READ_OVERLAP_PUBLISH", "0"))
        settings["POLL_STATS"] = int(os.getenv("DS_URMA_POLL_STATS","0"))
        settings["CLIENT_RANGES"] = int(os.getenv("DS_NATIVE_READ_CLIENT_RANGES","1"))
        settings["PIPELINE_TEAMS"] = int(os.getenv("DS_NATIVE_READ_PIPELINE_TEAMS","1"))
        settings["PAIR_SNAPSHOT"] = int(os.getenv("DS_NATIVE_READ_PAIR_SNAPSHOT","0"))
        settings["FUSED_ACQUIRE"] = int(os.getenv("DS_NATIVE_READ_FUSED_ACQUIRE","0"))
        settings["WAVE"] = int(os.getenv("BW23_WAVE", "1"))
        settings["SINGLE_DIRECT"] = int(os.getenv("BW24_SINGLE_DIRECT", "1"))
        for flag in ("EXTENTS", "HASH_WORKERS", "BATCH", "INDEX", "BITMAP", "CONFIRM", "PROFILE"):
            settings["PD_" + flag] = int(os.getenv("DS_NATIVE_PD_" + flag, "0"))
        settings["CALLER_CPU"] = int(os.getenv("BW29_SDK_CPU", "-1"))
        for key in ("CALLER_SQS", "FLIGHT_EDGES", "SPARSE_MASK", "DIRECT_STATS", "WIDE_ORDINALS", "BIND_OVERFLOW", "SCRATCH_KIB", "INSTALL_SLICES"):
            settings[key] = int(os.getenv("DS_NATIVE_READ_" + key, "0"))
        settings["OWNER_RETIRE"] = int(os.getenv("DS_NATIVE_READ_OWNER_RETIRE", "1"))
        settings["REFILL"] = int(os.getenv("BW25_REFILL", "0"))
        for key in ("RETIRE_DEPTH", "LANE_STATS", "LANE_BALANCE", "RING_PULL", "PURGE_BATCH",
                    "SPARSE_TAIL", "TEAM_HANDSHAKE", "TEAM_JOIN", "LANE_NOTIFY", "LANE_TICKET", "LANE_SPIN_US"):
            settings[key] = int(os.getenv("DS_NATIVE_READ_" + key, "0"))
        require(settings["REFILL"] in (0, 1) and (not settings["REFILL"] or
                (settings["ASYNC_THREADS"] and cfg["window_bytes"] >= WIDTH * max(s.rows for s in shapes))),
                "refill requires native workers and enough space for all retained outputs")
        settings["ASYNC_CPUS"] = os.getenv("DS_NATIVE_READ_ASYNC_CPUS", "")
        settings["affinity"] = sorted(os.sched_getaffinity(0))
        settings["PIPELINE_CPUS"] = os.getenv("DS_NATIVE_READ_PIPELINE_CPUS", "")
        settings["POLL_CPUS"] = os.getenv("DS_URMA_POLL_CPUS", "")
        for key in ("PORT_EIDS", "POLL_BATCH", "POLL_SPIN", "POLL_IDLE_US", "STRICT_DEVICE"):
            settings[key] = int(os.getenv("DS_URMA_" + key, "0"))
        routes = os.getenv("DS_HISPARSE_CLIENT_UDMA_RAILS") or os.getenv("DS_HISPARSE_UDMA_RAILS", "")
        settings["route_sha256"] = sha256(routes.encode()).hexdigest()
        settings["window_bytes"] = cfg["window_bytes"]
        settings["PARENT_SLOTS"] = int(os.getenv("DS_NATIVE_READ_PARENT_SLOTS", "0"))
        settings["rails"] = int(os.environ["BW12_ROUTES"])
        require(
            all(settings[k] == 1 for k in ("COMPACT_PLAN", "FAST_ROWS", "DENSE_PLAN"))
            and settings["CALLER_CPU"] >= -1
            and settings["CALLER_SQS"] in (0, 1, 2, 4) and settings["FLIGHT_EDGES"] in (0, 1)
            and (not settings["CALLER_SQS"] or (settings["rails"] == settings["SQ_PIPELINE"] == 1
                 and settings["SQ_RING"] == settings["RING_PULL"] == settings["SERIAL_MAX_PIECES"] == 0
                 and settings["JETTIES"] >= settings["CALLER_SQS"]
                 and not settings["JETTIES"] % settings["CALLER_SQS"]))
            and 0 <= settings["SCRATCH_KIB"] <= 4096
            and all(settings[k] in (0, 1) for k in ("INSTALL_SLICES", "WIDE_ORDINALS", "BIND_OVERFLOW"))
            and 0 <= settings["ASYNC_THREADS"] <= 8
            and all(settings[k] in (0, 1) for k in ("SPARSE_MASK", "DIRECT_STATS", "SINGLE_DIRECT", "OWNER_RETIRE", "SQ_RING",
                                                   "COMPACT_CHUNKS", "BATCH_SCOPE", "SHARED_SNAPSHOT",
                                                   "WIDE_DIRECTORY", "CREDIT_SHARDS"))
            and (not settings["SQ_RING"] or settings["SQ_PIPELINE"] == 1)
            and (not settings["CREDIT_SHARDS"] or settings["JFC_SHARDS"] > 1)
            and 1 <= settings["WAVE"] <= settings["CONCURRENCY"] <= 8
            and cfg["window_bytes"] >= WIDTH * max(min(s.rows, s.chunk * settings["WAVE"]) for s in shapes)
            and 1 <= settings["rails"] <= 4
            and 1 <= settings["PLAN_THREADS"] <= 8,
            "source BW20 D policy first",
        )
        a.out.mkdir(parents=True, exist_ok=True)
    rows = []
    reference = None
    for s in shapes:
        path = a.out / f"b{s.batch}.json"
        require(not path.with_suffix(".private").exists(), "resolve private journal before continuing")
        if a.action == "run":
            require(not path.exists(), "use a fresh output path")
            measure(cfg, path, s, settings)
        data = json.loads(path.read_text())
        identity = data["settings"], data["pid"]
        if reference is None:
            reference = identity
        require(identity == reference, "mixed D processes or policy")
        rows.append(audit(data, s))
    with (a.out / "linear.csv").open("w") as dest:
        writer = csv.DictWriter(dest, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(json.dumps(rows, allow_nan=False))


if __name__ == "__main__":
    main()
