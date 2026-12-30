"""Single D process, one 64x656 native row index, real P/D claims, no GPU or H2D."""

from concurrent.futures import ThreadPoolExecutor
import argparse
import bw23_windows
import csv
import json
import os
from dataclasses import asdict, dataclass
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


def sample(d, index, shape, pairs, tags, pool=None, workers=1):
    native, profile = d.native_read_stats(), d.profile_snapshot()
    calls = []
    capacity = shape.rows + 64
    tables = [{0: index}]
    waves = []
    if pool is not None:
        calls, waves = bw23_windows.waves(
            d, tables, LAYOUT, [capacity * WIDTH], capacity, pairs, tags, shape.chunk, pool, workers, verify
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
            verify(lease, part, tags[start : start + len(part)])
        finally:
            checked = now()
            lease.release()
        calls.append(
            {
                "rows": len(part),
                "ns": end - begin,
                "cpu_ns": spent,
                "verify_ns": checked - end,
                "release_ns": now() - checked,
            }
        )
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


def check_sample(s, shape, settings):
    n, sdk = s["native"], s["sdk"]
    k = len(shape.slices)
    waves = s.get("waves", [])
    workers = settings.get("WAVE", 1)
    if workers > 1:
        require(len(waves) == ceil(k / workers), "incomplete concurrent window ledger")
        index = 0
        for w in waves:
            jobs = w["jobs"]
            require(0 < w["ns"] and w["cpu_ns"] >= 0 and w["release_ns"] > 0
                    and len(jobs) == w["count"] == min(workers, k - index)
                    and all(0 <= a < b <= w["ns"] and b-a == s["calls"][index+j]["ns"]
                            for j, (a, b) in enumerate(jobs))
                    and w["peak"] == max(sum(c <= a < d for c, d in jobs) for a, _ in jobs),
                    "invalid concurrent timings")
            index += w["count"]
    else:
        require(not waves, "unexpected concurrent timings")
    require(
        [v["rows"] for v in s["calls"]] == shape.slices
        and all(
            set(v) == {"ns", "cpu_ns", "verify_ns", "release_ns", "rows"}
            and all(type(t) is int and (t > 0 or (waves and key == "release_ns" and t == 0)) for key, t in v.items())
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
    if settings.get("FUSED_ACQUIRE"):
        require(sdk.get("read_index_fused_calls") == k, "fused acquire declined")
    shards = [min(settings["PLAN_THREADS"], count // 1024) for count in shape.slices]
    active = [s for s in shards if s >= 2]
    planned, shards = n.get("parallel_plan_batches", 0), n.get("parallel_plan_shards", 0)
    if workers == 1:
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
    index = d.new_row_index(64)
    trace = sha256()
    samples = []
    workers = settings.get("WAVE", 1)
    pool = ThreadPoolExecutor(workers, thread_name_prefix="hs-read") if workers > 1 else None
    try:
        for rank, (reader, refs, _) in enumerate(sources):
            base = 1 + rank * (shape.context // 64 + 2)
            require(len(refs) == shape.context // 64, "incomplete history")
            for i, ref in enumerate(refs):
                require(index.set(base + i, reader, ref, (1 << 64) - 1), "unindexed history page")
        built, size = now(), index.storage_bytes
        diagnostic = float(os.getenv("BW23_DIAG_SECONDS", "0"))
        require(0 <= diagnostic <= 120 and (not diagnostic or os.getenv("BW23_WINDOW_DIR")),
                "diagnostic loop requires a separate window directory")
        for step in range(-WARMUP, shape.windows):
            if not step:
                start_marker = bw23_windows.mark()
                if diagnostic:
                    deadline = now() + diagnostic * 1e9
                    turn = 0
                    while now() < deadline:
                        x, y = window(shape, turn)
                        check_sample(sample(d, index, shape, x, y, pool, workers), shape, settings)
                        turn += 1
                timed = now()
            pairs, tags = window(shape, step)
            result = sample(d, index, shape, pairs, tags, pool, workers)
            check_sample(result, shape, settings)
            if step >= 0:
                trace.update(pairs)
                samples.append(result)
        end = now()
        bw23_windows.mark(start_marker)
        state = d.native_read_stats()
        check_issuer(state, settings["WR_BUDGET"], settings["SUBMITTERS"], settings["RAIL_PARALLEL"], True)
        require(
            state["rails"] == settings["rails"]
            and state["chain_limit"] == settings["CHAIN"]
            and state["pipeline_cap"] == settings["PIPELINE"],
            "wrong issuer geometry",
        )
    finally:
        if pool is not None:
            pool.shutdown()
        index.clear()
        retire(p, d, sources)
    return {
        "schema": "bw20-linear-656",
        "session_peaks": {k:v for k,v in state.items() if k.startswith("peak_")},
        "diag_seconds": diagnostic,
        "observed": bool(os.getenv("BW23_WINDOW_DIR")),
        "shape": asdict(shape),
        "settings": settings,
        "samples": samples,
        "trace": trace.hexdigest(),
        "admit_ns": admit - started,
        "build_ns": built - admit,
        "index_bytes": size,
        "series_ns": end - timed,
        "retire_ns": now() - end,
        "pid": os.getpid(),
    }


def audit(data, shape):
    settings, samples = data["settings"], data["samples"]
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
    durations = []
    for step, s in enumerate(samples):
        trace.update(window(shape, step)[0])
        check_sample(s, shape, settings)
        durations.append(sum(c["ns"] for c in (s.get("waves") or s["calls"])))
    require(
        trace.hexdigest() == data["trace"] and data["series_ns"] >= sum(durations),
        "invalid replay trace or clock",
    )
    elapsed = sum(durations)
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
        plan_us=us("plan"),
        native_us=us("native"),
        cpu_us=sum(c["cpu_ns"] for s in samples for c in (s.get("waves") or s["calls"])) / shape.windows / 1000,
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
        data.update(builds=builds(("DS_B089","ONLOAD")),start=start,stop=time_ns())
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
        settings["POLL_STATS"] = int(os.getenv("DS_URMA_POLL_STATS","0"))
        settings["PIPELINE_TEAMS"] = int(os.getenv("DS_NATIVE_READ_PIPELINE_TEAMS","1"))
        settings["PAIR_SNAPSHOT"] = int(os.getenv("DS_NATIVE_READ_PAIR_SNAPSHOT","0"))
        settings["FUSED_ACQUIRE"] = int(os.getenv("DS_NATIVE_READ_FUSED_ACQUIRE","0"))
        settings["WAVE"] = int(os.getenv("BW23_WAVE", "1"))
        settings["PARENT_SLOTS"] = int(os.getenv("DS_NATIVE_READ_PARENT_SLOTS", "0"))
        settings["rails"] = int(os.environ["BW12_ROUTES"])
        require(
            all(settings[k] == 1 for k in ("COMPACT_PLAN", "FAST_ROWS", "DENSE_PLAN"))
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
