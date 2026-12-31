"""CPU-only SDK replay. Real indexed planner with persistent MAP_SHARED source and receive memory."""

import argparse
import csv
import ctypes
import hashlib
import json
import os
import platform
import sys
from collections import Counter
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from dataclasses import asdict, dataclass
from math import ceil
from mmap import PAGESIZE
from pathlib import Path
from statistics import median_low
from tempfile import TemporaryDirectory
from time import perf_counter_ns as now
from time import process_time_ns as cpu
from types import SimpleNamespace

import numpy as np
from hisparse_onload import ops
from hisparse_onload.layout import CompactSource, RowLayout
from hisparse_onload.mapped_read import ReadMappings

from bw20_linear import LAYOUT, WIDTH, history, remote_claim, retire, verify
from measure_rows_cpu import build, load_client
from probe_pd import delta, require

MIB = 1 << 20
ROW = RowLayout.linear(64, WIDTH)


@dataclass(frozen=True)
class Shape:
    batch: int
    miss: int
    context: int
    chunk: int
    seed: int
    order: str

    def __post_init__(self):
        require(
            1 <= self.batch <= 256
            and 1 <= self.miss <= 8192
            and self.context % 4096 == 0
            and self.miss * 64 <= self.context <= (1 << 22)
            and self.context & (self.context - 1) == 0
            and self.history_bytes <= 768 * MIB
            and 1 <= self.chunk <= 8192
            and 0 <= self.seed < 2**32
            and self.order in ("random", "linear"),
            "history must be a power of two, whole extents, <=768 MiB and >=1 page per miss",
        )

    @property
    def history_bytes(self):
        return self.batch * self.context * WIDTH

    @property
    def rows(self):
        return self.batch * self.miss

    @property
    def pitch(self):
        return ((min(self.chunk, self.rows) * WIDTH + PAGESIZE - 1) // PAGESIZE) * PAGESIZE

    def trace(self, step):
        slots = np.arange(self.rows, dtype=np.int64)
        rank, ordinal = np.divmod(slots, self.miss)
        page = (self.seed + step * 17 + rank * 31 + ordinal * 67) % (self.context // 64)
        pos = page * 64 + (self.seed + step + rank + ordinal * 13) % 64
        src = 64 + rank * (self.context + 128) + pos
        if self.order == "random":
            np.random.default_rng([self.seed, step]).shuffle(slots)
        return np.column_stack((src, slots + 64)).astype(np.int32), ((rank << 22) | pos).astype(np.uint32)


class Registration:
    """Identity aliases test map coverage/lifetime only. No hardware registration."""

    def __init__(self):
        self.live = set()

    def hisparse_map_host(self, address, size, readonly, alias):
        require(
            address not in self.live and readonly == 1 and size > 0,
            "duplicate registration",
        )
        self.live.add(address)
        ctypes.cast(alias, ctypes.POINTER(ctypes.c_void_p))[0] = address
        return 0

    def hisparse_unmap_host(self, address):
        self.live.remove(address)
        return 0


@contextmanager
def mapped_window(limit):
    registration = Registration()
    quota = ops._PinnedBudget(limit)
    cache = ReadMappings(limit, "cpu", registration, quota)
    try:
        yield cache
    finally:
        with cache.lock:
            for address in list(cache.regions):
                cache._remove(address)
        require(
            not registration.live and not quota.used and not cache.used,
            "mapping still held",
        )


@contextmanager
def admitted(ds, module, shape, *, slots=2, profile=True):
    client = load_client(ds, module)
    from yr.datasystem import hisparse as sdk

    from test_adaptive_decode import Endpoint, LocalEndpoint

    objects = {}
    endpoint = Endpoint(objects, "deep")
    for method in (
        "native_read_groups",
        "native_read_intervals",
        "select_native_rows",
        "plan_native_rows",
        "native_read_rows",
        "supports_native_rows",
        "native_row_backend",
    ):
        setattr(endpoint, method, getattr(client, method))
    opts = {
        "integrity_mode": "standard",
        "native_read_mode": "client",
        "native_read_trusted": True,
        "extent_pages": 64,
        "request_index_format": "compact",
        "profile": profile,
    }
    budget = max(8 * MIB, shape.pitch * (slots + 1))
    p = sdk.HiSparseStore(LocalEndpoint(objects), budget, **opts)
    d = sdk.HiSparseStore(endpoint, budget, native_read_prebind="all", **opts)
    raw = client._client
    raw.ConfigureShm(shape.history_bytes, shape.pitch, slots)
    sources = []
    index = d.new_row_index(64)
    try:
        for rank in range(shape.batch):
            reader, refs, ticket = remote_claim(
                p,
                d,
                rank,
                shape.context,
                WIDTH,
                history,
                lambda *_: None,
                first_remote=not rank,
            )
            sources.append((reader, refs, ticket))
            for parent in dict.fromkeys(ref.parent for ref in refs):
                raw.Save(parent.key, objects[parent.key])
            if getattr(index, "batch_history", False):
                base = 1 + rank * (shape.context // 64 + 2)
                require(index.install_history(range(base, base + len(refs)), reader, refs,
                                              [(1 << 64) - 1] * len(refs)), "batch history refused")
            else:
                for i, ref in enumerate(refs):
                    require(
                        index.set(
                            1 + rank * (shape.context // 64 + 2) + i,
                            reader,
                            ref,
                            (1 << 64) - 1,
                        ),
                        "index refused page",
                    )
        require(
            d.native_read_stats()["held_keys"] == shape.history_bytes // (4096 * WIDTH),
            "incomplete grants",
        )
        yield d, index, raw
    finally:
        index.clear()
        retire(p, d, sources)
        require(not objects, "orphaned objects")


def check_depth(d, index, shape):
    """Hold both slots, refuse a third, release in reverse order and check re-use."""
    pairs, tags = shape.trace(5)
    rows = pairs[: shape.chunk]
    capacity = shape.rows + 64

    def acquire():
        return d.acquire_indexed_rows(rows, [{0: index}], LAYOUT, LAYOUT, [capacity * WIDTH], capacity)

    with acquire() as a:
        with acquire() as b:
            require(a.shm_region()[2] != b.shm_region()[2], "live alias")
            try:
                extra = acquire()
            except RuntimeError as e:
                require("all shared windows in use" in str(e), "unexpected acquire failure")
            else:
                if extra is not None:
                    extra.release()
                raise RuntimeError("shared window overwritten")
            verify(a, rows, tags[: len(rows)])
        with acquire() as c:
            verify(c, rows, tags[: len(rows)])
    require(not d.window_used, "window leak")


def check_overlap(d, index, raw, shape):
    """Keep two independently issued windows live and verify slot ownership and per-thread statistics."""
    gate = Barrier(2, timeout=10)

    def read(lane):
        rows, tags = shape.trace(19 + lane)
        count = max(1, min(shape.chunk, shape.rows) - lane)
        capacity = shape.rows + 64
        gate.wait()
        with d.acquire_indexed_rows(rows[:count], [{0: index}], LAYOUT, LAYOUT, [capacity * WIDTH], capacity) as lease:
            gate.wait()
            address = lease.shm_region()[2]
            require(raw.ShmStats()[4] == count * WIDTH, "wrong thread's SHM counters")
            verify(lease, rows[:count], tags[:count])
            return address

    with ThreadPoolExecutor(max_workers=2) as pool:
        live = list(pool.map(read, (0, 1)))
    require(live[0] != live[1] and not d.window_used, "concurrent slot alias or leaked window")


def replay(stores, shape, cache, target, pairs, tags):
    d, index, raw = stores
    before = d.profile_snapshot()
    times, mapping = Counter(), Counter()
    target.fill(0xA5)
    for off in range(0, shape.rows, shape.chunk):
        part = pairs[off : off + shape.chunk]
        start_cpu = cpu()
        start = now()
        with d.acquire_indexed_rows(
            part, [{0: index}], LAYOUT, LAYOUT, [target.size], target.size // WIDTH
        ) as lease:
            acquired = now()
            spans = np.frombuffer(lease.spans, dtype=np.int64).reshape(-1, 3)
            src = CompactSource._native(
                ROW,
                SimpleNamespace(packed_size=len(lease.view)),
                ROW,
                part,
                target.size,
                spans,
            )
            with cache.plan([lease], [(None, target, src, ROW, part)], target.size, mapping) as (runs, size):
                ready = now()
                wire = np.frombuffer(lease.view, dtype=np.uint8)
                relative = runs.astype(np.int64)
                relative[:, 0] -= wire.ctypes.data
                relative_ready = now()
                ops._host_copy(wire, target, relative)
                copied = now()
                del wire
            dropped = now()
        end = now()
        times.update(
            cpu_ns=cpu() - start_cpu,
            active_ns=end - start,
            acquire_ns=acquired - start,
            map_ns=ready - acquired,
            relative_ns=relative_ready - ready,
            host_copy_ns=copied - relative_ready,
            map_release_ns=dropped - copied,
            lease_release_ns=end - dropped,
            calls=1,
            descriptors=len(runs),
        )
        lookup, copy, keys, intervals, nbytes, stride = raw.ShmStats()
        indexed, hits, identities = raw.ShmIndexStats()
        require(0 <= identities <= hits <= indexed <= keys, "invalid physical index counters")
        require(
            size == nbytes == len(part) * WIDTH and intervals >= keys > 0 and not d.window_used,
            "partial CPU transfer",
        )
        times.update(
            shm_lookup_ns=lookup,
            shm_physical_keys=indexed,
            shm_physical_hits=hits,
            shm_identity_hits=identities,
            row_sort_batches=int(stride == WIDTH),
            shm_copy_ns=copy,
            keys=keys,
            intervals=intervals,
            payload=nbytes,
        )
    done = now()
    expected = np.empty(shape.rows, np.uint32)
    expected[pairs[:, 1] - 64] = tags * np.uint32(1664525) + np.uint32(1013904223)
    data = target.view(np.uint32).reshape(-1, WIDTH // 4)
    require(
        np.all(target[: 64 * WIDTH] == 0xA5)
        and np.all(
            (data[64:] ^ expected[:, None]) == np.arange(WIDTH // 4, dtype=np.uint32) * np.uint32(2654435761)
        ),
        "wrong scatter payload or red zone",
    )
    times["verify_ns"] = now() - done
    profile = delta(before, d.profile_snapshot())
    require(
        profile["read_index_bytes"] == shape.rows * WIDTH and profile["read_index_batches"] == times["calls"],
        "missing READ evidence",
    )
    times.update({k: v for k, v in profile.items() if k.startswith("read_index_") and k.endswith("_ns")})
    times.update(mapping)
    return dict(times)


def summary(samples):
    def quantile(k):
        values = sorted(s.get(k, 0) for s in samples)
        return [values[ceil(len(values) * p / 100) - 1] / 1000 for p in (50, 99)]

    return {key: quantile(key) for key in sorted(set().union(*samples)) if key.endswith("_ns")}


def measure(ds, module, shape, steps, warmup):
    digest = hashlib.sha256()
    samples = []
    start = now()
    with (
        admitted(ds, module, shape) as stores,
        mapped_window(max(2 * shape.pitch, 16 * MIB)) as cache,
    ):
        admit = now() - start
        check_depth(*stores[:2], shape)
        check_overlap(*stores, shape)
        target = np.empty((shape.rows + 64) * WIDTH, np.uint8)
        for step in range(steps + warmup):
            pairs, tags = shape.trace(step)
            sample = replay(stores, shape, cache, target, pairs, tags)
            if step >= warmup:
                digest.update(pairs)
                samples.append(sample)
        index_bytes = stores[1].storage_bytes
        registered = cache.used
        begin = now()
    return {
        "schema": "bw21-cpu-shm",
        "shape": asdict(shape),
        "machine": platform.machine(),
        "stages": "CPU mmap memcpy, identity mapping, CPU gather; no Worker, URMA, CUDA or RPC",
        "warmup": warmup,
        "trace": digest.hexdigest(),
        "map_stride": cache.stride,
        "map_bytes": registered,
        "index_bytes": index_bytes,
        "admit_ns": admit,
        "retire_ns": now() - begin,
        "helper": ops._native() is not None,
        "plan_helper": cache.cpu_plan is not None,
        "phases_p50_p99_us": summary(samples),
        "samples": samples,
    }


def abba(directory):
    """Check a complete paired replay before publishing any BW21 CPU numbers."""
    trace, bindings, policies = {}, {}, set()
    for ds in ("b089", "main"):
        for batch in (4, 64, 128):
            for leg, native in enumerate((False, True, True, False), 1):
                path = directory / f"{ds}-b{batch}-{leg}.json"
                doc = json.loads(path.read_text())
                samples = doc["samples"]
                policies.add(
                    (
                        doc["machine"],
                        doc["map_stride"],
                        tuple(sorted(doc["policy"].items())),
                    )
                )
                require(
                    doc["schema"] == "bw21-cpu-shm"
                    and doc["shape"] == asdict(Shape(batch, 64, 4096, 8192, 2027, "random"))
                    and len(samples) == 64
                    and doc["warmup"] == 8
                    and doc["helper"]
                    and doc["plan_helper"] is native
                    and len(policies) == 1
                    and doc["map_stride"] == 65536
                    and trace.setdefault(batch, doc["trace"]) == doc["trace"]
                    and bindings.setdefault(ds, doc["binding_sha256"]) == doc["binding_sha256"]
                    and summary(samples) == doc["phases_p50_p99_us"],
                    f"inconsistent replay: {path}",
                )
                for step in samples:
                    require(
                        step["payload"] == batch * 64 * WIDTH
                        and step["calls"] == 1
                        and step.get("read_ds_map_linear_batches", 0) == int(native)
                        and step["read_ds_map_vector_batches"] == 1
                        and step["active_ns"]
                        == sum(
                            step[k + "_ns"]
                            for k in (
                                "acquire",
                                "map",
                                "relative",
                                "host_copy",
                                "map_release",
                                "lease_release",
                            )
                        ),
                        f"partial or unpaired replay: {path}",
                    )
                row = {
                    "ds": ds,
                    "batch": batch,
                    "leg": leg,
                    "plan": "cpp" if native else "numpy",
                    "steps": len(samples),
                    "warmup": doc["warmup"],
                    "context": 4096,
                    "miss": 64,
                    "bytes_per_step": batch * 64 * WIDTH,
                    "linear_steps": sum(s.get("read_ds_map_linear_batches", 0) for s in samples),
                    "vector_steps": sum(s["read_ds_map_vector_batches"] for s in samples),
                    "row_sort_steps": sum(s["row_sort_batches"] for s in samples),
                    "descriptors_p50": median_low(s["descriptors"] for s in samples),
                    "map_bytes": doc["map_bytes"],
                    "index_bytes": doc["index_bytes"],
                }
                for phase in (
                    "active",
                    "map",
                    "acquire",
                    "read_index_plan",
                    "read_index_native",
                    "shm_lookup",
                    "shm_copy",
                    "relative",
                    "host_copy",
                    "map_release",
                    "lease_release",
                    "cpu",
                    "verify",
                ):
                    for q, value in zip(
                        ("p50", "p99"),
                        doc["phases_p50_p99_us"][phase + "_ns"],
                        strict=True,
                    ):
                        row[f"{phase}_{q}_us"] = value
                yield dict(row, trace_sha256=doc["trace"], binding_sha256=doc["binding_sha256"])


def report():
    p = argparse.ArgumentParser(description=abba.__doc__)
    p.add_argument("directory", type=Path, help="{b089,main}-b{4,64,128}-{1,2,3,4}.json")
    p.add_argument("--output", type=Path, required=True)
    a = p.parse_args(sys.argv[2:])
    rows = list(abba(a.directory))
    with a.output.open("x", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("ds", type=Path)
    p.add_argument("--output", required=True, type=Path)
    p.add_argument("--binding", type=Path)
    p.add_argument("--includes", type=Path)
    p.add_argument("--order", choices=("linear", "random"), default="random")
    for arg, default in {
        "batch": 4,
        "miss": 64,
        "context": 4096,
        "chunk": 8192,
        "seed": 2027,
        "steps": 128,
        "warmup": 8,
        "stride": 65536,
    }.items():
        p.add_argument("--" + arg, type=int, default=default)
    a = p.parse_args()
    require(1 <= a.steps <= 1024 and 1 <= a.warmup <= 128, "invalid steps or warmup")
    shape = Shape(a.batch, a.miss, a.context, a.chunk, a.seed, a.order)
    os.environ.update(
        HISPARSE_DS_MAP_STRIDE_BYTES=str(a.stride),
        DS_NATIVE_READ_COMPACT_PLAN="1",
        DS_NATIVE_READ_C4_PLANES="0",
        DS_NATIVE_READ_PLAN_THREADS="1",
        DS_NATIVE_READ_SPAN_VIEW="1",
    )
    for k in (
        "FAST_ROWS",
        "DENSE_PLAN",
        "CONCURRENCY",
        "LINEAR_PLAN",
        "PHYSICAL_INDEX",
    ):
        os.environ.setdefault("DS_NATIVE_READ_" + k, "1")
    for k in ("ROW_SORT", "ROW_MASK", "RADIX_SORT", "PARENT_SLOTS"):
        os.environ.setdefault("DS_NATIVE_READ_" + k, "0")
    with TemporaryDirectory() as tmp:
        if a.binding:
            sys.path.insert(0, str(a.binding.resolve()))
            import rows_memory as module
        else:
            if not a.includes:
                import pybind11

                a.includes = Path(pybind11.get_include())
            module = build(a.ds.resolve(), tmp, a.includes, shm=True)
        data = measure(a.ds.resolve(), module, shape, a.steps, a.warmup)
        data["binding_sha256"] = hashlib.sha256(Path(module.__file__).read_bytes()).hexdigest()
        data["policy"] = {
            k: os.environ["DS_NATIVE_READ_" + k]
            for k in (
                "FAST_ROWS",
                "DENSE_PLAN",
                "CONCURRENCY",
                "LINEAR_PLAN",
                "PHYSICAL_INDEX",
                "PARENT_SLOTS",
                "PLAN_THREADS",
                "ROW_SORT",
                "ROW_MASK",
                "RADIX_SORT",
            )
        }
        with a.output.open("x") as out:
            json.dump(data, out, allow_nan=False)
        print(json.dumps({k: v for k, v in data.items() if k != "samples"}, allow_nan=False))


if __name__ == "__main__":
    if sys.argv[1:2] == ["summarize"]:
        report()
    else:
        main()
