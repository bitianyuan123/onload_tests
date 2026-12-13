"""Synthetic sparse attention on deterministic KV. Run from the checkout with -m."""

import argparse
import hashlib
import json
import os
import platform
import resource
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager, nullcontext
from pathlib import Path
from threading import local

import numpy as np
import torch

from hisparse_onload import (
    PageTransfer,
    RowLayout,
    gather_rows,
    open_store,
    pinned_budget_stats,
)
from hisparse_onload.routing import request_scope

from .fixture import fixture_store


def page_name(prefix, page):
    return f"{prefix}/prefix/{page}"


def kv_page(page, rows, width, plane):
    seed = 127 * page + 21 * plane
    row = np.arange(rows, dtype=np.int64)[:, None]
    col = np.arange(width, dtype=np.int64)
    # Floating-point values exactly representable in binary32 on both devices.
    return torch.from_numpy(
        ((row * 17 + col * 13 + seed) % 509 - 254).astype("float32") / 128
    )


def prepare(store, args, prefix):
    transfer = PageTransfer(store)
    layout = RowLayout.linear(args.rows, 4 * args.width)
    pairs = np.repeat(np.arange(args.rows)[:, None], 2, axis=1)
    commits, publications = [], []
    for page in range(args.pages):
        key = page_name(prefix, page)
        refs = {}
        for plane, name in enumerate(("key", "value")):
            data = kv_page(page, args.rows, args.width, plane).to(args.device)
            started = time.perf_counter_ns()
            refs[name] = transfer.write(
                f"{key}/{name}", data, layout, layout, pairs, layout.page_bytes
            )
            commits.append((time.perf_counter_ns() - started) / 1000)
        started = time.perf_counter_ns()
        store.publish_manifest(key, refs, op_id=key, required_roles=("key", "value"))
        publications.append((time.perf_counter_ns() - started) / 1000)
        verify_owner(store, list(refs.values()), args)
    return {
        "verified_placement_objects": len(commits) if args.owner_id else 0,
        "write_commit_us": percentiles(commits),
        "publish_us": percentiles(publications),
        "payload_bytes": len(commits) * layout.page_bytes,
        "profile": transfer.stats(),
    }


def percentiles(samples):
    return dict(
        zip(("p50", "p95", "p99"), np.percentile(samples, [50, 95, 99]).tolist())
    )


def sparse_attention(k, v):
    query = torch.linspace(-0.5, 0.5, k.shape[-1], device=k.device)
    return torch.softmax(k @ query / k.shape[-1] ** 0.5, dim=0) @ v


def verify_owner(store, refs, args):
    if not args.owner_id:
        return
    locations = store.locations(refs)
    if len(locations) != len(refs):
        raise AssertionError("incomplete placement report")
    for ref, (size, workers) in zip(refs, locations):
        if size != ref.size or args.owner_id not in workers:
            raise AssertionError(
                f"expected owner {args.owner_id} and size {ref.size}, got {workers} and {size}"
            )
        if args.consumer_id and args.consumer_id in workers:
            raise AssertionError(
                "consumer already holds a replica before its first read"
            )


def verify_direct_reads(profiles, *, pages, selected_bytes, materializations):
    verify_read_route("required", "cuda", profiles, pages=pages, selected_bytes=selected_bytes,
                      materializations=materializations)


def verify_read_route(mode, device, profiles, *, pages, selected_bytes, materializations):
    def total(key):
        return sum(profile.get(key, 0) for profile in profiles)

    gpu_staged = sum(total(f"read_{path}_pages") for path in ("mapped", "staging", "mixed"))
    direct = total("read_rh2d_pages")
    host = total("read_host_pages")
    if (pages <= 0 or selected_bytes <= 0 or total("read_pages") != pages
            or total("read_selected_bytes") != selected_bytes or total("read_rh2d_fallback_pages")):
        raise AssertionError(f"{mode} route did not deliver the expected pages and bytes")
    if mode == "required":
        if direct != pages or host or gpu_staged or materializations:
            raise AssertionError("RH2D requires direct reads and zero SDK payload materializations")
    elif mode == "staged":
        delivered = (host, gpu_staged) if device == "cpu" else (gpu_staged, host)
        if delivered != (pages, 0) or direct or materializations <= 0:
            raise AssertionError("staged reads require host materialization and delivery to the requested device")
    else:
        raise ValueError("route proof requires staged or required mode")


def read_port_counters(paths):
    snapshot = {}
    for path in paths:
        with path.open(encoding="ascii") as source:
            stat = os.fstat(source.fileno())
            identity = (stat.st_dev, stat.st_ino)
            value = source.read().strip()
        if identity in snapshot:
            raise ValueError(f"duplicate traffic counter: {path} and {snapshot[identity][0]}")
        if not value.isascii() or not value.isdecimal():
            raise ValueError(f"expected a nonnegative integer traffic counter at {path}")
        snapshot[identity] = (path, int(value))
    return snapshot


def port_counter_deltas(before, after, *, unit_bytes, min_bytes):
    if before.keys() != after.keys():
        raise ValueError("traffic counter files changed during measurement")
    reports = []
    for identity, (path, start) in before.items():
        end_path, end = after[identity]
        if path != end_path or end < start:
            raise ValueError(f"traffic counter at {path} changed identity or moved backwards")
        nbytes = (end - start) * unit_bytes
        if nbytes < min_bytes:
            raise AssertionError(f"{path} advanced by {nbytes} bytes, expected >= {min_bytes}")
        reports.append(dict(path=str(path), start=start, end=end, unit_bytes=unit_bytes, bytes=nbytes))
    return reports


@contextmanager
def closing_request(request):
    try:
        yield
    except BaseException:
        try:
            request.close()
        except BufferError:
            # A quarantined transfer still owns this request. Preserve the transfer error.
            pass
        raise
    else:
        request.close()


def check(store, args, prefix):
    names = [page_name(prefix, i) for i in range(args.pages)]
    # A diverging suffix ends the hit, even if a later directory key exists.
    lookup = names + [prefix + "/new-suffix", names[0]]
    hits = []
    for shards in store.resolve(lookup):
        if shards is None or set(shards) != {"key", "value"}:
            break
        hits.append(shards)
    if len(hits) != args.pages:
        raise AssertionError("incomplete cross-request prefix")
    verify_owner(store, [ref for page in hits for ref in page.values()], args)
    with ExitStack() as holds:
        live = [holds.enter_context(store.retain(name)) for name in names]
        result = check_decode(store, args, live)
        if args.verify_all_shards:
            count = 0
            for p, (name, page) in enumerate(zip(names, live, strict=True)):
                if store.query_commit(name) != dict(page):
                    raise AssertionError(
                        "manifest receipt differs from the published page"
                    )
                for plane, role in enumerate(("key", "value")):
                    ref = page[role]
                    if store.query_commit(ref.op_id) != ref:
                        raise AssertionError("missing matching shard receipt")
                    expected = (
                        kv_page(p, args.rows, args.width, plane).numpy().tobytes()
                    )
                    with store.acquire_read(ref) as read:
                        if read.view != expected:
                            raise AssertionError(
                                f"recovered shard differs at page {p}, {role}"
                            )
                    count += 1
            result["verified_full_shards"] = count
        return result


def check_decode(store, args, hits):
    mode = "required" if getattr(args, "require_rh2d", False) else getattr(args, "mode", None)
    profile = True if mode else None
    public = PageTransfer(store, profile=profile)
    layout = RowLayout.linear(args.rows, 4 * args.width)
    private = store.private_request()
    tail = PageTransfer(private.store, profile=profile)
    selected = [(args.pages - 1, args.rows - 1), (0, 1), (args.pages, 0), (0, 1)]
    outputs, references = [], []
    before = store.profile_snapshot().get("materializations", 0) if mode else 0
    with closing_request(private):
        for plane, name in enumerate(("key", "value")):
            row = kv_page(args.pages, args.rows, args.width, plane)[:1].to(args.device)
            ref = tail.write(
                "decode/" + name, row, layout, layout, [(0, 0)], layout.page_bytes
            )
            if mode:
                verify_owner(private.store, [ref], args)
            if store.resolve(["decode/" + name]) != [None]:
                raise AssertionError("decode page became visible to prefix lookup")
            try:
                leaked = store.acquire_read(ref)
            except ValueError:
                pass
            else:
                leaked.release()
                raise AssertionError("public session accepted a private reference")
            dst = torch.full((len(selected) + 1, args.width), 777.0, device=args.device)
            for p in sorted({p for p, _ in selected}):
                pairs = [(r, i) for i, (page, r) in enumerate(selected) if page == p]
                loader, obj = (
                    (tail, ref) if p == args.pages else (public, hits[p][name])
                )
                loader.gather(obj, dst, layout, layout, pairs)
            expected = torch.stack(
                [kv_page(p, args.rows, args.width, plane)[r] for p, r in selected]
            )
            torch.testing.assert_close(dst[:-1].cpu(), expected, rtol=0, atol=0)
            if not (dst[-1] == 777).all().item():
                raise AssertionError("untouched slot changed")
            outputs.append(dst[:-1])
            references.append(expected)
        torch.testing.assert_close(
            sparse_attention(*outputs).cpu(),
            sparse_attention(*references),
            rtol=1e-5,
            atol=1e-5,
        )
    if mode:
        verify_read_route(
            mode, args.device, (public.stats(), tail.stats()),
            pages=2 * len({p for p, _ in selected}),
            selected_bytes=2 * len(selected) * args.width * 4,
            materializations=store.profile_snapshot().get("materializations", 0) - before,
        )
    return {
        "matched_tokens": len(hits) * args.rows,
        "selected_rows": len(selected),
        "unique_rows": len(set(selected)),
        "verified_placement_objects": 2 * len(hits) if args.owner_id else 0,
        "attention": "passed",
        "decode_profile": tail.stats(),
        "public_read_profile": public.stats(),
        "window_peak_bytes": store.peak_window_bytes,
    }


def benchmark(store, args, prefix):
    rows, width = args.rows, args.width
    size = rows * width * 4
    layout = RowLayout.linear(rows, width * 4)
    jobs = args.iterations + args.warmup
    step_pages = args.pages_per_step
    planes = 2 if args.bench_workload == "attention" else 1
    first_read = args.pattern == "first-read"
    page_count = jobs * step_pages if first_read else min(args.pages, jobs * step_pages)
    counter_paths = args.traffic_counter or ()
    if isinstance(counter_paths, Path):
        counter_paths = (counter_paths,)
    batch_plan = os.getenv("HISPARSE_BATCH_PLAN", "step")
    if batch_plan not in ("plane", "step"):
        raise ValueError("HISPARSE_BATCH_PLAN must be plane or step")
    owner = store.private_request() if args.source == "pool" else None
    mode = "required" if getattr(args, "require_rh2d", False) else getattr(args, "mode", None)
    measure_route = getattr(store, "rh2d_mode", "staged") != "staged"
    transfer = PageTransfer(owner.store, profile=True if mode or measure_route else None) if owner else None
    if not owner:
        batch_plan = "local"
    elif not transfer.batch_acquire:
        batch_plan = "scalar"
    objects = {}
    devices = torch.device(args.device)
    worker = local()

    with closing_request(owner) if owner else nullcontext():
        for p in range(page_count):
            for plane in range(planes):
                raw = kv_page(p, rows, width, plane)
                objects[p, plane] = (
                    owner.put(f"{prefix}/bench/{p}/{plane}", raw.numpy())
                    if owner
                    else (raw.pin_memory() if devices.type == "cuda" else raw)
                )
        if owner:
            refs = list(objects.values())
            for start in range(0, len(refs), 128):
                verify_owner(owner.store, refs[start : start + 128], args)
        rng = np.random.default_rng(32)
        # Keep the transferred row count constant while varying locality.
        destinations = np.array_split(np.arange(args.topk), step_pages)
        plans = []
        for i in range(jobs):
            groups = []
            for part, slots in enumerate(destinations):
                sequence = i * step_pages + part
                page = sequence if first_read else sequence % args.pages
                pairs = np.column_stack(
                    (rng.choice(rows, len(slots), replace=False), slots)
                )
                groups.append((page, pairs))
            plans.append(groups)

        def pool_items(plan, plane, dst):
            return ((objects[page, plane], dst, layout, layout, pairs) for page, pairs in plan)

        def copy_plane(plan, plane, dst, stream):
            if batch_plan == "plane":
                transfer.gather_batch(pool_items(plan, plane, dst), stream=stream)
                return
            for page, pairs in plan:
                obj = objects[page, plane]
                if owner:
                    transfer.gather(obj, dst, layout, layout, pairs, stream=stream)
                elif args.source == "pinned":
                    packed = worker.packed.narrow(0, int(pairs[0, 1]), len(pairs))
                    torch.index_select(
                        obj, 0, torch.from_numpy(pairs[:, 0]), out=packed
                    )
                else:
                    gather_rows(
                        obj,
                        dst,
                        layout,
                        layout,
                        pairs,
                        stream=stream,
                        mapped=os.getenv("HISPARSE_MAP_HOST") == "1",
                    ).wait()
            if args.source == "pinned":
                dst.copy_(worker.packed, non_blocking=True)
                complete = torch.cuda.Event(blocking=True)
                complete.record(stream)
                complete.synchronize()

        def one(i):
            if not hasattr(worker, "stream"):
                worker.stream = (
                    torch.cuda.Stream(device=devices)
                    if devices.type == "cuda"
                    else None
                )
                if args.source == "pinned":
                    worker.packed = torch.empty(
                        (args.topk, width), dtype=torch.float32, pin_memory=True
                    )
            stream = worker.stream
            with (
                request_scope(str(i)) if measure_route else nullcontext(),
                torch.cuda.stream(stream) if stream is not None else nullcontext(),
            ):
                slots = [
                    torch.empty((args.topk, width), dtype=torch.float32, device=devices)
                    for _ in range(planes)
                ]
                start = time.perf_counter_ns()
                if batch_plan == "step":
                    transfer.gather_batch(
                        (item for plane, dst in enumerate(slots) for item in pool_items(plans[i], plane, dst)),
                        stream=stream,
                    )
                else:
                    for plane, dst in enumerate(slots):
                        copy_plane(plans[i], plane, dst, stream)
                result = sparse_attention(*slots) if planes == 2 else None
                if result is not None and stream is not None:
                    complete = torch.cuda.Event(blocking=True)
                    complete.record(stream)
                    complete.synchronize()
                return time.perf_counter_ns() - start, slots, result, plans[i]

        with ThreadPoolExecutor(args.concurrency) as pool:
            for _ in pool.map(one, range(args.warmup)):
                pass
            samples = []
            sdk_before = store.profile_snapshot()
            rail_stats = getattr(store, "device_read_stats", None)
            rails_before = rail_stats() if callable(rail_stats) else {}
            route_before = transfer.stats() if transfer else {}
            wall_start = time.perf_counter_ns()
            initial_traffic = read_port_counters(counter_paths)
            start = time.perf_counter_ns()
            # Rotate bounded groups so validation and outputs never grow with the run length.
            verification_ns = 0
            for begin in range(args.warmup, jobs, args.concurrency):
                group = list(
                    pool.map(one, range(begin, min(begin + args.concurrency, jobs)))
                )
                check_start = time.perf_counter_ns()
                for elapsed, slots, attention, selected in group:
                    reference = [
                        torch.cat(
                            [
                                kv_page(page, rows, width, plane)[pairs[:, 0]]
                                for page, pairs in selected
                            ]
                        )
                        for plane in range(planes)
                    ]
                    for dst, expected in zip(slots, reference, strict=True):
                        torch.testing.assert_close(dst.cpu(), expected, rtol=0, atol=0)
                    if attention is not None:
                        torch.testing.assert_close(
                            attention.cpu(),
                            sparse_attention(*reference),
                            rtol=1e-5,
                            atol=1e-5,
                        )
                    samples.append(elapsed * 1e-3)
                verification_ns += time.perf_counter_ns() - check_start
            end = time.perf_counter_ns()
            end_traffic = read_port_counters(counter_paths)
            wall_ns = time.perf_counter_ns() - wall_start
            seconds = (end - start - verification_ns) / 1e9
            sdk_delta = {
                k: value - sdk_before.get(k, 0)
                for k, value in store.profile_snapshot().items()
                if value != sdk_before.get(k, 0)
            }
        counters = port_counter_deltas(
            initial_traffic, end_traffic,
            unit_bytes=getattr(args, "counter_unit_bytes", 1),
            min_bytes=getattr(args, "min_traffic_bytes", 0),
        )
        useful = args.iterations * args.topk * width * 4 * planes
        route_delta = {
            key: value - route_before.get(key, 0)
            for key, value in (transfer.stats() if transfer else {}).items()
        }
        read_pages = args.iterations * step_pages * planes if owner else 0
        if mode:
            verify_read_route(
                mode, args.device, (route_delta,), pages=read_pages, selected_bytes=useful,
                materializations=sdk_delta.get("materializations", 0),
            )
        return {
            "latency_us": percentiles(samples),
            "ops_per_s": args.iterations / seconds,
            "useful_MiB_per_s": useful / seconds / 2**20,
            "measured_wall_ns": wall_ns,
            "verification_ns": verification_ns,
            "wall_useful_MiB_per_s": useful * 1e9 / (wall_ns * 2**20),
            "requested_row_bytes": useful,
            "port_counters": counters,
            "observed_counter_bytes": counters[0]["bytes"] if len(counters) == 1 else None,
            "traffic_counter": counters[0]["path"] if len(counters) == 1 else None,
            "referenced_page_bytes": size * read_pages,
            "leased_page_bytes": size * (read_pages - route_delta.get("read_rh2d_pages", 0)),
            "transfer_profile_measured": route_delta,
            "rail_profile_measured": {
                rail: {k: v - rails_before.get(rail, {}).get(k, 0) for k, v in stats.items()}
                for rail, stats in (rail_stats() if callable(rail_stats) else {}).items()
            },
            "window_peak_bytes": store.peak_window_bytes,
            "transfer_profile_including_warmup": transfer.stats() if transfer else {},
            "batch_plan": batch_plan,
            "sdk_profile_measured": sdk_delta,
            "iterations": args.iterations,
            "pages_per_step": step_pages,
            "concurrency": args.concurrency,
            "verified_placement_objects": len(objects)
            if owner and args.owner_id
            else 0,
            "pattern": args.pattern,
            "source": args.source,
            "workload": args.bench_workload,
        }


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--backend", choices=("fixture", "datasystem"), required=True)
    p.add_argument(
        "--phase", choices=("prepare", "check", "bench", "all", "purge"), default="all"
    )
    p.add_argument("--config", type=Path)
    p.add_argument("--mode", choices=("staged", "required"),
                   help="use this DataSystem read mode and verify it during pool check/bench")
    p.add_argument(
        "--verify-all-shards",
        action="store_true",
        help="after sparse checks, read every stored byte and receipt",
    )
    p.add_argument(
        "--owner-id", help="expected DataSystem worker ID for payload placement"
    )
    p.add_argument(
        "--consumer-id",
        help="reject an existing consumer replica before the first read",
    )
    p.add_argument("--run-id", required=True)
    p.add_argument("--device", choices=("cpu", "cuda"), required=True)
    p.add_argument("--rows", type=int, default=64)
    p.add_argument("--width", type=int, default=96)
    p.add_argument("--pages", type=int, default=8)
    p.add_argument("--iterations", type=int, default=40)
    p.add_argument("--warmup", type=int, default=4)
    p.add_argument("--topk", type=int, default=8)
    p.add_argument(
        "--pages-per-step",
        type=int,
        default=1,
        help="distinct source pages sharing the total top-k row count in a benchmark operation",
    )
    p.add_argument("--concurrency", type=int, default=1)
    p.add_argument("--pattern", choices=("first-read", "repeat"), default="repeat")
    p.add_argument("--source", choices=("host", "pool", "pinned"), default="pool")
    p.add_argument(
        "--bench-workload",
        choices=("gather", "attention"),
        default="gather",
        help="measure one KV plane or both planes plus one sparse attention layer step",
    )
    p.add_argument(
        "--traffic-counter",
        type=Path, action="append", metavar="PATH",
        help="repeat for distinct physical ports on the same side and direction, using the same unit. "
             "The measured wall interval includes correctness checks and both counter snapshots.",
    )
    p.add_argument("--counter-unit-bytes", type=int, default=1,
                   help="bytes per tick for every selected counter")
    p.add_argument("--min-traffic-bytes", type=int, default=0,
                   help="minimum observed byte increase required on each selected counter")
    p.add_argument(
        "--require-rh2d", action="store_true",
        help="require direct reads for every measured gather and zero reader-side SDK payload materializations",
    )
    args = p.parse_args(argv)
    if args.mode and (args.backend != "datasystem" or args.source != "pool"):
        p.error("--mode requires a DataSystem pool source")
    if args.mode == "staged" and args.require_rh2d:
        p.error("--mode staged conflicts with --require-rh2d")
    host_only = args.phase in ("prepare", "purge")
    if args.mode == "required" and not host_only:
        args.require_rh2d = True
    if (
        min(args.width, args.pages, args.iterations, args.concurrency, args.topk) < 1
        or args.rows < 2
        or not 1 <= args.pages_per_step <= args.topk
        or args.topk > args.rows * args.pages_per_step
        or (args.pattern == "repeat" and args.pages_per_step > args.pages)
        or args.warmup < 0
    ):
        p.error("invalid workload dimensions")
    if args.consumer_id and not args.owner_id:
        p.error("--consumer-id requires --owner-id")
    if args.require_rh2d and not (
        args.backend == "datasystem" and args.device == "cuda"
        and (args.phase in ("check", "bench") or (args.phase == "all" and args.mode == "required"))
        and args.source == "pool" and args.owner_id and args.consumer_id
        and args.owner_id != args.consumer_id and not args.verify_all_shards
    ):
        p.error(
            "RH2D read verification requires a CUDA DataSystem pool check/bench with distinct "
            "owner and consumer IDs (--mode required also supports --phase all). "
            "Run full-shard verification separately."
        )
    if args.owner_id and args.backend != "datasystem":
        p.error("placement checks require DataSystem")
    if (
        args.min_traffic_bytes < 0
        or args.counter_unit_bytes < 1
        or (args.min_traffic_bytes and not args.traffic_counter)
    ):
        p.error("traffic gate requires a monotonic counter and a positive unit")
    if len(args.traffic_counter or ()) > 1 and args.phase not in ("bench", "all"):
        p.error("multiple port counters require a benchmark. Select --phase bench or all")
    if args.source == "pinned" and args.device != "cuda":
        p.error("pinned PCIe baseline requires CUDA")
    if args.device == "cuda" and not torch.cuda.is_available():
        p.error("CUDA device requested but unavailable")
    if args.backend == "fixture" and args.phase in ("prepare", "check", "purge"):
        p.error("fixture uses process-local memory, use --phase all or bench")
    if args.device == "cuda":
        torch.set_float32_matmul_precision("highest")
        torch.cuda.reset_peak_memory_stats()
    size = args.rows * args.width * 4
    if args.backend == "datasystem":
        if args.config is None:
            p.error("--config is required for DataSystem")
        config = json.loads(args.config.read_text())
        if args.mode:
            config["rh2d_mode"] = args.mode
        if args.require_rh2d and config.get("rh2d_mode") != "required":
            p.error("--require-rh2d requires rh2d_mode=required in the configuration")
        if args.mode or args.require_rh2d:
            config["profile"] = True
        store = open_store(config, host_only=host_only)
        expected_mode = "staged" if host_only else ("required" if args.require_rh2d else args.mode)
        if expected_mode and getattr(store, "rh2d_mode", "staged") != expected_mode:
            raise RuntimeError(f"DataSystem session did not select {expected_mode} mode")
    else:
        store = fixture_store(size * args.concurrency)
    prefix = hashlib.sha256(
        f"{args.run_id}:{args.rows}:{args.width}:f32:kv-v1".encode()
    ).hexdigest()
    result = {
        "backend": args.backend,
        "rh2d_mode": getattr(store, "rh2d_mode", "staged"),
        "requested_mode": args.mode,
        "require_rh2d": args.require_rh2d,
        "device": args.device,
        "arch": platform.machine(),
        "torch": str(torch.__version__),
        "gpu": torch.cuda.get_device_name() if args.device == "cuda" else None,
        "run_id": args.run_id,
        "native_library": os.getenv("HISPARSE_OPS_LIBRARY"),
        "expected_owner_id": args.owner_id,
        "rows_per_page": args.rows,
        "row_width_f32": args.width,
        "topk": args.topk,
        "prefix_pages": args.pages,
    }
    if args.phase == "purge":
        keys = [page_name(prefix, i) for i in range(args.pages)]
        store.purge_offline(
            [op for key in keys for op in (key, key + "/key", key + "/value")]
        )
        if any(store.resolve(keys)):
            raise AssertionError(
                "a test manifest is still visible after offline cleanup"
            )
        result["purged_test_pages"] = len(keys)
    if args.phase in ("prepare", "all"):
        result["prefill"] = prepare(store, args, prefix)
        result["prefill_pages"] = args.pages
    if args.phase in ("check", "all"):
        result["check"] = check(store, args, prefix)
    if args.phase in ("bench", "all"):
        result["bench"] = benchmark(store, args, prefix)
    if store.window_used:
        raise AssertionError("window still pinned at normal exit")
    result["sdk_profile"] = store.profile_snapshot()
    result["process_peak_rss_bytes"] = (
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    )
    result["pinned_budget"] = pinned_budget_stats()
    if result["pinned_budget"]["reserved_bytes"]:
        raise AssertionError("pinned memory reservation is still active")
    if args.device == "cuda":
        result["cuda_peak_allocated_bytes"] = torch.cuda.max_memory_allocated()
        result["cuda_peak_reserved_bytes"] = torch.cuda.max_memory_reserved()
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
