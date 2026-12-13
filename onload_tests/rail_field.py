"""Field-only B-to-A WRITE checks. A hardware trace is needed to attest the route."""

import argparse
import hashlib
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from importlib.metadata import entry_points
from numbers import Integral
from pathlib import Path
from threading import local

import numpy as np
import torch

from hisparse_onload import DrainError, PageTransfer, RowLayout, open_store
from hisparse_onload.bridge import _release_device_read
from hisparse_onload.ops import DrainedWriteError, _quarantined
from hisparse_onload.providers import MissingProviderEntry, multirail_settings
from hisparse_onload.routing import request_scope
from . import provider_view_probe, two_host


def select_config(base, rails, total_depth=None):
    if base.get("rh2d_mode") != "required" or base.get("rh2d_provider") != "multirail":
        raise ValueError("field runs require the multirail provider in required mode")
    options = base["rh2d_multirail"]
    if not rails or len(rails) != len(set(rails)) or not set(rails).issubset(options["rails"]):
        raise ValueError("select distinct rail names from the installed configuration")
    selected = {**options, "rails": rails}
    if total_depth is not None:
        depth, remainder = divmod(total_depth, len(rails))
        if remainder or not 0 < depth <= options.get("queue_depth", 8):
            raise ValueError("split total depth evenly within the configured per-rail depth")
        selected["queue_depth"] = depth
        selected["require_queue_depth"] = True
    return {**base, "profile": True, "rh2d_multirail": selected}


def check_rails(profile, rails, selected_bytes, require_sge=False):
    delivered = 0
    used_multi_sge = False
    for rail in rails:
        stats = profile.get(rail, {})
        posted = stats.get("posted_bytes", 0)
        wrs = stats.get("posted_wrs", 0)
        if (posted <= 0 or posted != stats.get("completed_bytes") or wrs <= 0
                or wrs != stats.get("completed_wrs") or stats.get("cq_errors", 0)):
            raise AssertionError(f"incomplete WRITE accounting for {rail}: {stats}")
        delivered += posted
        used_multi_sge |= stats.get("posted_sges", 0) > wrs
    if delivered != selected_bytes or any(
        counters.get("posted_bytes", 0) for rail, counters in profile.items() if rail not in rails
    ):
        raise AssertionError("rail WRITE byte totals differ from selected bytes")
    if require_sge and not used_multi_sge:
        raise AssertionError("no measured WRITE combined multiple source SGEs")


def rail_deltas(before, after):
    return {rail: {k: v - before.get(rail, {}).get(k, 0) for k, v in counts.items()}
            for rail, counts in after.items()}


def _gpu_readback(reader, ref, run_id, guard):
    stream = torch.cuda.Stream()
    with torch.cuda.stream(stream):
        slab = torch.full((ref.size + 2 * guard,), 255, dtype=torch.uint8, device=stream.device)
        view = slab.narrow(0, guard, ref.size)
        view_id = hashlib.sha256(f"{run_id}\0gpu-view\0{view.data_ptr():x}\0{view.numel()}".encode()).hexdigest()
        layout = RowLayout.linear(1, ref.size)
        reader.gather(ref, view, layout, layout, [(0, 0)], stream=stream, request_id=run_id)
        consumed = torch.bitwise_not(slab)
        return consumed.cpu(), view_id


def single_gpu_view(store, args):
    if store.rh2d_mode != "required":
        raise AssertionError("GPU subview requires a direct-read session")
    seed = int.from_bytes(hashlib.sha256(args.run_id.encode()).digest()[:8], "little")
    size, guard = args.message_bytes, 64
    expected = torch.from_numpy(np.random.default_rng(seed).integers(0, 255, size=size, dtype=np.uint8))
    request = store.private_request()
    with two_host.closing_request(request):
        ref = request.put(args.run_id, expected.numpy())
        if provider_view_probe._holders(request.store, ref) != {args.owner_id}:
            raise AssertionError("new source must be solely on the expected owner")
        source_id = hashlib.sha256(f"{args.run_id}\0source-key\0{ref.key}".encode()).hexdigest()
        reader = PageTransfer(request.store, profile=True)
        sdk_before = store.profile_snapshot()
        before = store.device_read_stats()
        initial = two_host.read_port_counters(args.traffic_counter)
        consumed, view_id = _gpu_readback(reader, ref, args.run_id, guard)
        final = two_host.read_port_counters(args.traffic_counter)
        profile = rail_deltas(before, store.device_read_stats())
        sdk_after = store.profile_snapshot()
        if consumed.numel() != size + guard * 2 or not torch.equal(consumed[guard:-guard], expected.bitwise_not()):
            raise AssertionError("consumer stream observed incorrect GPU payload")
        if consumed[:guard].any() or consumed[-guard:].any():
            raise AssertionError("GPU subview guard was overwritten")
        materializations = sdk_after.get("materializations", 0) - sdk_before.get("materializations", 0)
        materialized = sdk_after.get("materialized_bytes", 0) - sdk_before.get("materialized_bytes", 0)
        stats = reader.stats()
        two_host.verify_direct_reads([stats], pages=1, selected_bytes=size, materializations=materializations)
        if materialized or provider_view_probe._holders(request.store, ref) != {args.owner_id}:
            raise AssertionError("GPU probe found receiver materialization or unexpected replica")
        check_rails(profile, args.rail, size)
        base, extra = divmod(size, len(args.rail))
        shares = {rail: base + int(i < extra) for i, rail in enumerate(args.rail)}
        if any(profile[rail]["completed_bytes"] != n for rail, n in shares.items()):
            raise AssertionError("per-rail completed bytes differ from the planned single-view stripes")
    if store.window_used:
        raise AssertionError("private request left reader window occupied")
    return dict(message_bytes=size, requested_row_bytes=size, rail_profile_measured=profile,
                port_counters=two_host.port_counter_deltas(initial, final, unit_bytes=args.counter_unit_bytes,
                                                          min_bytes=args.min_traffic_bytes),
                single_gpu_view=dict(subview_offset_bytes=guard, subview_bytes=size, guard_bytes_each=guard,
                                     checked_guard_bytes=guard * 2, expected_bytes_by_rail=shares,
                                     read_rh2d_pages=stats["read_rh2d_pages"],
                                     fallback_pages=stats.get("read_rh2d_fallback_pages", 0),
                                     materialized_bytes=materialized, owner_only_before_and_after=True,
                                     consumer_kernel_checked=True, window_bytes=store.window_used,
                                     source_key_id=source_id, destination_view_id=view_id))


def host_gather(store, ref, dst, spans):
    lease = store.acquire_device_read(ref)
    try:
        lease.prepare_plan(dst, spans, stream=None)
    except BaseException:
        _release_device_read(lease, dst, None)
        raise
    complete = None
    try:
        complete = lease.submit_gather(dst, spans, stream=None)
        copied = complete.wait_visible()
        if isinstance(copied, bool) or not isinstance(copied, Integral) or not 0 <= copied <= dst.numel():
            raise ValueError("unknown host WRITE completion")
    except DrainedWriteError:
        _release_device_read(lease, dst, None)
        raise
    except BaseException as exc:
        _quarantined.append((lease, dst, spans, complete))
        raise DrainError("unable to confirm that every host WRITE has drained") from exc
    _release_device_read(lease, dst, None)
    if copied != dst.numel():
        raise RuntimeError("short host WRITE")


def bulk_write(store, args):
    size = args.message_bytes
    rng = np.random.default_rng(2026)
    expected = torch.from_numpy(rng.integers(0, 256, size=size, dtype=np.uint8))
    layout = RowLayout.linear(1, size)
    spans = np.array([[0, 0, size]], dtype=np.int64)
    spans.setflags(write=False)
    guard = 64
    gpu = args.target == "gpu"
    workers = local()
    request = store.private_request()
    with two_host.closing_request(request):
        ref = request.put(args.run_id, expected.numpy())
        two_host.verify_owner(request.store, [ref], args)
        reader = PageTransfer(request.store, profile=True)

        def one(i):
            if not hasattr(workers, "stream"):
                workers.stream = torch.cuda.Stream() if gpu else None
            stream = workers.stream
            with request_scope(str(i)), torch.cuda.stream(stream) if gpu else nullcontext():
                buffer = torch.full((size + 2 * guard,), 0xCD, dtype=torch.uint8, device="cuda" if gpu else "cpu")
                dst = buffer[guard:-guard]
                if gpu:
                    stream.synchronize()
                begin = time.perf_counter_ns()
                if gpu:
                    reader.gather(ref, dst, layout, layout, [(0, 0)], stream=stream)
                    stream.synchronize()
                else:
                    host_gather(request.store, ref, dst, spans)
                elapsed = time.perf_counter_ns() - begin
                readback = buffer.cpu()
                if not torch.equal(readback[guard:-guard], expected):
                    raise AssertionError("B-to-A WRITE payload mismatch")
                if not ((readback[:guard] == 0xCD).all() and (readback[-guard:] == 0xCD).all()):
                    raise AssertionError("destination guard was modified")
                return elapsed / 1000

        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            list(pool.map(one, range(args.warmup)))
            sdk_before = store.profile_snapshot().get("materializations", 0)
            rails_before = store.device_read_stats()
            start = time.perf_counter_ns()
            initial = two_host.read_port_counters(args.traffic_counter)
            elapsed = list(pool.map(one, range(args.warmup, args.warmup + args.iterations)))
            final = two_host.read_port_counters(args.traffic_counter)
            wall_ns = time.perf_counter_ns() - start
        totals = store.device_read_stats()
        profile = rail_deltas(rails_before, totals)
        if store.profile_snapshot().get("materializations", 0) != sdk_before:
            raise AssertionError("receiver SDK materialized payload during measurement")
        delivered = args.iterations * size
        return {
            "message_bytes": size, "requested_row_bytes": delivered,
            "measured_wall_ns": wall_ns, "wall_useful_MiB_per_s": delivered * 1e9 / wall_ns / 2**20,
            "latency_us": two_host.percentiles(elapsed),
            "port_counters": two_host.port_counter_deltas(
                initial, final, unit_bytes=args.counter_unit_bytes, min_bytes=args.min_traffic_bytes,
            ),
            "rail_profile_measured": profile,
        }


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--target", choices=("dram", "gpu", "onload"), required=True)
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--owner-id", required=True)
    p.add_argument("--consumer-id", required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--rail", action="append", required=True)
    p.add_argument("--traffic-counter", action="append", type=Path, default=[])
    p.add_argument("--endpoint-only", action="store_true",
                   help="diagnose allocation/queue behavior without a physical-port verdict")
    p.add_argument("--counter-unit-bytes", type=int, default=1)
    p.add_argument("--min-traffic-bytes", type=int, default=1)
    p.add_argument("--message-bytes", type=int, default=1 << 20)
    p.add_argument("--single-gpu-view", action="store_true",
                   help="verify one directly written guarded GPU view through one or two rails")
    p.add_argument("--require-sge", action="store_true", help="require an onload WR with multiple source SGEs")
    p.add_argument("--batch-control", choices=("on", "off"), help="batch owner control calls when supported")
    p.add_argument("--iterations", type=int)
    p.add_argument("--warmup", type=int)
    p.add_argument("--concurrency", type=int)
    p.add_argument("--total-depth", type=int, help="divide this in-flight WR budget across selected rails")
    args = p.parse_args(argv)
    if args.single_gpu_view and (args.target != "gpu" or len(args.rail) not in (1, 2)
            or args.iterations not in (None, 1) or args.warmup not in (None, 0) or args.concurrency not in (None, 1)):
        p.error("--single-gpu-view requires GPU, one or two rails, one iteration, no warmup and concurrency one")
    for name, default, probe in (("iterations", 256, 1), ("warmup", 8, 0), ("concurrency", 2, 1)):
        if getattr(args, name) is None:
            setattr(args, name, probe if args.single_gpu_view else default)
    if args.require_sge and args.target != "onload":
        p.error("--require-sge measures the sparse onload workload")
    if (args.owner_id == args.consumer_id or min(args.message_bytes, args.iterations, args.counter_unit_bytes,
                                                args.min_traffic_bytes, args.concurrency) <= 0
            or args.warmup < 0 or len(args.traffic_counter) != (0 if args.endpoint_only else len(args.rail))):
        p.error("distinct workers, one physical counter per rail and positive measurement dimensions are required")
    record = {"run_id": args.run_id, "target": args.target, "rails": args.rail,
              "iterations": args.iterations, "warmup": args.warmup, "concurrency": args.concurrency,
              "physical_counters_requested": not args.endpoint_only}
    try:
        config = select_config(json.loads(args.config.read_text()), args.rail, args.total_depth)
        if args.single_gpu_view and len(args.rail) > 1:
            _, _, _, options = multirail_settings(config["rh2d_multirail"])
            if args.message_bytes < max(len(args.rail), options["stripe_threshold_bytes"]):
                raise ValueError("dual GPU probe message must reach stripe_threshold_bytes and cover both rails")
        if args.batch_control:
            config["rh2d_multirail"]["batch_control"] = args.batch_control == "on"
        record["batch_control"] = config["rh2d_multirail"].get("batch_control", True)
        transport = config["rh2d_multirail"]["transport"]
        record["transport"] = transport
        record["per_rail_depth"] = config["rh2d_multirail"].get("queue_depth")
        if not entry_points(group="hisparse_onload.rail_transports", name=transport):
            raise NotImplementedError(f"no installed rail transport {transport!r}")
        if args.target != "dram" and not torch.cuda.is_available():
            raise NotImplementedError("CUDA destination is unavailable")
        try:
            store = open_store(config)
        except ModuleNotFoundError as exc:
            raise NotImplementedError(f"required SDK or transport module unavailable: {exc.name}") from exc
        if not callable(getattr(store, "device_read_stats", None)):
            raise NotImplementedError("installed DataSystem SDK does not expose multirail counters")
        if args.single_gpu_view:
            result = single_gpu_view(store, args)
            print(json.dumps({**record, "status": "GPU_VIEW_VERIFIED", "result": result}))
            return 0
        if args.target == "onload":
            torch.set_float32_matmul_precision("highest")
            args.device = "cuda"
            args.source = "pool"
            args.require_rh2d = True
            args.bench_workload = "attention"
            args.pattern = "first-read"
            args.rows, args.width = 64, 144
            args.pages, args.topk, args.pages_per_step = 8, 8, 4
            result = two_host.benchmark(store, args, args.run_id)
        else:
            result = bulk_write(store, args)
        check_rails(result["rail_profile_measured"], args.rail, result["requested_row_bytes"], args.require_sge)
        print(json.dumps({**record, "status": "FUNCTIONAL_ONLY" if args.endpoint_only else "MEASURED",
                          "result": result}))
        return 0
    except (NotImplementedError, MissingProviderEntry) as exc:
        print(json.dumps({**record, "status": "BLOCKED", "reason": str(exc)}))
        return 77
    except Exception as exc:
        print(json.dumps({**record, "status": "FAIL", "reason": f"{type(exc).__name__}: {exc}"}))
        return 1


if __name__ == "__main__":
    sys.exit(main())
