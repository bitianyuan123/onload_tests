"""Isolate linear DRAM-to-HBM gathers with the same resident bytes and prebuilt miss indices."""

import argparse
from collections import Counter
from hashlib import sha256
import importlib
import json
import os
from pathlib import Path
from threading import Lock
from time import perf_counter_ns, thread_time_ns
from types import SimpleNamespace

import numpy as np

from hisparse_onload import RowLayout, ops
from hisparse_onload.packed_reads import gather_packed
from .owner_hint_bench import _latency
from .staged_c4_sweep import settings


class _Blocked(RuntimeError):
    pass


def _vllm_gather(torch):
    for module in (None, "vllm._C", "vllm._C_stable_libtorch"):
        try:
            if module is not None:
                importlib.import_module(module)
            return torch.ops._C_cache_ops.hisparse_gather_compact
        except (ImportError, AttributeError, OSError, RuntimeError):
            continue
    return None


def _data(rows, hot_rows, misses, row_bytes, seed):
    if (not 0 < misses <= min(rows, hot_rows) or max(rows, hot_rows) >= 2**31
            or row_bytes <= 0 or row_bytes % 16 or seed < 0):
        raise ValueError("expected positive dimensions, unique int32 rows, 16-byte aligned width and a valid seed")
    rng = np.random.default_rng(seed)
    source = rng.integers(0, 256, (rows, row_bytes), dtype=np.uint8)
    indices = rng.choice(rows, misses, replace=False).astype(np.int32)
    slots = rng.choice(hot_rows, misses, replace=False).astype(np.int32)
    expected = np.full((hot_rows + 2, row_bytes), 0xAD, dtype=np.uint8)
    expected[1 + slots] = source[indices]
    return source, expected, indices, slots


def _summarize(times):
    summary = _latency(times)
    if len(times) < 256:
        summary.pop("p99")
    return summary


def _measure(call, verify, reset, stream, warmup, iterations, diagnostic):
    wall, cpu, gpu, counters = [], [], [], Counter()
    events = None
    if diagnostic:
        import torch

        events = torch.cuda.Event(enable_timing=True), torch.cuda.Event(enable_timing=True)
    for step in range(-warmup, iterations):
        reset()
        if stream is not None:
            stream.synchronize()
        if events:
            events[0].record(stream)
        cpu_start = thread_time_ns()
        start = perf_counter_ns()
        ticket, evidence = call()
        if ticket is not None:
            ticket.wait()
        elapsed = perf_counter_ns() - start
        charged = thread_time_ns() - cpu_start
        if events:
            events[1].record(stream)
            events[1].synchronize()
        verify()
        if step < 0:
            continue
        wall.append(elapsed)
        cpu.append(charged)
        counters.update(evidence)
        if events:
            gpu.append(round(events[0].elapsed_time(events[1]) * 1e6))
    return dict(status="VERIFIED", wall_ns=_summarize(wall), thread_cpu_ns=_summarize(cpu),
                stream_envelope_ns=_summarize(gpu) if gpu else None, transfer=dict(counters))


def _cuda(source, expected, indices, slots, layout, pairs, warmup, iterations, diagnostic, reverse):
    try:
        import torch
    except ImportError as exc:
        raise _Blocked("torch unavailable") from exc
    if not torch.cuda.is_available():
        raise _Blocked("CUDA unavailable")
    native = _vllm_gather(torch)
    stream = torch.cuda.Stream()
    host = torch.from_numpy(source).pin_memory()
    host_view = memoryview(host.numpy()).cast("B")
    transfer = SimpleNamespace(profile=True, _lock=Lock(), _counts=Counter())
    lease = SimpleNamespace(view=host_view)
    with torch.cuda.stream(stream):
        guarded = torch.empty(expected.shape, device=stream.device, dtype=torch.uint8)
        hot = guarded[1:-1].unsqueeze(0)
        index = torch.from_numpy(indices[None]).to(device=stream.device)
        target = torch.from_numpy(slots[None]).to(device=stream.device)
        count = torch.tensor([len(indices)], device=stream.device, dtype=torch.int32)
        native_done = torch.cuda.Event(blocking=True)
        item = (None, hot, layout, layout, pairs)

        def call():
            if mode == "vllm":
                if native is None:
                    raise _Blocked("vLLM hisparse_gather_compact unavailable")
                try:
                    native(host, hot, index, target, count)
                    native_done.record(stream)
                    native_done.synchronize()
                except BaseException:
                    try:
                        stream.synchronize()
                    except BaseException as exc:
                        raise ops.DrainError("vLLM gather completion unknown") from exc
                    raise
                return None, {"native_pinned_kernel_calls": 1}
            if mode == "staging":
                done = ops.gather_rows(host_view, hot, layout, layout, pairs, stream=stream)
                return done, {"staging_calls": 1}
            if mode in ("pinned", "pinned_copy"):
                done = ops.gather_cached_batch([(host, hot, layout, layout, pairs)], stream=stream)
                evidence = getattr(done, "lab_counters", {})
                if mode == "pinned" and not evidence.get("read_lab_mapped_cache_batches"):
                    done.wait()
                    raise _Blocked("pinned GPU gather declined")
                return done, evidence
            result = gather_packed(transfer, [lease], [item], stream, ())
            if result is None:
                raise _Blocked("packed path unavailable or rejected")
            _, _, evidence = result
            if mode == "mapped" and not evidence.get("read_lab_mapped_pack_batches"):
                raise _Blocked("mapped staging declined")
            return None, evidence

        def verify():
            if not np.array_equal(guarded.cpu().numpy(), expected):
                raise AssertionError("gather or sentinel mismatch")

        results = {}
        order = ("vllm", "staging", "packed", "mapped", "pinned_copy", "pinned")
        for mode in reversed(order) if reverse else order:
            ops.clear_pack_cache()
            with settings({"HISPARSE_LAB_MAPPED_GATHER": str(int(mode in ("pinned", "mapped")))}):
                try:
                    results[mode] = _measure(call, verify, lambda: guarded.fill_(0xAD), stream,
                                             warmup, iterations, diagnostic)
                except _Blocked as exc:
                    results[mode] = dict(status="BLOCKED", reason=str(exc))
                except ops.DrainError:
                    ops._quarantined.append((host, guarded, stream, index, target, count))
                    raise
            if ops.pinned_budget_stats()["reserved_bytes"]:
                raise RuntimeError("pinned reservation did not drain")
        ops.clear_pack_cache()
        return results


def run(*, device="cpu", rows=1792, hot_rows=512, misses=108, row_bytes=576, warmup=16,
        iterations=128, seed=917, diagnostic=False, reverse=False):
    if warmup < 0 or iterations < 1 or device not in ("cpu", "cuda") or (diagnostic and device != "cuda"):
        raise ValueError("invalid device, diagnostic mode or sample count")
    source, expected, indices, slots = _data(rows, hot_rows, misses, row_bytes, seed)
    pairs = list(zip(indices.tolist(), slots.tolist()))
    layout = RowLayout.linear(1, row_bytes)
    if device == "cuda":
        results = _cuda(source, expected, indices, slots, layout, pairs, warmup, iterations, diagnostic, reverse)
    else:
        guarded = np.empty_like(expected)

        def verify():
            if not np.array_equal(guarded, expected):
                raise AssertionError("host reference mismatch")

        def host():
            return ops.gather_rows(source, guarded[1:-1], layout, layout, pairs), {}

        results = {"host_reference": _measure(host, verify, lambda: guarded.fill(0xAD), None,
                                              warmup, iterations, False)}
    complete = all(v["status"] == "VERIFIED" for v in results.values())
    return dict(status="VERIFIED" if complete else "PARTIAL", evidence="resident_linear_copy_only", device=device,
                rows=rows, hot_rows=hot_rows, misses=misses, row_bytes=row_bytes, selected_bytes=misses * row_bytes,
                iterations=iterations, warmup=warmup, seed=seed, diagnostic=diagnostic, prebuilt_indices=True,
                order=list(results),
                output_sha256=sha256(expected).hexdigest(), input_sha256=sha256(source).hexdigest(),
                plan_sha256=sha256(indices.tobytes() + slots.tobytes()).hexdigest(),
                shared_device_kernel=bool(device == "cuda" and hasattr(ops._native(), "hisparse_copy_device")),
                reuse_bytes=int(os.getenv("HISPARSE_PACK_REUSE_BYTES", "0")), results=results)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--diagnostic", action="store_true")
    parser.add_argument("--reverse", action="store_true")
    for name, default in (("rows", 1792), ("hot-rows", 512), ("misses", 108), ("row-bytes", 576),
                          ("warmup", 16), ("iterations", 128), ("seed", 917)):
        parser.add_argument("--" + name, type=int, default=default)
    parser.add_argument("--output", type=Path)
    args = vars(parser.parse_args(argv))
    output = args.pop("output")
    if output and output.exists():
        parser.error("choose a new output file")
    try:
        result = run(**args)
        code = 0 if result["status"] == "VERIFIED" else 77
    except _Blocked as exc:
        result, code = dict(status="BLOCKED", reason=str(exc)), 77
    except Exception as exc:
        result, code = dict(status="FAILED", reason=type(exc).__name__), 1
    line = json.dumps(result, sort_keys=True, allow_nan=False)
    if output:
        with output.open("x", encoding="utf-8") as out:
            print(line, file=out)
    else:
        print(line)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
