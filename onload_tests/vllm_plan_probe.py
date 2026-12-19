"""Measure the vLLM host-plan boundary with the same native resolver output."""

import argparse
import json
from time import perf_counter_ns, thread_time_ns

import numpy as np
import torch


def _verify_resident_gather(rows, expected):
    from hisparse_onload.device_plan import DeviceRowPlan

    n = rows.source.numel()
    dev = rows.source.device
    source = (
        torch.arange(n * 16, dtype=torch.int64, device=dev)
        .view(n, 16)
        .remainder(251)
        .byte()
    )
    destination = torch.full_like(source, 255)
    plan = DeviceRowPlan(
        source, destination, rows.source, rows.destination, rows.counts, logical_base=64
    )
    plan.run()
    plan.check()
    reference = torch.full_like(source, 255, device="cpu")
    if expected:
        coords = torch.tensor(expected)
        reference[coords[:, 1]] = source.cpu()[coords[:, 0] - 64]
    if not torch.equal(reference, destination.cpu()):
        raise AssertionError("vLLM host and resident row plans disagree")


def run(
    *,
    device="cpu",
    mode="auto",
    batch=8,
    capacity=128,
    misses=8,
    affinity=False,
    warmup=20,
    steps=200,
    profile=False,
):
    from vllm.v1.hisparse.plan_export import HostPlanExporter, MissRows

    if (
        min(batch, capacity, steps, warmup) <= 0
        or not 0 <= misses <= capacity
        or batch * capacity > 1 << 20
    ):
        raise ValueError("invalid resolver plan dimensions or iteration count")
    if device not in ("cpu", "cuda") or (
        device == "cuda" and not torch.cuda.is_available()
    ):
        raise ValueError("requested device unavailable")
    exporter = HostPlanExporter(mode)
    slab = torch.empty((batch + 2, 2 * capacity + 1), dtype=torch.int32, device=device)
    rows = MissRows.bind(slab[1:-1])
    ids = torch.arange(batch * capacity, device=device, dtype=torch.int32)
    rows.source.copy_((ids + 64).view(batch, capacity))
    rows.destination.copy_(ids.flip(0).view(batch, capacity))
    rows.counts.fill_(misses)
    opts = {}
    if affinity:
        reqs = torch.arange(batch, device=device, dtype=torch.int32)
        opts = {"requests": reqs.flip(0), "states": reqs + 17}
    expected = HostPlanExporter("compact").decode(rows, **opts)

    def step():
        return exporter.decode(rows, **opts)

    if step() != expected or len(expected) != batch * misses:
        raise AssertionError("count or physical plan mismatch")
    _verify_resident_gather(rows, expected)
    rows.counts.zero_()
    if step() or len(expected) != batch * misses:
        raise AssertionError("stale plan following an empty resolver output")
    rows.counts.fill_(misses)
    for _ in range(warmup):
        step()
    if device == "cuda":
        torch.cuda.synchronize()
    durations = np.empty(steps)
    t_cpu = thread_time_ns()
    for i in range(steps):
        start = perf_counter_ns()
        step()
        durations[i] = (perf_counter_ns() - start) / 1000
    cpu = (thread_time_ns() - t_cpu) / (1000 * steps)
    if step() != expected:
        raise AssertionError("resolver data changed")
    data_bytes = 4 * (batch * (2 * capacity + 1) + 2 * batch * int(affinity))
    effective = (
        mode
        if mode != "auto"
        else ("packed" if data_bytes <= exporter.max_bytes else "compact")
    )
    result = dict(
        device=device,
        mode=mode,
        effective=effective,
        batch=batch,
        capacity=capacity,
        misses_per_row=misses,
        affinity=affinity,
        steps=steps,
        correct=True,
        resident_cross_check=True,
        packed_input_bytes=data_bytes,
        compact_result_bytes=4 * batch * misses * (2 + int(affinity)),
        clock="host_export_only",
        thread_cpu_mean_us=cpu,
        **{f"p{p}_us": float(np.percentile(durations, p)) for p in (50, 95, 99)},
    )
    if profile:
        activities = [torch.profiler.ProfilerActivity.CPU]
        if device == "cuda":
            activities.append(torch.profiler.ProfilerActivity.CUDA)
        with torch.profiler.profile(activities=activities) as prof:
            for _ in range(10):
                step()
        markers = ("synchron", "memcpy", "nonzero", "aten::cat", "aten::copy_", "item")
        result["separate_profile_10_calls"] = {
            event.key: event.count
            for event in prof.key_averages()
            if any(name in event.key.lower() for name in markers)
        }
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--mode", choices=("auto", "packed", "compact"), default="auto")
    parser.add_argument("--batch", type=int, default=8)
    parser.add_argument("--capacity", type=int, default=128)
    parser.add_argument("--misses", type=int, default=8)
    parser.add_argument("--steps", type=int, default=200)
    parser.add_argument("--warmup", type=int, default=20)
    parser.add_argument("--affinity", action="store_true")
    parser.add_argument("--profile", action="store_true")
    print(json.dumps(run(**vars(parser.parse_args())), sort_keys=True))


if __name__ == "__main__":
    main()
