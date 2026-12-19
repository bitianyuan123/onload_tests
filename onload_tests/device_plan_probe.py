"""Replay the same bound resident gather with changing device-generated miss metadata."""

import argparse
import json
from time import perf_counter_ns

import numpy as np
import torch

from hisparse_onload.device_plan import (
    BAD_COUNT,
    BAD_DESTINATION,
    BAD_SOURCE,
    CONFLICT,
    UNBOUND,
    DeviceRowPlan,
)


def _timed(step, steps, cuda):
    if cuda:
        events = [torch.cuda.Event(enable_timing=True) for _ in range(steps + 1)]
        for event in events:
            event.record()
        events[-1].synchronize()
    stamps = [0] * (steps + 1)
    start = perf_counter_ns()
    if cuda:
        events[0].record()
        for i in range(steps):
            step()
            events[i + 1].record()
        events[-1].synchronize()
    else:
        stamps[0] = start
        for i in range(steps):
            step()
            stamps[i + 1] = perf_counter_ns()
    elapsed = perf_counter_ns() - start
    samples = (
        [events[i].elapsed_time(events[i + 1]) * 1000 for i in range(steps)]
        if cuda
        else np.diff(stamps) / 1000
    )
    p50, p95, p99 = np.percentile(samples, [50, 95, 99])
    return {
        "p50_us": float(p50),
        "p95_us": float(p95),
        "p99_us": float(p99),
        "wall_mean_us": elapsed / (1000 * steps),
        "clock": "cuda_event" if cuda else "host",
    }


def run(
    *,
    device="cpu",
    mode=None,
    dense=False,
    batch=8,
    capacity=32,
    misses=8,
    width=1152,
    steps=100,
    warmup=10,
    seed=17,
):
    if min(batch, capacity, width, steps, warmup) < 1 or not 0 <= misses <= capacity:
        raise ValueError("use positive sizes and 0 <= misses <= capacity")
    cuda = device == "cuda"
    if device not in ("cpu", "cuda") or (cuda and not torch.cuda.is_available()):
        raise RuntimeError("requested device is unavailable")
    mode = mode or ("graph" if cuda else "eager")
    if mode not in ("graph", "eager") or (mode == "graph" and not cuda):
        raise ValueError("graph replay requires CUDA")
    n = batch * capacity
    if width > 65536 or n * width > 128 << 20 or n > 1 << 22:
        raise ValueError("resident probe exceeds its allocation budget")

    generator = torch.Generator().manual_seed(seed)
    source = torch.randint(0, 255, (n, width), generator=generator, dtype=torch.uint8)
    pool = torch.full((batch, 2, capacity, width), 255, dtype=torch.uint8, device=device)
    src = torch.empty((batch, capacity), dtype=torch.int64, device=device)
    dst = torch.empty_like(src, dtype=torch.int32)
    counts = torch.empty(batch, dtype=torch.int32, device=device)
    mapping = None if dense else torch.empty(batch, dtype=torch.int32, device=device)
    attention = torch.empty_like(dst)
    plan = DeviceRowPlan(
        source.to(device),
        pool[:, 1],
        src,
        dst,
        counts,
        row_map=mapping,
        map_block_rows=1 if dense else capacity,
    )
    positions = torch.arange(n).reshape(batch, capacity)
    block_map = torch.arange(batch - 1, -1, -1, dtype=torch.int32)
    target = positions.flip(1).int()

    def load(count, shift=0):
        pool.fill_(255)
        src.copy_((positions + shift) % n)
        dst.copy_(target)
        counts.fill_(count)
        if mapping is not None:
            mapping.copy_(block_map)
        attention.copy_(target)

    def submit():
        plan.run()
        plan.mask_attention_(attention)

    load(misses)
    graph = None
    step = submit
    if mode == "graph":
        stream = torch.cuda.Stream()
        stream.wait_stream(torch.cuda.current_stream())
        with torch.cuda.stream(stream):
            submit()
        stream.synchronize()
        plan.check()
        graph = torch.cuda.CUDAGraph()
        with torch.cuda.graph(graph, stream=stream):
            submit()
        step = graph.replay

    def check_rows(count, shift):
        plan.check()
        physical = (positions[:, :count] + shift) % n
        if mapping is not None:
            physical = block_map[physical // capacity].long() * capacity + physical % capacity
        expected = torch.full_like(pool, 255, device="cpu")
        expected[:, 1, capacity - count :] = source[physical.flip(1)]
        if not torch.equal(pool.cpu(), expected) or not torch.equal(attention.cpu(), target):
            raise AssertionError("wrong payload, modified guard or invalid attention row")

    passed = []
    for label, count, shift in (("partial", misses, 0), ("full", capacity, 1), ("zero", 0, 0)):
        load(count, shift)
        step()
        check_rows(count, shift)
        passed.append(label)

    def check_failure(name, code):
        step()
        if int(plan.status) != code or not bool((attention == -1).all()) or not bool((pool == 255).all()):
            raise AssertionError(f"{name}: invalid plan escaped or modified destination")
        passed.append(name)

    if mapping is not None:
        load(1)
        mapping[0].fill_(-1)
        check_failure("unbound", UNBOUND)
        plan.reset()
    load(1)
    src[0, 0].fill_(n)
    check_failure("source", BAD_SOURCE)
    load(1)
    check_failure("sticky", BAD_SOURCE)
    plan.reset()
    load(1)
    counts[0].fill_(capacity + 1)
    check_failure("count", BAD_COUNT)
    plan.reset()
    load(1)
    dst[0, 0].fill_(n)
    check_failure("destination", BAD_DESTINATION)
    if n > 1:
        plan.reset()
        load(capacity)
        dst.reshape(-1)[1].copy_(dst.reshape(-1)[0])
        check_failure("conflict", CONFLICT)

    plan.reset()
    load(misses)
    for _ in range(warmup):
        step()
    check_rows(misses, 0)
    timings = _timed(step, steps, cuda)
    check_rows(misses, 0)
    if graph is not None:
        graph.reset()
    return dict(
        workload="resident_device_rows",
        device=device,
        mode=mode,
        dense=dense,
        torch=torch.__version__,
        seed=seed,
        batch=batch,
        capacity=capacity,
        misses_per_request=misses,
        row_bytes=width,
        payload_bytes=batch * misses * width,
        workspace_bytes=plan.workspace_bytes,
        steps=steps,
        warmup=warmup,
        checks=passed + ["recovered", "guard"],
        transport=False,
        **timings,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--mode", choices=("eager", "graph"))
    parser.add_argument("--dense", action="store_true", help="bind consecutive source rows without a map")
    for option, default in (
        ("batch", 8),
        ("capacity", 32),
        ("misses", 8),
        ("width", 1152),
        ("steps", 100),
        ("warmup", 10),
        ("seed", 17),
    ):
        parser.add_argument("--" + option, type=int, default=default)
    print(json.dumps(run(**vars(parser.parse_args())), sort_keys=True))


if __name__ == "__main__":
    main()
