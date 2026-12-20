"""Measure the same guarded row plan against vLLM CUDA, torch copies and the mapped gather."""

import argparse
import hashlib
import json
import os
from pathlib import Path
from time import perf_counter_ns, thread_time_ns
from unittest.mock import patch

import numpy as np
import torch

from hisparse_onload import RowLayout, ops
from .pack_probe import _capabilities


def _rows(rows, batch, miss, seed):
    if min(rows, batch, miss) < 1 or rows < miss or batch * miss > 128 or batch * rows >= 2**31:
        raise ValueError("need 1..128 selected rows, enough source rows and int32 offsets")
    rng = np.random.default_rng(seed)
    source = np.concatenate([i * rows + rng.choice(rows, miss, replace=False) for i in range(batch)])
    return np.column_stack((source, np.arange(1, 2 * batch * miss, 2))).astype(np.int32)


def _quantiles(samples):
    data = dict(n=len(samples), p50=float(np.median(samples)), max=max(samples))
    if len(samples) >= 1000:
        data.update(p95=float(np.percentile(samples, 95)), p99=float(np.percentile(samples, 99)))
    return data


def _vllm():
    try:
        import vllm._C  # noqa: F401
    except ModuleNotFoundError as error:
        if error.name != "vllm._C":
            raise
        import vllm._C_stable_libtorch  # noqa: F401
    return torch.ops._C_cache_ops.hisparse_gather_compact


@torch.inference_mode()
def run(rows, miss, batch, row_bytes, warmup, steps, seed):
    pairs = _rows(rows, batch, miss, seed)
    if row_bytes < 16 or row_bytes % 16 or warmup < 0 or steps < 1:
        raise ValueError("need positive samples and 16-byte aligned row size")
    capabilities = _capabilities()
    if not capabilities["cuda"]:
        return dict(status="NO_CUDA")
    kernel = getattr(ops._native(), "hisparse_gather_uva", None)
    if kernel is None:
        return dict(status="NO_UVA_LIBRARY")
    try:
        gather = _vllm()
    except (ImportError, AttributeError, OSError):
        return dict(status="NO_VLLM_CUDA_OP")
    stream = torch.cuda.current_stream()
    count = len(pairs)
    shape = (rows * batch, row_bytes)
    source = torch.empty(shape, dtype=torch.uint8, device="cpu", pin_memory=True)
    rng = np.random.default_rng(seed)
    source.numpy()[:] = rng.integers(0, 255, size=shape, dtype=np.uint8)
    output = torch.empty((1, 2 * count + 1, row_bytes), dtype=torch.uint8, device="cuda")
    expected = np.full(tuple(output.shape), 255, np.uint8)
    expected[0, pairs[:, 1]] = source.numpy()[pairs[:, 0]]
    host = torch.empty(2 * count + batch, dtype=torch.int32, device="cpu", pin_memory=True)
    host[:batch].fill_(miss)
    host[batch:].view(2, count).numpy()[:] = pairs.T
    device = host.to(output.device)
    indices = device[batch:].view(2, batch, miss)
    counts = device[:batch]
    layout = RowLayout.linear(rows, row_bytes)
    hot = RowLayout.linear(2 * count + 1, row_bytes)
    items = [(source, output, layout, hot, pairs)]
    spans = ops.compile_spans(layout, hot, pairs, source.nbytes, output.nbytes)
    inline = ops._uva_plan([(source, output, spans.tolist())], 1)
    begin, end = (torch.cuda.Event(enable_timing=True) for _ in range(2))
    samples = {arm: [] for arm in ("vllm_device", "vllm_upload", "uva_preplanned", "torch_copy", "uva")}
    for step in range(-warmup, steps):
        for arm in (reversed(samples) if step % 2 else samples):
            with patch.dict(os.environ, HISPARSE_UVA_MIN_SPANS=str(int(arm == "uva"))):
                output.fill_(255)
                stream.synchronize()
                ticket = None
                cpu_start = thread_time_ns()
                start = perf_counter_ns()
                begin.record(stream)
                if arm in ("vllm_device", "vllm_upload"):
                    if arm == "vllm_upload":
                        device.copy_(host, non_blocking=True)
                    gather(source, output, indices[0], indices[1], counts)
                elif arm == "uva_preplanned":
                    if kernel(inline.ctypes.data, count, stream.cuda_stream):
                        raise RuntimeError("mapped operator unavailable or failed")
                else:
                    ticket = ops.gather_cached_batch(items, stream=stream)
                end.record(stream)
                submitted = perf_counter_ns()
                end.synchronize()
                if ticket is not None:
                    ticket.wait()
                finished = perf_counter_ns()
                cpu = thread_time_ns() - cpu_start
                if arm == "uva" and getattr(ticket, "mapped_stats", {}).get("read_uva_batches") != 1:
                    raise RuntimeError("UVA fell back to host copies")
                if not np.array_equal(output.cpu().numpy(), expected):
                    raise AssertionError(f"output or guard mismatch for {arm} at iteration {step}")
                if step >= 0:
                    samples[arm].append(dict(wall_ns=finished - start, submit_ns=submitted - start,
                                             thread_cpu_ns=cpu, stream_ns=begin.elapsed_time(end) * 1e6))
    return dict(status="VERIFIED", device=torch.cuda.get_device_name(), rows=rows, miss=miss, batch=batch,
                seed=seed, row_bytes=row_bytes, steps=steps, warmup=warmup, payload_bytes=count * row_bytes,
                vllm_plan_bytes=host.nbytes, inline_used_bytes=count * 24,
                inline_capacity_bytes=24 * (8 if count <= 8 else 32 if count <= 32 else 128),
                expected_sha256=hashlib.sha256(expected).hexdigest(), capabilities=capabilities,
                arms={arm: {k: _quantiles([r[k] for r in values]) for k in values[0]}
                      for arm, values in samples.items()})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name, n in (("rows", 64), ("miss", 16), ("batch", 1), ("row-bytes", 576),
                    ("steps", 100), ("warmup", 10), ("seed", 917)):
        parser.add_argument("--" + name, type=int, default=n)
    parser.add_argument("--output", type=Path, required=True)
    args = vars(parser.parse_args(argv))
    path = args.pop("output")
    with path.open("x") as out:
        result = run(**args)
        print(json.dumps(result, sort_keys=True, allow_nan=False), file=out)
    return 0 if result["status"] == "VERIFIED" else 77


if __name__ == "__main__":
    raise SystemExit(main())
