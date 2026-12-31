"""Paired 128-step vLLM HiSparseRuntime microbenchmarks. No synthetic resolver or simulator."""

import argparse
import json
import os
import subprocess
import sys
from dataclasses import asdict, dataclass, replace
from hashlib import sha256
from pathlib import Path
from time import perf_counter_ns as now
from time import process_time_ns, time_ns

import numpy as np

from bw20_sources import placement, source_layer
from shared_decode import scalar_json

MODES = ("hbm", "pinned", "local", "remote")
GROUPS = ("smoke", "batch", "context", "locality", "mixed", "mixed128", "cache", "tune", "holdout",
          "fixedhot", "long", "long256", "pool", "observer", "working", "focus", "pressure", "boundary", "knee", "equalrows")
MIB = 1 << 20


@dataclass(frozen=True)
class Case:
    mode: str
    batch: int
    context: int
    topk: int
    hot_rows: int
    pattern: str
    seed: int
    local_pct: int
    steps: int = 128
    row_bytes: int = 656
    export: str = "packed"
    overlap: bool = True
    cache_pages: int = 0
    commit_bind: bool = True
    verify_rows: int = 0
    local_mib: int = 0

    def key(self):
        return sha256(json.dumps(asdict(self), sort_keys=True).encode()).hexdigest()[:18]

    def footprint(self):
        b, width = self.batch, self.row_bytes
        n = self.context + ((self.steps + 63) // 64) * 64
        full = n * b * width
        ds = self.mode in ("local", "remote", "mixed")
        here = len(placement(b, self.local_pct, self.seed)) if ds else 0
        return {
            "history_per_request": self.context * width,
            "full": full,
            "hbm": ((n if self.mode == "hbm" else self.hot_rows + 64) * b + 64) * width,
            "pinned": full + 64 * width if self.mode == "pinned" else 0,
            "local_ds": here * n * width,
            "remote_ds": (b - here) * n * width if ds else 0,
            "cache": (b - here) * self.cache_pages * 64 * width,
            "topk_rows": b * self.topk,
        }


def cases(group, seed=2027, high=256, export="packed", width=656, sample=0, local_mib=0):
    result = []

    def add(b=16, c=16384, k=1024, pattern="reuse90", hot=None, modes=MODES, **kwargs):
        for mode in modes:
            fraction = int(mode) if isinstance(mode, int) else (100 if mode == "local" else 0)
            name = "mixed" if isinstance(mode, int) else mode
            item = Case(
                name,
                b,
                c,
                k,
                hot or k,
                pattern,
                seed,
                fraction,
                row_bytes=width,
                verify_rows=0 if group == "smoke" else sample,
                export=export,
                local_mib=local_mib,
            )
            result.append(replace(item, **kwargs))

    if group == "smoke":
        add(4, k=512, pattern="seal", modes=(*MODES, 50))
    elif group == "focus":
        for b in dict.fromkeys((16, 64, high)):
            for pat in ("fixed", "reuse90"):
                add(b, pattern=pat)
    elif group == "knee":
        for b in (32, 64, 96, 128, 192, 256):
            add(b)
    elif group == "boundary":
        for b in dict.fromkeys((4, 64, high)):
            add(b, pattern="seal", modes=("pinned", "local", "remote", 50))
    elif group == "equalrows":
        if high != 256:
            raise ValueError("equalrows requires B64, B128 and B256")
        for b, pat in ((64, "scatter"), (128, "reuse50"), (256, "reuse75")):
            add(b, pattern=pat, modes=("pinned", "local", "remote"))
    elif group == "pressure":
        for b in dict.fromkeys((64, high)):
            for pat in ("reuse50", "scatter"):
                add(b, pattern=pat, modes=("pinned", "local", "remote"))
    elif group in ("batch", "holdout"):
        for b in (1, 4, 16, 64, 256):
            add(b)
    elif group == "fixedhot":
        for k in (512, 1024, 4096):
            add(64, 131072, k, hot=4096)
    elif group == "long":
        for b in (1, 4, 16, 64):
            add(b, 131072)
    elif group == "long256":
        add(256, 131072)
    elif group == "pool":
        add(64, 131072, modes=(*MODES, 50))
    elif group == "observer":
        for pattern in ("seal", "reuse90"):
            for verify in (0, 32):
                add(64, 16384, pattern=pattern, verify_rows=verify)
    elif group == "working":
        for n in (16384, 65536, 131072, 262144):
            add(16, n)
    elif group == "context":
        for c in (16384, 131072):
            for k in (512, 1024, 4096):
                for b in (4, 64):
                    add(b, c, k)
    elif group == "locality":
        for pat in ("scatter", "sequential", "reuse50", "reuse95", "fixed", "hotset", "seal"):
            add(16, 131072, pattern=pat)
        for hot in (1024, 4096, 8192):
            add(16, 16384, pattern="hotset", hot=hot)
    elif group in ("mixed", "mixed128"):
        add(high, 16384 if group == "mixed" else 131072, modes=("remote", 25, 50, 75, "local"))
    elif group == "cache":
        for count in (0, 16, 64):
            add(64, 131072, pattern="hotset", modes=("remote",), cache_pages=count)
    elif group == "tune":
        for exp in ("auto", "packed", "uva"):
            add(64, modes=("local", "remote"), export=exp)
        add(64, modes=(50,), overlap=False)
        add(64, modes=(50,))
        add(16, pattern="seal", modes=("remote",), commit_bind=False)
        add(16, pattern="seal", modes=("remote",))
    else:
        raise ValueError("unknown group")
    if len({case.key() for case in result}) != len(result):
        raise ValueError("duplicate case")
    return result


def cohort(case):
    if not case.pattern.startswith("queue-"):
        return 0, case.batch, case.pattern
    _, start, total, pattern = case.pattern.split("-")
    start, total = int(start), int(total)
    if not 0 <= start < start + case.batch <= total <= 512 or pattern != "reuse90":
        raise ValueError("invalid constrained replay rank interval")
    return start, total, pattern


def trace(case):
    """Rolling subsets of a per-request permutation. Never force or simulate a hit."""
    b, k, n = case.batch, case.topk, case.context
    rng = np.random.default_rng(case.seed)
    rank, total, pattern = cohort(case)
    offsets = rng.integers(0, n, size=(total, 1), dtype=np.int64)[rank:rank+b]
    strides = rng.integers(0, n // 2, size=(total, 1), dtype=np.int64)[rank:rank+b] * 2 + 1
    keep = int(pattern[5:]) if pattern.startswith("reuse") else (100 if pattern == "fixed" else 0)
    advance = k - round(k * keep / 100)
    if pattern == "sequential":
        strides.fill(1)
    columns = np.arange(k)
    for step in range(case.steps):
        ids = (offsets + (columns + step * advance) * strides) % n
        if pattern == "hotset":
            # Disjoint sets. 80% rotate in a 4096-row region, the rest over the cold region.
            split = k * 4 // 5
            ids[:, :split] = (offsets + (columns[:split] + step * 61) * strides) % 4096
            ids[:, split:] = 4096 + (offsets + columns[split:] + step * 317) % (n - 4096)
        if pattern == "seal" and step:
            length = min(k, step)
            ids[:, -length:] = n + np.arange(length)
        yield np.ascontiguousarray(ids, dtype=np.int32)


def preflight(case, args):
    f = case.footprint()
    if args.local_mib * MIB < f["local_ds"] or args.remote_mib * MIB < f["remote_ds"]:
        raise BufferError("KV storage budget below payload floor")
    if args.host_mib * MIB < f["pinned"] + f["cache"] or args.gpu_mib * MIB < f["hbm"]:
        raise BufferError("DRAM or HBM budget below payload floor")
    if case.mode not in ("hbm", "pinned") and not args.config:
        raise ValueError("DS requires --config")
    if case.mode in ("remote", "mixed"):
        for name in ("NATIVE_INDEX", "NATIVE_ROWS"):
            if os.getenv("HISPARSE_" + name) != "1":
                raise ValueError("enable native rows and indexing, use 1 for mixed backends")
        if int(os.getenv("HISPARSE_INDEX_CHUNK", "0")) <= 0:
            raise ValueError("configure bounded windows for large batches")
    import torch

    with torch.cuda.device(args.device):
        free, _ = torch.cuda.mem_get_info()
    if free < f["hbm"] + args.reserve_mib * MIB:
        raise BufferError("insufficient free HBM including workspace reserve")


def settings():
    import re

    result = {
        k: v
        for k, v in os.environ.items()
        if k.startswith(("DS_NATIVE_READ_", "DS_NATIVE_SEAL_", "DS_NATIVE_PD_", "HISPARSE_", "DS_URMA_POLL_"))
        and re.fullmatch(r"[0-9]+", v)
        and (
            k == "DS_NATIVE_READ_WINDOW_KEYS"
            or not any(s in k for s in ("KEY", "TOKEN", "SECRET", "PASS", "AUTH"))
        )
    }
    index_level = os.getenv("HISPARSE_INDEX_TIMING")
    if index_level in ("install", "row", "sdk"):
        result["HISPARSE_INDEX_TIMING"] = index_level
    phase = os.getenv("DS_NATIVE_SEAL_PHASE")
    if phase in ("data", "metadata"):
        result["DS_NATIVE_SEAL_PHASE"] = phase
    return result


def builds(names=("VLLM", "ONLOAD", "DS_B089")):
    result = {}
    for name in names:
        root = os.environ[name]
        result[name] = subprocess.check_output(["git", "-C", root, "rev-parse", "HEAD"], text=True).strip()
        result[name + "_diff"] = sha256(
            subprocess.check_output(["git", "-C", root, "diff", "HEAD", "--"])
        ).hexdigest()
    so = os.environ.get("HISPARSE_OPS_LIBRARY")
    if so:
        result["onload_ops_sha256"] = sha256(Path(so).read_bytes()).hexdigest()
    return result


def execute(case, args, output):
    diag = int(os.getenv("HISPARSE_BW23_DIAGNOSTIC", "0"))
    if diag not in (0, 1, 2, 3) or (diag and args.group not in ("focus", "pressure", "equalrows")):
        raise ValueError("diagnostics require a history-only group")
    trigger = int(os.getenv("BW27_START_STEP", "0"))
    if trigger and (not os.getenv("BW23_WINDOW_DIR") or not 1 <= trigger <= case.steps):
        raise ValueError("step trigger requires a marked runtime")
    if diag == 3 and (case.mode not in ("local", "remote") or case.batch < 4):
        raise ValueError("private page diagnostic requires DS and B>=4")
    level = os.getenv("HISPARSE_INDEX_TIMING", "0")
    if level not in ("0", "install", "row", "sdk"):
        raise ValueError("invalid index timing level")
    if os.getenv("HISPARSE_READ_TIMELINE") == "1" and os.getenv("HISPARSE_READ_PROFILE") != "1":
        raise ValueError("read timeline requires read profile")
    tracing = level != "0" or any(os.getenv(k) == "1" for k in (
        "HISPARSE_SEAL_TIMING", "HISPARSE_READ_PROFILE", "HISPARSE_WRITE_PROFILE"))
    if tracing and os.getenv("HISPARSE_BW23_PROFILE") != "1":
        raise ValueError("stage counters require diagnostic profile")
    preflight(case, args)
    import inspect

    import torch
    from vllm.v1.hisparse.runtime import HiSparseRuntime

    from bw20_runtime_backend import Runtime, capacity_host_pool, history
    from bw20_linear import sdk_images

    module = Path(inspect.getsourcefile(HiSparseRuntime))
    expected = Path(os.environ["VLLM"]) / "vllm/v1/hisparse/runtime.py"
    if module.read_bytes() != expected.read_bytes():
        raise RuntimeError("vLLM checkout and imported HiSparseRuntime differ")
    from vllm.v1.hisparse import external_source
    src_file = Path(inspect.getsourcefile(external_source))
    if src_file.read_bytes() != expected.with_name("external_source.py").read_bytes():
        raise RuntimeError("wrong vLLM HiSparse SourceLayer loaded")
    digest = sha256()
    samples, info = [], {}
    sample_memory = getattr(args, "memory_snapshot", None)
    checkpoint = getattr(args, "memory_checkpoint", None)
    exact_pinned = os.getenv("HISPARSE_BW26_VLLM_PINNED") == "1"
    if sample_memory:
        info["probe"] = checkpoint is not None
        info["memory"] = [sample_memory()]
    start = time_ns()
    with torch.cuda.device(args.device), torch.inference_mode():
        torch.cuda.reset_peak_memory_stats()
        rank, _, _ = cohort(case)

        def request_history(i, *args):
            return history(i + rank, *args)

        with source_layer(case, args.config, output, args.device, request_history, info) as src, capacity_host_pool(
            case.footprint()["pinned"] if sample_memory or exact_pinned else 0,
            getattr(args, "allocator", "vllm"), info, checkpoint
        ) as host_pool:
            tick = now()
            runtime = Runtime(
                **{
                    k: getattr(case, k)
                    for k in (
                        "mode",
                        "batch",
                        "context",
                        "topk",
                        "hot_rows",
                        "steps",
                        "row_bytes",
                        "verify_rows",
                    )
                },
                device=args.device,
                source=src, rank_start=rank, host_pool=host_pool,
            )
            torch.cuda.synchronize()
            init = now() - tick + info.get("allocation", {}).get("allocate_ns", 0)
            if sample_memory:
                info["memory"].append(sample_memory())
            import bw23_windows
            from contextlib import nullcontext
            from bw23_trace import Capture

            record = os.getenv("BW23_RECORD_PAIRS")
            capture = Capture(case, src.public.store) if record else None
            import bw27_runtime
            delayed = bw27_runtime.configure(case, src) if diag == 3 else None
            marker = bw23_windows.mark()
            if level != "0" and src is not None:
                from bw27_index import IndexTiming
                runtime.index_clock = IndexTiming(src, level)
            replay_begin = now()
            replay_cpu = process_time_ns()
            try:
                with capture if capture is not None else nullcontext():
                    for selected in trace(case):
                        digest.update(selected)
                        if trigger and len(samples) + 1 == trigger:
                            bw27_runtime.signal_step(os.environ["BW23_WINDOW_DIR"], trigger)
                        samples.append(runtime.step(selected))
                        if checkpoint and len(samples) == 1:
                            checkpoint("after_step_1")
                        if capture:
                            capture.step(samples[-1]["misses"])
            finally:
                if delayed:
                    info["before_close_pages"] = dict(queued=delayed.queued, flushed=delayed.flushed)
                drain_cpu = process_time_ns()
                try:
                    drain = runtime.close()
                    info["drain_cpu_ns"] = process_time_ns() - drain_cpu
                finally:
                    if runtime.index_clock is not None:
                        runtime.index_clock.close()
                info["drain_stages"] = runtime.drain_stages
            elapsed = now() - replay_begin
            info["replay_cpu_ns"] = process_time_ns() - replay_cpu
            bw23_windows.mark(marker)
            if runtime.step_trace is not None:
                with (Path(os.environ["BW23_WINDOW_DIR"]) / "drain.private").open("x") as fp:
                    print(json.dumps(runtime.drain_trace), file=fp)
                with (Path(os.environ["BW23_WINDOW_DIR"]) / "steps.private").open("x") as fp:
                    for row in runtime.step_trace:
                        print(json.dumps(row), file=fp)
            if capture:
                capture.save(record)
                info["pairs_digest"] = sha256(Path(record).read_bytes()).hexdigest()
            if src is not None and os.getenv("HISPARSE_SEAL_NOTIFY") == "1":
                pipeline = vars(src.guard).get("writes")
                if pipeline is not None:
                    info["seal_notifications"] = dict(pipeline.seals.notify_stats)
            if runtime.detail:
                info["post_drain"] = runtime._profile()
                if src is not None and os.getenv("HISPARSE_READ_TIMELINE") == "1":
                    info["read_timeline"] = src.public.read_stages.windows()
                if src is not None and os.getenv("HISPARSE_SEAL_TIMING") == "1":
                    pipeline = vars(src.guard).get("writes")
                    if pipeline is not None:
                        info["seal_timeline"] = pipeline.seals.timeline_snapshot()
            if delayed:
                info["private_cache"] = delayed.verify()
                if info["before_close_pages"] != {"queued": delayed.pages, "flushed": 0}:
                    raise RuntimeError("early publication invalidates the private page diagnostic")
        peak = torch.cuda.max_memory_allocated()
    if sample_memory:
        info["memory"].append(sample_memory())
    report = {
        "schema": 20,
        "observed": bool(os.getenv("BW23_WINDOW_DIR") or os.getenv("BW23_SOURCE_STAGES") == "1" or record),
        "builds": {**builds(), **sdk_images()},
        "cpu_placement": {"allowed": sorted(os.sched_getaffinity(0)), **{
            k: os.getenv(k, "") for k in ("DS_NATIVE_READ_ASYNC_CPUS", "DS_URMA_POLL_CPUS",
            "DS_NATIVE_READ_PIPELINE_CPUS", "DS_NATIVE_SEAL_CPUS", "HISPARSE_SEAL_CPUS")}},
        "group": args.group,
        "case": asdict(case),
        "trace": digest.hexdigest(),
        "start": start,
        "stop": time_ns(),
        "runtime_sha": sha256(module.read_bytes()).hexdigest(),
        "source_sha": sha256(src_file.read_bytes()).hexdigest(),
        "torch": torch.__version__,
        "device": torch.cuda.get_device_name(args.device),
        "settings": settings(),
        "budget": {
            k: getattr(args, k) for k in ("host_mib", "local_mib", "remote_mib", "gpu_mib", "reserve_mib")
        },
        "actual_gpu_peak_bytes": peak,
        "init_ns": init,
        "replay_ns": elapsed,
        "drain_ns": drain,
        "info": info,
        "samples": samples,
    }
    from bw20_report import metrics

    candidate = output.with_suffix(".unchecked")
    with candidate.open("x") as fp:
        json.dump(report, fp, allow_nan=False, default=scalar_json)
    summary = metrics(report, case)
    os.link(candidate, output)
    candidate.unlink()
    print(json.dumps(summary, allow_nan=False, default=scalar_json), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "one", "run", "audit"))
    parser.add_argument("group", choices=GROUPS)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--device", default="cuda:0")
    parser.add_argument("--export", default="packed", choices=("auto", "compact", "packed", "uva"))
    parser.add_argument("--reverse", action="store_true")
    parser.add_argument("--only", type=int)
    for key, default in {
        "seed": 2027,
        "high": 256,
        "width": 656,
        "sample": 0,
        "local_mib": 0,
        "remote_mib": 0,
        "host_mib": 0,
        "gpu_mib": 0,
        "reserve_mib": 2048,
    }.items():
        parser.add_argument("--" + key.replace("_", "-"), type=int, default=default)
    args = parser.parse_args()
    if (
        args.high < 64
        or args.high % 4
        or args.high > 256
        or args.width not in (576, 656)
        or not 0 <= args.sample <= 512
        or args.reserve_mib < 0
        or args.seed < 0
    ):
        parser.error("invalid high batch, width, sample, reserve or seed")
    if args.group == "holdout" and args.seed == 2027:
        parser.error("select an independent holdout seed")
    matrix = cases(args.group, args.seed, args.high, args.export, args.width, args.sample, args.local_mib)
    if args.action == "plan":
        print(
            json.dumps(
                [dict(id=i, key=c.key(), **asdict(c), floor=c.footprint()) for i, c in enumerate(matrix)]
            )
        )
        return
    args.out.mkdir(parents=True, exist_ok=True)

    def path(c):
        return args.out / (c.key() + ".json")

    if args.action == "audit":
        from bw20_report import audit

        audit(matrix, args.out, args.group)
        return
    if args.action == "one":
        if args.only is None or not 0 <= args.only < len(matrix):
            parser.error("one requires a valid --only index")
        case = matrix[args.only]
        if path(case).exists():
            parser.error("refusing to overwrite")
        execute(case, args, path(case))
        return
    if args.only is not None:
        parser.error("--only requires one")
    failed = []
    for i in reversed(range(len(matrix))) if args.reverse else range(len(matrix)):
        output = path(matrix[i])
        if output.exists():
            continue
        if output.with_suffix(".private").exists() or output.with_suffix(".unchecked").exists():
            raise RuntimeError("preserve failed results, reconcile private state before continuing")
        command = [sys.executable, "-B", __file__, "one", *sys.argv[2:], "--only", str(i)]
        rc = subprocess.run(command, check=False).returncode
        if rc:
            failed.append(i)
            if output.with_suffix(".private").exists() or args.group == "smoke":
                break
    if failed:
        raise SystemExit(f"failed cases {failed}, preserve private evidence")
    from bw20_report import audit

    audit(matrix, args.out, args.group)


if __name__ == "__main__":
    main()
