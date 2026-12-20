"""Same HS-023 C4 misses, resident pinned inputs, no store, resolve, plan or attention in timing."""

import argparse
from collections import defaultdict
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
from time import perf_counter_ns, thread_time_ns

import numpy as np

import hisparse_onload as shared
from hisparse_onload import ops
from hisparse_onload.lab_ranges import C4, C4Consumer, plan_c4, planner_backend
from .lab_source import LAB_HEAD, VLLM_HEAD, Resolver, source_tree
from .owner_hint_bench import _latency
from .sparse_probe import ProbeError, Unsupported


_GUARD, _FILL = 256, 0xAD
_HOT = 9 * C4.page_bytes


@dataclass(frozen=True)
class _Page:
    index: int
    size: int = C4.page_bytes


class _Resolver(Resolver):
    def bind(self, *, hot, **kwargs):
        import torch

        self.guarded = torch.full((_HOT + 2 * _GUARD,), _FILL, dtype=torch.uint8, device=hot.device)
        self.dst = self.guarded[_GUARD:-_GUARD]
        return super().bind(hot=self.dst, **kwargs)


def _check(actual, expected):
    if not np.array_equal(actual, expected):
        raise ProbeError("C4 values, scales, untouched slots, padding or guards differ")


def _initial(work, fixture, name):
    import torch
    from hs076_joint import SAMPLE, SAMPLE_SHA

    work.tags.fill_(-1)
    work.order[0].copy_(torch.arange(512, dtype=work.order.dtype, device=work.device))
    if name == "cold":
        return work.refs[:2]
    raw = SAMPLE.read_bytes()
    if sha256(raw).hexdigest() != SAMPLE_SHA:
        raise ProbeError("HS-023 sample changed")
    snapshot = json.loads(raw.splitlines()[0])["snapshot"]
    tags, lru = snapshot["tags"], snapshot["lru"]
    work.tags[0, :512].copy_(torch.tensor(tags, dtype=work.tags.dtype))
    work.order[0].copy_(torch.tensor(lru, dtype=work.order.dtype))
    refs = []
    for selected in work.selected[:2].tolist():
        slots, tags, lru, pairs, _ = fixture["model_cache"](tags, lru, [None if x == 4095 else x for x in selected])
        refs.append(dict(slots=[512 if x is None else x for x in slots], tags=tags + [4095],
                         order=list(lru), pairs=pairs))
    return refs


def _prepare(work, fixture, initial, step, pairs):
    misses = 108 if step == 2 else (475 if initial == "captured" else 511)
    if len(pairs) != misses or len({slot for _, slot in pairs}) != len(pairs):
        raise ProbeError("unexpected HS-023 miss count or slot alias")
    groups = defaultdict(list)
    oracle = np.full(_HOT + 2 * _GUARD, _FILL, dtype=np.uint8)
    import torch

    target = torch.from_numpy(oracle[_GUARD:-_GUARD])
    for source, slot in pairs:
        if not 0 <= source < 4095 or not 0 <= slot < 512:
            raise ProbeError("ordinary copy must exclude the newest slot")
        page, row = divmod(source, 64)
        groups[_Page(page)].append((row, slot))
        fixture["copy_v4"](target, work.host, slot, source)
    plan = plan_c4(groups.items(), _HOT, "exact")
    if plan.payload != len(pairs) * 584 or len(plan.scatter) != 2 * len(pairs):
        raise ProbeError("unexpected compact C4 payload")
    pages = work.host.numpy().reshape(-1, C4.page_bytes)
    compact = np.empty(plan.payload, np.uint8)
    for i, off, dst, n in np.asarray(plan.ranges).tolist():
        compact[dst:dst+n] = pages[plan.refs[i].index, off:off+n]
    simulated = np.full_like(oracle, _FILL)
    for off, dst, n in np.asarray(plan.scatter).tolist():
        simulated[_GUARD+dst:_GUARD+dst+n] = compact[off:off+n]
    _check(simulated, oracle)
    evidence = dict(initial=initial, step=step, ordinary_misses=len(pairs), pages=len(plan.refs),
                    prebuilt_payload_bytes=plan.payload, descriptor_bytes=24 * len(plan.scatter),
                    pairs_sha256=sha256(np.asarray(pairs, dtype="<i8")).hexdigest(),
                    payload_sha256=sha256(compact).hexdigest(), guarded_sha256=sha256(oracle).hexdigest())
    return plan, compact, oracle, evidence


def _resolve(work, adapter, step, ref):
    work.top.copy_(work.selected[step-1:step])
    work.output.fill_(-1)
    work.lengths.fill_(4096)
    work.plan["counts"].fill_(-1)
    if step == 1:
        work.tags[0, 512] = 4095
    work.bound.resolve()
    if adapter.export(work.plan) != ref["pairs"] or any(t[0].tolist() != ref[k] for t, k in (
            (work.tags, "tags"), (work.order, "order"), (work.output, "slots"))):
        raise ProbeError("CUDA resolve differs from the HS-023 reference")


def _compact_calls(consumer, source, dst, plan, stream):
    size = len(plan.scatter)
    consumer.host[:size] = plan.scatter
    host_plan = consumer.plan[:size]
    if consumer.mapped:
        payload, descriptors = source, host_plan
    else:
        payload, descriptors = consumer.payload[:plan.payload], consumer.device_plan[:size]
    pointers = (payload.data_ptr(), dst.data_ptr(), descriptors.data_ptr(), size, stream.cuda_stream)

    def prebound():
        if not consumer.mapped:
            payload.copy_(source, non_blocking=True)
            descriptors.copy_(host_plan, non_blocking=True)
        status = consumer.kernel(*pointers)
        if status:
            raise ProbeError(f"prepared CUDA scatter failed ({status})")

    def submit():
        return consumer.submit(source, dst, plan, stream)

    return submit, prebound


def _measure(calls, guarded, oracle, stream, warmup, iterations):
    import torch

    samples = {name: defaultdict(list) for name in calls}
    begin, end = torch.cuda.Event(enable_timing=True), torch.cuda.Event(enable_timing=True)
    order = list(calls)
    for diagnostic in (False, True):
        for i in range(-warmup, iterations):
            for name in (order if i % 2 == 0 else order[::-1]):
                guarded.fill_(_FILL)
                stream.synchronize()
                if diagnostic:
                    begin.record(stream)
                cpu = thread_time_ns()
                start = perf_counter_ns()
                stats = calls[name]()
                if diagnostic:
                    end.record(stream)
                stream.synchronize()
                elapsed = perf_counter_ns() - start
                charged = thread_time_ns() - cpu
                _check(guarded.cpu().numpy(), oracle)
                if i < 0:
                    continue
                row = samples[name]
                if diagnostic:
                    row["stream_envelope_ns"].append(round(begin.elapsed_time(end) * 1e6))
                else:
                    row["wall_ns"].append(elapsed)
                    row["thread_cpu_ns"].append(charged)
                    if stats:
                        row["descriptor_fill_ns"].append(stats["read_direct_descriptors_ns"])
    return {name: {k: _latency(v) for k, v in row.items()} for name, row in samples.items()}


def _ratios(arms):
    baseline = arms["lab_bound_copy"]
    return {name: {key: {q: row[key][q] / baseline[key][q] if baseline[key][q] else None
                         for q in ("p50", "p95", "p99")}
                   for key in ("wall_ns", "stream_envelope_ns")}
            for name, row in arms.items() if name != "lab_bound_copy"}


def _cuda(work, adapter, plan, compact, oracle, warmup, iterations):
    import torch

    stream = torch.cuda.current_stream()
    source = torch.from_numpy(compact).pin_memory()
    calls = {"lab_bound_copy": work.bound.copy}
    for name, mapped in (("mapped", True), ("copy_device", False)):
        consumer = C4Consumer(adapter.dst.device, mapped)
        calls[name], calls[name + "_prebound"] = _compact_calls(consumer, source, adapter.dst, plan, stream)
    try:
        return _measure(calls, adapter.guarded, oracle, stream, warmup, iterations)
    finally:
        try:
            stream.synchronize()
        except BaseException as exc:
            ops._quarantined.append((work, adapter, source, calls, stream))
            raise ops.DrainError("C4 copy completion unknown") from exc


def _libraries(torch, path):
    if not torch.cuda.is_available() or torch.cuda.get_device_capability() != (8, 9):
        raise Unsupported("CUDA SM89 required for the Lab C4 kernel")
    if not path or not path.is_file() or not path.with_name("build.json").is_file():
        raise Unsupported("provide --resolver-lib with a matching Lab common-kv build.json")
    shared_path = os.getenv("HISPARSE_OPS_LIBRARY")
    if not shared_path or not Path(shared_path).is_file():
        raise Unsupported("set HISPARSE_OPS_LIBRARY to the CUDA build")
    lib = ops._native()
    if not all(hasattr(lib, name) for name in ("hisparse_copy_device", "hisparse_copy_pinned")):
        raise Unsupported("shared library lacks CUDA copy symbols")
    return dict(resolver=sha256(path.read_bytes()).hexdigest(), ops=sha256(Path(shared_path).read_bytes()).hexdigest())


def run(lab_root, vllm_root, device="cpu", resolver_lib=None, iterations=1024, warmup=32):
    import torch

    if device not in ("cpu", "cuda") or not 1 <= iterations <= 100000 or not 0 <= warmup <= 10000:
        raise ValueError("invalid device or iteration count")
    if device == "cpu" and resolver_lib:
        raise ValueError("--resolver-lib requires CUDA")
    gpu = device == "cuda"
    libs = _libraries(torch, resolver_lib) if gpu else {}
    with source_tree(lab_root, vllm_root) as tree, torch.inference_mode():
        seq, _, _, layer, fixture, dsv4, decode = tree
        native = dsv4(str(resolver_lib)) if gpu else None
        if native and native.common is None:
            raise Unsupported("Lab common-kv resolve-copy ABI required")
        adapter = _Resolver(native, packed=True)
        evidence, cases = {}, []
        work = seq.Sequence({"probe": {"fixture": fixture}}, (shared, None, None, layer), adapter,
                            decode, device, evidence)
        work.host.copy_(work.full_cpu.flatten())
        work.host[64 * C4.page_bytes:].zero_()
        for initial in ("captured", "cold"):
            refs = _initial(work, fixture, initial)
            for step, ref in enumerate(refs, 1):
                plan, compact, oracle, case = _prepare(work, fixture, initial, step, ref["pairs"])
                if gpu:
                    _resolve(work, adapter, step, ref)
                    case["arms"] = _cuda(work, adapter, plan, compact, oracle, warmup, iterations)
                    case["ratio_to_lab_bound_copy"] = _ratios(case["arms"])
                cases.append(case)
        if gpu:
            work.bound.binding.close()
        return dict(status="VERIFIED" if gpu else "PREPARED", device=device, lab=LAB_HEAD, vllm=VLLM_HEAD,
                    sample_sha256=evidence["sample_sha256"], planner=planner_backend(), native_libraries=libs,
                    scope="ordinary C4 misses, prebuilt plans, no newest/resolve/DS/attention",
                    order="alternating forward/reverse", warmup=warmup if gpu else 0, iterations=iterations if gpu else 0,
                    separate_cuda_event_pass=gpu, p99_exploratory=gpu and iterations < 1000, cases=cases)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("lab-root", "vllm-root"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--resolver-lib", type=Path)
    parser.add_argument("--iterations", type=int, default=1024)
    parser.add_argument("--warmup", type=int, default=32)
    parser.add_argument("--output", type=Path)
    params = vars(parser.parse_args(argv))
    output = params.pop("output")
    if output and output.exists():
        parser.error("choose a new output file")
    try:
        result, code = run(**params), 0
    except (Unsupported, ModuleNotFoundError, FileNotFoundError) as exc:
        result, code = dict(status="BLOCKED", reason=str(exc)), 77
    except Exception as exc:
        result, code = dict(status="FAILED", reason=str(exc), error=type(exc).__name__), 1
    line = json.dumps(result, sort_keys=True, allow_nan=False)
    if output:
        with output.open("x", encoding="utf-8") as out:
            print(line, file=out)
    else:
        print(line)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
