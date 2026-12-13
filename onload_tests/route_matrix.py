"""Plan and capture one staged/required GPU replay at a time on an existing deployment."""

import argparse
from dataclasses import asdict, fields
import json
import math
from pathlib import Path
import shlex
import sys
from uuid import uuid4

from . import replay_diagnose, replay_pressure, route_compare
from .replay_workload import ReplaySpec


BASE = dict(layout="split-kv", dtype="float16", heads=2, head_dim=32, page_rows=64,
            requests=256, steps=8, layers=2, context_rows=256, hot_rows=16, topk=4,
            pattern="controlled", miss_count=2, seed=2026, max_active=4, batch_size=4, io_workers=2)
WIDE = dict(layout="linear", dtype="bfloat16", heads=8, head_dim=128, topk=64, hot_rows=64, miss_count=64)
CELLS = {
    "split": ("Split K/V reference", {}),
    "linear": ("Packed K/V rows", dict(layout="linear")),
    "padded": ("64 bytes of row padding", dict(layout="padded")),
    "plane-major": ("K/V planes within each page", dict(layout="plane-major")),
    "head-major": ("Head-major striding across rows", dict(layout="head-major")),
    "page16": ("Same logical rows across more, smaller objects", dict(page_rows=16)),
    "page256": ("All rows of a K or V plane share one source object", dict(page_rows=256)),
    "warm": ("Cold first step, then all hits", dict(miss_count=0)),
    "one-miss": ("One new row per step after the first", dict(miss_count=1)),
    "cold": ("Every unique selected row misses", dict(miss_count=4)),
    "three-miss": ("Three new rows per steady-state selection", dict(miss_count=3)),
    "repeated": ("Duplicate selections in one top-k", dict(repeats=1)),
    "hotspot": ("Stationary hot region", dict(pattern="hotspot", miss_count=None, locality_rows=16)),
    "hotspot-50": ("50% expected selections in the same hot region",
                   dict(pattern="hotspot", miss_count=None, locality_rows=16, hotspot_fraction=0.5)),
    "hotspot-95": ("95% expected selections in the same hot region",
                   dict(pattern="hotspot", miss_count=None, locality_rows=16, hotspot_fraction=0.95)),
    "window": ("Moving hot region", dict(pattern="window", miss_count=None, locality_rows=16)),
    "single-reader": ("Serialize IO within the same decode batch", dict(io_workers=1)),
    "readers-four": ("Four read workers with the same batch and admission", dict(io_workers=4)),
    "batch-two": ("Batch two with unchanged IO workers and admission", dict(batch_size=2)),
    "batch-one-fixed-io": ("Batch one with unchanged IO workers and admission", dict(batch_size=1)),
    "active-two": ("Two admitted with the same batch ceiling and IO workers", dict(max_active=2)),
    "active-eight": ("Eight admitted with the same batch ceiling and IO workers", dict(max_active=8)),
    "batch-one": ("One request per tick with four admitted", dict(batch_size=1, io_workers=1)),
    "serial": ("One request admitted at a time", dict(max_active=1, batch_size=1, io_workers=1)),
    "fp32": ("Twice as many bytes per selected row", dict(dtype="float32")),
    "shape-h4": ("Double the KV head count at fixed head dimension", dict(heads=4)),
    "shape-w16": ("Half the head dimension at fixed KV head count", dict(head_dim=16)),
    "shape-w64": ("Double the head dimension at fixed KV head count", dict(head_dim=64)),
    "shape-h4-w16": ("Four narrower heads at the same physical row bytes", dict(heads=4, head_dim=16)),
    "wide-cold": ("256 KiB selected across up to four fused K/V objects per request/layer/step", WIDE),
    "wide-one-page": ("Exactly one source lease delivers 256 KiB for each request/layer/step",
                      {**WIDE, "page_rows": 256}),
}
PHASES = ("check", "r1", "r2", "r3")
MODES = ("staged", "required")
SHAPE_FIELDS = ("layout", "dtype", "heads", "head_dim", "page_rows")
SCHEDULER_FIELDS = ("max_active", "batch_size", "io_workers")


def parameters(cell):
    return {**BASE, **CELLS[cell][1]}


def specification(cell):
    params = parameters(cell)
    workload = ReplaySpec(**{f.name: params[f.name] for f in fields(ReplaySpec) if f.name in params})
    shape = {k: params[k] for k in SHAPE_FIELDS}
    row_bytes = 2 * shape["heads"] * shape["head_dim"] * (4 if shape["dtype"] == "float32" else 2)
    page_bytes = shape["page_rows"] * (row_bytes + (64 if shape["layout"] == "padded" else 0))
    objects_per_page = 2 if shape["layout"] == "split-kv" else 1
    pages_per_layer = (workload.context_rows + shape["page_rows"] - 1) // shape["page_rows"]
    return dict(cell=cell, purpose=CELLS[cell][0], workload=asdict(workload), shape=shape,
                **{k: params[k] for k in SCHEDULER_FIELDS}, selected_row_bytes=row_bytes,
                source_object_bytes=page_bytes // objects_per_page,
                request_kv_bytes=pages_per_layer * page_bytes * workload.layers,
                initial_selected_bytes_per_request_layer=workload.unique * row_bytes)


def plan(cell=None):
    return {
        "status": "PLAN", "cells": [specification(k) for k in ([cell] if cell else CELLS)],
        "order": [{"phase": p, "mode": m} for p in PHASES for m in (reversed(MODES) if p == "r2" else MODES)],
        "captures_per_cell": len(PHASES) * len(MODES),
        "capacity_experiment": "docs/compat/hisparse-capacity-field.md",
        "physical_port_evidence": "docs/compat/rh2d-multirail-field.md",
    }


def capture_path(out, cell, phase, mode):
    return out / cell / f"{phase}-{mode}.json"


def capture_arguments(args, dest):
    if args.owner_id == args.consumer_id or min(args.a_worker_pid) <= 0:
        raise ValueError("use distinct owner/consumer identities and positive A worker PIDs")
    if (args.ttft_slo_ms is None) != (args.tpot_slo_ms is None):
        raise ValueError("supply both TTFT and TPOT SLO thresholds together")
    worker_flags = [part for pid in args.a_worker_pid for part in ("--a-worker-pid", str(pid))]
    replay_flags = [part for k, v in parameters(args.cell).items() if v is not None
                    for part in ("--" + k.replace("_", "-"), str(v))]
    if args.ttft_slo_ms is not None:
        if not all(math.isfinite(v) and v > 0 for v in (args.ttft_slo_ms, args.tpot_slo_ms)):
            raise ValueError("SLO thresholds must be positive and finite")
        replay_flags.extend(["--ttft-slo-ms", str(args.ttft_slo_ms), "--tpot-slo-ms", str(args.tpot_slo_ms)])
    return ["capture", "--arm", "pool-low", "--environment-id", args.environment_id, "--cgroup", str(args.cgroup),
            *worker_flags, "--output", str(dest), "--", sys.executable, "-m", "onload_tests.replay",
            "--backend", "datasystem", "--device", "cuda", "--mode", args.mode, "--config", str(args.config),
            "--owner-id", args.owner_id, "--consumer-id", args.consumer_id,
            "--deployment-manifest", str(args.deployment_manifest), "--evidence-key-file", str(args.evidence_key_file),
            *replay_flags, "--verify" if args.phase == "check" else "--no-verify"]


def diagnose(args):
    directory = args.out / "diagnostics" / f"{args.cell}-{args.mode}-{uuid4().hex}"
    capture, trace = directory / "capture.json", directory / "layers.jsonl"
    command = capture_arguments(args, capture) + ["--layer-trace", str(trace)]
    directory.mkdir(parents=True, mode=0o700)
    rc = replay_pressure.main(command)
    if rc:
        return rc, dict(status="FAILED", capture=str(capture))
    record = json.loads(capture.read_bytes())
    gaps = replay_pressure.capture_gaps(record) + replay_pressure.pool_read_gaps(record["run"])
    gaps.extend(record["run"].get("provenance", {}).get("evidence_gaps", ["missing replay provenance"]))
    for metric in ("itl", "ttft"):
        with trace.open() as source:
            tails = replay_diagnose.diagnose(record, (json.loads(line) for line in source), metric)
        (directory / f"{metric}.json").write_text(json.dumps(tails, indent=2, allow_nan=False) + "\n")
    return 0, dict(status="DIAGNOSTIC", evidence_gaps=gaps, directory=str(directory))


def read_capture(out, cell, phase, mode):
    path = capture_path(out, cell, phase, mode)
    record = json.loads(path.read_text())
    run = record.get("run") or {}
    if record.get("returncode") != 0 or run.get("status") != "OK":
        raise ValueError(f"{path.name}: replay failed")
    expected = specification(cell)
    for name in ("workload", "shape", "request_kv_bytes", *SCHEDULER_FIELDS):
        if run.get(name) != expected[name]:
            raise ValueError(f"{cell}/{path.name}: {name} differs from the planned cell")
    if (run.get("mode") != mode or run.get("verify") is not (phase == "check")
            or run.get("backend") != "datasystem" or run.get("device") != "cuda" or run.get("layer_trace_enabled")):
        raise ValueError(f"{cell}/{path.name}: incorrect route, verification, device or trace")
    data, work = run["data"], expected["workload"]
    if work["pattern"] == "controlled":
        misses = [work["topk"] - work["repeats"]] + [work["miss_count"]] * (work["steps"] - 1)
        count = work["requests"] * work["layers"]
        if (data["miss_rows"] != count * sum(misses)
                or run["replay"]["miss_histogram_by_step"] != [{str(n): count} for n in misses]):
            raise ValueError(f"{cell}/{path.name}: controlled miss schedule differs")
    if data["selected_onload_bytes"] != data["miss_rows"] * expected["selected_row_bytes"]:
        raise ValueError(f"{cell}/{path.name}: selected payload differs")
    if (cell == "wide-one-page"
            and data["issued_shards"] != work["requests"] * work["steps"] * work["layers"]):
        raise ValueError(f"{cell}/{path.name}: expected one source lease per request/layer/step")
    return record


def summarize(out, cell):
    check, *timing = [[read_capture(out, cell, phase, m) for m in MODES] for phase in PHASES]
    return {**specification(cell), **route_compare.compare(timing, check_pair=check)}


def arm_gaps(record, mode, verified):
    gaps = []
    route_compare._route(record, mode, verified, gaps)
    provenance = record["run"].get("provenance", {})
    if not all(provenance.get(k) for k in ("software_id", "common_config_id", "placement_id", "route_config_id")):
        gaps.append("missing release, configuration or placement identity")
    return sorted(set(gaps))


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    commands = p.add_subparsers(dest="action", required=True)
    view = commands.add_parser("plan")
    view.add_argument("--cell", choices=CELLS)
    run = commands.add_parser("run", help="capture one arm in the current test scope")
    diag = commands.add_parser("diagnose", help="trace the selected route and attribute slow token intervals")
    diag.set_defaults(phase="diagnostic")
    summary = commands.add_parser("summarize")
    for sub in (run, diag, summary):
        sub.add_argument("--cell", choices=CELLS, required=True)
        sub.add_argument("--out", type=Path, required=True, help="distinct directory per topology and deployment")
    run.add_argument("--phase", choices=PHASES, required=True)
    for sub in (run, diag):
        sub.add_argument("--mode", choices=MODES, required=True)
        for name in ("config", "deployment-manifest", "evidence-key-file", "cgroup"):
            sub.add_argument("--" + name, type=Path, required=True)
        for name in ("owner-id", "consumer-id", "environment-id"):
            sub.add_argument("--" + name, required=True)
        sub.add_argument("--a-worker-pid", type=int, action="append", required=True)
        sub.add_argument("--ttft-slo-ms", type=float)
        sub.add_argument("--tpot-slo-ms", type=float)
    run.add_argument("--print-command", action="store_true", help="print the equivalent capture command and exit")
    args = p.parse_args(argv)
    try:
        if args.action == "plan":
            result = plan(args.cell)
        elif args.action == "diagnose":
            code, result = diagnose(args)
            print(json.dumps(result, allow_nan=False))
            return code
        elif args.action == "summarize":
            result = summarize(args.out, args.cell)
        else:
            dest = capture_path(args.out, args.cell, args.phase, args.mode)
            capture_args = capture_arguments(args, dest)
            if args.print_command:
                print(shlex.join(["mkdir", "-p", "--", str(dest.parent)]), "&&",
                      shlex.join([sys.executable, "-m", "onload_tests.replay_pressure", *capture_args]))
                return 0
            dest.parent.mkdir(parents=True, exist_ok=True)
            code = replay_pressure.main(capture_args)
            if code:
                print(json.dumps({"status": "FAILED", "capture": str(dest)}), file=sys.stderr)
                return code
            record = read_capture(args.out, args.cell, args.phase, args.mode)
            gaps = arm_gaps(record, args.mode, args.phase == "check")
            result = dict(cell=args.cell, phase=args.phase, mode=args.mode, capture=str(dest),
                          status="FUNCTIONAL_ONLY" if gaps else "CAPTURED", evidence_gaps=gaps)
        print(json.dumps(result, allow_nan=False))
        return 77 if result["status"] == "FUNCTIONAL_ONLY" else 0
    except (ValueError, KeyError, TypeError, OSError) as exc:
        print(json.dumps({"status": "INVALID", "reason": str(exc)}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
