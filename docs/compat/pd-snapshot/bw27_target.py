"""Recheck real field directories against a named bottleneck. Never count an installed tool as evidence."""

import argparse
from pathlib import Path

import bw26_topdown as td
from bw25_system import write

PHASE = {"read": "onload", "local": "write", "pinned": "finish", "exit": "drain_seal"}

TARGETS = {
    "read": ("cpu", "cache", "threads", "stat", "ftrace", "sched", "bpf", "syncstack", "syscalls", "spe", "ummu"),
    "pinned": ("cpu", "cache", "threads", "stat", "ftrace"),
    "local": ("cpu", "cache", "threads", "stat", "ftrace"),
    "exit": ("cpu", "waitstack", "ftrace"),
}


def match(record, target):
    kind = record["kind"]
    if "detail" not in record:
        return False
    detail = record["detail"]
    phase = PHASE[target]
    overlap = record["phase_ns"].get(phase, 0)
    if overlap < 0.10 * record["sensor_ns"]:
        return False
    if kind in td.PERF:
        samples = detail["phases"].get(phase, {})
        total = samples.get("samples", 0)
        if total < 20 or samples.get("unresolved", total) > 0.3 * total:
            return False
        if kind == "spe":
            mem = detail["memory"].get(phase, {})
            return bool(
                detail["footprint"]["phases"].get(phase, {}).get("samples")
                and any(mem.get(k) for k in ("tlb_hit", "tlb_miss", "level_hit", "level_miss"))
            )
        return True
    if kind == "syncstack":
        return td.capture.bw28_sync.usable(detail, phase)
    if kind == "threads":
        return bool(record.get("cpu") and record["cpu"]["all_matched"])
    if kind == "waitstack":
        return any(
            w["phase"] == phase
            and w["offcpu_us"] > 0
            and any(not s.startswith(("syscall", "__futex", "[redacted]")) for s in w["stack"])
            for w in detail["longest"]
        )
    if kind == "ummu":
        return bool(detail) and all(v[1] > 0 for v in detail.values())
    return True


def review(report, target):
    records = [r for obs in report["observations"] for r in obs["records"]]
    required = set(TARGETS[target])
    gaps = {k for k in required if not any(r["kind"] == k and match(r, target) for r in records)}
    scope = report["scope"]
    if scope != "runtime" or (
        target == "exit" and report["shape"]["mode"] not in ("local", "remote", "mixed")
    ):
        raise ValueError("target requires the matching Runtime workload")
    if target == "exit":
        if not any(r["kind"] == "cpu" and r.get("resolved_counts", r.get("sample_counts", {})).get("127", 0) for r in records):
            gaps.add("last_step_samples")
    if any(obs.get("source") != "verified_directory" for obs in report["observations"]):
        gaps.add("raw_capture_required")
    expected = {"read": "remote", "local": "local", "pinned": "pinned"}.get(target)
    if expected and report["shape"]["mode"] != expected:
        gaps.add(expected + "_path_required")
    # BW26 combines read and exit requirements. Do not silently convert a partial audit to a full pass.
    return dict(
        target=target,
        phase=PHASE[target],
        case=report["case"],
        shape=report["shape"],
        identity=report["identity"],
        coverage="gap" if gaps else "target_observed",
        missing=sorted(gaps),
        full_audit=report["status"],
        full_gaps=report["gaps"],
        limited_symbols=report.get("limited_symbols", []),
        capture_failures=[dict(kind=r["kind"], reason=r["cause"]) for r in records if "cause" in r],
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--details", type=Path)
    p.add_argument("--case", type=int, required=True)
    p.add_argument("--target", choices=TARGETS, required=True)
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("dirs", type=Path, nargs="+")
    a = p.parse_args()
    if any(not d.is_dir() for d in a.dirs):
        p.error("expected original diagnostic directories")
    result = td.audit(a.dirs, "runtime", a.case, list(TARGETS[a.target]))
    summary = review(result, a.target)
    if a.details:
        write(a.details, result)
    write(a.out, summary)
    print(summary)
    return int(bool(summary["missing"]))


if __name__ == "__main__":
    raise SystemExit(main())
