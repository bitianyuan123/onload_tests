"""Start exactly one instrumented lab_staged client under perf, including its threads.

Pass the client arguments after --, without --out. Each invocation consumes a
fresh session. Keep the entire output directory private. Stat counters cover
the full process lifetime, including imports, setup, validation and cleanup.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from time import monotonic_ns

from . import lab_phase_samples, lab_profile, lab_review, lab_staged


def _args(argv):
    p = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    p.add_argument("--mode", required=True, choices=("stat", "record", "spe"))
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--frequency", type=int, default=499)
    p.add_argument("--record-event", default="cycles")
    p.add_argument("--events", help="stat counters, comma-separated")
    p.add_argument("--spe-pmu")
    p.add_argument("--top", type=int, default=6)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("staged", nargs=argparse.REMAINDER)
    a = p.parse_args(argv)
    if a.staged[:1] != ["--"] or any(v.split("=", 1)[0] == "--out" for v in a.staged):
        p.error("pass lab_staged arguments after -- and omit the replay --out")
    if not 1 <= a.frequency <= 999 or not 1 <= a.top <= 32:
        p.error("expected 1..999 Hz and top 1..32")
    if a.mode != "record" and (a.frequency != 499 or a.record_event != "cycles"):
        p.error("record event and frequency require --mode record")
    if not lab_phase_samples._EVENT.fullmatch(a.record_event):
        p.error("select an event supported by lab_phase_samples")
    if a.spe_pmu is not None and (a.mode != "spe" or not re.fullmatch(r"arm_spe(_[0-9]+)?", a.spe_pmu)):
        p.error("expected arm_spe[_N] in SPE mode")
    if a.events is not None and a.mode != "stat":
        p.error("--events requires stat")
    a.events = (lab_profile._DEFAULT_EVENTS if a.events is None else a.events).split(",")
    if (len(a.events) > 8 or len(set(a.events)) != len(a.events)
            or not all(lab_profile._EVENT.fullmatch(k) for k in a.events)):
        p.error("select 1..8 distinct named counters")
    a.out = a.out.absolute()
    a.staged = [*a.staged[1:], "--diagnose", "--out", str(a.out / "replay")]
    lab_staged.arguments(a.staged)
    return a


def _plan(a, devices):
    options = argparse.Namespace(**vars(a), pid=os.getpid(), duration=0, symbol=None)
    plan = lab_profile._plan(options, devices)
    name, cmd = plan[0]
    cmd = cmd[:cmd.index("-p")]
    out = cmd.index("-o") + 1
    cmd[out] = str(a.out / cmd[out])
    plan[0] = name, [*cmd, "--", sys.executable, "-B", "-m", "onload_tests.lab_staged", *a.staged]
    if a.mode != "stat":
        plan.append(("script", ["perf", "script", "--ns", "-G", "--show-lost-events", "-F",
                                "tid,time,event,ip,sym,symoff,dso", "-i", "capture.data"]))
    return plan


def _launch(cmd, out, name):
    # Preserve cwd for local modules and relative client arguments.
    env = dict(os.environ, LC_ALL="C", PERF_PAGER="cat", DEBUGINFOD_URLS="")
    with (out / (name + ".txt")).open("xb") as stdout, (out / (name + ".err")).open("xb") as stderr:
        return subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr, env=env).returncode


def _digest(path):
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            value.update(block)
    return value.hexdigest()


def _read_trial(out, report):
    trial = out / "replay"
    meta = json.loads((trial / "summary.json").read_bytes())
    if not meta["diagnostic"]:
        raise ValueError("missing diagnostics")
    report["workload"], _ = lab_review.inspect(trial)
    with (trial / "steps.jsonl").open() as stream:
        rows = [json.loads(line) for line in stream]
    window = report["steps"][0]
    if not window["start_ns"] <= rows[0]["start_ns"] < rows[-1]["end_ns"] <= window["end_ns"]:
        raise ValueError("clock mismatch")
    # Keep the same active population as lab_review and lab_fair_timing.
    first = int(meta["sequence"] == "decode" and len(rows) > 1)
    if first:
        rows[0]["warmup"] = True
    report.update(arm=meta["arm"], main_tid=meta["runtime"]["main_tid"],
                  issuer_tid=meta.get("miss_queue", {}).get("tid"), first_decode_excluded=first,
                  fused=bool(meta.get("cuda_graph", {}).get("fused")), warmup=meta["warmup"],
                  active_steps=sum(not r["warmup"] for r in rows),
                  cold_steps=sum(bool(r["metrics"].get("gpu_miss_rows")) for r in rows if not r["warmup"]),
                  steps_sha256=_digest(trial / "steps.jsonl"))
    if "miss_queue" in meta and not report["issuer_tid"]:
        raise ValueError("missing issuer thread")
    return rows


def _phases(a, rows, report):
    with (a.out / "script.txt").open(errors="replace") as samples, (a.out / "stats.txt").open(errors="replace") as stats:
        data = lab_phase_samples.summarize(rows, samples, report["main_tid"], top=a.top, stats=stats,
                                           issuer_tid=report["issuer_tid"])
    report["phase_samples"] = {k: data[k] for k in ("foreground", "issuer", "other", "outside", "warmup")}
    if report["issuer_tid"]:
        cold = data["issuer_cold_samples"]
        report["issuer_cold_samples"] = cold
        if not data["issuer"]:
            data["issues"].append("no_issuer_overlap")
        if report["cold_steps"] and not cold:
            data["issues"].append("no_cold_service_samples")
    if data["issues"]:
        data["status"] = "INCOMPLETE"
    with (a.out / "phases.json").open("x") as stream:
        json.dump(data, stream, indent=2, allow_nan=False)
    return data["issues"]


def _collect(a, plan, devices, report):
    if a.mode == "spe" and not (a.spe_pmu in devices if a.spe_pmu else len(devices) == 1):
        return 77, "select_available_spe_pmu"
    if not shutil.which("perf"):
        return 77, "missing_perf"
    issues = report["issues"]
    for i, (name, cmd) in enumerate(plan):
        start = monotonic_ns()
        code = _launch(cmd, a.out, name) if not i else lab_profile._run(cmd, a.out, name, 120)
        report["steps"].append(dict(name=name, start_ns=start, end_ns=monotonic_ns(), returncode=code))
        err = lab_profile._head(a.out / (name + ".err"))
        if re.search(r"lost\s+[1-9]\d*\s+(events|samples)|lost chunks|auxtrace error|throttled|truncated", err, re.I):
            issues.append(name + "_loss")
        if not i:
            replay = a.out / "replay" / "summary.json"
            if replay.is_file():
                status = report["client"] = json.loads(replay.read_bytes())["status"]
                if status != "VERIFIED":
                    return (77 if status in ("PARTIAL", "BLOCKED") else 1), "client_" + status.lower()
                rows = _read_trial(a.out, report)
            elif not code:
                return 77, "missing_replay"
        if code:
            if name == "stat" and (a.out / "counters.csv").exists():
                err += lab_profile._head(a.out / "counters.csv")
            return (77 if lab_profile._UNAVAILABLE.search(err) else 1), name + "_failed"
        problem = lab_profile._check(a, name, report)
        if problem:
            issues.append(problem)
            if problem == "empty_recording":
                return 77, problem
        if name == "capture":
            report["capture_sha256"] = _digest(a.out / "capture.data")
        if name == "script":
            issues.extend(_phases(a, rows, report))
    if report.get("lost_samples"):
        issues.append("lost_samples")
    return (77, issues[0]) if issues else (0, "captured")


def main(argv=None):
    a = _args(argv)
    devices = sorted(p.name for p in lab_profile._PMU.glob("arm_spe*") if re.fullmatch(r"arm_spe(_[0-9]+)?", p.name))
    plan = _plan(a, devices)
    report = dict(mode=a.mode, clock="monotonic_ns", scope="client_lifetime", steps=[], issues=[])
    if a.mode == "spe":
        report["spe_pmu"] = a.spe_pmu or (devices[0] if len(devices) == 1 else None)
    if a.mode == "record":
        report.update(frequency=a.frequency, event=a.record_event)
    if a.mode == "stat":
        report["requested_events"] = a.events
    if a.dry_run:
        print(json.dumps(dict(report, status="PLANNED", steps=[k for k, _ in plan])))
        return 0
    try:
        a.out.mkdir(mode=0o700)
    except OSError as exc:
        print(json.dumps(dict(status="FAILED", reason=type(exc).__name__)))
        return 1
    previous = os.umask(0o077)
    try:
        try:
            code, reason = _collect(a, plan, devices, report)
        except (PermissionError, FileNotFoundError) as exc:
            code, reason = 77, type(exc).__name__
        except (ValueError, TypeError, IndexError, KeyError, OSError, subprocess.TimeoutExpired) as exc:
            code, reason = 1, type(exc).__name__
        report.update(status={0: "CAPTURED", 77: "INCOMPLETE" if "client" in report else "UNAVAILABLE",
                              1: "FAILED"}[code], reason=reason)
        with (a.out / "summary.json").open("x") as stream:
            print(json.dumps(report, indent=2, allow_nan=False), file=stream)
    finally:
        os.umask(previous)
    print(json.dumps(dict(status=report["status"], reason=reason, mode=a.mode)))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
