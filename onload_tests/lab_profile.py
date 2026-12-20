"""Collect one bounded, PID-scoped diagnostic alongside a staged replay."""

import argparse
from collections import Counter
from contextlib import redirect_stdout
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
from time import monotonic_ns

from . import system_observe


_BPF = Path(__file__).with_suffix(".bt")
_PMU = Path("/sys/bus/event_source/devices")
_UNAVAILABLE = re.compile(
    r"not supported|no permission|permission denied|operation not permitted|not available|"
    r"unknown tracepoint|tracepoint not found|event syntax error|access to performance|"
    r"cannot find pmu|failed to find tracepoint|no samples|zero-sized data", re.I)
_RECORD_MIB = 256
_EVENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}(?::[uk])?")
_DEFAULT_EVENTS = "cycles,instructions,cache-references,cache-misses"


def _args(argv):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--mode", choices=("proc", "stat", "record", "spe", "bpf"), required=True)
    p.add_argument("--pid", required=True, type=int)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--duration", default=10.0, type=float, help="seconds, integral for BPF")
    p.add_argument("--interval-ms", type=int, default=100, help="proc sampling period")
    p.add_argument("--max-threads", type=int, default=16, help="proc thread budget")
    p.add_argument("--layer-trace", type=Path, help="matching system_observe layer trace, proc only")
    p.add_argument("--events", help="stat only, comma-separated perf event names")
    p.add_argument("--frequency", type=int, default=99, help="CPU record Hz")
    p.add_argument("--record-event", default="cycles", help="CPU record event")
    p.add_argument("--spe-pmu", help="explicit arm_spe[_N] device if several exist")
    p.add_argument("--symbol", help="add perf annotate for one symbol, record only")
    p.add_argument("--dry-run", action="store_true", help="print the plan, do not attach or write")
    a = p.parse_args(argv)
    if not 0 < a.pid < 2**31 or not 0.05 <= a.duration <= 60 or not 1 <= a.frequency <= 999:
        p.error("expected positive PID, 0.05..60 seconds and 1..999 Hz")
    if a.mode == "bpf" and not a.duration.is_integer():
        p.error("BPF requires whole seconds")
    if a.mode != "proc" and (a.layer_trace or a.interval_ms != 100 or a.max_threads != 16):
        p.error("layer trace, interval and thread budget require proc")
    if a.mode != "record" and (a.frequency != 99 or a.record_event != "cycles"):
        p.error("--frequency and --record-event require record")
    if not 20 <= a.interval_ms <= 5000 or not 1 <= a.max_threads <= 64:
        p.error("expected 20..5000 ms and 1..64 threads")
    if a.symbol is not None and (a.mode != "record" or not a.symbol or not a.symbol.isprintable()):
        p.error("expected a nonempty symbol in record mode")
    if a.spe_pmu is not None and (a.mode != "spe" or not re.fullmatch(r"arm_spe(_[0-9]+)?", a.spe_pmu)):
        p.error("expected an arm_spe PMU name in spe mode")
    if a.events is not None and a.mode != "stat":
        p.error("--events requires stat")
    a.events = (a.events if a.events is not None else _DEFAULT_EVENTS).split(",")
    if (len(set(a.events)) != len(a.events) or len(a.events) > 8
            or not all(_EVENT.fullmatch(k) for k in [a.record_event, *a.events])):
        p.error("use 1..8 distinct named counters or one record event")
    return a


def _plan(a, devices):
    target = ["-p", str(a.pid)]
    sleep = ["--", "sleep", str(a.duration)]
    if a.mode == "proc":
        return [("proc", ["--pid", str(a.pid), "--seconds", str(a.duration),
                          "--interval-ms", str(a.interval_ms), "--max-threads", str(a.max_threads),
                          "--output", str(a.out / "sched.jsonl")] +
                         (["--layer-trace", str(a.layer_trace)] if a.layer_trace else []))]
    if a.mode == "bpf":
        return [("bpf", ["bpftrace", "-q", *target, str(_BPF.resolve()), str(a.pid), str(int(a.duration))])]
    if a.mode == "stat":
        return [("stat", ["perf", "stat", "--no-big-num", "-x", ";", "-o", "counters.csv",
                           "-e", ",".join(a.events), *target, *sleep])]
    spe = a.mode == "spe"
    if spe:
        pmu = a.spe_pmu or (devices[0] if len(devices) == 1 else "<select arm_spe PMU>")
        opts = ["-e", pmu + "//", "-m", "32,64"]
    else:
        opts = ["-e", a.record_event, "-F", str(a.frequency), "--call-graph", "fp", "-m", "64"]
    record = ["perf", "record", "-N", "-k", "mono", "-T", "--sample-cpu", *opts,
              "--max-size", f"{_RECORD_MIB}M", "-o", "capture.data", *target, *sleep]
    report = ["perf", "report", "-i", "capture.data", "--stdio", "--stdio-color", "never",
              "--no-children", "--show-nr-samples", "--percent-limit", "0.1"]
    steps = [("capture", record), ("report", report + ["--sort", "comm,dso,symbol"]),
             ("stats", ["perf", "report", "--stdio", "--stats", "-i", "capture.data"])]
    if spe:
        steps.append(("memory", report + ["--mem-mode", "--sort", "mem,tlb,dso,symbol_iaddr,local_weight"]))
    if a.symbol:
        steps.append(("annotate", ["perf", "annotate", "--stdio", "--stdio-color", "never",
                                    "-i", "capture.data", "--symbol", a.symbol]))
    return steps


def _number(value):
    try:
        n = float(value)
    except ValueError:
        return None
    return n if math.isfinite(n) else None


def _counters(path):
    rows = []
    with path.open(encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("#") or not line.strip():
                continue
            parts = [part.strip() for part in line.split(";")]
            if len(parts) < 3 or not parts[2]:
                continue
            rows.append(dict(value=_number(parts[0]), unit=parts[1], event=parts[2],
                             runtime_ns=_number(parts[3]) if len(parts) > 3 else None,
                             running_pct=_number(parts[4]) if len(parts) > 4 else None))
    return rows


def _run(cmd, out, name, timeout):
    env = dict(os.environ, LC_ALL="C", PERF_PAGER="cat", DEBUGINFOD_URLS="", BPFTRACE_COLOR="never")
    with (out / (name + ".txt")).open("xb") as stdout, (out / (name + ".err")).open("xb") as stderr:
        child = subprocess.Popen(cmd, cwd=out, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr,
                                 start_new_session=True, env=env)
        try:
            return child.wait(timeout=timeout)
        finally:
            if child.poll() is None:
                try:
                    os.killpg(child.pid, signal.SIGINT)
                    child.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait()
                except ProcessLookupError:
                    child.wait()


def _head(path):
    with path.open("rb") as f:
        return f.read(131072).decode("utf-8", errors="replace")


def _check(a, name, result):
    out = a.out
    text = _head(out / (name + ".txt"))
    if name == "stat":
        rows = _counters(out / "counters.csv")
        result["counters"] = rows
        missing = sorted(set(a.events) - {r["event"] for r in rows if r["value"] is not None
                                           and r["running_pct"] != 0 and r["runtime_ns"] != 0})
        if missing:
            result["missing_events"] = missing
            return "incomplete_counters"
    elif name == "capture":
        size = result["capture_bytes"] = (out / "capture.data").stat().st_size
        if not size:
            return "empty_recording"
        if size >= _RECORD_MIB * (1 << 20):
            return "capture_size_limit"
    elif name in ("report", "memory"):
        if name == "report":
            lost = re.search(r"Total Lost Samples:\s*(\d+)", text)
            result["lost_samples"] = int(lost[1]) if lost else None
        if not re.search(r"(?m)^\s*[0-9]+\.[0-9]+%\s+[1-9][0-9]*\s+", text):
            return "no_sample_rows"
    elif name == "stats":
        sample = re.search(r"(?m)^\s+SAMPLE events:\s*(\d+)", text)
        result["raw_sample_events"] = int(sample[1]) if sample else None
    elif name == "annotate":
        if not text.strip() or re.search(r"(?i)(?:no samples|not found|no symbols)", text):
            return "empty_annotation"
    elif name == "bpf":
        start = re.search(r"window_start_ns=(\d+)", text)
        end = re.search(r"window_end_ns=(\d+)", text)
        if not start or not end or int(start[1]) >= int(end[1]):
            return "incomplete_bpf_window"
        result["bpf_window_ns"] = [int(start[1]), int(end[1])]
        result["bpf_totals"] = totals = _bpf_totals(out / "bpf.txt")
        if not totals.get("calls") and not totals.get("switches"):
            return "no_target_activity"
    return None


def _bpf_totals(path):
    totals = Counter()
    with path.open(encoding="utf-8", errors="replace") as f:
        for line in f:
            match = re.fullmatch(r"@([a-z0-9_]+)\[-?\d+\]:\s+(\d+)\s*", line)
            if not match:
                continue
            name, value = match[1], int(match[2])
            if name.endswith("_max_ns"):
                totals[name] = max(totals[name], value)
            else:
                totals[name] += value
    return dict(totals)


def _collect(a, plan, devices, report):
    if a.mode == "spe" and not (a.spe_pmu in devices if a.spe_pmu else len(devices) == 1):
        return 77, "select_available_spe_pmu"
    if a.mode == "proc":
        stream = io.StringIO()
        with redirect_stdout(stream):
            code = system_observe.main(plan[0][1])
        result = report["proc"] = json.loads(stream.getvalue())
        if code:
            return (1 if result["status"] == "TRACE_MISMATCH" else 77), result["status"]
        if result.get("reason") != "duration":
            return 77, result.get("reason", "incomplete_window")
        return 0, "captured"
    tool = plan[0][1][0]
    if not shutil.which(tool):
        return 77, "missing_" + tool
    target = system_observe.Sampler(a.pid, 1)
    report["start_ticks"] = target.identity
    if a.mode == "bpf":
        report["bpf_source_sha256"] = hashlib.sha256(_BPF.read_bytes()).hexdigest()
    gap = None
    for name, cmd in plan:
        start = monotonic_ns()
        code = _run(cmd, a.out, name, a.duration + 20 if name in ("stat", "capture", "bpf") else 120)
        report["steps"].append(dict(name=name, start_ns=start, end_ns=monotonic_ns(), returncode=code))
        err = _head(a.out / (name + ".err"))
        if re.search(r"(?i)lost\s+[1-9]\d*\s+(?:events|samples)|lost chunks|auxtrace error", err):
            report["loss_warning"] = True
        if code:
            return (77 if _UNAVAILABLE.search(err) else 1), name + "_failed"
        if name in ("stat", "capture", "bpf"):
            try:
                current = system_observe.Sampler(a.pid, 1)
            except (FileNotFoundError, ProcessLookupError):
                return 1, "target_exit"
            if current.identity != target.identity:
                return 1, "target_changed"
        problem = _check(a, name, report)
        if problem:
            gap = gap or problem
    return (77, gap) if gap else (0, "captured")


def main(argv=None):
    a = _args(argv)
    devices = sorted(p.name for p in _PMU.glob("arm_spe*") if re.fullmatch(r"arm_spe(_[0-9]+)?", p.name))
    plan = _plan(a, devices)
    if a.dry_run:
        print(json.dumps(dict(status="PLANNED", mode=a.mode, steps=plan, spe_devices=devices)))
        return 0
    try:
        a.out.mkdir(mode=0o700)
    except OSError as exc:
        print(json.dumps(dict(status="FAILED", reason=type(exc).__name__)))
        return 1
    report = dict(mode=a.mode, pid=a.pid, duration_s=a.duration, clock="monotonic_ns", steps=[])
    if a.mode == "record":
        report.update(event=a.record_event, frequency=a.frequency, annotate=a.symbol is not None)
    if a.mode == "stat":
        report["requested_events"] = a.events
    if a.mode == "spe":
        report["spe_devices"] = devices
        report["spe_pmu"] = a.spe_pmu or (devices[0] if len(devices) == 1 else None)
    try:
        code, reason = _collect(a, plan, devices, report)
    except (PermissionError, ProcessLookupError, FileNotFoundError) as exc:
        code, reason = 77, type(exc).__name__
    except (subprocess.TimeoutExpired, OSError, ValueError, KeyboardInterrupt) as exc:
        code, reason = 1, type(exc).__name__
    report.update(status={0: "CAPTURED", 1: "FAILED", 77: "UNAVAILABLE"}[code], reason=reason)
    with (a.out / "summary.json").open("x", encoding="utf-8") as stream:
        print(json.dumps(report, sort_keys=True, allow_nan=False), file=stream)
    print(json.dumps(dict(status=report["status"], mode=a.mode, reason=reason)))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
