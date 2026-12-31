"""Collect one diagnostic pass, without changing the target or global kernel settings."""
import argparse
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import time

import bw9_sched
import bw11_counters
import bw17_trace
import profile_samples
import profile_threads


HERE = Path(__file__).resolve().parent
PMUS = Path("/sys/bus/event_source/devices")
TRACE = Path("/sys/kernel/tracing")
KINDS = ("threads", "stat", "syscalls", "cpu", "cache", "spe", "bpf", "sched", "ftrace", "ummu")
STAT = ("task-clock", "cycles", "instructions", "cache-references", "cache-misses",
        "context-switches", "cpu-migrations", "page-faults")
SYSCALLS = ("raw_syscalls:sys_enter", "syscalls:sys_enter_futex", "syscalls:sys_enter_sched_yield")
ROLES = ("D", "A", "B")


def check(ok, code):
    if not ok:
        raise ValueError(code)


def doctor():
    def setting(path):
        try:
            return int(Path(path).read_text())
        except (OSError, ValueError):
            return None

    pmu = sorted(x.name for x in PMUS.glob("*") if re.fullmatch(r"(arm_spe|ummu_pmcg)_\d+", x.name))
    traces = (*SYSCALLS, "syscalls:sys_exit_futex", "sched:sched_switch", "sched:sched_wakeup")
    return dict(tools={name: bool(shutil.which(name)) for name in ("perf", "objdump", "bpftrace", "timeout")},
                perf_paranoid=setting("/proc/sys/kernel/perf_event_paranoid"),
                schedstats=setting("/proc/sys/kernel/sched_schedstats"), pmu=pmu,
                tracefs_instance=os.access(TRACE/"instances", os.W_OK),
                tracepoints={t: (TRACE/"events"/t.replace(":", "/")/"format").is_file() for t in traces})


def thread_stats(before, after, duration, focus):
    check(focus in before and focus in after, "target_restarted_or_exited")
    report = profile_threads.report(before, after, duration)
    rows = report.pop("threads")
    ordered = sorted(rows, key=lambda x: x["tid"] != focus[0])
    report["totals"] = {k: sum(x[k] for x in rows)
                        for k in ("runtime_ns", "runqueue_ns", "voluntary", "preempt", "minor", "major")}
    report["focus_and_top"] = [{k: v for k, v in row.items() if k not in ("tid", "role")}
                               for row in ordered[:16]]
    return report


def stat_counts(text, names):
    out = {}
    for line in text.splitlines():
        fields = [x.strip() for x in line.split(";")]
        if len(fields) < 5 or fields[2] not in names:
            continue
        value, unit, event, duration, duty = fields[:5]
        check(event not in out and re.fullmatch(r"\d+(?:\.\d+)?", value)
              and re.fullmatch(r"\d+(?:\.\d+)?", duty) and duration.isdigit() and int(duration) > 0
              and unit == ("msec" if event == "task-clock" else ""), "invalid_perf_counter")
        out[event] = dict(value=float(value), unit=unit, running_pct=float(duty), run_ns=int(duration))
    check(set(out) == set(names), "missing_perf_counter")
    return out


def bpf_counts(text):
    scalars, hist = {}, {}
    active = None
    for line in text.splitlines():
        m = re.fullmatch(r"@(syscalls|ops)\[(\d+)\]:\s+(\d+)", line.strip())
        if m:
            scalars.setdefault(m[1], {})[m[2]] = int(m[3])
            active = None
            continue
        m = re.fullmatch(r"@(off_us|wakeup_to_run_us|runnable_us|futex_us\[(?:\d+,\s*)?-?\d+\]):", line.strip())
        if m:
            active = m[1]
            hist[active] = {}
            continue
        if active:
            m = re.fullmatch(r"(\[[0-9.kKMGT, ]+[)\]])\s+(\d+)\s+\|[ @]*\|", line.strip())
            if m:
                hist[active][m[1]] = int(m[2])
            else:
                check(not line.strip(), "unsupported_bpf_histogram")
                active = None
    check(scalars or hist, "no_bpf_events")
    check(all(v and sum(v.values()) > 0 for v in hist.values()), "empty_bpf_histogram")
    return dict(counts=scalars, hist_us=hist)


def clean_label(s):
    if re.search(r"[/\\]|0x[0-9a-f]+|\b[a-f0-9]{12,}\b|(?:\d+\.){3}\d+|[\r\n]", s, re.I):
        return "[redacted]"
    return s[:180]


def samples(path, clock, end):
    bins = Counter()

    def records():
        with path.open(errors="replace") as src:
            for line in src:
                m = re.match(r"^\s*(\d+)\.(\d{9}):\s+(.*)$", line)
                if m:
                    mono = int(m[1]) * 10**9 + int(m[2])
                    if not clock <= mono < end:
                        continue
                    bins[(mono - clock) // 100_000_000] += 1
                    yield m[3]
                else:
                    yield line

    result = profile_samples.summarize(records(), top=24)
    check(result["malformed"] == 0 and result["functions"] and bins, "unresolved_or_malformed_samples")
    best = result["functions"][0]["symbol"]
    for key in ("functions", "instructions"):
        for item in result[key]:
            for field in ("symbol", "module", "event"):
                item[field] = clean_label(item[field])
    result["events"] = {clean_label(k): v for k, v in result["events"].items()}
    result["samples_per_100ms"] = sorted(bins.items())
    return result, best


class _Alarm(BaseException):
    pass


@contextmanager
def deadline(seconds):
    """Bound an entire decode, including Python parsing and any fallback commands."""
    check(0 < seconds <= 3600 and not any(signal.getitimer(signal.ITIMER_REAL)), "invalid_or_busy_timer")

    def expire(*_):
        raise _Alarm()

    previous = signal.signal(signal.SIGALRM, expire)
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        yield
    except _Alarm:
        raise TimeoutError("sensor_deadline") from None
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def invoke(private, name, cmd, timeout, allowed=(0,)):
    (private/(name+".cmd")).write_text(json.dumps(cmd))
    with (private/name).open("xb") as out, (private/(name+".err")).open("xb") as err:
        with subprocess.Popen(cmd, stdout=out, stderr=err, start_new_session=True,
                              env=dict(os.environ, LC_ALL="C", PERF_PAGER="cat")) as proc:
            try:
                status = proc.wait(timeout=timeout)
            except (subprocess.TimeoutExpired, _Alarm):
                (private/(name+".timeout")).write_text("timeout\n")
                raise
            finally:
                if proc.poll() is None:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
    (private/(name+".rc")).write_text(str(status))
    check(status in allowed, name + "_failed")
    return private/name


def collect(a, private, focus):
    kind = a.kind
    target = ["-t", str(a.tid)] if a.tid else ["-p", str(a.pid)]
    pause = ["--", "sleep", str(a.seconds)]
    if kind == "threads":
        time.sleep(a.seconds)
        return {}
    if kind == "ftrace":
        check(a.seconds <= 5, "ftrace_max_five_seconds")
        return bw17_trace.capture([focus[0]], a.seconds, True, int(os.getenv("BW24_TRACE_KIB", "4096")))
    if kind == "sched":
        events = []
        for event, expr in bw17_trace.filters([focus[0]], False).items():
            events += ["-e", event.replace("/", ":"), "--filter", expr]
        cmd = ["perf", "record", "-N", "--clockid", "mono", "-o", str(private/"perf.data"), "-a", *events, *pause]
        invoke(private, "record", cmd, a.seconds+10)
        return dict(filtered=True)
    if kind == "bpf":
        check(a.seconds >= 2, "bpf_needs_longer_window")
        cmd = ["timeout", "--signal=INT", "--kill-after=4s", str(a.seconds), "bpftrace",
               str(HERE/"bw24_wait.bt"), str(a.pid), str(a.tid or 0)]
        path = invoke(private, kind, cmd, a.seconds+7, (0, 124))
        check(not re.search(r"lost \d+ events|error:", (private/"bpf.err").read_text(), re.I), "bpf_loss")
        return bpf_counts(path.read_text())
    if kind in ("stat", "syscalls", "ummu"):
        events = STAT if kind == "stat" else SYSCALLS
        if kind == "ummu":
            check(not a.tid, "ummu_is_system_wide")
            events = bw11_counters.events(a.pmus, a.ummu_events)
            check(all(v == bw11_counters.EVENTS[k.split("/")[1]] for k, v in events.items()),
                  "unsupported_pmcg_or_event")
            target = ["--no-scale", "-a"]
        path = private/"stat.csv"
        cmd = ["perf", "stat", "-x", ";", "-o", str(path), "-e", ",".join(events), *target, *pause]
        invoke(private, kind, cmd, a.seconds+10)
        if kind == "ummu":
            return dict(system_wide=True, events=events, counters=bw11_counters.read_stat(path.read_text(), events))
        return dict(counters=stat_counts(path.read_text(), events))

    data = str(private/"perf.data")
    if kind == "spe":
        check(a.spe in doctor()["pmu"] and a.spe.startswith("arm_spe_"), "no_spe_device")
        user = os.environ.get("BW31_SPE_USER", "0")
        check(user in ("0", "1"), "invalid_spe_user")
        event = ["-e", a.spe + ("//u" if user == "1" else "//")]
        period = int(os.environ.get("BW27_SPE_PERIOD", "0"))
        check(0 <= period <= 0xffffff00 and period % 256 == 0, "invalid_spe_period")
        if period:
            event.extend(["-c", str(period)])
    else:
        hz = int(os.environ.get("BW31_" + kind.upper() + "_HZ", "199"))
        graph = os.environ.get("BW31_CALLGRAPH", "fp")
        check(1 <= hz <= 4999 and graph in ("none", "fp"), "invalid_perf_sampling")
        event = ["-e", "cache-misses:u" if kind == "cache" else "cycles:u", "-F", str(hz)]
        if graph == "fp":
            event.extend(["--call-graph", graph])
    clock = time.monotonic_ns()
    invoke(private, "record", ["perf", "record", "-N", "--clockid", "mono", "-o", data, *event, *target, *pause],
           a.seconds+15)
    end = time.monotonic_ns()
    return dict(begin_ns=clock, end_ns=end, perf_options=event)


def disassemble(private, trace, symbol):
    dsos, slots = set(), Counter()
    with trace.open(errors="replace") as f:
        for line in f:
            sample = profile_samples.SAMPLE.fullmatch(line.partition(": ")[2].strip())
            if not sample:
                continue
            loc = profile_samples.LOCATION.fullmatch(sample[2])
            if loc and loc[1] == symbol:
                dsos.add(Path(sample[3]))
                slots[int(loc[2], 16)] += 1
    check(len(dsos) == 1, "ambiguous_or_unsampled_symbol")
    module, = dsos
    check(module.is_absolute() and module.is_file(), "missing_object")
    with module.open("rb") as f:
        check(f.read(4) == b"\x7fELF", "not_elf")
    disasm = invoke(private, "disasm", ["objdump", "-d", "-C", "--no-show-raw-insn",
                                        "--disassemble="+symbol, str(module)], 30)
    base = None
    matches = []
    with disasm.open(errors="replace") as f:
        for line in f:
            header = re.match(r"^([0-9a-f]+) <(.+)>:$", line)
            if header:
                check(base is None and header[2].split("@")[0] == symbol, "ambiguous_disassembly")
                base = int(header[1], 16)
            op = re.match(r"^\s*([0-9a-f]+):\s+([a-z][a-z0-9._]+)", line)
            if op and base is not None:
                offset = int(op[1], 16) - base
                if offset in slots:
                    matches.append(dict(offset=hex(offset), mnemonic=op[2], samples=slots[offset]))
    check(matches and sum(x["samples"] for x in matches) == sum(slots.values()), "unmatched_sample_offsets")
    return sorted(matches, key=lambda x: -x["samples"])[:16]


def schedule(private, tid, data):
    try:
        invoke(private, "timehist", ["perf", "sched", "timehist", "-t", str(tid), "-i", data], 60)
        timehist = True
    except ValueError:
        timehist = False
    base = ["perf", "script", "--ns", "-i", data]
    try:
        trace = invoke(private, "script", [*base, "-F", "trace:cpu,time,event,trace"], 60)
    except ValueError:
        trace = invoke(private, "script_default", base, 60)
    with trace.open(errors="replace") as src:
        result = bw9_sched.analyze((line.replace("sched:sched_", "sched_", 1) for line in src), tid)
    check(result["complete"], "incomplete_schedule")
    return dict(result, timehist=timehist, source=trace.name)


def spe_counts(path, start, stop):
    # PERF_SAMPLE_DATA_SRC uses the perf_event.h uapi masks, independent of perf's text labels.
    counts = Counter()
    with path.open(errors="replace") as stream:
        for line in stream:
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            m = re.match(r"^\s*(\d+)\.(\d{9}):\s+([0-9a-fA-F]{1,16})\b", line)
            check(m, "malformed_spe_data_source")
            if not start <= int(m[1]) * 10**9 + int(m[2]) <= stop:
                continue
            value = int(m[3], 16)
            if value & 6:
                counts["loads" if value & 2 else "stores"] += 1
                for field, shift in (("level", 5), ("tlb", 26)):
                    state = (value >> shift) & 6
                    counts[field + {0: "_unknown", 2: "_hit", 4: "_miss", 6: "_ambiguous"}[state]] += 1
                counts["remote"] += (value >> 37) & 1
    check(counts and any(counts[k] for k in ("level_hit", "level_miss", "tlb_hit", "tlb_miss")),
          "missing_spe_memory_source")
    return dict(counts)


def memory_report(private, data, clock, end):
    mode = ["perf", "report", "--mem-mode", "--stdio", "--sort", "mem,tlb,symbol", "-i", data]
    try:
        report = invoke(private, "memory", mode, 60)
        with report.open(errors="replace") as src:
            check(any(re.search(r"\b\d+\.\d+%", line) and
                      re.search(r"\b(?:L[1-4]|RAM|DRAM|hit|miss)\b", line, re.I) for line in src),
                  "empty_spe_report")
        return dict(source="perf_mem_mode", sha256=hashlib.sha256(report.read_bytes()).hexdigest())
    except ValueError:
        cmd = ["perf", "script", "--ns", "-i", data, "-F", "time,data_src"]
        path = invoke(private, "data_src", cmd, 60)
        return dict(source="perf_script", counters=spe_counts(path, clock, end))


def analyze_record(a, private, detail):
    data = str(private/"perf.data")
    kind = a.kind
    try:
        report = invoke(private, "report", ["perf", "report", "--stdio", "--no-children", "--sort", "dso,symbol",
                                            "--percent-limit", "0.3", "-i", data], 60)
    except ValueError:
        report = invoke(private, "report_basic", ["perf", "report", "--stdio", "-i", data], 60)
    with report.open(errors="replace") as f:
        loss = re.search(r"Total Lost Samples:\s*(\d+)", f.read(4096))
    check(loss is not None and int(loss[1]) == 0, "lost_or_unconfirmed_samples")
    if kind == "sched":
        return schedule(private, a.tid or a.pid, data)
    sample_file = invoke(private, "script", ["perf", "script", "-G", "--ns", "-i", data, "-F",
                                             "time,event,ip,sym,symoff,dso"], 60)
    clock, end = detail["begin_ns"], detail["end_ns"]
    out, best = samples(sample_file, clock, end)
    out.update(begin_ns=clock, end_ns=end, lost_samples=0)
    if kind == "spe":
        out["memory"] = memory_report(private, data, clock, end)
        try:
            file = invoke(private, "addresses", ["perf", "script", "--ns", "-i", data, "-F", "time,addr"], 60)
            file.rename(private/"addresses.private")
            out["address_decode"] = "available"
        except (ValueError, subprocess.TimeoutExpired):
            out["address_decode"] = "gap"
    else:
        symbol = a.symbol or best
        try:
            file = invoke(private, "annotate", ["perf", "annotate", "--stdio", "-i", data, "-s", symbol], 60)
            with file.open(errors="replace") as f:
                check(any(re.match(r"\s*\d+\.\d+\s*:\s*[a-fA-F0-9]+:", line) for line in f), "empty_annotate")
            out["annotation"] = "perf"
        except ValueError:
            out["annotation"] = "objdump_after_perf_failure"
            out["opcodes"] = disassemble(private, sample_file, symbol)
        out["annotated"] = clean_label(symbol)
    return out


def wait_window(folder, pid, phase, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pid is None:
            files = [p for p in folder.glob("*.json") if p.stem.isdigit()]
            check(len(files) <= 1, "ambiguous_window_pid")
            if files:
                pid = int(files[0].stem)
        if pid is not None:
            try:
                row = json.loads((folder/f"{pid}.json").read_bytes())
            except (FileNotFoundError, json.JSONDecodeError):
                pass
            else:
                check(row["pid"] == pid and pid > 0, "window_pid_mismatch")
                begin, end = row["start_ns"], row["end_ns"]
                check(type(begin) is int and type(end) is int and 0 <= begin <= time.monotonic_ns()
                      and (end == 0 or 0 < begin < end <= time.monotonic_ns()), "invalid_window")
                if phase == "done":
                    if end:
                        return row
                else:
                    check(not end, "window_already_closed")
                    if phase == "ready" or begin:
                        return row
        time.sleep(.003)
    raise ValueError("window_timeout")


def verify_detail(kind, detail):
    if kind == "threads":
        return
    check(isinstance(detail, dict) and detail, "empty_collector_result")
    if kind in ("stat", "syscalls"):
        counters = detail["counters"]
        check(set(counters) == set(STAT if kind == "stat" else SYSCALLS), "missing_perf_counter")
        check(all(95 <= v["running_pct"] <= 100 and v["run_ns"] > 0 for v in counters.values()),
              "pmu_multiplexed")
        if kind == "stat":
            check(all(counters[k]["value"] > 0 for k in ("cycles", "instructions")), "idle_counter")
    elif kind == "ummu":
        counters = detail["counters"]
        check(counters and detail["system_wide"] and counters.keys() == detail["events"].keys(),
              "missing_ummu_counter")
        check(all(v["running_pct"] == 100 and v["run_ns"] > 0 and not v.get("zero_ambiguous")
                  for v in counters.values()), "incomplete_or_ambiguous_pmcg")
    elif kind == "ftrace":
        check(detail["entries"] > 0 and detail["threads"], "no_scheduler_events")
    elif kind == "sched":
        check(detail["complete"] and detail["event_count"] and not detail["lost"], "incomplete_schedule")
    elif kind == "bpf":
        check(any(sum(counts.values()) > 0 for group in ("counts", "hist_us")
                  for counts in detail[group].values()), "empty_bpf_counts")
    elif kind in ("cpu", "cache", "spe"):
        check(detail["functions"] and detail["instructions"] and not detail["lost_samples"]
              and not detail["malformed"] and detail["samples_per_100ms"], "incomplete_samples")
        if kind == "spe":
            memory = detail["memory"]
            check((memory["source"] == "perf_script" and memory["counters"]) or
                  (memory["source"] == "perf_mem_mode" and re.fullmatch(r"[a-f0-9]{64}", memory["sha256"])),
                  "missing_spe_memory_source")
        else:
            check(detail.get("annotation") == "perf" or detail.get("opcodes"), "missing_instruction_evidence")


def capture(a):
    pinned = getattr(a, "pinned_cpu", None)
    check(0.05 <= a.seconds <= 30 and 0 < a.wait <= 3600 and (a.tid is None or a.tid > 0)
          and (pinned is None or pinned >= 0) and a.trial > 0 and a.case > 0, "invalid_target_or_duration")
    check(a.pid and a.pid > 0 or (a.pid is None and a.window_dir and a.role == "D"), "pid_or_window_required")
    check(not a.window_dir or a.role != "B", "remote_worker_requires_local_capture")
    a.out.mkdir(mode=0o700)
    private = a.out/"private"
    private.mkdir(mode=0o700)
    thread = a.tid or pinned is not None or a.kind in ("sched", "ftrace")
    summary = dict(kind=a.kind, role=a.role, case=a.case, trial=a.trial, clock="CLOCK_MONOTONIC",
                   scope="system" if a.kind == "ummu" else "thread" if thread else "process",
                   seconds=a.seconds, status="gap")
    try:
        stage = "locate"
        if a.window_dir:
            trigger = wait_window(a.window_dir, a.pid if a.role == "D" else None, "ready", a.wait)["pid"]
            if a.role == "D":
                a.pid = trigger
        proc = Path("/proc")/str(a.pid)
        initial = profile_threads.snapshot(proc)
        if pinned is not None:
            candidates = [tid for (tid, _), row in initial.items() if row["affinity"] == str(pinned)]
            check(len(candidates) == 1, "need_one_thread_on_selected_cpu")
            a.tid = candidates[0]
        focus = next(key for key in initial if key[0] == (a.tid or a.pid))
        (private/"focus").write_text(f"{a.pid} {focus[0]} {focus[1]}\n")
        if a.window_dir:
            start = wait_window(a.window_dir, trigger, "start", a.wait)["start_ns"]
        stage = "attach"
        before = profile_threads.snapshot(proc)
        check(focus in before, "target_restarted_or_exited")
        summary["begin_ns"] = time.monotonic_ns()
        stage = "collect"
        detail = summary["detail"] = collect(a, private, focus)
        summary["end_ns"] = time.monotonic_ns()
        stage = "verify_target"
        after = profile_threads.snapshot(proc)
        summary["threads"] = thread_stats(before, after, summary["end_ns"]-summary["begin_ns"], focus)
        if pinned is not None:
            check(before[focus]["affinity"] == after[focus]["affinity"] == str(pinned), "affinity_changed")
        summary["schedstats"] = doctor()["schedstats"]
        if a.window_dir:
            stop = wait_window(a.window_dir, trigger, "done", a.wait)
            check(stop["start_ns"] == start, "application_window_changed")
            summary["window"] = dict(start_ns=start, end_ns=stop["end_ns"])
            check(start <= summary["begin_ns"] < summary["end_ns"] <= stop["end_ns"], "outside_application_window")
        stage = "decode"
        if a.kind in ("cpu", "cache", "spe", "sched"):
            summary["detail"] = analyze_record(a, private, detail)
        verify_detail(a.kind, summary["detail"])
        summary["status"] = "pass"
    except (ValueError, KeyError, OSError, StopIteration, subprocess.TimeoutExpired, KeyboardInterrupt) as exc:
        error = str(exc)
        summary["stage"] = stage
        if isinstance(exc, ValueError) and re.fullmatch(r"[a-zA-Z _-]{1,100}", error):
            summary["error"] = error.lower().replace(" ", "_")
        else:
            summary["error"] = type(exc).__name__
            if isinstance(exc, OSError):
                summary["errno"] = exc.errno
        (private/"error").write_text(repr(exc))
    summary["commands"] = {p.stem: int(p.read_text()) for p in private.glob("*.rc")}
    summary["end_ns"] = summary.get("end_ns", time.monotonic_ns())
    (a.out/"summary.json").write_text(json.dumps(summary, separators=(",", ":"))+"\n")
    return summary


def audit(paths, role, case, kinds, require_window=False, require_exit=False):
    found, seen, gaps = {}, set(), []
    check(kinds and set(kinds) <= set(KINDS), "unknown_kind")
    for path in paths:
        data = path.read_bytes()
        row = json.loads(data)
        if row["role"] != role or row["case"] != case:
            continue
        k, trial = row["kind"], row["trial"]
        check(k in KINDS and trial not in seen, "unknown_or_duplicate_trial")
        seen.add(trial)
        status_path = path.parent.parent/"app.exit"
        completed = not require_exit or (status_path.is_file() and status_path.read_text().strip() == "0")
        if row["status"] != "pass" or not completed:
            gaps.append(dict(kind=k, trial=trial, error=row.get("error"), stage=row.get("stage"),
                             cause="application" if not completed else "collector"))
            continue
        check(row["end_ns"] > row["begin_ns"] and row["threads"]["matched"] > 0 and
              (k == "threads" or row["detail"]), "missing_evidence")
        verify_detail(k, row["detail"])
        if require_window:
            window = row.get("window")
            check(window and window["start_ns"] <= row["begin_ns"] < row["end_ns"] <= window["end_ns"],
                  "outside_application_window")
        found.setdefault(k, []).append(dict(trial=trial, sha256=hashlib.sha256(data).hexdigest()))
    return dict(role=role, case=case, found=found, missing=sorted(set(kinds)-found.keys()), gaps=gaps)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    action = ap.add_subparsers(dest="action", required=True)
    action.add_parser("doctor")
    run = action.add_parser("capture")
    run.add_argument("--kind", choices=KINDS, required=True)
    run.add_argument("--pid", type=int)
    run.add_argument("--window-dir", type=Path)
    run.add_argument("--wait", type=float, default=300)
    thread = run.add_mutually_exclusive_group()
    thread.add_argument("--tid", type=int)
    thread.add_argument("--pinned-cpu", type=int)
    run.add_argument("--seconds", type=float, default=2)
    run.add_argument("--out", type=Path, required=True)
    run.add_argument("--trial", type=int, required=True)
    run.add_argument("--symbol")
    run.add_argument("--pmus", default="0,1")
    run.add_argument("--ummu-events", default="tbu_tlb_cache_hit_rate")
    run.add_argument("--spe", default="arm_spe_0")
    verify = action.add_parser("audit")
    verify.add_argument("paths", type=Path, nargs="+")
    verify.add_argument("--require-window", action="store_true")
    verify.add_argument("--require-exit", action="store_true")
    verify.add_argument("--require", default=",".join(KINDS))
    for p in (run, verify):
        p.add_argument("--role", choices=ROLES, required=True)
        p.add_argument("--case", type=int, required=True)
    args = ap.parse_args()
    os.umask(0o077)
    if args.action == "doctor":
        print(json.dumps(doctor()))
        return 0
    if args.action == "audit":
        result = audit(args.paths, args.role, args.case, args.require.split(","), args.require_window, args.require_exit)
        print(json.dumps(result))
        return int(bool(result["missing"]))
    if args.role == "D" and not args.window_dir and os.getenv("BW23_WINDOW_DIR"):
        args.window_dir = Path(os.environ["BW23_WINDOW_DIR"])
    signal.signal(signal.SIGTERM, bw17_trace.interrupted)
    report = capture(args)
    print(json.dumps(report))
    return int(report["status"] != "pass")


if __name__ == "__main__":
    raise SystemExit(main())
