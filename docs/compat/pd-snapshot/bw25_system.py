"""Serial system diagnostics within a single marked replay. Decode perf data after exit."""

import argparse
import json
import os
import signal
import subprocess
import time
from bisect import bisect_right
from collections import Counter
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace

import bw17_trace
import bw23_system as sysdiag
import bw25_collect as sensors
import profile_threads
import bw27_wait
import bw28_sync
from bw23_system import check

KINDS = (*sysdiag.KINDS, "stall", "tlb", "waitstack", "syncstack")
DEFAULT = "threads,stat,syscalls,cpu,cache,sched,ftrace,bpf,spe,ummu"


def encode(doc):
    return json.dumps(doc, sort_keys=True, allow_nan=False, separators=(",", ":"))


def digest(doc):
    return sha256(encode(doc).encode()).hexdigest()


def write(path, doc):
    with path.open("x") as out:
        print(encode(doc), file=out)


def read(path):
    return json.loads(path.read_bytes())


class RuntimePhases:
    def __init__(self, steps, samples, mark):
        check(len(samples) == len(steps) == 128, "incomplete_runtime_steps")
        self.steps, self.spans, self.starts = steps, [], []
        prev = mark["start_ns"]
        for i, (step, row) in enumerate(zip(steps, samples)):
            a, b = step["start_ns"], step["end_ns"]
            check(
                step["pid"] == mark["pid"]
                and step["step"] == row["step"] == i
                and prev <= a < b <= mark["end_ns"]
                and b - a == row["wall_ns"],
                "wrong_step_clock",
            )
            for name in ("prepare", "onload", "write", "finish"):
                end = a + row[name + "_ns"]
                check(a <= end <= b, "invalid_step_boundaries")
                if end > a:
                    self.spans.append((a, end, name))
                    self.starts.append(a)
                a = end
            check(a == b, "incomplete_step")
            prev = b

    def drain(self, doc, data, mark):
        times = doc["spans"]
        d = data["info"]["drain_stages"]
        check(
            doc["pid"] == mark["pid"]
            and len(times) == 5
            and self.steps[-1]["end_ns"] <= times[0] <= times[-1] <= mark["end_ns"]
            and times[-1] - times[0] == data["drain_ns"],
            "drain_clock_mismatch",
        )
        for name, a, b in zip(("gpu", "seal", "resident", "unbind"), times, times[1:]):
            check(b >= a and b - a == d[name + "_ns"], "drain_stage_mismatch")
            if b > a:
                self.spans.append((a, b, "drain_" + name))
                self.starts.append(a)

    def at(self, stamp):
        i = bisect_right(self.starts, stamp) - 1
        return self.spans[i][2] if i >= 0 and stamp < self.spans[i][1] else "outside"

    def duration(self, begin, end):
        result = Counter(outside=end - begin)
        for a, b, name in self.spans:
            ns = max(0, min(end, b) - max(begin, a))
            result[name] += ns
            result["outside"] -= ns
        return dict(result)


def command_identity(root, command, previous=None):
    normalized = list(command)
    if previous is None:
        slots = [i for i, arg in enumerate(command) if arg == str(root.resolve() / "app")]
        proof = {"command_sha256": digest(command), "output_slots": slots}
    elif "command_sha256" in previous or "output_slots" in previous:
        slots = previous.get("output_slots")
        check(previous.get("command_sha256") == digest(command), "changed_ledger_command")
        check(isinstance(slots, list) and len(slots) <= 1, "invalid_output_slots")
        proof = {"command_sha256": digest(command), "output_slots": slots}
    else:
        return ["@OUT@" if arg == str(root.resolve() / "app") else arg for arg in command], {}
    for i in slots:
        check(type(i) is int and 0 <= i < len(command)
              and Path(command[i]).is_absolute() and Path(command[i]).name == "app", "invalid_output_slot")
        normalized[i] = "@OUT@"
    return normalized, proof


def workload(root, scope):
    from bw24_topdown import Phases

    files = list((root / "window").glob("[0-9]*.json"))
    check(len(files) == 1, "need_one_clock")
    mark = read(files[0])
    check(int(files[0].stem) == mark["pid"] > 0 and 0 < mark["start_ns"] < mark["end_ns"], "bad_marker")
    if scope == "shm":
        data = read(root / "stdout.private")
        check(data["schema"] == "bw24-shm-profile" and len(data["samples"]) == 128, "wrong_shm_ledger")
    else:
        paths = list((root / "app").glob("*.json"))
        check(len(paths) == 1 and not list((root / "app").glob("*.unchecked")), "need_one_completed_case")
        data = read(paths[0])
        check(data["observed"], "unmarked_workload")
    if scope == "runtime":
        from bw20_report import metrics
        from bw20_runtime import Case

        metrics(data, Case(**data["case"]))
        trace = (root / "window" / "steps.private").read_bytes()
        phases = RuntimePhases([json.loads(line) for line in trace.splitlines()], data["samples"], mark)
        drain = (root / "window" / "drain.private").read_bytes()
        phases.drain(json.loads(drain), data, mark)
        trace += drain
    else:
        if scope == "sdk":
            from bw20_linear import Shape
            from bw20_linear import audit as check_sdk

            check_sdk(data, Shape(**data["shape"]))
        check(data["pid"] == mark["pid"], "workload_pid_mismatch")
        trace = (root / "window" / "phases.private").read_bytes()
        phases = Phases(json.loads(trace), data, mark)
    keys = (
        "case",
        "shape",
        "diag_io_only",
        "profile_label",
        "trace",
        "settings",
        "builds",
        "runtime_sha",
        "schema",
        "cpu_placement",
    )
    command = read(root / "command.private")
    manifest = root / "evidence.private"
    normalized, proof = command_identity(root, command, read(manifest) if manifest.exists() else None)
    check(not proof or scope == "shm" or len(proof["output_slots"]) == 1, "invalid_output_count")
    if scope == "shm" and "--seconds" in normalized:
        normalized[normalized.index("--seconds") + 1] = "@SECONDS@"
    ingredients = [normalized, {k: data.get(k) for k in keys}]
    if (root / "lane_settings.private").exists():
        ingredients.append(read(root / "lane_settings.private"))
    identity = digest(ingredients)
    return (
        phases,
        mark,
        {
            **proof,
            "identity": identity,
            "shape": data.get("case") or data["shape"],
            "clock_sha256": digest(mark),
            "timeline_sha256": sha256(trace).hexdigest(),
            "ledger_sha256": digest(data),
        },
    )


def measure(a, private):
    pid = a.pid
    proc = Path("/proc") / str(pid)
    private.mkdir()
    snapshot = profile_threads.snapshot(proc)
    if a.pinned_cpu is not None and a.kind != "ummu":
        matches = [task[0] for task, v in snapshot.items() if v["affinity"] == str(a.pinned_cpu)]
        check(len(matches) == 1, "need_one_thread_on_cpu")
        a.tid = matches[0]
    focus = next(key for key in snapshot if key[0] == (a.tid or pid))
    begin = time.monotonic_ns()
    capture = {"waitstack": bw27_wait.capture, "syncstack": bw28_sync.capture}.get(a.kind, sensors.capture)
    detail = capture(a, private, focus)
    end = time.monotonic_ns()
    (private / "focus").write_text(f"{pid} {focus[0]} {focus[1]}\n")
    try:
        after = profile_threads.snapshot(proc)
    except FileNotFoundError:
        after = {}
    if a.kind == "syncstack" and focus not in after:
        bw28_sync.snapshot(private, pid, snapshot, after, end - begin, None)
    if focus not in after and getattr(a, "crop_tail", False):
        return dict(begin_ns=begin, end_ns=end, seconds=a.seconds, detail=detail,
                    target="thread" if a.tid or a.kind == "waitstack" else "process")
    check(focus in after, "target_exited")
    if a.tid:
        check(after[focus]["affinity"] == str(a.pinned_cpu), "focus_cpu_changed")
    report = sysdiag.thread_stats(snapshot, after, end - begin, focus)
    if a.kind == "syncstack":
        bw28_sync.snapshot(private, pid, snapshot, after, end - begin, report)
    return {
        "begin_ns": begin,
        "end_ns": end,
        "seconds": a.seconds,
        "target": "system"
        if a.kind == "ummu"
        else "thread"
        if a.tid or a.kind in ("sched", "ftrace", "waitstack")
        else "process",
        "threads": report,
        "detail": detail,
    }


def clip_tail(row, mark):
    if row["end_ns"] <= mark["end_ns"]:
        return
    check(row["kind"] in ("cpu", "cache", "spe", "waitstack", "syncstack"), "unclippable_evidence")
    row["record_end_ns"] = row["end_ns"]
    row["end_ns"] = mark["end_ns"]
    row["detail"]["end_ns"] = min(mark["end_ns"], row["detail"]["end_ns"])
    row.pop("threads", None)


def verify(row, mark, phases):
    kind, a, b = row["kind"], row["begin_ns"], row["end_ns"]
    check(mark["start_ns"] <= a < b <= mark["end_ns"], "outside_replay")
    if "record_end_ns" in row:
        check(
            kind in ("cpu", "cache", "spe", "waitstack", "syncstack")
            and b == mark["end_ns"] < row["record_end_ns"]
            and b - a >= 50_000_000
            and "threads" not in row,
            "invalid_tail_crop",
        )
    else:
        check(0.05 <= row["seconds"] <= 30 and b - a >= 0.90e9 * row["seconds"], "short_capture")
        threads = row["threads"]
        check(
            threads["elapsed_ns"] == b - a
            and threads["matched"] > 0
            and threads["focus_and_top"]
            and threads["totals"]["runtime_ns"] > 0,
            "missing_thread_activity",
        )
    detail = row["detail"]
    start, stop = detail.get("begin_ns", a), detail.get("end_ns", b)
    check(a <= start < stop <= b, "unmatched_sensor_window")
    check(
        phases.duration(start, stop) == row["phase_ns"] and row["phase_ns"]["outside"] < stop - start,
        "no_active_interval",
    )
    if kind == "syncstack":
        bw28_sync.verify(detail)
    elif kind == "waitstack":
        bw27_wait.verify(detail)
    else:
        sensors.verify(kind, detail, row["seconds"])
    if kind == "ummu":
        for side in ("idle_before", "idle_after"):
            idle = detail[side]
            check(
                idle["system_wide"]
                and idle["events"] == detail["events"]
                and idle["counters"].keys() == detail["counters"].keys()
                and all(
                    x["running_pct"] == 100 and x["run_ns"] >= row["seconds"] * 0.9e9
                    for x in idle["counters"].values()
                ),
                "missing_idle_ummu_control",
            )


def summarize(row):
    out = {
        k: row[k]
        for k in (
            "kind",
            "status",
            "cause",
            "stage",
            "commands",
            "target",
            "seconds",
            "phase_ns",
            "begin_ns",
            "end_ns",
            "step_range",
            "seal_steps",
            "record_end_ns",
        )
        if k in row
    }
    if "threads" in row:
        t = row["threads"]
        out.update(
            cpu=t["totals"],
            matched=t["matched"],
            born=t["born"],
            exited=t["exited"],
            mean_busy_cores=t["totals"]["runtime_ns"] / t["elapsed_ns"],
        )
        if row["kind"] == "threads":
            out["focus_and_top"] = t["focus_and_top"]
    d = row.get("detail")
    if not d:
        return out
    if row["kind"] == "stat":
        values = {k: c["value"] for k, c in d["counters"].items()}
        if values["cycles"] and values["instructions"]:
            out.update(
                ipc=values["instructions"] / values["cycles"],
                cache_mpki=1000 * values["cache-misses"] / values["instructions"],
            )
    if row["kind"] in ("cpu", "cache", "spe"):
        d = {k: v for k, v in d.items() if k not in ("functions", "instructions", "samples_per_100ms")}
        if "symbol_coverage" in d:
            out["symbol_warning"] = d["symbol_coverage"] < 0.7
    out["evidence"] = d
    return out


def background(out, options, name):
    if not options:
        return None
    private = out / (name + ".private")
    private.mkdir()
    try:
        return sensors.capture(SimpleNamespace(**dict(vars(options), pid=os.getpid())), private, None)
    except sensors.FAILURES as exc:
        return {"cause": sensors.failure(exc)}


def wait_for_step(folder, child, trigger, timeout):
    ready = folder / "trigger"
    deadline = time.monotonic() + timeout
    while not ready.is_file():
        check(child.poll() is None and time.monotonic() < deadline, "step_trigger_timeout")
        time.sleep(.001)
    index, stamp = map(int, ready.read_text().split())
    check(index == trigger and 0 < stamp <= time.monotonic_ns(), "wrong_step_trigger")
    return stamp


def run(a):
    cmd = a.command[1:] if a.command[:1] == ["--"] else a.command
    check(cmd and (a.scope == "shm" or cmd.count("@OUT@") == 1), "need_one_output_placeholder")
    out = a.out.resolve()
    out.mkdir(mode=0o700)
    folder = out / "window"
    folder.mkdir()
    doctor = sysdiag.doctor()
    write(out / "doctor.private", doctor)
    opts = {}
    for kind in a.kinds:
        seconds = (
            a.bpf_seconds
            if kind in ("bpf", "waitstack", "syncstack")
            else min(a.seconds, 0.25)
            if kind in ("sched", "ftrace")
            else a.seconds
        )
        opts[kind] = SimpleNamespace(
            kind=kind,
            crop_tail=a.crop_tail,
            seconds=seconds,
            tid=None,
            pinned_cpu=a.pinned_cpu,
            spe=a.spe,
            pmus=a.pmus,
            ummu_events=a.ummu_events,
            line_bytes=a.line_bytes,
        )
    duration = sum(v.seconds for v in opts.values()) + max(3, len(opts) * 0.65)
    check(duration <= 120 or a.scope == "runtime", "split_long_capture")
    env = dict(os.environ, BW23_WINDOW_DIR=str(folder), BW23_PAUSE_SECONDS="0.3")
    env.pop("BW27_START_STEP", None)
    trigger = getattr(a, "start_step", 0)
    if trigger:
        env["BW27_START_STEP"] = str(trigger)
    if a.scope == "sdk":
        env["BW23_DIAG_SECONDS"] = str(duration)
    argv = [str(out / "app") if s == "@OUT@" else str(duration) if s == "@SECONDS@" else s for s in cmd]
    write(out / "command.private", argv)
    lanes = {k: env[k] for k in ("DS_NATIVE_READ_LANE_NOTIFY", "DS_NATIVE_READ_LANE_TICKET") if k in env}
    if lanes:
        write(out / "lane_settings.private", lanes)
    rows = []
    idle_before = background(out, opts.get("ummu"), "idle_before")
    with (
        (out / "stdout.private").open("x") as stdout,
        (out / "stderr.private").open("x") as stderr,
        subprocess.Popen(argv, stdout=stdout, stderr=stderr, env=env) as child,
    ):
        begin = time.monotonic()
        stamp = folder / f"{child.pid}.json"
        while not stamp.is_file() and child.poll() is None and time.monotonic() - begin < a.wait:
            time.sleep(0.02)
        if stamp.is_file():
            try:
                sysdiag.wait_window(folder, child.pid, "start", 3)
                if trigger:
                    wait_for_step(folder, child, trigger, a.wait)
                if a.offset:
                    time.sleep(a.offset)
                for k, options in opts.items():
                    row = {"kind": k, "status": "gap", "stage": "capture"}
                    rows.append(row)
                    private = out / (k + ".private")
                    options.pid = child.pid
                    try:
                        check(child.poll() is None and not read(stamp)["end_ns"], "replay_finished")
                        row.update(measure(options, private))
                        row["stage"] = "decode"
                    except sensors.FAILURES as exc:
                        row["cause"] = sensors.failure(exc)
            except sensors.FAILURES as exc:
                (out / "marker_error.private").write_text(repr(exc))
        rc = child.wait()
    (out / "app.exit").write_text(str(rc))
    check(not rc, "application_failed_check_private_journal")
    check(rows, "missing_or_late_window")
    idle_after = background(out, opts.get("ummu"), "idle_after")
    phases, mark, meta = workload(out, a.scope)
    for row in rows:
        k = row["kind"]
        private = out / (k + ".private")
        if "cause" not in row:
            try:
                if a.crop_tail:
                    clip_tail(row, mark)
                a0, b0 = row["begin_ns"], row["end_ns"]
                check(mark["start_ns"] <= a0 < b0 <= mark["end_ns"], "outside_replay")
                x, y = row["detail"].get("begin_ns", a0), row["detail"].get("end_ns", b0)
                row["phase_ns"] = phases.duration(x, y)
                if a.scope == "runtime":
                    ids = [s["step"] for s in phases.steps if s["start_ns"] < y and x < s["end_ns"]]
                    if ids:
                        row["step_range"] = [ids[0], ids[-1]]
                        row["seal_steps"] = [i for i in ids if i % 64 == 63]
                if k == "syncstack":
                    with sysdiag.deadline(a.decode_timeout):
                        bw28_sync.symbols.symbols(private)
                        row["detail"].update(bw28_sync.attribute(private, phases, x, y))
                if k == "waitstack":
                    writers = set()
                    if a.scope == "runtime":
                        timeline = read(next((out / "app").glob("*.json")))["info"].get("seal_timeline")
                        writers = {g["worker_tid"] for g in (timeline or {}).get("groups", [])}
                    row["detail"].update(bw27_wait.attribute(private / k, phases, x, y, writers))
                if k == "ummu":
                    row["detail"].update(idle_before=idle_before, idle_after=idle_after)
                if k == "sched" and row["detail"].get("source") == "perf_sched":
                    with sysdiag.deadline(a.decode_timeout):
                        row["detail"] = sensors.decode_schedule(opts[k], private, row["detail"])
                if k in ("cpu", "cache", "spe"):
                    with sysdiag.deadline(a.decode_timeout):
                        row["detail"] = sensors.decode(opts[k], private, row["detail"], phases)
                if k in ("sched", "ftrace") and "threads" in row["detail"]:
                    for gap in row["detail"]["threads"][0]["slowest_runqueue"]:
                        gap["from_phase"] = phases.at(gap["begin_ns"])
                        gap["to_phase"] = phases.at(gap["end_ns"])
                row["stage"] = "verify"
                verify(row, mark, phases)
                row.update(status="pass", stage="complete")
            except sensors.FAILURES as exc:
                row["cause"] = sensors.failure(exc)
        row["commands"] = {p.stem: int(p.read_text()) for p in private.glob("*.rc")}
    manifest = dict(
        case=a.case,
        scope=a.scope,
        clock="CLOCK_MONOTONIC",
        pmus=a.pmus,
        spe=a.spe,
        pmu_events=a.ummu_events,
        pinned_cpu=a.pinned_cpu,
        schedstats=doctor["schedstats"],
        records=rows,
        trigger_step=trigger,
        decode_timeout=a.decode_timeout,
        **meta,
    )
    write(out / "evidence.private", manifest)
    result = audit([out], a.scope, a.case, a.kinds)
    write(out / "compact.json", result)
    return result


def verify_perf_target(private, detail, kind, target, pid, tid):
    flag, identity = ("--tid", tid) if target == "thread" else ("--pid", pid)
    record = read(private / "record.cmd")
    cmd = ["perf", "record", "-N", "--clockid", "mono", "-o"]
    check(detail["target_filter"] == flag and record[:6] == cmd
          and record[7:-5] == detail["perf_options"] and record[-5:-3] == ["-t" if flag == "--tid" else "-p", identity],
          "wrong_perf_record_target")
    script = "script" if detail["loss_check"] == "script_show_lost_events" else "script_basic"
    for name in ((script, "addresses", "sources") if kind == "spe" else (script,)):
        check(read(private / (name + ".cmd"))[:4] == ["perf", "script", flag, identity],
              "wrong_perf_decode_target")
    if kind == "spe":
        check(detail["events"] == {"memory": detail["spe_events"]["memory"]}
              and len(detail["memory_clock_sha256"]) == 64, "wrong_spe_denominator")


def audit(paths, scope, case, required):
    seen, collected, missing = set(), [], set(required)
    baseline = None
    for root in paths:
        check(root.resolve() not in seen, "duplicate_capture")
        seen.add(root.resolve())
        check((root / "app.exit").read_text().strip() == "0", "application_failed")
        doc = read(root / "evidence.private")
        check(
            doc["case"] == case and doc["scope"] == scope and doc["clock"] == "CLOCK_MONOTONIC", "wrong_case"
        )
        phases, mark, meta = workload(root, scope)
        for key, value in meta.items():
            check(doc.get(key) == value, "changed_ledger_" + key)
        if doc.get("trigger_step"):
            index, stamp = map(int, (root / "window" / "trigger").read_text().split())
            check(scope == "runtime" and 1 <= index == doc["trigger_step"] <= 128
                  and (mark["start_ns"] if index == 1 else phases.steps[index - 2]["end_ns"]) <= stamp
                  <= phases.steps[index - 1]["start_ns"]
                  and all(r.get("begin_ns", stamp) >= stamp for r in doc["records"]), "invalid_trigger_clock")
        identity = {k: doc[k] for k in ("identity", "shape", "pinned_cpu", "pmus", "pmu_events", "spe")}
        if baseline is None:
            baseline = identity
        check(baseline == identity, "mixed_experiment")
        prev, kinds, summaries = mark["start_ns"], set(), []
        for r in doc["records"]:
            kind = r["kind"]
            check(kind in KINDS and kind not in kinds, "duplicate_or_unknown_kind")
            kinds.add(kind)
            if "begin_ns" in r:
                check(prev <= r["begin_ns"] < r["end_ns"], "overlapping_probes")
                prev = r["end_ns"]
            if r["status"] == "pass":
                verify(r, mark, phases)
                private = root / (kind + ".private")
                pid, tid, birth = (private / "focus").read_text().split()
                check(int(pid) == mark["pid"] and int(tid) > 0 and int(birth) > 0, "wrong_target")
                check(
                    r["commands"] == {p.stem: int(p.read_text()) for p in private.glob("*.rc")},
                    "changed_tool_exit",
                )
                if kind in ("cpu", "cache", "spe") and "target_filter" in r["detail"]:
                    verify_perf_target(private, r["detail"], kind, r["target"], pid, tid)
                if kind == "bpf" and "begin_ns" in r["detail"]:
                    parsed = sensors.bpf_counts((private / "bpf").read_text())
                    check(r["commands"].get("bpf") == 0 and all(r["detail"].get(k) == v for k, v in parsed.items()),
                          "changed_bpf_summary")
                if kind == "syncstack":
                    saved = r["detail"]
                    check(
                        json.loads((private / "syncstack.cmd").read_text())[-4:]
                        == [
                            pid,
                            str(saved["interval"]),
                            str(saved["thread_cap"]),
                            tid if r["target"] == "thread" else "0",
                        ],
                        "changed_sync_settings",
                    )
                    check(
                        bw28_sync.attribute(private, phases, saved["begin_ns"], saved["end_ns"])
                        == {
                            k: v
                            for k, v in saved.items()
                            if k not in ("interval", "thread_cap", "begin_ns", "end_ns")
                        },
                        "changed_sync_summary",
                    )
                if kind == "ummu":
                    selected = {
                        f"ummu_pmcg_{idx}/{event}/"
                        for idx in doc["pmus"].split(",")
                        for event in doc["pmu_events"].split(",")
                    }
                    check(selected == set(r["detail"]["events"]), "wrong_ummu_devices")
                missing.discard(kind)
            else:
                check(r["status"] == "gap" and r.get("cause"), "unexplained_failure")
            summaries.append(summarize(r))
        collected.append(
            {
                "schedstats": doc["schedstats"],
                "pmus": doc["pmus"],
                "spe": doc["spe"],
                "ledger": meta["ledger_sha256"],
                "evidence": digest(doc),
                "records": summaries,
            }
        )
    return {
        "status": "gap" if missing else "pass",
        "scope": scope,
        "case": case,
        "required": list(required),
        "missing": sorted(missing),
        "observed": collected,
        "limited_symbols": sorted(
            {r["kind"] for entry in collected for r in entry["records"] if r.get("symbol_warning")}
        ),
        "workload": baseline,
    }


def main():
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="action", required=True)
    launcher = sub.add_parser("run")
    launcher.add_argument("--out", type=Path, required=True)
    launcher.add_argument(
        "--crop-tail",
        action="store_true",
        help="keep timestamped Runtime perf samples through drain, discard later CPU accounting",
    )
    launcher.add_argument("--seconds", type=float, default=2.0)
    launcher.add_argument("--start-step", type=int, default=0, help="begin collecting at this 1-based Runtime step")
    launcher.add_argument("--decode-timeout", type=float, default=120, help="total decode budget per perf file")
    launcher.add_argument("--bpf-seconds", type=float, default=4.0)
    launcher.add_argument("--wait", type=float, default=600.0)
    launcher.add_argument(
        "--offset", type=float, default=0.0, help="seconds from application marker (Runtime)"
    )
    line = Path("/sys/devices/system/cpu/cpu0/cache/index0/coherency_line_size")
    launcher.add_argument("--line-bytes", type=int, default=int(line.read_text()) if line.exists() else None)
    launcher.add_argument("--spe", default="arm_spe_0")
    launcher.add_argument("--pmus", default="0,1")
    launcher.add_argument("--ummu-events", default="tbu_tlb_cache_hit_rate")
    launcher.add_argument("--pinned-cpu", type=int)
    launcher.add_argument("command", nargs=argparse.REMAINDER)
    review = sub.add_parser("audit")
    review.add_argument("paths", type=Path, nargs="+")
    for arg in (launcher, review):
        arg.add_argument("--scope", choices=("sdk", "runtime", "shm"), required=True)
        arg.add_argument("--case", type=int, required=True)
        arg.add_argument("--kinds", default=DEFAULT)
    args = p.parse_args()
    os.umask(0o077)
    signal.signal(signal.SIGTERM, bw17_trace.interrupted)
    args.kinds = args.kinds.split(",")
    check(
        args.case > 0 and set(args.kinds) <= set(KINDS) and len(set(args.kinds)) == len(args.kinds),
        "bad_selection",
    )
    if args.action == "run":
        check(
            (
                not args.crop_tail
                or (
                    args.scope == "runtime"
                    and len(args.kinds) == 1
                    and args.kinds[0] in ("cpu", "cache", "spe", "waitstack", "syncstack")
                )
            )
            and 1 <= args.decode_timeout <= 3600
            and (not args.start_step or (args.scope == "runtime" and 1 <= args.start_step <= 128))
            and 0 <= args.offset <= 600
            and (not args.offset or args.scope == "runtime")
            and 0.05 <= args.seconds <= 10
            and 2 <= args.bpf_seconds <= 20
            and 0 < args.wait <= 3600
            and args.line_bytes in (32, 64, 128, 256)
            and (args.pinned_cpu is None or args.pinned_cpu >= 0),
            "bad_options",
        )
        result = run(args)
    else:
        result = audit(args.paths, args.scope, args.case, args.kinds)
    print(encode(result))
    return int(result["status"] != "pass")


if __name__ == "__main__":
    raise SystemExit(main())
