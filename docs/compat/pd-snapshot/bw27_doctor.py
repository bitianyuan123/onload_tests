"""Exercise the BW25/26 sensor and decoder paths on a disposable process, never a score run."""

import argparse
from contextlib import contextmanager
import json
import os
import re
from pathlib import Path
import signal
import subprocess
import sys
import time
from types import SimpleNamespace

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

import bw23_system as base
import bw25_collect as sensors
import bw28_sync
import profile_threads

KINDS = (*base.KINDS, "stall", "tlb", "waitstack", "syncstack")
DURATION = {
    "cpu": 1.2,
    "cache": 1.2,
    "spe": 0.2,
    "sched": 0.2,
    "ftrace": 0.2,
    "bpf": 4,
    "waitstack": 4,
    "syncstack": 3,
}
ACTIONS = {
    "permissions": "Check tracefs access, perf permissions, cgroup limits and kernel lockdown on this host.",
    "install": "Check PATH, tools matching the running kernel and perf version --build-options.",
    "events": "Verify event spelling via perf list, tracepoint format and the PMU CPU mask. Try one event group.",
    "symbols": "Check build IDs, symbols and debug files for actual DSOs. Extend the active window if samples are sparse.",
    "period": "Increase BW27_SPE_PERIOD by 4 or narrow to a single busy TID and shorter window. Keep timeout and loss checks.",
    "duration": "Extend the probe window and verify the workload stays active. For BPF include attach and startup time.",
    "sched": "Try BW27_SCHED_SOURCE=perf or tracefs separately. tracefs sched and ftrace share the same event source.",
    "pmcg": "Check each PMCG with real DMA and idle controls. A zero hit-rate counter cannot prove a zero hit rate.",
    "spe": "Check arm_spe PMU CPU coverage, perf AUXTRACE support, matching data_src and addr decode, and sample loss.",
    "bpf": "Inspect bpf.err, tracepoint formats and BPF compilation. Require successful paired futex calls.",
    "private": "Inspect private command, stderr, exit status and failure stage on the affected host.",
}

# The timed wait issues a futex even on one CPU. Use a named loop in zlib for symbol checks.
LOAD = """
import os, sys, threading, time, zlib
os.sched_setaffinity(0, {int(sys.argv[1])})
a = bytearray(64 << 20)
a[::4096] = b"y" * (len(a) // 4096)
timer = threading.Event()
print("ready", flush=True)
parent = os.getppid()
while os.getppid() == parent:
    zlib.crc32(a)
    sum(range(50000))
    timer.wait(0.0003)
"""


@contextmanager
def workload(cpu, root, stack=False):
    cmd = [sys.executable, "-c", LOAD, str(cpu)]
    if stack:
        exe = root / "wait_probe"
        base.invoke(
            root,
            "cc",
            [
                "cc",
                "-g",
                "-O1",
                "-fno-omit-frame-pointer",
                "-fno-optimize-sibling-calls",
                "-rdynamic",
                "-pthread",
                "-o",
                str(exe),
                str(Path(__file__).with_name("bw28_sync_probe.c" if stack == "syncstack" else "bw27_wait_probe.c")),
            ],
            15,
        )
        cmd = [str(exe.resolve()), str(cpu)]
    with (root / "load.err").open("xb") as err:
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=err)
        try:
            with base.deadline(5):
                base.check(proc.stdout.readline().strip() == b"ready", "load_setup_failed")
            yield proc.pid
            base.check(proc.poll() is None, "load_exited")
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            proc.stdout.close()


def recommend(kind, cause, logs):
    notes = (cause + " " + logs).lower()
    if re.search("permission denied|operation not permitted|permissionerror|access denied", notes):
        return "permissions"
    if "modulenotfounderror" in notes or ("filenotfounderror" in notes and kind not in ("ftrace", "sched")):
        return "install"
    if kind == "ummu":
        return "pmcg"
    if kind == "spe" and re.search("deadline|timeout|budget|lost_or_undecodable|truncat", notes):
        return "period"
    if re.search("no_spe_device|missing_spe|spe_source|spe_data|auxtrace", notes):
        return "spe"
    if re.search("counter|not supported|unknown tracepoint|invalid event|event syntax", notes):
        return "events"
    if "unresolved" in notes or "resolved_samples" in notes:
        return "symbols"
    if "missing_wait_caller" in notes:
        return "symbols"
    if "short_or_idle" in notes or "deadline" in notes:
        return "duration"
    return {
        "bpf": "bpf",
        "waitstack": "bpf",
        "syncstack": "bpf",
        "sched": "sched",
        "ftrace": "sched",
        "spe": "spe",
    }.get(kind, "private")


def evidence(kind, detail, seconds):
    if kind == "syncstack":
        bw28_sync.verify(detail)
        samples = detail["phases"].get("probe", {})
        base.check(
            bw28_sync.usable(detail, "probe")
            and all(
                any(r["result"] == label and any(name in f for f in r["stack"]) for r in detail["top"])
                for label, name in (("wait_eagain", "bw28_probe_eagain"), ("wake_zero", "bw28_probe_wake"))
            )
            and len(detail["threads"]) >= 2,
            "missing_wait_caller",
        )
        return dict(samples=samples, threads=len(detail["threads"]), capped=detail["full_capped"])
    if kind == "waitstack":
        import bw27_wait

        bw27_wait.verify(detail)
        base.check(
            detail["completed_in_window"]
            and detail["caller_resolved"]
            and any("bw27_probe_caller" in name for event in detail["longest"] for name in event["stack"]),
            "missing_wait_caller",
        )
        return {k: detail[k] for k in ("entered", "returned", "slow", "caller_resolved")}
    if kind == "ummu":
        base.check(
            detail["system_wide"]
            and detail["counters"]
            and detail["events"].keys() == detail["counters"].keys(),
            "missing_pmcg",
        )
        base.check(
            all(
                c["running_pct"] == 100 and c["run_ns"] >= seconds * 0.9e9
                for c in detail["counters"].values()
            ),
            "short_ummu_counter",
        )
        # This probe deliberately does not issue device traffic.
        return dict(
            traffic="not_generated",
            ambiguous=sum(bool(v.get("zero_ambiguous")) for v in detail["counters"].values()),
            events=len(detail["events"]),
        )
    sensors.verify(kind, detail, seconds)
    if kind in ("cpu", "cache", "spe"):
        samples = sum(detail["events"].values())
        out = dict(samples=samples, resolved=samples - detail["unresolved"], loss_check=detail["loss_check"])
        if kind == "spe":
            out["memory"] = detail["memory"]
            out["addresses"] = sum(v["samples"] for v in detail["footprint"]["phases"].values())
        else:
            out["annotated"] = bool(detail.get("opcodes") or detail.get("annotate"))
        return out
    if kind == "bpf":
        base.check(
            detail["totals"].get("wait_calls", 0) > 0 and detail["totals"].get("wait_offcpu_ns", 0) > 0,
            "missing_controlled_futex_wait",
        )
        return dict(totals=detail["totals"], censored=detail["censored"], span_ns=detail["span_ns"])
    if kind in ("stat", "syscalls", "stall", "tlb"):
        if kind == "syscalls":
            base.check(detail["counters"]["syscalls:sys_enter_futex"]["value"] > 0, "missing_futex_events")
        return detail
    if kind in ("sched", "ftrace"):
        return dict(
            source=detail.get("source", "tracefs"), events=detail.get("entries", detail.get("event_count"))
        )
    return {}


def probe(args, kind, attempt, seconds, period):
    root = args.out / f"{kind}-{attempt}.private"
    root.mkdir(mode=0o700)
    options = SimpleNamespace(
        kind=kind,
        seconds=seconds,
        tid=None,
        spe=args.spe,
        pmus=args.pmus,
        ummu_events=args.ummu_events,
        line_bytes=args.line_bytes,
    )
    row = dict(kind=kind, attempt=attempt, status="gap", seconds=seconds, stage="start")
    if kind == "spe":
        row["requested_period"] = period
        os.environ["BW27_SPE_PERIOD"] = str(period)
    start = time.monotonic()
    try:
        with workload(args.cpu, root, kind if kind in ("waitstack", "syncstack") else False) as pid:
            options.pid = pid
            proc = Path("/proc") / str(pid)
            first = profile_threads.snapshot(proc)
            focus = next(k for k in first if k[0] == pid)
            row["stage"] = "capture"
            begin = time.monotonic_ns()
            with base.deadline(args.timeout + seconds):
                if kind == "syncstack":
                    options.sync_stride = 8
                    options.sync_cap = 2048
                    detail = bw28_sync.capture(options, root, focus)
                elif kind == "waitstack":
                    import bw27_wait

                    detail = bw27_wait.capture(options, root, focus)
                    detail.update(
                        bw27_wait.attribute(
                            root / kind,
                            SimpleNamespace(at=lambda _: "probe"),
                            detail["begin_ns"],
                            detail["end_ns"],
                            set(),
                        )
                    )
                else:
                    detail = sensors.capture(options, root, focus)
            elapsed = time.monotonic_ns() - begin
            last = profile_threads.snapshot(proc)
            stats = base.thread_stats(first, last, elapsed, focus)
            if kind == "syncstack":
                bw28_sync.snapshot(root, pid, first, last, elapsed, stats)
                bw28_sync.symbols.symbols(root)
                detail.update(
                    bw28_sync.attribute(
                        root, SimpleNamespace(at=lambda _: "probe"), detail["begin_ns"], detail["end_ns"]
                    )
                )
            row["load_cpu_ns"] = stats["totals"]["runtime_ns"]
            base.check(row["load_cpu_ns"] > 0, "inactive_probe")
        row["stage"] = "decode"
        with base.deadline(args.timeout):
            if kind in ("cpu", "cache", "spe"):
                detail = sensors.decode(options, root, detail, SimpleNamespace(at=lambda _: "probe"))
            if kind == "sched" and detail["source"] == "perf_sched":
                detail = sensors.decode_schedule(options, root, detail)
        row["stage"] = "verify"
        row["evidence"] = evidence(kind, detail, seconds)
        row.update(status="ready", stage="complete")
        if kind == "ummu":
            row.update(status="requires_active_dma", action="pmcg")
    except (ImportError, *sensors.FAILURES) as exc:
        (root / "error").write_text(repr(exc))
        row["cause"] = sensors.failure(exc)
        chunks = []
        for path in root.glob("*.err"):
            with path.open(errors="replace") as f:
                chunks.append(f.read(4096))
        row["action"] = recommend(kind, row["cause"], "\n".join(chunks))
    row["commands"] = {p.stem: int(p.read_text()) for p in root.glob("*.rc")}
    row["timed_out"] = sorted(p.stem for p in root.glob("*.timeout"))
    row["elapsed_s"] = round(time.monotonic() - start, 3)
    return row


def retry(row, seconds, period):
    if row["status"] != "gap":
        return None
    if row["action"] == "period" and row["kind"] == "spe":
        return max(0.05, seconds / 2), min(0xFFFFFF00, max(65536, period * 4))
    if row["action"] == "symbols" and row["kind"] in ("cpu", "cache", "spe"):
        return min(5, seconds * 2), period
    if row["kind"] == "bpf" and row["cause"] in ("short_or_idle_bpf_window", "no_bpf_coverage"):
        return min(12, seconds * 2), period
    return None


def run(args):
    args.out.mkdir(mode=0o700)
    report = dict(
        scope="tool_preflight_only",
        status="incomplete",
        available=base.doctor(),
        probe_cpu=args.cpu,
        requested=args.kinds,
        sensors={},
        actions={},
        sched_source=os.getenv("BW27_SCHED_SOURCE", "auto"),
    )
    for tool, cmd in (
        ("perf", ["perf", "version", "--build-options"]),
        ("bpftrace", ["bpftrace", "--version"]),
    ):
        if report["available"]["tools"][tool]:
            try:
                base.invoke(args.out, tool + ".private", cmd, 5)
            except sensors.FAILURES:
                pass

    def save():
        temp = args.out / "status.tmp"
        temp.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        temp.replace(args.out / "doctor.json")

    save()
    for kind in args.kinds:
        records = report["sensors"][kind] = []
        config = (args.spe_seconds if kind == "spe" else DURATION.get(kind, 0.45), args.period)
        for attempt in (1, 2):
            row = probe(args, kind, attempt, *config)
            records.append(row)
            if row.get("action"):
                report["actions"][row["action"]] = ACTIONS[row["action"]]
            save()
            print(kind, attempt, row["status"], row.get("cause", ""), flush=True)
            config = retry(row, *config)
            if config is None:
                break
    report["gaps"] = [k for k, rows in report["sensors"].items() if rows[-1]["status"] == "gap"]
    report["status"] = "gap" if report["gaps"] else "ready_for_workload"
    save()
    return report


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", type=Path, required=True)
    cli.add_argument("--kinds", default=",".join(base.KINDS))
    cli.add_argument("--cpu", type=int, default=min(os.sched_getaffinity(0)))
    cli.add_argument("--timeout", type=float, default=45)
    cli.add_argument("--spe", default="arm_spe_0")
    cli.add_argument("--period", type=int, default=int(os.getenv("BW27_SPE_PERIOD", "65536")))
    cli.add_argument("--spe-seconds", type=float, default=0.2)
    cli.add_argument("--pmus", default="0,1")
    cli.add_argument("--ummu-events", default="tbu_tlb_cache_hit_rate")
    line = Path("/sys/devices/system/cpu/cpu0/cache/index0/coherency_line_size")
    cli.add_argument("--line-bytes", type=int, default=int(line.read_text()) if line.exists() else None)
    args = cli.parse_args()
    args.kinds = args.kinds.split(",")
    if (
        len(set(args.kinds)) != len(args.kinds)
        or set(args.kinds) - set(KINDS)
        or args.cpu not in os.sched_getaffinity(0)
        or not 1 <= args.timeout <= 600
        or not 0.05 <= args.spe_seconds <= 5
        or not 0 < args.period <= 0xFFFFFF00
        or args.period % 256
        or args.line_bytes not in (32, 64, 128, 256)
    ):
        cli.error("invalid selection, CPU, timing, SPE period or cache line size")
    os.umask(0o077)
    signal.signal(signal.SIGTERM, base.bw17_trace.interrupted)
    os.environ.setdefault("BW27_PERF_MAX_MIB", "256")
    return int(run(args)["status"] == "gap")


if __name__ == "__main__":
    raise SystemExit(main())
