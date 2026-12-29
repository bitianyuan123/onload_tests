"""Measure A/B worker process clocks against a single D SDK replay, including idle polling."""
import argparse
from bisect import bisect_left, bisect_right
import ctypes
from hashlib import sha256
import json
from math import ceil
import os
from pathlib import Path
import re
import time

MS = 1_000_000
WORKER = "datasystem_worker"


def require(cond, reason):
    if not cond:
        raise ValueError(reason)


def trial_id(value):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,62}", value), "invalid BW18 CPU trial")
    return value


def identity(pid):
    proc = Path("/proc") / str(pid)
    tgid = next(s.split()[1] for s in (proc/"status").read_text().splitlines() if s.startswith("Tgid:"))
    require(pid > 0 and int(tgid) == pid, "supply the process PID, not a thread ID")
    exe = (proc/"exe").readlink()
    start = int((proc/"stat").read_text().rsplit(")", 1)[1].split()[19])
    boot = Path("/proc/sys/kernel/random/boot_id").read_bytes()
    return dict(boot=sha256(boot).hexdigest(), start=start, pid=pid, exe=exe.name)


def idle(clock, phase):
    """Called only outside the timed series, with leases, queues and pollers still live."""
    ms = int(os.environ["BW18_CPU_IDLE_MS"])
    require(250 <= ms <= 5000, "CPU baseline requires 250..5000 ms")
    if phase == "before":
        clock["cpu_trial"] = trial_id(os.environ.get("BW18_CPU_TRIAL"))
        clock["cpu_process"] = identity(os.getpid())
        pids = os.environ.get("BW18_CPU_WORKERS", "").split(",")
        require(len(pids) == 2 and all(v.isdecimal() and int(v) > 0 for v in pids),
                "set BW18_CPU_WORKERS=A_PID,B_PID")
        clock["cpu_workers"] = dict(zip(("A", "B"), map(int, pids)))
    mark = dict(begin_wall_ns=time.time_ns(), begin_monotonic_ns=time.perf_counter_ns())
    start = time.process_time_ns()
    time.sleep(ms / 1000)
    mark.update(timed_series_cpu_ns=time.process_time_ns()-start, end_monotonic_ns=time.perf_counter_ns(),
                end_wall_ns=time.time_ns())
    clock["idle_"+phase] = mark


def process_clock(pid):
    clock_id = ctypes.c_int()
    err = ctypes.CDLL(None).clock_getcpuclockid(pid, ctypes.byref(clock_id))
    if err:
        raise OSError(err, os.strerror(err))
    return clock_id.value


def watch(args):
    trial = trial_id(args.trial)
    require(not args.stop.exists() and not args.output.exists(), "stale stop file or output exists")
    require(0.25 <= args.interval_ms <= 5 and 1 <= args.timeout <= 3600, "bad interval or timeout")
    require((args.role == "A" and args.skew_ms is None) or
            (args.role == "B" and args.skew_ms is not None and 0 < args.skew_ms <= 50),
            "supply an observed positive --skew-ms bound only on B")
    worker = identity(args.pid)
    require(worker["exe"] == WORKER, "PID must belong to datasystem_worker")
    clock_id = process_clock(args.pid)
    end = time.monotonic() + args.timeout
    samples = []
    skipped = 0
    while True:
        mono = time.perf_counter_ns()
        wall = time.time_ns()
        cpu = time.clock_gettime_ns(clock_id)
        gap = time.perf_counter_ns()-mono
        if gap <= MS//4:
            samples.append([mono, wall, cpu, gap])
            if len(samples) == 1:
                print(f"CPU_READY {args.role} {trial}", flush=True)
        else:
            skipped += 1
        if args.stop.exists():
            break
        require(time.monotonic() < end, "stop marker timeout")
        time.sleep(args.interval_ms/1000)
    require(identity(args.pid) == worker, "worker changed or PID recycled")
    result = dict(status="pass", trial=trial, role=args.role, worker=worker,
                  skew_ns=ceil((args.skew_ms or 0)*MS), samples=samples, skipped=skipped)
    with args.output.open("x") as f:
        json.dump(result, f, separators=(",", ":"), allow_nan=False)


def valid_pid(proc):
    return (re.fullmatch("[a-f0-9]{64}", proc["boot"]) and
            all(type(proc[k]) is int and proc[k] > 0 for k in ("pid", "start")))


def durations(clock):
    spans = [clock["idle_before"], clock, clock["idle_after"]]
    durations_ns = []
    prev = 0
    for i, span in enumerate(spans):
        for name in ("begin_wall_ns", "end_wall_ns", "begin_monotonic_ns",
                     "end_monotonic_ns", "timed_series_cpu_ns"):
            require(type(span[name]) is int and span[name] >= 0, "invalid D clock")
        begin = span["begin_monotonic_ns"]
        duration = span["end_monotonic_ns"] - begin
        require(begin >= prev and duration >= (50 if i == 1 else 250)*MS,
                "overlapping or short CPU windows, increase --windows")
        for edge in ("begin", "end"):
            offset = span[edge+"_wall_ns"] - span[edge+"_monotonic_ns"]
            require(abs(offset-(clock["begin_wall_ns"]-clock["begin_monotonic_ns"])) <= MS//2,
                    "D realtime/monotonic discontinuity")
        durations_ns.append(duration)
        prev = span["end_monotonic_ns"]
    return spans, durations_ns


def worker_cost(doc, role, process, trial, spans, lengths):
    require(doc["status"] == "pass" and doc["role"] == role and doc["trial"] == trial,
            f"{role} worker trial mismatch")
    worker = doc["worker"]
    local = role == "A"
    require(valid_pid(worker) and worker["exe"] == WORKER and
            (worker["boot"] == process["boot"]) == local and (not local or worker["pid"] != process["pid"]),
            f"{role} worker identity mismatch")
    require(worker["pid"] == spans[1]["cpu_workers"][role], f"{role} worker PID differs from D trial")
    skew = doc["skew_ns"]
    require(type(skew) is int and (skew == 0 if local else 0 < skew <= 50*MS), "missing or invalid skew bound")
    lo, hi, clocks = [], [], []
    first_offset = None
    last_cpu = 0
    for mono, wall, cpu, span in doc["samples"]:
        require(all(type(x) is int and x >= 0 for x in (mono, wall, cpu, span)) and cpu >= last_cpu,
                f"{role} invalid worker clock")
        if first_offset is None:
            first_offset = wall - mono
            if local:
                diff = spans[1]["begin_wall_ns"] - spans[1]["begin_monotonic_ns"]
                require(abs(first_offset - diff) <= MS//2, "different A and D clock domains")
        stamp = mono if local else wall
        require((not hi or hi[-1] < stamp) and abs(wall-mono-first_offset) <= MS//2,
                f"{role} time discontinuity")
        lo.append(stamp)
        hi.append(stamp+span)
        clocks.append(cpu)
        last_cpu = cpu
    domain = "monotonic" if local else "wall"
    costs = []
    gaps = []
    for mark, length in zip(spans, lengths, strict=True):
        begin, end = [mark[k+"_"+domain+"_ns"] for k in ("begin", "end")]
        a, b = bisect_right(hi, begin-skew)-1, bisect_left(lo, begin+skew)
        c, d = bisect_right(hi, end-skew)-1, bisect_left(lo, end+skew)
        require(0 <= a < b < c < d < len(lo), f"{role} missing CPU coverage")
        edge_gap = max(begin-lo[a], hi[b]-begin, end-lo[c], hi[d]-end)
        require(edge_gap*20 <= length, f"{role} imprecise CPU boundaries, increase --windows or improve clock sync")
        costs.append((clocks[c]-clocks[b], clocks[d]-clocks[a]))
        gaps.append(edge_gap)
    return costs, dict(skew_ns=skew, max_boundary_gap_ns=max(gaps), active_boundary_gap_ns=gaps[1])


def inspect(paths: list[Path]) -> dict:
    from bw12_ds import SHAPES
    from bw14_scope import summarize_scope

    require(len(paths) == 3, "need SDK result, A and B captures")
    try:
        raw, a, b = [path.read_bytes() for path in paths]
        result = json.loads(raw)
        scope = summarize_scope(result)
        cfg, clock = result["config"], result["clock"]
        settings = result["client_settings"]
        require(cfg["verify_compact"] and not (cfg["traced"] or cfg["plan_trace"] or settings.get("PROFILE")
                or settings.get("QUEUE_STATS") or settings.get("URMA_POLL_STATS", "0") != "0"),
                "use an untraced verified SDK replay")
        shape = next((k for k, v in SHAPES.items() if v == (cfg["requests"], cfg["rows"], cfg["pages"])), None)
        require(shape, "unknown BW12 shape")
        trial = trial_id(clock["cpu_trial"])
        process = clock["cpu_process"]
        require(valid_pid(process) and process["pid"] == clock["client_pid"], "invalid D PID")
        spans, lengths = durations(clock)
        duration = lengths[1]
        last = clock["begin_monotonic_ns"]
        for sample in result["samples"]:
            start = sample["start_ns"]
            last_end = start + sample["elapsed_ns"]
            require(last <= start < last_end <= clock["end_monotonic_ns"], "D call outside series")
            last = last_end
        require(clock["timed_series_cpu_ns"] >= sum(s["process_cpu_ns"] for s in result["samples"]) > 0,
                "D timed CPU excludes calls")
        useful = scope["measured_useful_B"]
        require(useful > 0 and useful % 584 == 0, "invalid useful C4 row count")
        rows = useful // 584
        costs = {"D": [(s["timed_series_cpu_ns"],)*2 for s in spans]}
        sampling = {}
        for role, capture in (("A", a), ("B", b)):
            costs[role], sampling[role] = worker_cost(json.loads(capture), role, process, trial, spans, lengths)
        roles = {}
        for role, bounds in costs.items():
            before, active, after = [sum(pair)/2 for pair in bounds]
            roles[role] = dict(cpu_ns=active, ns_per_useful_row=active/rows, cores=active/duration,
                               idle_before_cores=before/lengths[0], idle_after_cores=after/lengths[2],
                               idle_cores=(before+after)/(lengths[0]+lengths[2]), cpu_ns_bounds=bounds[1])
        total = sum(r["cpu_ns"] for r in roles.values())
        idle_cores = sum(r["idle_cores"] for r in roles.values())
        ranges = [sum(x[1][i] for x in costs.values()) for i in (0, 1)]
        idle_bounds = [sum(x[0][i]+x[2][i] for x in costs.values())/(lengths[0]+lengths[2]) for i in (0, 1)]
        cpu = dict(roles=roles, sampling=sampling, total_cpu_ns=total, ns_per_useful_row=total/rows, cores=total/duration,
                   ns_per_useful_row_bounds=[v/rows for v in ranges], idle_cores=idle_cores,
                   excess_ns_per_useful_row_bounds=[(ranges[i]-idle_bounds[1-i]*duration)/rows for i in (0, 1)],
                   excess_ns_per_useful_row=(total-idle_cores*duration)/rows,
                   d_dispatch_ns_per_useful_row=scope["d_process"]["cpu_ns_per_useful_584B"])
        return dict(status="pass", mode=scope["mode"], stage=scope["stage"], shape=shape, trial=trial,
                    windows=scope["windows"], duration_ns=duration, useful_rows=rows,
                    result_sha256=sha256(raw).hexdigest(), trace_sha256=scope["trace_sha256"],
                    worker_sha256=[sha256(x).hexdigest() for x in (a, b)], cpu=cpu)
    except (AttributeError, KeyError, TypeError, IndexError, ArithmeticError, AssertionError, RuntimeError) as err:
        raise ValueError(f"invalid BW18 CPU evidence: {err}") from err


if __name__ == "__main__":
    os.umask(0o077)
    p = argparse.ArgumentParser(description=__doc__)
    commands = p.add_subparsers(dest="action", required=True)
    w = commands.add_parser("watch")
    w.add_argument("role", choices=("A", "B"))
    w.add_argument("--trial", required=True)
    w.add_argument("--pid", type=int, required=True)
    w.add_argument("--output", type=Path, required=True)
    w.add_argument("--stop", type=Path, required=True)
    w.add_argument("--interval-ms", type=float, default=1)
    w.add_argument("--skew-ms", type=float)
    w.add_argument("--timeout", type=int, default=600)
    inspect_parser = commands.add_parser("inspect")
    inspect_parser.add_argument("paths", type=Path, nargs=3)
    args = p.parse_args()
    if args.action == "watch":
        watch(args)
    else:
        print(json.dumps(inspect(args.paths), indent=2, allow_nan=False))
