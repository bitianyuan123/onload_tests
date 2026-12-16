"""Bounded Linux scheduler and pressure sampling for one local replay process."""

import argparse
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
from threading import Event, current_thread, main_thread
from time import monotonic_ns, process_time_ns


def _optional(path):
    try:
        return path.read_bytes()
    except OSError:
        return b""


def _stat(path):
    fields = (path / "stat").read_bytes().rsplit(b") ", 1)[1].split()
    if fields[0] in (b"Z", b"X"):
        raise ProcessLookupError
    return int(fields[19]), int(fields[17])


def _cgroup(path, root):
    for line in _optional(path / "cgroup").splitlines():
        parts = line.split(b":", 2)
        if len(parts) != 3 or not parts[2].startswith(b"/") or b".." in parts[2].split(b"/"):
            continue
        group = os.fsdecode(parts[2][1:])
        if parts[0:2] == [b"0", b""]:
            return root / group
        if b"cpu" in parts[1].split(b","):
            for mount in ("cpu", "cpu,cpuacct", "cpuacct,cpu"):
                if (root / mount).is_dir():
                    return root / mount / group
    return None


def _counters(proc, group):
    values = {}
    if group is not None:
        for line in _optional(group / "cpu.stat").splitlines():
            key, _, number = line.partition(b" ")
            if key in (b"usage_usec", b"system_usec", b"user_usec", b"nr_periods", b"nr_throttled",
                       b"throttled_usec", b"throttled_time") and number.isdigit():
                values["group_" + key.decode()] = int(number)
                if key == b"throttled_time":
                    values["group_throttled_usec"] = values.pop("group_throttled_time") // 1000
    for source, base, suffix in (("group", group, ".pressure"), ("host", proc / "pressure", "")):
        if base is None:
            continue
        for resource in ("cpu", "io", "memory"):
            for line in _optional(base / (resource + suffix)).splitlines():
                category = line.split(b" ", 1)[0]
                total = line.rpartition(b" total=")[2]
                if category in (b"some", b"full") and total.isdigit():
                    values[f"{source}_{resource}_{category.decode()}_usec"] = int(total)
    return values


class Sampler:
    def __init__(self, pid, limit, proc=Path("/proc"), cgroups=Path("/sys/fs/cgroup")):
        self.proc, self.cgroups, self.limit = proc, cgroups, limit
        self.target = proc / str(pid)
        self.identity = _stat(self.target)[0]

    def read(self):
        start = monotonic_ns()
        identity, thread_count = _stat(self.target)
        if identity != self.identity:
            raise ProcessLookupError
        tasks = self.target / "task"
        ids = [self.target.name]
        if self.limit > 1 and thread_count > 1:
            with os.scandir(tasks) as entries:
                for entry in entries:
                    if entry.name.isdecimal() and entry.name != ids[0]:
                        ids.append(entry.name)
                        if len(ids) == self.limit:
                            break
        sched = {}
        for tid in ids:
            path = tasks / tid
            try:
                born = identity if tid == ids[0] else _stat(path)[0]
                runtime, wait, slices = map(int, (path / "schedstat").read_bytes().split())
            except (OSError, ValueError):
                continue
            sched[tid, born] = runtime, wait, slices
        group = _cgroup(self.target, self.cgroups)
        counters = _counters(self.proc, group)
        if _stat(self.target)[0] != self.identity:
            raise ProcessLookupError
        end = monotonic_ns()
        return dict(at=(start + end) // 2, read_ns=end - start, threads=thread_count, sched=sched,
                    group=group, counters=counters)

    def delta(self, previous, current):
        row = dict(event="system_interval", start_ns=previous["at"], end_ns=current["at"],
                   read_ns=current["read_ns"], threads=current["threads"], threads_sampled=len(current["sched"]),
                   group_changed=previous["group"] != current["group"])
        workers = []
        for key, values in current["sched"].items():
            if key not in previous["sched"]:
                continue
            delta = tuple(n - m for n, m in zip(values, previous["sched"][key]))
            if min(delta) < 0:
                continue
            if key[0] == self.target.name:
                row.update(main_runtime_ns=delta[0], main_runqueue_ns=delta[1], main_slices=delta[2])
            else:
                workers.append(delta)
        row["workers_compared"] = len(workers)
        if workers:
            cpu, wait, slices = zip(*workers)
            row.update(worker_runtime_ns=sum(cpu), worker_runqueue_ns=sum(wait),
                       worker_max_runqueue_ns=max(wait), worker_slices=sum(slices))
        for key, value in current["counters"].items():
            if row["group_changed"] and key.startswith("group_"):
                continue
            prev = previous["counters"].get(key)
            if prev is not None and value >= prev:
                row[key] = value - prev
        return row


def _align(rows, trace, *, complete=False):
    origin = run_id = opened = None
    seen = covered = ended = index = prior_end = 0
    partial = False
    with trace.open("rb") as source:
        for line in source:
            if not line.endswith(b"\n"):
                partial = True
                break
            item = json.loads(line)
            if run_id is None:
                run_id, origin = item["run_id"], item["run_start_ns"]
                if not re.fullmatch("[0-9a-f]{32}", run_id) or type(origin) is not int:
                    raise ValueError("invalid trace identity")
            if item["clock"] != "monotonic_ns" or item["run_id"] != run_id or item["run_start_ns"] != origin:
                raise ValueError("mixed replay identity or clock")
            start, layer = item["start_ns"], item["layer"]
            if type(start) is not int or type(layer) is not int or start < max(prior_end, origin):
                raise ValueError("invalid layer order")
            if item["event"] == "layer_start" and opened is None:
                opened = start, layer
                continue
            if item["event"] != "layer_end" or item["status"] != "ok" or opened != (start, layer):
                raise ValueError("incomplete or failed layer")
            end, attention = item["end_ns"], item["attention_ns"]
            if type(end) is not int or type(attention) is not int or not 0 <= attention <= end - start:
                raise ValueError("invalid layer timing")
            opened, prior_end = None, end
            while index < len(rows) and rows[index]["end_ns"] <= start:
                index += 1
            if index == len(rows) and not complete:
                break
            cursor = index
            while cursor < len(rows) and rows[cursor]["start_ns"] < end:
                row = rows[cursor]
                overlap = min(row["end_ns"], end) - max(row["start_ns"], start)
                if overlap > 0:
                    row["layer_overlap_ns"] = row.get("layer_overlap_ns", 0) + overlap
                    if attention > row.get("peak_attention_ns", -1):
                        row.update(peak_attention_ns=attention, peak_layer=layer, peak_ordinal=seen)
                    if end <= row["end_ns"]:
                        row["layers_ended"] = row.get("layers_ended", 0) + 1
                        row["slow_attention_ends"] = row.get("slow_attention_ends", 0) + int(attention > 10_000_000)
                        ended += 1
                cursor += 1
            covered += int(cursor > index)
            seen += 1
    if not covered:
        raise ValueError("no overlapping layer")
    if complete and (partial or opened is not None):
        raise ValueError("truncated layer trace")
    return dict(run_id=run_id, run_start_ns=origin, layers_overlapping=covered, layers_ended=ended,
                layers_seen=seen,
                partial_tail=partial or opened is not None, match="monotonic_overlap")


def _merge(left, right):
    merged = dict(event="system_interval", start_ns=left["start_ns"], end_ns=right["end_ns"],
                  group_changed=left["group_changed"] or right["group_changed"])
    for key in left:
        if key in merged or key not in right:
            continue
        if key in ("read_ns", "late_ns", "threads", "worker_max_runqueue_ns"):
            merged[key] = max(left[key], right[key])
        elif key in ("threads_sampled", "workers_compared"):
            merged[key] = min(left[key], right[key])
        else:
            merged[key] = left[key] + right[key]
    return merged


def _append(rows, row, factor):
    if rows and rows[-1]["sample_count"] < factor:
        rows[-1] = _merge(rows[-1], row)
    else:
        if len(rows) == 4096:
            rows[:] = [_merge(rows[i], rows[i + 1]) for i in range(0, len(rows), 2)]
            factor *= 2
        rows.append(row)
    return factor


def _collect(sampler, seconds, interval_ms, stop):
    cpu = process_time_ns()
    previous = sampler.read()
    interval = interval_ms * 1_000_000
    first = previous["at"]
    end = first + round(seconds * 1e9) if seconds is not None else None
    target = min(end, first + interval) if end else first + interval
    rows, reason = [], "duration"
    factor = 1
    while True:
        if stop.wait(max(0, target - monotonic_ns()) / 1e9):
            reason = "signal"
            break
        try:
            current = sampler.read()
        except (FileNotFoundError, ProcessLookupError):
            reason = "target_exit"
            break
        row = sampler.delta(previous, current)
        row.update(late_ns=max(0, current["at"] - target), sample_count=1)
        factor = _append(rows, row, factor)
        previous = current
        if end and (target == end or current["at"] >= end):
            break
        target += interval * (1 + row["late_ns"] // interval)
        if end:
            target = min(end, target)
    summary = dict(event="system_summary", status="DIAGNOSTIC" if rows else "NO_INTERVAL",
                   clock="monotonic_ns", reason=reason, samples=len(rows), start_ns=first, end_ns=previous["at"],
                   interval_ms=interval_ms, max_threads=sampler.limit, sampler_cpu_ns=process_time_ns() - cpu,
                   raw_samples=sum(r["sample_count"] for r in rows), max_merged_samples=factor,
                   max_read_ns=max((r["read_ns"] for r in rows), default=0),
                   schedstat_samples=sum("main_runtime_ns" in r for r in rows),
                   cpu_stat_samples=sum("group_nr_throttled" in r for r in rows),
                   group_psi_samples=sum("group_cpu_some_usec" in r for r in rows),
                   host_psi_samples=sum("host_cpu_some_usec" in r for r in rows))
    return rows, summary


def _write(output, rows, summary, trace, *, complete=False):
    if trace is not None and rows:
        try:
            summary["trace"] = _align(rows, trace, complete=complete)
        except (OSError, ValueError, TypeError, KeyError) as error:
            summary.update(status="TRACE_MISMATCH", error_type=type(error).__name__)
            for row in rows:
                for key in ("peak_attention_ns", "peak_layer", "peak_ordinal", "layer_overlap_ns",
                            "layers_ended", "slow_attention_ends"):
                    row.pop(key, None)
    for row in rows + [summary]:
        output.write(json.dumps(row, separators=(",", ":")) + "\n")


def run_with_observer(cmd, env, trace, output, interval_ms):
    """Return the child's exit code. Reject invalid diagnostics after reaping the child."""
    trace, output = Path(trace), Path(output)
    if not 20 <= interval_ms <= 5000 or trace.resolve() == output.resolve() or trace.exists():
        raise ValueError("observer requires a 20..5000ms interval and fresh, distinct outputs")
    stop = Event()
    with output.open("x", encoding="ascii") as sink:
        previous = None
        if current_thread() is main_thread():
            previous = signal.signal(signal.SIGTERM, lambda *_: stop.set())
        try:
            child = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL)
            try:
                try:
                    rows, summary = _collect(Sampler(child.pid, 16), None, interval_ms, stop)
                except (FileNotFoundError, ProcessLookupError):
                    rows, summary = [], dict(event="system_summary", status="NO_INTERVAL", reason="target_exit")
                if stop.is_set():
                    raise InterruptedError("observer stopped")
                status = child.wait()
            finally:
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
            summary["replay_returncode"] = status
            if status:
                summary["status"] = "REPLAY_FAILED"
            _write(sink, rows, summary, None if status else trace, complete=True)
            if not status and summary["status"] != "DIAGNOSTIC":
                raise ValueError(f"system observation failed ({summary['status']})")
            return status
        finally:
            if previous is not None:
                signal.signal(signal.SIGTERM, previous)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pid", type=int, required=True, help="PID of the Python replay process on this host")
    parser.add_argument("--seconds", type=float, default=120)
    parser.add_argument("--interval-ms", type=int, default=100)
    parser.add_argument("--max-threads", type=int, default=16, help="main thread plus up to N-1 other threads")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--layer-trace", type=Path, help="same process replay --layer-trace, joined after sampling")
    args = parser.parse_args(argv)
    if (args.pid < 1 or not 1 <= args.max_threads <= 64 or not 20 <= args.interval_ms <= 5000
            or not 0.02 <= args.seconds <= 3600 or math.ceil(args.seconds * 1000 / args.interval_ms) > 4096):
        parser.error("require positive PID, 1..64 threads, 20..5000 ms interval, 0.02..3600 s and <=4096 intervals")
    if args.layer_trace and args.layer_trace.resolve() == args.output.resolve():
        parser.error("layer trace and observer output must be separate")
    stop = Event()
    signals = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        sampler = Sampler(args.pid, args.max_threads)
        with args.output.open("x", encoding="ascii") as output:
            rows, summary = _collect(sampler, args.seconds, args.interval_ms, stop)
            _write(output, rows, summary, args.layer_trace)
        print(json.dumps(summary, separators=(",", ":")))
        return 0 if summary["status"] == "DIAGNOSTIC" else 2
    except OSError as error:
        print(json.dumps(dict(status="UNAVAILABLE", error_type=type(error).__name__)))
        return 2
    finally:
        for sig, handle in signals.items():
            signal.signal(sig, handle)


if __name__ == "__main__":
    raise SystemExit(main())
