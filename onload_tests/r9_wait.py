"""PID-scoped futex and socket syscall stacks and monotonic correlation with R9 SDK reads."""

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict, deque
from contextlib import ExitStack
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
from statistics import median
from threading import Lock, get_native_id, local
from time import monotonic_ns, thread_time_ns

from .system_observe import Sampler


_SIZE = 256 << 20
_CALLS = ("futex", "poll", "ppoll", "recvfrom", "recvmsg", "recvmmsg", "read", "readv",
          "epoll_wait", "epoll_pwait", "select", "pselect6")
_LOSS = re.compile(r"lost\s+[1-9]\d*\s+(?:events|samples)|lost chunks|"
                   r"PERF_RECORD_LOST|THROTTLE|(?:LOST|LOST_SAMPLES) events:\s+[1-9]|"
                   r"maximum (?:file )?size|size limit|out of order|failed to process", re.I)


class Incomplete(Exception):
    """Evidence is unavailable, dropped, truncated or cannot be correlated."""


def _hash(path):
    digest = sha256()
    with path.open("rb") as src:
        for block in iter(lambda: src.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


class _NativeTimer:
    def __init__(self, client, frame):
        self._target = client
        self._frame = frame

    def __getattr__(self, name):
        method = getattr(self._target, name)
        if name not in ("ReadIntervals", "ReadPackedIntervals", "GetReadOnlyBuffers"):
            return method

        def call(*args, **kwargs):
            frame = getattr(self._frame, "active", None)
            if frame is None:
                return method(*args, **kwargs)
            cpu, start = thread_time_ns(), monotonic_ns()
            try:
                return method(*args, **kwargs)
            finally:
                frame["binding_ns"] += monotonic_ns() - start
                frame["binding_cpu_ns"] += thread_time_ns() - cpu
                frame["binding_calls"] += 1
                frame["binding"] = name
        return call


class ClientTrace:
    """Collect bounded, key-free SDK diagnostics on an isolated reader."""

    def __init__(self, store, limit=16384):
        if type(limit) is not int or not 1 <= limit <= 1_000_000:
            raise ValueError("invalid trace capacity")
        self.reader = store._reader
        self.lock = Lock()
        self.samples = deque(maxlen=limit)
        self.dropped = 0
        self.ordinal = 0
        self._frame = local()
        self._restore = None

    def snapshot(self):
        with self.lock:
            return [sample.copy() for sample in self.samples]

    def _measure(self, operation, target):
        def wrapped(*args, **kwargs):
            items = args[0] if args else kwargs.get("intervals" if operation == "interval" else "keys")
            detailed = isinstance(items, (list, tuple))
            sample = dict(ordinal=self.ordinal, stage="read", warmup=False,
                          kind=operation, tid=get_native_id(), ok=False, keys=None, ranges=None,
                          bytes=None, native_calls=None,
                          binding=None, binding_calls=0, binding_ns=0, binding_cpu_ns=0)
            previous = getattr(self._frame, "active", None)
            self._frame.active = sample
            cpu, start = thread_time_ns(), monotonic_ns()
            result = None
            try:
                result = target(*args, **kwargs)
                sample["ok"] = True
                return result
            finally:
                elapsed, used = monotonic_ns() - start, thread_time_ns() - cpu
                self._frame.active = previous
                sample.update(start_ns=start, wall_ns=elapsed, thread_cpu_ns=used)
                if operation == "interval" and detailed and sample["ok"]:
                    sample.update(keys=len({k for k, _, _ in items}), ranges=len(items),
                                  bytes=sum(n for _, _, n in items))
                elif operation == "page" and detailed:
                    sample["keys"] = len(items)
                if sample["binding_calls"]:
                    sample["native_calls"] = sample["binding_calls"]
                else:
                    sample.update(binding_calls=None, binding_ns=None, binding_cpu_ns=None,
                                  native_calls=getattr(result, "native_calls", None))
                with self.lock:
                    self.dropped += int(len(self.samples) == self.samples.maxlen)
                    self.samples.append(sample)
        return wrapped

    def __enter__(self):
        reader = self.reader
        if self._restore is not None or getattr(reader, "_r9_trace_attached", False):
            raise RuntimeError("an SDK trace is already active on this reader")
        with ExitStack() as stack:
            def install(name, value):
                had = name in vars(reader)
                previous = vars(reader).get(name)
                setattr(reader, name, value)
                if had:
                    stack.callback(setattr, reader, name, previous)
                else:
                    stack.callback(delattr, reader, name)

            install("_r9_trace_attached", True)
            if hasattr(reader, "_client"):
                install("_client", _NativeTimer(reader._client, self._frame))
            for name, kind in (("read_intervals", "interval"), ("get_read_only_buffers", "page")):
                target = getattr(reader, name, None)
                if callable(target):
                    install(name, self._measure(kind, target))
            self._restore = stack.pop_all()
        return self

    def __exit__(self, *_):
        self._restore.close()
        self._restore = None


def _run(cmd, out, name, timeout):
    env = dict(os.environ, LC_ALL="C", PERF_PAGER="cat", DEBUGINFOD_URLS="")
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


def _perf(out, name, args, timeout):
    status = _run(["perf", *args], out, name, timeout)
    if status:
        raise Incomplete(name + "_failed")
    err = (out / (name + ".err")).read_text(errors="replace")
    if _LOSS.search(err):
        raise Incomplete(name + "_loss")
    return out / (name + ".txt")


def capture(a, result):
    target = Sampler(a.pid, 1)
    result.update(pid=a.pid, start_ticks=target.identity, clock="monotonic_ns",
                  scope="process" if a.all_threads else "main", stack_bytes=a.stack_bytes, syscall=a.syscall)
    record = ["record", "-N", "-k", "mono", "-T", "--no-inherit", "-m", "256",
              "-e", f"syscalls:sys_enter_{a.syscall}", "-e", f"syscalls:sys_exit_{a.syscall}/call-graph=no/",
              "--call-graph", f"dwarf,{a.stack_bytes}", "--max-size", "256M",
              "-t" if not a.all_threads else "-p", str(a.pid), "-o", "capture.data",
              "--", "sleep", str(a.duration)]
    result["start_ns"] = monotonic_ns()
    _perf(a.out, "record", record, a.duration + 20)
    result["end_ns"] = monotonic_ns()
    try:
        if Sampler(a.pid, 1).identity != target.identity:
            raise Incomplete("changed_pid")
    except (FileNotFoundError, ProcessLookupError) as exc:
        raise Incomplete("tracee_exited") from exc
    data = a.out / "capture.data"
    size = result["capture_bytes"] = data.stat().st_size
    if not 0 < size < _SIZE:
        raise Incomplete("empty_or_truncated_recording")
    stats = _perf(a.out, "stats", ["report", "--stdio", "--stats", "-i", "capture.data"], 60)
    text = stats.read_text(errors="replace")
    n = re.search(r"(?m)^\s*SAMPLE events:\s*(\d+)", text)
    if not n or not int(n[1]) or _LOSS.search(text):
        raise Incomplete("loss_or_no_samples")
    result.update(samples=int(n[1]), capture_sha256=_hash(data), status="CAPTURED")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    record = commands.add_parser("capture")
    record.add_argument("--pid", type=int, required=True)
    record.add_argument("--syscall", choices=_CALLS, default="futex")
    record.add_argument("--duration", type=float, default=2)
    record.add_argument("--all-threads", action="store_true", help="include the process's existing secondary threads")
    record.add_argument("--stack-bytes", type=int, choices=[4096, 8192, 16384, 32768], default=8192)
    review = commands.add_parser("analyze")
    review.add_argument("--capture", required=True, type=Path)
    review.add_argument("--client", required=True, type=Path)
    for cmd in (record, review):
        cmd.add_argument("--out", required=True, type=Path)
    a = parser.parse_args(argv)
    if a.command == "capture" and (a.pid <= 0 or not math.isfinite(a.duration) or not 0.1 <= a.duration <= 30):
        parser.error("need a positive PID and 0.1 to 30 seconds")
    a.out = a.out.resolve()
    a.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    result = dict(command=a.command)
    try:
        if not shutil.which("perf"):
            raise Incomplete("missing_perf")
        (capture if a.command == "capture" else analyze)(a, result)
        code = 0
    except Incomplete as exc:
        result.update(status="INCOMPLETE", reason=str(exc))
        code = 77
    except (OSError, subprocess.TimeoutExpired, ValueError, KeyError, TypeError) as exc:
        result.update(status="FAILED", reason=type(exc).__name__)
        code = 1
    (a.out / "summary.json").write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(result["status"], result.get("reason", a.command))
    return code


_HEADER = re.compile(r"^\s*(\d+)\s*/\s*(\d+)\s+(\d+)\.(\d{9}):\s+syscalls:sys_(enter|exit)_(\w+):\s*(.*)")
_FRAME = re.compile(r"^\s+[a-fA-F0-9]+\s+(.+?)\s+\(([^()]*)\)\s*$")
_OPS = {0: "WAIT", 1: "WAKE", 2: "FD", 3: "REQUEUE", 4: "CMP_REQUEUE", 5: "WAKE_OP",
        6: "LOCK_PI", 7: "UNLOCK_PI", 8: "TRYLOCK_PI", 9: "WAIT_BITSET", 10: "WAKE_BITSET",
        11: "WAIT_REQUEUE_PI", 12: "CMP_REQUEUE_PI", 13: "LOCK_PI2"}
_WAITS = {0, 6, 9, 11, 13}


def _pairs(lines, meta, result):
    syscall = meta.get("syscall", "futex")
    pending, seen = {}, set()
    first = last = None
    left = count = 0
    frame = None
    for line in lines:
        match = _HEADER.match(line)
        if not match:
            if "PERF_RECORD_LOST" in line or "LOST events" in line:
                raise Incomplete("lost_event")
            if frame is not None and (item := _FRAME.match(line)):
                frame.append(f"{Path(item[2]).name}!{item[1][:280]}")
            continue
        if match[6] != syscall:
            raise Incomplete("mixed_syscalls")
        pid, tid, seconds, nanos = map(int, match.groups()[:4])
        if pid != meta["pid"] or (meta["scope"] == "main" and pid != tid):
            raise Incomplete("foreign_thread")
        now = seconds * 10**9 + nanos
        if (last is not None and now < last) or not meta["start_ns"] <= now <= meta["end_ns"]:
            raise Incomplete("event_clock_mismatch")
        first = now if first is None else first
        last = now
        count += 1
        frame = None
        if match[5] == "enter":
            op = re.search(r"\bop:\s*(0x[\da-fA-F]+|\d+)", match[7]) if syscall == "futex" else None
            if (syscall == "futex" and not op) or tid in pending:
                raise Incomplete("invalid_enter")
            frame = []
            pending[tid] = (now, int(op[1], 0) if op else None, frame)
        elif tid not in pending:
            if tid in seen:
                raise Incomplete("missing_enter")
            left += 1
        else:
            start, op, stack = pending.pop(tid)
            ret = int(match[7].split()[0], 0)
            if ret >= 1 << 63:
                ret -= 1 << 64
            yield tid, start, now, op, ret, tuple(stack)
        seen.add(tid)
    result.update(samples=count, left_boundary_exits=left, right_boundary_enters=len(pending),
                  first_ns=first, last_ns=last)
    if count != meta["samples"] or not count:
        raise Incomplete("partial_decode")


def _client(path, pid):
    summary = json.loads(path.with_name("summary.json").read_bytes())
    rows = [json.loads(line) for line in path.read_text().splitlines() if line]
    if (summary.get("status") != "VERIFIED" or summary.get("trace_dropped") != 0
            or summary.get("sdk_samples") != len(rows) or not rows
            or summary.get("client_sha256") != _hash(path)):
        raise Incomplete("incomplete_client_trace")
    end = 0
    for row in rows:
        if (row.get("tid") != pid or not row.get("ok") or row["start_ns"] < end
                or row["wall_ns"] <= 0):
            raise Incomplete("invalid_client_window")
        end = row["start_ns"] + row["wall_ns"]
    return rows


def _stats(events, calls, pid, result):
    syscall = result.get("syscall", "futex")
    futex = syscall == "futex"
    starts = [c["start_ns"] for c in calls]
    windows = defaultdict(Counter)
    calls_wait, replies, slow_replies = Counter(), Counter(), Counter()
    recv_calls, recv_bytes, first_header = Counter(), Counter(), Counter()
    stacks, stack_counts = Counter(), Counter()
    examples = []
    resolved = 0
    for tid, begin, end, op, ret, stack in events:
        index = bisect_right(starts, begin) - 1
        c = calls[index] if index >= 0 else None
        if tid != pid:
            where = "other_thread"
        elif c and end <= c["start_ns"] + c["wall_ns"]:
            where = "warmup" if c["warmup"] else c["stage"]
        elif ((c and begin < c["start_ns"] + c["wall_ns"])
              or index + 1 < len(starts) and starts[index + 1] < end):
            where = "boundary"
        else:
            where = "outside"
        cmd = op & ~384 if futex else None
        elapsed = end - begin
        label = _OPS.get(cmd, f"op_{cmd}") if futex else syscall
        stats = windows[where]
        stats["pairs"] += 1
        stats[label] += 1
        if futex and cmd not in _WAITS:
            continue
        stats["wait_calls"] += 1
        stats["wait_ns"] += elapsed
        stats["max_wait_ns"] = max(stats["max_wait_ns"], elapsed)
        stats["return_" + ("positive" if not futex and ret > 0 else str(ret))] += 1
        if syscall in ("recvfrom", "recvmsg", "read", "readv") and ret > 0:
            stats["returned_bytes"] += ret
        if elapsed > 3_000_000:
            stats["wait_over_3ms"] += 1
        if where != "read":
            continue
        calls_wait[index] += elapsed
        stacks[(op, ret, stack)] += elapsed
        stack_counts[(op, ret, stack)] += 1
        success = cmd in (0, 9) and ret == 0 if futex else ret > 0
        reply = success and any(
            "RecvConnReply" in s and "GetReqPb" in s for s in stack)
        if reply:
            replies[index] += elapsed
            slow_replies[index] += int(elapsed > 3_000_000)
            if syscall in ("recvfrom", "recvmsg", "read", "readv"):
                if (not recv_calls[index] and ret == 4 and any("::Recv32(" in s for s in stack)
                        and any("::DecodeHdrLen(" in s for s in stack)):
                    first_header[index] += elapsed
                recv_calls[index] += 1
                recv_bytes[index] += ret
        if any("![unknown]" not in s for s in stack):
            resolved += 1
        if len(examples) < 32 and c["wall_ns"] > 3_000_000 and elapsed >= 1_000_000:
            examples.append(dict(call=index, ordinal=c["ordinal"], sdk_ns=c["wall_ns"],
                                 binding_ns=c.get("binding_ns"), sdk_cpu_ns=c["thread_cpu_ns"],
                                 op=op, operation=label, ret=ret, duration_ns=elapsed, get_reply=reply,
                                 offset_ns=begin-c["start_ns"], stack=stack[:32]))
    lo, hi = result["first_ns"], result["last_ns"]
    reads = [i for i, c in enumerate(calls) if c["stage"] == "read" and not c["warmup"]
             and lo <= c["start_ns"] and c["start_ns"] + c["wall_ns"] <= hi]
    slow = [i for i in reads if calls[i]["wall_ns"] > 3_000_000]
    result.update(by_window=dict(windows), read_waits_with_named_symbol=resolved,
                  top_read_stacks=[dict(op=op, operation=_OPS[op & ~384] if futex else syscall,
                                        ret=ret, wait_ns=duration,
                                        count=stack_counts[(op, ret, frames)], stack=frames[:32])
                                   for (op, ret, frames), duration in stacks.most_common(12)],
                  examples=examples)
    for group, indices in (("complete_reads", reads), ("over_3ms_reads", slow)):
        result[group] = stats = dict(calls=len(indices), sdk_ns=sum(calls[i]["wall_ns"] for i in indices),
                                     with_wait=sum(i in calls_wait for i in indices),
                                     wait_ns=sum(calls_wait[i] for i in indices),
                                     with_get_reply=sum(i in replies for i in indices),
                                     get_reply_ns=sum(replies[i] for i in indices),
                                     get_reply_over_3ms=sum(slow_replies[i] for i in indices))
        if recv_calls:
            headers = [first_header[i] for i in indices if i in first_header]
            stats.update(get_recv_calls=sum(recv_calls[i] for i in indices),
                         get_recv_bytes=sum(recv_bytes[i] for i in indices),
                         get_recv_call_histogram=Counter(recv_calls[i] for i in indices),
                         first_recv32_calls=len(headers), first_recv32_ns=sum(headers),
                         first_recv32_median_ns=median(headers) if headers else None)
        if indices:
            stats.update(sdk_median_ns=median(calls[i]["wall_ns"] for i in indices),
                         cpu_median_ns=median(calls[i]["thread_cpu_ns"] for i in indices),
                         get_reply_median_ns=median(replies[i] for i in indices))

    if not reads:
        raise Incomplete("no_complete_read")
    if not windows["read"]["wait_calls"]:
        raise Incomplete("no_read_wait")
    if not resolved:
        raise Incomplete("no_symbolized_read_wait")


def analyze(a, result):
    meta = json.loads((a.capture / "summary.json").read_bytes())
    data = (a.capture / "capture.data").resolve()
    if (meta.get("status") != "CAPTURED" or meta.get("clock") != "monotonic_ns"
            or meta.get("capture_sha256") != _hash(data)):
        raise Incomplete("invalid_capture")
    calls = _client(a.client, meta["pid"])
    syscall = meta.get("syscall", "futex")
    if syscall not in _CALLS:
        raise Incomplete("unknown_syscall")
    result.update(scope=meta["scope"], syscall=syscall,
                  capture_sha256=meta["capture_sha256"], client_sha256=_hash(a.client))
    trace = _perf(a.out, syscall, ["script", "--ns", "--show-lost-events", "-i", str(data),
                                  "-F", "trace:pid,tid,time,event,trace,ip,sym,symoff,dso"], 180)
    with trace.open(errors="replace") as f:
        _stats(_pairs(f, meta, result), calls, meta["pid"], result)
    result["status"] = "CORRELATED"


if __name__ == "__main__":
    raise SystemExit(main())
