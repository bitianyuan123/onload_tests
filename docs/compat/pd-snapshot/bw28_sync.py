"""Bounded per-thread futex samples. Raw thread IDs, addresses and user stacks stay in the private directory."""

from collections import Counter, defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
import re

from bw23_system import check, invoke
import bw28_sync_symbols as symbols
import profile_threads

COMMAND = {0: "wait", 1: "wake", 9: "wait_bitset", 10: "wake_bitset"}
PREFIXES = (
    "syscall",
    "__futex",
    "futex_",
    "__GI___futex",
    "[redacted]",
    "[unknown]",
    "__lll_",
    "__libc_start",
    "start_thread",
    "__pthread",
    "pthread_",
    "sem_",
    "__sem_",
    "__new_sem_",
    "__internal_syscall",
    "__clone",
    "clone+",
)
ROLES = {
    "DS_NATIVE_READ_ASYNC_CPUS": "reader",
    "DS_NATIVE_READ_PIPELINE_CPUS": "issuer",
    "DS_URMA_POLL_CPUS": "poll",
    "HISPARSE_SEAL_CPUS": "writer",
    "DS_NATIVE_SEAL_CPUS": "native_writer",
}


def caller(frames):
    return next(
        (s for s in frames if not s.startswith(PREFIXES) and s not in ("clone", "main", "_start")), None
    )


def snapshot(private, pid, before, after, span, stats):
    groups = defaultdict(set)
    for variable, role in ROLES.items():
        for cpu in os.getenv(variable, "").split(","):
            if cpu.isdigit():
                groups[cpu].add(role)
    rows = profile_threads.report(before, after, span)["threads"]
    thread_info = {}
    tracked = stats.get("all_threads", []) if stats else []
    check(not tracked or len(tracked) == len(rows), "sync_thread_mismatch")
    for i, row in enumerate(rows):
        mask = row["affinity_begin"]
        hint = "unknown"
        if row["tid"] == pid:
            hint = "main"
        elif mask == row["affinity_end"] and len(groups[mask]) == 1:
            hint = next(iter(groups[mask]))
        thread_info[row["tid"]] = dict(worker=tracked[i]["worker"] if tracked else None, pin_hint=hint)
    (private / "placement.private").write_text(json.dumps(thread_info))


def capture(a, private, focus):
    stride = int(getattr(a, "sync_stride", os.getenv("BW28_SYNC_INTERVAL", "1024")))
    cap = int(getattr(a, "sync_cap", os.getenv("BW28_SYNC_CAP", "1024")))
    check(1 <= stride <= 1048576 and 32 <= cap <= 4096, "invalid_sync_rate")
    # The kernel caps the samples on each thread. Count rejected draws as biased trials.
    symbols.save_maps(private, a.pid)
    cmd = [
        "timeout",
        "--signal=INT",
        "--kill-after=4s",
        str(a.seconds),
        "bpftrace",
        "-q",
        "-p",
        str(a.pid),
        str(Path(__file__).with_suffix(".bt")),
        str(a.pid),
        str(stride),
        str(cap),
        str(a.tid or 0),
    ]
    path = invoke(private, "syncstack", cmd, a.seconds + 7, (0, 124))
    errors = (private / "syncstack.err").read_text(errors="replace")
    check(
        not re.search("lost [1-9]|error:|map update failed|WARNING: Can't|dropped [1-9]", errors, re.I),
        "lost_sync_events",
    )
    check(path.stat().st_size < 64 << 20, "sync_output_excessive")
    with path.open() as f:
        begin = f.readline().strip()
        end = next((line.strip() for line in f if line.startswith("END ")), "")
    check(re.fullmatch(r"BEGIN \d+", begin) and re.fullmatch(r"END \d+", end), "missing_sync_markers")
    return dict(begin_ns=int(begin.split()[1]), end_ns=int(end.split()[1]), interval=stride, thread_cap=cap)


def parse(text, lookup=None):
    begin = re.findall(r"^BEGIN (\d+)$", text, re.M)
    end = re.findall(r"^END (\d+)$", text, re.M)
    check(len(begin) == len(end) == 1 and int(begin[0]) < int(end[0]), "invalid_sync_markers")
    start, stop = int(begin[0]), int(end[0])
    seen = Counter()
    counts = {k: {} for k in ("taken", "done", "capped")}
    for line in text.splitlines():
        if not line.startswith("@"):
            continue
        m = re.fullmatch(r"@seen\[(\d+),\s*(\d+)\]:\s*(\d+)", line)
        if m:
            tid, code, n = map(int, m.groups())
            check(code in COMMAND and (tid, code) not in seen and n > 0, "bad_entry_count")
            seen[tid, code] = n
        else:
            m = re.fullmatch(r"@(taken|done|capped)\[(\d+)\]:\s*(\d+)", line)
            check(m and int(m[2]) not in counts[m[1]], "unexpected_sync_map")
            counts[m[1]][int(m[2])] = int(m[3])
    sampled, completed, rows = Counter(), Counter(), []
    for m in re.finditer(r"^SYNC ([\d -]+)\n(.*?)^DONE$", text, re.M | re.S):
        a, b, tid, cpu, last, op, rc, addr, off = map(int, m[1].split())
        check(
            start <= a < b <= stop
            and tid > 0
            and cpu >= 0
            and last >= 0
            and 0 <= off <= b - a
            and op & 127 in COMMAND,
            "bad_sync_record",
        )
        frames = symbols.frames(m[2], lookup or {})
        sampled[tid, op & 127] += 1
        completed[tid] += 1
        rows.append((a, b, tid, cpu, last, op, rc, addr, off, tuple(frames[:12])))
    check(
        completed == counts["done"]
        and len(rows) == text.count("\nSYNC ") == len(re.findall(r"^DONE$", text, re.M))
        and all(n <= seen[key] for key, n in sampled.items()),
        "lost_or_duplicate_sync_events",
    )
    totals = Counter()
    for (tid, op), n in seen.items():
        totals[tid] += n
    check(
        set(counts["capped"]) <= set(counts["taken"])
        and set(completed) <= set(counts["taken"])
        and all(
            completed[t] <= n <= totals[t] - counts["capped"].get(t, 0) for t, n in counts["taken"].items()
        ),
        "bad_sync_denominator",
    )
    return start, stop, seen, counts, sorted(rows)


def outcome(op, ret):
    if op & 127 in (1, 10):
        return "wake_positive" if ret > 0 else ("wake_zero" if ret == 0 else "wake_error")
    return {-11: "wait_eagain", -110: "wait_timeout", 0: "wait_woken"}.get(ret, "wait_other")


def workload_units(phases, begin, end, finish, entries):
    if hasattr(phases, "steps"):
        spans = [(step["start_ns"], step["end_ns"]) for step in phases.steps]
        name = "decode_step"
    elif hasattr(phases, "spans"):
        spans = [(span[0], span[-1]) for span in phases.spans]
        name = "sdk_wave"
    else:
        return None
    n = sum(begin <= lo and hi <= end for lo, hi in spans)
    edges = sum(lo < end and begin < hi for lo, hi in spans) - n
    rate = entries / n if n and end == finish and name == "sdk_wave" else None
    return dict(unit=name, complete=n, partial=edges, approx_entries_per_wave=rate)


def attribute(private, phases, begin, end):
    raw = (private / "syncstack").read_bytes()
    placement = (private / "placement.private").read_bytes()
    info = json.loads(placement)
    lookup = (private / "symbols.private").read_bytes()
    a, b, entries, counts, rows = parse(raw.decode(errors="replace"), json.loads(lookup))
    check(a == begin and a < end <= b, "incorrect_sync_span")
    by_thread, by_phase, hot, sites, words = (
        defaultdict(Counter),
        defaultdict(Counter),
        defaultdict(Counter),
        {},
        {},
    )
    rank = {t: i for i, t in enumerate(sorted({k[0] for k in entries}))}
    for (tid, code), n in entries.items():
        by_thread[tid]["full_entries_" + COMMAND[code]] += n
    for x, y, t, cpu, last, op, rc, addr, off, stack in rows:
        if y > end:
            continue
        phase, finish = phases.at(x), phases.at(y - 1)
        result = outcome(op, rc)
        who = caller(stack)
        site = sites.setdefault(stack, len(sites))
        key = words.setdefault(addr, len(words))
        item = hot[rank[t], phase, result, site]
        for group in (by_thread[t], by_phase[phase], item):
            group.update(
                samples=1,
                resolved=int(bool(who)),
                elapsed_ns=y - x,
                offcpu_ns=off,
                switched_cpu=int(cpu != last),
                cross_phase=int(phase != finish),
            )
        by_phase[phase][result] += 1
        by_thread[t][result] += 1
        item["word", key] += 1
        item["cpu", cpu] += 1
    summary = []
    for t, g in sorted(by_thread.items()):
        hint = info.get(str(t), dict(worker=None, pin_hint="unknown"))
        summary.append(dict(thread=rank[t], **hint, **g))
    stack_list = list(sites)

    def top(row, field):
        return sorted(
            [[k[1], n] for k, n in row.items() if isinstance(k, tuple) and k[0] == field], key=lambda x: -x[1]
        )[:4]

    def render(item):
        (thread, phase, result, site), m = item
        frames = stack_list[site]
        return dict(
            thread=thread,
            phase=phase,
            result=result,
            caller=caller(frames),
            stack=list(frames),
            entry_cpus=top(m, "cpu"),
            words=top(m, "word"),
            **{k: v for k, v in m.items() if isinstance(k, str)},
        )

    leading = sorted(hot.items(), key=lambda x: -x[1]["samples"])[:96]
    slow = sorted(hot.items(), key=lambda x: -x[1]["offcpu_ns"])[:24]
    return dict(
        raw_sha256=sha256(raw + placement + lookup).hexdigest(),
        full_end_ns=b,
        full_entries=sum(entries.values()),
        workload=workload_units(phases, begin, end, b, sum(entries.values())),
        full_taken=sum(counts["taken"].values()),
        full_returned=len(rows),
        full_capped=sum(counts["capped"].values()),
        samples=sum(x["samples"] for x in by_phase.values()),
        threads=summary,
        phases=dict(by_phase),
        groups=len(hot),
        top=[render(i) for i in leading],
        offcpu_top=[render(i) for i in slow if i[1]["offcpu_ns"]],
    )


def verify(detail):
    n = detail["samples"]
    check(
        0 < detail["begin_ns"] < detail["end_ns"] <= detail["full_end_ns"]
        and 0
        < n
        <= detail["full_returned"]
        <= detail["full_taken"]
        <= detail["full_entries"] - detail["full_capped"]
        and sum(g.get("samples", 0) for g in detail["threads"]) == n
        and sum(g["samples"] for g in detail["phases"].values()) == n
        and all(
            0 <= g["resolved"] <= g["samples"] and 0 <= g["offcpu_ns"] <= g["elapsed_ns"]
            for g in detail["phases"].values()
        ),
        "bad_sync_summary",
    )
    check(not detail["full_capped"], "sync_sample_cap_reached_increase_interval")


def usable(detail, phase):
    p = detail["phases"].get(phase, {})
    return p.get("samples", 0) >= 20 and p["resolved"] >= 0.7 * p["samples"] and not detail["full_capped"]
