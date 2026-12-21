"""Summarize perf script samples against one Lab replay's CPU intervals.

Record the replay process only (-p, -k mono -T) on the same host, with a matching
PID namespace. Decode locally with DEBUGINFOD_URLS= perf script --ns -G
--show-lost-events -F tid,time,event,ip,sym,symoff,dso -i capture.data.
Use --tid for the submitting thread, --samples for that text, --steps for the
matching steps.jsonl and --stats for perf report --stdio --stats. Keep the
inputs private. Check recorder and decoder stderr for AUX loss and throttling.
Only --diagnose supplies the optional direct-path leaves. Other threads are
concurrent activity, not necessarily work for the replay. SPE event groups can
overlap and sampling counts are neither durations nor hardware miss rates.
"""

import argparse
from bisect import bisect_right
from collections import Counter, defaultdict
from contextlib import ExitStack
import json
from pathlib import Path
import re
import sys


_LEAVES = {"c4_plan", "direct_visible", "scatter_host", "private_tail", "gpu_lookup_submit",
           "gpu_native_submit", "gpu_wait_notice", "gpu_miss_export", "gpu_refill"}
_ISSUER_PHASES = ("issuer_plan", "issuer_read", "issuer_credit", "issuer_refill")
_SAMPLE = re.compile(r"^\s*(-?\d+)\s+(\d+)\.(\d{9}):\s+(\S+):\s+(?:0x)?[\da-fA-F]+\s+(.+)\s+\(.*\)\s*$")
_EVENT = re.compile(r"(?:(?:cpu|cpu_core|cpu_atom|armv8_pmuv3_\d+)/)?"
                    r"(?:cycles|cpu-cycles|instructions|cache-misses|cache-references|branch-misses|"
                    r"(?:l1d|llc|tlb)-(?:access|miss)|branch-miss|remote-access|memory)"
                    r"(?:[:/][ukhpPHGSIeWD]*|/[ukhpPHGSIeWD]*:?)?")
_OFFSET = re.compile(r"\+0x([\da-fA-F]+)$")
_SYMBOL = re.compile(r"[A-Za-z_$~][A-Za-z0-9_$~:.<>, *@&()\[\]]{0,199}")
_UNSAFE = re.compile(r"0x[\da-f]+|[\da-f]{12,}|\d+\.\d+\.\d+\.\d+", re.I)
_LOSS = re.compile(r"PERF_RECORD_LOST(?:_SAMPLES)?\b|lost\s+\d+\s+(?:samples|events)|"
                   r"lost chunks|auxtrace error|PERF_RECORD_THROTTLE", re.I)


def _intervals(steps):
    starts, entries = [], []
    count = active = detailed = previous = 0

    def add(left, right, phase):
        if left < right:
            starts.append(left)
            entries.append((right, phase, count))

    for step in steps:
        count += 1
        start, end = step["start_ns"], step["end_ns"]
        lengths = [step[key + "_ns"] for key in ("resolve_submit", "plan_export", "onload", "attention_and_drain")]
        if (not all(type(t) is int and t >= 0 for t in (start, end, *lengths))
                or not previous <= start < end or start + sum(lengths) != end
                or type(step.get("warmup", False)) is not bool):
            raise ValueError("invalid step intervals")
        previous = end
        if step.get("warmup"):
            add(start, end, "warmup")
            continue
        active += 1
        resolve = start + lengths[0]
        cursor = resolve + lengths[1]
        gathered = cursor + lengths[2]
        add(start, resolve, "resolve_submit")
        add(resolve, cursor, "plan_export")
        for name, left, right in step.get("subphases", ()):
            if name not in _LEAVES:
                continue
            if type(left) is not int or type(right) is not int or not cursor <= left <= right <= gathered:
                raise ValueError("overlapping or out-of-window subphase")
            add(cursor, left, "onload_other")
            add(left, right, name)
            detailed += int(left < right)
            cursor = right
        add(cursor, gathered, "onload_other")
        add(gathered, end, "attention_and_drain")
    if not active:
        raise ValueError("missing measured steps")
    return starts, entries, active, detailed


def _symbol(raw):
    suffix = _OFFSET.search(raw)
    name = raw[:suffix.start()] if suffix else raw
    if not _SYMBOL.fullmatch(name) or _UNSAFE.search(name):
        return None, None
    offset = int(suffix[1], 16) if suffix and len(suffix[1]) <= 6 else None
    return name, offset


def _stats(lines):
    counts = {}
    for line in lines:
        if match := re.match(r"^\s*(SAMPLE|LOST|LOST_SAMPLES|AUXTRACE_ERROR|THROTTLE) events:\s*(\d+)", line):
            counts.setdefault(match[1], int(match[2]))
        elif line.rstrip().endswith(" stats:") and line.strip() != "Aggregated stats:":
            break
    return counts


def _hotspots(functions, offsets, top):
    return dict(functions=[dict(symbol=k, samples=n) for k, n in functions.most_common(top)],
                instructions=[dict(symbol=k, offset_bytes=offset, samples=n)
                              for (k, offset), n in offsets.most_common(top)])


def _issuer_intervals(steps):
    starts, entries = [], []

    def add(begin, stop, label, ordinal):
        if begin < stop:
            starts.append(begin)
            entries.append((stop, label, ordinal))

    for i, row in enumerate(steps, 1):
        start, end = row["start_ns"], row["end_ns"]
        if row.get("warmup") and "issuer_stages" not in row:
            add(start, end, "warmup", i)
            continue
        interval = row.get("issuer_interval")
        if bool(interval) != bool(row["metrics"].get("gpu_miss_rows")):
            raise ValueError("issuer analysis requires queue diagnostics")
        if interval is not None and (not isinstance(interval, (list, tuple)) or len(interval) != 2
                                     or any(type(t) is not int for t in interval)):
            raise ValueError("invalid cold service interval")
        left, right = interval or (start, start)
        if not start <= left <= right <= end or right-left != row["metrics"].get("gpu_service_ns", 0):
            raise ValueError("invalid cold service interval")
        stages = row.get("issuer_stages")
        if "issuer_stages" in row and (not interval or not isinstance(stages, list) or len(stages) != 5
                or any(type(t) is not int or not left <= t <= right for t in stages)
                or any(a > b for a, b in zip(stages, stages[1:]))):
            raise ValueError("invalid cold service stages")
        if row.get("warmup"):
            add(start, end, "warmup", i)
            continue
        add(start, left, "outside_read", i)
        if stages:
            add(left, stages[0], "cold_read", i)
            for k, phase in enumerate(_ISSUER_PHASES):
                add(stages[k], stages[k+1], phase, i)
            left = stages[-1]
        add(left, right, "cold_read", i)
        add(right, end, "outside_read", i)
    return starts, entries


def summarize(steps, samples, tid, *, top=6, stats=None, issuer_tid=None):
    if not 1 <= top <= 32 or tid <= 0:
        raise ValueError("expected a positive foreground TID and top 1..32")
    if issuer_tid is not None:
        if issuer_tid <= 0 or issuer_tid == tid:
            raise ValueError("expected a separate issuer thread")
        steps = list(steps)
        issuer = _issuer_intervals(steps)
    starts, entries, active, detailed = _intervals(steps)
    capture = _stats(stats) if stats is not None else None
    totals = Counter()
    bins = defaultdict(Counter)
    functions, offsets = defaultdict(Counter), defaultdict(Counter)
    matched_steps = set()
    for line in samples:
        if _LOSS.search(line):
            totals["loss_warnings"] += 1
            if lost := re.search(r"\blost\s+(\d+)", line, re.I):
                totals["reported_lost"] += int(lost[1])
            continue
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        match = _SAMPLE.match(line)
        if not match:
            totals["unparsed"] += 1
            continue
        thread, seconds, fraction, event, raw = match.groups()
        if not _EVENT.fullmatch(event):
            totals["unsupported"] += 1
            continue
        role = "foreground" if int(thread) == tid else "issuer" if int(thread) == issuer_tid else "other"
        bucket = bins[event, role]
        bucket["samples"] += 1
        totals["samples"] += 1
        now = int(seconds) * 10**9 + int(fraction)
        times, phases = issuer if role == "issuer" else (starts, entries)
        i = bisect_right(times, now) - 1
        if i < 0 or phases[i][0] <= now:
            phase = "outside"
        else:
            _, phase, ordinal = phases[i]
        bucket[phase] += 1
        if phase in ("outside", "warmup"):
            totals[phase] += 1
            continue
        totals[role] += 1
        if role == "foreground":
            matched_steps.add(ordinal)
        elif role == "issuer" and phase != "outside_read":
            totals["issuer_cold_samples"] += 1
        name, offset = _symbol(raw)
        if name is not None:
            key = (event, role, phase)
            functions[key][name] += 1
            if offset is not None:
                offsets[key][name, offset] += 1

    groups = []
    for (event, role), counts in sorted(bins.items()):
        phases = {}
        for phase, n in sorted(counts.items()):
            if phase in ("samples", "outside", "warmup"):
                continue
            key = (event, role, phase)
            calls, ips = functions[key], offsets[key]
            phases[phase] = dict(samples=n, unknown_or_redacted=n-sum(calls.values()),
                                 without_offset=n-sum(ips.values()), **_hotspots(calls, ips, top))
        groups.append(dict(event=event, thread=role, samples=counts["samples"], outside=counts["outside"],
                           warmup=counts["warmup"], phases=phases))
    issues = [key for key in ("unparsed", "unsupported", "loss_warnings") if totals[key]]
    if not totals["foreground"]:
        issues.append("no_foreground_overlap")
    if capture is not None and (not capture or any(n for k, n in capture.items() if k != "SAMPLE")):
        issues.append("missing_stats_or_capture_loss")
    if capture and bins and all("cycles" in key[0] for key in bins) and capture.get("SAMPLE") != totals["samples"]:
        issues.append("cycle_sample_count_mismatch")
    return dict(status="INCOMPLETE" if issues else "MATCHED", issues=issues,
                measured_steps=active, steps_with_foreground_samples=len(matched_steps), direct_intervals=detailed,
                samples=totals["samples"], outside=totals["outside"], warmup=totals["warmup"],
                issuer_cold_samples=totals["issuer_cold_samples"],
                foreground=totals["foreground"], issuer=totals["issuer"], other=totals["other"], unparsed=totals["unparsed"],
                unsupported=totals["unsupported"], loss_warnings=totals["loss_warnings"],
                script_reported_lost_samples=totals.get("reported_lost"), capture_event_counts=capture,
                groups=groups)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--steps", type=Path, required=True)
    p.add_argument("--samples", type=Path, required=True, help="perf script text, or - for stdin")
    p.add_argument("--stats", type=Path, help="optional perf report --stdio --stats text")
    p.add_argument("--tid", type=int, required=True, help="foreground TID in perf's PID namespace")
    p.add_argument("--issuer-tid", type=int, help="miss_queue.tid from the same --diagnose replay")
    p.add_argument("--top", type=int, default=6)
    p.add_argument("--out", type=Path, required=True, help="new sanitized JSON file")
    a = p.parse_args(argv)
    try:
        with ExitStack() as stack:
            def lines(path):
                return stack.enter_context(path.open(encoding="utf-8", errors="replace"))

            result = summarize(map(json.loads, lines(a.steps)), sys.stdin if str(a.samples) == "-" else lines(a.samples),
                               a.tid, top=a.top, issuer_tid=a.issuer_tid, stats=lines(a.stats) if a.stats else None)
        with a.out.open("x", encoding="utf-8") as out:
            print(json.dumps(result, allow_nan=False).replace("}, {", "},\n{"), file=out)
    except (OSError, ValueError, TypeError, KeyError) as exc:
        print("FAILED", type(exc).__name__)
        return 1
    print(result["status"])
    return 0 if result["status"] == "MATCHED" else 77


if __name__ == "__main__":
    raise SystemExit(main())
