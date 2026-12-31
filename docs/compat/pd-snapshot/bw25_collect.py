"""BW25 Linux sensors. Keep raw traces, paths, addresses and PIDs in the private trial folder."""

import os
import re
import subprocess
from collections import Counter, defaultdict
from hashlib import sha256
from pathlib import Path

import bw17_trace
import bw23_system as sysdiag
from bw23_system import check, invoke

HERE = Path(__file__).resolve().parent
FUTEX = {0: "wait", 1: "wake", 9: "wait_bitset", 10: "wake_bitset"}
FAILURES = (
    OSError,
    ValueError,
    RuntimeError,
    KeyError,
    IndexError,
    TypeError,
    StopIteration,
    subprocess.TimeoutExpired,
)


def failure(exc):
    if isinstance(exc, TimeoutError):
        return "sensor_deadline"
    x = str(exc)
    if isinstance(exc, (ValueError, RuntimeError)) and re.fullmatch(r"[a-zA-Z0-9 _-]{1,100}", x):
        return x.strip().lower().replace(" ", "_")
    return type(exc).__name__ + ("_" + str(exc.errno) if isinstance(exc, OSError) else "")


def bpf_counts(text):
    scalar, maps, clock = {}, defaultdict(dict), {}
    for line in text.splitlines():
        line = line.strip()
        if not line.startswith("@"):
            continue
        m = re.fullmatch(r"@(syscalls|entries)\[(\d+)\]:\s*(\d+)", line)
        if m:
            group = scalar.setdefault(m[1], {})
            check(m[2] not in group, "duplicate_bpf_key")
            group[m[2]] = int(m[3])
            continue
        m = re.fullmatch(r"@(calls|longest|duration|offcpu)\[(\d+),\s*(-?\d+)\]:\s*(\d+)", line)
        if m:
            field = maps[(int(m[2]), int(m[3]))]
            check(m[1] not in field, "duplicate_bpf_key")
            field[m[1]] = int(m[4])
            continue
        m = re.fullmatch(r"@(span_ns|begin_ns|end_ns):\s*(\d+)", line)
        check(m and m[1] not in clock, "unsupported_bpf_output")
        clock[m[1]] = int(m[2])
    check(clock.get("span_ns") and scalar.get("syscalls"), "no_bpf_coverage")
    check(len(clock) == 1 or (len(clock) == 3 and 0 < clock["begin_ns"]
          and clock["end_ns"] - clock["begin_ns"] == clock["span_ns"]), "inconsistent_bpf_clock")
    groups, totals, done = [], Counter(), Counter()
    for (op, rc), item in sorted(maps.items()):
        count, wall, off = item["calls"], item["duration"], item["offcpu"]
        check(count > 0 and 0 <= off <= wall and 0 < item["longest"] <= wall, "invalid_futex_time")
        command = FUTEX.get(op & 127, "other")
        family = command.split("_")[0]
        done[str(op)] += count
        totals[family + "_ns"] += wall
        totals[family + "_offcpu_ns"] += off
        totals[family + "_calls"] += count
        groups.append(
            {
                "op": op,
                "command": command,
                "result": "positive" if rc > 0 else rc,
                "calls": count,
                "syscall_ns": wall,
                "offcpu_ns": off,
                "max_ns": item["longest"],
            }
        )
    entries = scalar.get("entries", {})
    check(all(n <= entries.get(key, 0) for key, n in done.items()), "unpaired_futex_exit")
    return {
        **clock,
        "syscalls": scalar["syscalls"],
        "entries": entries,
        "completed": groups,
        "totals": dict(totals),
        "censored": sum(entries.values()) - sum(done.values()),
    }


def capture(a, private, focus):
    if a.kind == "bpf":
        path = invoke(
            private,
            "bpf",
            [
                "timeout",
                "--signal=INT",
                "--kill-after=4s",
                str(a.seconds + 2),
                "bpftrace",
                str(HERE / "bw25_wait.bt"),
                str(a.pid),
                str(a.tid or 0),
                str(round(a.seconds * 1000) - 200),
            ],
            a.seconds + 7,
        )
        text = path.read_text()
        check(
            not re.search(
                r"lost [1-9]\d* events|error:|map update failed|WARNING: Can't",
                text + (private / "bpf.err").read_text(),
                re.IGNORECASE,
            ),
            "lost_bpf_events",
        )
        data = bpf_counts(text)
        nr = {"aarch64": "98", "x86_64": "202"}.get(os.uname().machine)
        if nr is not None:
            data["raw_futex_calls"] = data["syscalls"].get(nr, 0)
        return data
    if a.kind == "sched":
        source = os.environ.get("BW27_SCHED_SOURCE", "auto")
        check(source in ("auto", "perf", "tracefs"), "invalid_scheduler_source")
        if source == "perf":
            return dict(sysdiag.collect(a, private, focus), source="perf_sched", tracefs_gap=None)
        try:
            result = bw17_trace.capture(
                [focus[0]], a.seconds, False, int(os.getenv("BW24_TRACE_KIB", "4096"))
            )
            return dict(result, source="tracefs_sched")
        except FAILURES as exc:
            if source == "tracefs":
                raise
            return dict(sysdiag.collect(a, private, focus), source="perf_sched", tracefs_gap=failure(exc))
    if a.kind in ("stall", "tlb"):
        events = (
            ("cycles", "instructions", "stalled-cycles-frontend", "stalled-cycles-backend")
            if a.kind == "stall"
            else ("cycles", "instructions", "dTLB-loads", "dTLB-load-misses")
        )
        path = private / (a.kind + ".csv")
        target = ["-t", str(a.tid)] if a.tid else ["-p", str(a.pid)]
        invoke(
            private,
            a.kind,
            [
                "perf",
                "stat",
                "-x",
                ";",
                "-o",
                str(path),
                "-e",
                ",".join(events),
                *target,
                "--",
                "sleep",
                str(a.seconds),
            ],
            a.seconds + 10,
        )
        return {"counters": sysdiag.stat_counts(path.read_text(), events)}
    return sysdiag.collect(a, private, focus)


def check_loss(text):
    for line in text:
        check(
            not re.search(
                r"PERF_RECORD_LOST|PERF_RECORD_AUXTRACE_ERROR|"
                r"AUX region lost|AUX.*truncat|lost [1-9]\d* (events|samples|chunks)|"
                r"failed to (decode|process)|decode error",
                line,
                re.IGNORECASE,
            ),
            "lost_or_undecodable_samples",
        )


def decode_schedule(a, private, detail):
    data = str(private / "perf.data")
    report = invoke(private, "report", ["perf", "report", "--stdio", "-i", data], 60)
    with report.open(errors="replace") as source:
        loss = re.search(r"Total Lost Samples:\s*(\d+)", source.read(4096))
    check(loss and int(loss[1]) == 0, "lost_or_unconfirmed_schedule")
    result = sysdiag.schedule(private, a.tid or a.pid, data)
    return dict(result, source="perf_sched", tracefs_gap=detail["tracefs_gap"])


def script(private, data, target=()):
    cmd = ["perf", "script", *target, "-G", "--ns", "-i", data, "-F", "time,event,ip,sym,symoff,dso"]
    try:
        path = invoke(private, "script", [*cmd, "--show-lost-events"], 90)
        proof = "script_show_lost_events"
    except ValueError:
        rep = invoke(private, "report", ["perf", "report", "--stdio", "-i", data], 90)
        with rep.open(errors="replace") as source:
            loss = re.search(r"Total Lost Samples:\s*(\d+)", source.read(4096))
        check(loss and int(loss[1]) == 0, "lost_or_unconfirmed_samples")
        path = invoke(private, "script_basic", cmd, 90)
        proof = "perf_report"
    for name in (path, private / (path.name + ".err"), private / "record.err"):
        with name.open(errors="replace") as source:
            check_loss(source)
    return path, proof


def spe_memory(lines, begin, end, metadata, *, keep_event=False):
    events, stamps = Counter(), sha256()
    for line in lines:
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        m = re.match(r"^\s*((\d+)\.(\d{9}):)\s+(\S+):\s+(.+)$", line)
        check(m, "malformed_spe_event")
        if begin <= int(m[2]) * 10**9 + int(m[3]) < end:
            name = sysdiag.clean_label(m[4])
            events[name] += 1
            if name == "memory":
                stamps.update(m[1].encode())
                yield line if keep_event else f"{m[1]} {m[5]}\n"
    check(events["memory"], "no_memory_events")
    if keep_event:
        metadata.update(spe_events=dict(events), memory_clock_sha256=stamps.hexdigest())
    else:
        check(metadata["memory_clock_sha256"] == stamps.hexdigest()
              and events["memory"] == metadata["spe_events"]["memory"], "spe_memory_timestamps_disagree")


def spe_by_phase(path, phases, begin, end, metadata=None):
    """Decode Linux perf_event.h PERF_MEM_* shifts without relying on localized descriptions."""
    counts = defaultdict(Counter)
    with path.open(errors="replace") as src:
        for line in src if metadata is None else spe_memory(src, begin, end, metadata):
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            m = re.match(r"^\s*(\d+)\.(\d{9}):\s+(?:0[xX])?([0-9a-fA-F]{1,16})\b", line)
            check(m, "malformed_spe_data_source")
            t = int(m[1]) * 10**9 + int(m[2])
            val = int(m[3], 16)
            if begin <= t < end and val & 6:
                group = counts[phases.at(t)]
                group["loads" if val & 2 else "stores"] += 1
                for name, shift in (("level", 5), ("tlb", 26)):
                    group[
                        name + {0: "_unknown", 2: "_hit", 4: "_miss", 6: "_ambiguous"}[(val >> shift) & 6]
                    ] += 1
                group["cpu_remote"] += (val >> 37) & 1
    check(
        any(
            m[k]
            for name, m in counts.items()
            if name != "outside"
            for k in ("level_hit", "level_miss", "tlb_hit", "tlb_miss")
        ),
        "missing_active_spe_source",
    )
    return dict(counts)


def decode(a, private, detail, phases):
    from bw24_topdown import by_phase, footprint

    max_mib = int(os.environ.get("BW27_PERF_MAX_MIB", "0"))
    check(max_mib >= 0, "negative_decode_limit")
    if max_mib:
        check((private / "perf.data").stat().st_size <= max_mib * 1024**2, "perf_record_exceeds_decode_budget")
    begin, end = detail["begin_ns"], detail["end_ns"]
    data = str(private / "perf.data")
    target = ["--tid", str(a.tid)] if a.tid else ["--pid", str(a.pid)]
    path, proof = script(private, data, target)
    if max_mib:
        check(path.stat().st_size <= max_mib * 1024**2, "perf_script_exceeds_decode_budget")
    metadata = dict(target_filter=target[0], perf_options=detail.get("perf_options"))
    if a.kind == "spe":
        with path.open(errors="replace") as src, (private / "memory_script").open("x") as dst:
            dst.writelines(spe_memory(src, begin, end, metadata, keep_event=True))
        path = private / "memory_script"
    samples, best = sysdiag.samples(path, begin, end)
    samples.update(metadata)
    with path.open(errors="replace") as f:
        hot = by_phase(f, phases, begin, end)
    samples.update(
        loss_check=proof,
        lost_samples=0,
        phases=hot["phases"],
        begin_ns=begin,
        end_ns=end,
        symbol_coverage=1 - samples["unresolved"] / sum(samples["events"].values()),
    )
    if a.kind == "spe":
        for name, field in (("sources", "data_src"), ("addresses", "addr")):
            try:
                source = invoke(
                    private, name, ["perf", "script", *target, "-G", "--ns", "-i", data, "-F", "time,event," + field], 90
                )
                with (private / (name + ".err")).open(errors="replace") as errors:
                    check_loss(errors)
                if name == "sources":
                    samples["memory"] = spe_by_phase(source, phases, begin, end, metadata)
                else:
                    with source.open(errors="replace") as f:
                        samples["footprint"] = footprint(
                            spe_memory(f, begin, end, metadata), phases, begin, end,
                            a.line_bytes, os.sysconf("SC_PAGESIZE")
                        )
            except FAILURES as exc:
                samples[name + "_gap"] = failure(exc)
    else:
        samples["annotated"] = sysdiag.clean_label(best)
        try:
            samples["opcodes"] = sysdiag.disassemble(private, path, best)
        except FAILURES as exc:
            samples["opcode_gap"] = failure(exc)
            try:
                file = invoke(
                    private, "annotate", ["perf", "annotate", "--stdio", "-i", data, "-s", best], 60
                )
                ops = []
                with file.open(errors="replace") as stream:
                    for line in stream:
                        m = re.match(
                            r"\s*(\d+\.\d+)\s*:\s*[a-fA-F0-9]+:\s*(?:[a-fA-F0-9]{2,8}\s+)*([a-z][a-z0-9._]+)\b",
                            line,
                        )
                        if m and float(m[1]) > 0:
                            ops.append({"sample_pct": float(m[1]), "mnemonic": m[2]})
                check(ops, "empty_annotation")
                samples["annotate"] = sorted(ops, key=lambda x: -x["sample_pct"])[:12]
            except FAILURES as exc:
                samples["annotate_gap"] = failure(exc)
    return samples


def verify(kind, detail, seconds):
    if kind == "bpf":
        if "begin_ns" in detail or "end_ns" in detail:
            check(detail["end_ns"] - detail["begin_ns"] == detail["span_ns"], "inconsistent_bpf_clock")
        check(
            detail["span_ns"] >= min(0.5, seconds / 2) * 1e9 and sum(detail["syscalls"].values()),
            "short_or_idle_bpf_window",
        )
        check(not detail["entries"] or detail["completed"], "no_complete_futex_calls")
    elif kind == "sched" and detail.get("source") == "perf_sched":
        sysdiag.verify_detail("sched", detail)
    elif kind in ("ftrace", "sched"):
        sysdiag.verify_detail("ftrace", detail)
        check(detail["clock"] == "mono" and detail["threads"][0]["offcpu"]["n"], "no_paired_switch")
        check(detail["begin_ns"] + seconds * 0.95e9 <= detail["end_ns"], "short_scheduler_trace")
    elif kind in ("cpu", "cache", "spe"):
        n = sum(detail["events"].values())
        assigned = sum(x["samples"] for label, x in detail["phases"].items() if label != "outside")
        check(
            detail["loss_check"] in ("script_show_lost_events", "perf_report")
            and not detail["lost_samples"]
            and not detail["malformed"]
            and detail["instructions"]
            and detail["functions"]
            and sum(x["samples"] for x in detail["phases"].values()) == n,
            "incomplete_samples",
        )
        check(
            n >= 100
            and assigned >= 20
            and sum(
                x["samples"] - x["unresolved"] for label, x in detail["phases"].items() if label != "outside"
            )
            >= 20,
            "insufficient_resolved_samples",
        )
        if kind == "spe":
            check(
                detail.get("memory")
                and any(
                    k != "outside" and d["samples"] > 0
                    for k, d in detail.get("footprint", {}).get("phases", {}).items()
                ),
                "missing_spe_source_or_address",
            )
    elif kind in ("stall", "tlb"):
        c = detail["counters"]
        check(
            len(c) == 4
            and c["cycles"]["value"] > 0
            and c["instructions"]["value"] > 0
            and all(95 <= x["running_pct"] <= 100 for x in c.values()),
            "incomplete_stall_counters",
        )
    else:
        sysdiag.verify_detail(kind, detail)
    if kind == "ummu":
        check(all(x["run_ns"] >= seconds * 0.9e9 for x in detail["counters"].values()), "short_ummu_counter")
