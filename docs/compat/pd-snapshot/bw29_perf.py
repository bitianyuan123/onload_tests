"""Summarize private BW29 perf captures by thread role, without publishing paths or TIDs."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import re
import subprocess

from probe_pd import require


def counters(lines, ids, turns):
    events = defaultdict(dict)
    for line in lines:
        if line.startswith("#") or not line.strip():
            continue
        thread, value, unit, event, _, coverage, *_ = line.strip().split(";")
        tid = int(thread.rsplit("-", 1)[1])
        require(
            tid in ids and tid not in events[event] and float(coverage) >= 95,
            "foreign thread, duplicate or heavily multiplexed counter",
        )
        require(unit in ("", "msec") and float(value) >= 0, "unavailable counter or unsupported unit")
        events[event][tid] = float(value) * (1000 if unit == "msec" else 1)
    require(events and all(set(v) == set(ids) for v in events.values()), "missing per-thread count")
    return {
        role: {
            ("task_us" if event == "task-clock" else event): round(sum(values[i] for i in group) / turns, 4)
            for event, values in events.items()
        }
        for role, group in (("caller", ids[:1]), ("readers", ids[1:]))
    }


def category(dso, sym):
    if "pthread_mutex" in sym or "pthread_cond" in sym or "pthread_once" in sym or "futex" in sym:
        return "synchronization"
    if "libc.so" in dso:
        return "libc-other"
    if "multiarray" in dso or "numpy" in dso:
        return "numpy"
    if "rows_memory" not in dso:
        return "python" if "python" in dso else "other"
    for family, subs in (
        ("sort", ("__introsort", "__unguarded", "insertion_sort", "_heap", "SortPacked", "SortJoinedRows")),
        ("mask", ("MaskedJoined",)),
        ("selector", ("SelectRows", "Selection::Item", "Grid", "native_rows::Select(")),
        ("pin", ("Indexed::Snapshot", "Indexed::Release", "FindLocked", "native_rows::Scope")),
        ("ranges", ("LinearRows", "JoinedMerge", "native_rows::Build", "std::array<long, 3", "Plan::Range")),
        ("mock", ("SharedArena", "ObjectClientImpl::Read")),
        ("tickets", ("ReadLane", "LaneFuture", "future_base", "RowTicket")),
        ("refcount", ("_Sp_counted", "_M_release")),
        ("pybind", ("pybind11",)),
    ):
        if any(term in sym for term in subs):
            return family
    return "binding-other"


def samples(lines, ids):
    buckets = defaultdict(Counter)
    counts = Counter()
    offsets = defaultdict(Counter)
    for line in lines:
        if not line.strip():
            continue
        _, tid, raw, _, text = line.split(None, 4)
        tid = int(tid)
        require(tid in ids and int(raw) >= 0, "foreign or invalid sample")
        role = "caller" if tid == ids[0] else "readers"
        sym, _, obj = text.strip().rpartition(" (")
        dso, _, off = obj.rstrip(")").rpartition("+0x")
        if not dso:
            dso, off = obj, ""
        tag = category(dso, sym)
        buckets[role][tag] += int(raw)
        counts[role] += 1
        if "libc.so" in dso and off and re.fullmatch("[a-f0-9]+", off):
            offsets[role][off] += int(raw)
    require(
        set(counts) == {"caller", "readers"} and all(sum(x.values()) > 0 for x in buckets.values()),
        "missing samples",
    )
    return {
        role: dict(
            samples=counts[role],
            period=sum(x.values()),
            pct={k: round(100 * v / sum(x.values()), 3) for k, v in x.most_common()},
            libc_offsets_pct={
                k: round(100 * v / sum(x.values()), 3) for k, v in offsets[role].most_common(8)
            },
        )
        for role, x in buckets.items()
    }


def report(directory):
    cfg = json.loads(Path(str(directory) + ".json").read_text())
    ids = json.loads((directory / "roles.private").read_text())
    require(len(set(ids)) == len(ids) == 1 + len(cfg["readers"]), "wrong roles")
    if cfg["probe"].startswith("stat"):
        summary = counters((directory / "counts.private").read_text().splitlines(), ids, cfg["n"])
        from bw29_cpu import EVENTS

        expected = set(EVENTS[int(cfg["probe"][-1])].replace("task-clock", "task_us").split(","))
        require(set(summary["caller"]) == expected, "missing perf group")
    else:
        cmd = ["perf", "script", "-i", str(directory / "perf.data"), "-F", "comm,tid,period,ip,sym,dso,dsoff"]
        p = subprocess.run(cmd, capture_output=True, text=True, check=True)
        require("lost" not in p.stderr.lower(), "lost perf events")
        summary = samples(p.stdout.splitlines(), ids)
    fields = (
        "mode",
        "io",
        "batch",
        "view",
        "mask",
        "owner",
        "stats",
        "n",
        "probe",
        "readers",
        "caller",
        "seed",
        "period",
        "shared",
        "direct_stats",
        "trace",
    )
    return dict(conditions={k: cfg.get(k) for k in fields}, summary=summary)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directories", type=Path, nargs="+")
    print(json.dumps([report(d) for d in parser.parse_args().directories], indent=2))
