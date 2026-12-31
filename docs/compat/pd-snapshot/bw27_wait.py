"""Associate completed long futex waits of a single caller with real workload phases."""

from collections import Counter
import os
from pathlib import Path
import re
import bw23_system as sysdiag
from bw23_system import check


def capture(a, folder, focus):
    minimum = int(os.getenv("BW27_WAIT_US", "100"))
    check(10 <= minimum <= 1_000_000, "invalid_wait_threshold")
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
        str(focus[0]),
        str(minimum * 1000),
    ]
    path = sysdiag.invoke(folder, "waitstack", cmd, a.seconds + 7, (0, 124))
    errors = (folder / "waitstack.err").read_text()
    check(
        not re.search("lost [1-9]|error:|map update failed|WARNING: Can't", errors, re.I), "lost_wait_events"
    )
    check(path.stat().st_size < 64 << 20, "wait_output_excessive")
    first, last, entries, returned, rows = parse(path.read_text(errors="replace"))
    return dict(
        begin_ns=first, end_ns=last, entered=entries, returned=returned, threshold_us=minimum, slow=len(rows)
    )


def parse(raw):
    start = re.findall(r"^BEGIN (\d+)$", raw, re.M)
    end = re.findall(r"^END (\d+) (\d+) (\d+) (\d+)$", raw, re.M)
    check(len(start) == len(end) == 1, "missing_wait_header")
    first = int(start[0])
    last, entries, returned, n = map(int, end[0])
    rows = []
    for line in re.finditer(r"^WAIT ([\d -]+)\n(.*?)^DONE$", raw, re.M | re.S):
        a, b, off, ready, rc, address, waker = map(int, line[1].split())
        check(first <= a < b <= last and 0 <= ready <= off <= b - a, "invalid_wait_clock")
        frames = []
        for entry in line[2].splitlines():
            symbol = re.sub(r"^0x[0-9a-fA-F]+\s+", "", entry.strip()).split("+0x")[0]
            if re.search("[a-zA-Z_]", symbol) and not symbol.startswith(("[unknown]", "0x", "Unknown")):
                frames.append(sysdiag.clean_label(symbol))
        rows.append((a, b, off, ready, rc, address, waker, frames[:12]))
    rows.sort()
    check(
        first < last
        and 0 <= n == len(rows) <= returned <= entries
        and all(x[1] <= y[0] for x, y in zip(rows, rows[1:])),
        "lost_or_overlapping_waits",
    )
    return first, last, entries, returned, rows


def attribute(path, phases, begin, end, writers):
    first, last, _, _, rows = parse(path.read_text(errors="replace"))
    check(first == begin and begin < end <= last, "incorrect_wait_span")
    addresses, actors, events, totals = {}, {}, [], Counter()
    for a, b, off, ready, rc, addr, waker, stack in rows:
        if not (begin <= a < b <= end):
            continue
        label = phases.at(a)
        actor = "unknown" if not waker else ("writer" if waker in writers else "other")
        events.append(
            dict(
                phase=label,
                finish_phase=phases.at(b - 1),
                return_code=rc,
                wait_key=addresses.setdefault(addr, len(addresses)),
                last_waker=actor,
                waker_index=actors.setdefault(waker, len(actors)) if waker else None,
                us=(b - a) / 1e3,
                offcpu_us=off / 1e3,
                waking_to_run_us=ready / 1e3,
                stack=stack,
                offset_us=(a - begin) / 1e3,
            )
        )
        totals[label] += b - a
    return dict(
        completed_in_window=len(events),
        resolved=sum(bool(x["stack"]) for x in events),
        caller_resolved=sum(
            any(not name.startswith(("syscall", "__futex", "[redacted]")) for name in x["stack"])
            for x in events
        ),
        thresholded_ns_by_entry_phase=dict(totals),
        longest=sorted(events, key=lambda e: -e["us"])[:32],
    )


def verify(row):
    check(
        row["begin_ns"] < row["end_ns"]
        and 0 <= row["completed_in_window"] <= row["slow"] <= row["returned"] <= row["entered"]
        and row["entered"] > 0,
        "missing_wait_coverage",
    )
