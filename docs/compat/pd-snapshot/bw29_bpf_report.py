"""Check the BW29 BPF ledger and anonymize the per-thread counters."""

import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path
import re

from probe_pd import require

SITES = {
    1: "submit_read",
    2: "submit_release",
    3: "result_read",
    4: "retire",
    5: "result_release",
    6: "reader_read",
    7: "reader_release",
    8: "outside_job_other_thread",
    9: "other_caller",
}


def parse(text):
    values = defaultdict(dict)
    require(
        not re.search(r"WARNING:|ERROR:|lost [1-9]|dropped [1-9]", text, re.I), "probe error or lost data"
    )
    for line in text.splitlines():
        if not line.startswith("@"):
            continue
        m = re.fullmatch(r"@(\w+)(?:\[([0-9, -]+)\])?: (\d+)", line)
        require(m, "unexpected probe line")
        name, labels, value = m.groups()
        key = tuple(map(int, labels.split(","))) if labels else ()
        require(key not in values[name], "duplicate map entry")
        values[name][key] = int(value)
    require(
        values["phase"].get(()) == 2 and 0 < values["start"].get((), 0) < values["stop"].get((), 0),
        "bad marker",
    )
    require(
        values["wall"].keys() == values["away"].keys() == values["completed"].keys()
        and values["switched"].keys() <= values["completed"].keys(),
        "partial call timings",
    )
    return values


def thread_roles(values, waves):
    calls, returns = values["calls"], values["returns"]
    callers = [tid for tid, site in calls if site == 1]
    readers = sorted(tid for tid, site in calls if site == 6)
    require(
        len(callers) == 1 and len(readers) == 2 and not set(callers) & set(readers),
        "need one caller and two readers",
    )
    roles = {callers[0]: "caller", readers[0]: "reader_0", readers[1]: "reader_1"}
    expected = {(callers[0], k): 2 * waves for k in range(1, 6)}
    expected.update({(tid, k): waves for tid in readers for k in (6, 7)})
    require(calls == expected and returns.keys() <= calls.keys(), "uprobe did not cover every submission")
    for key, n in calls.items():
        require(0 <= n - returns.get(key, 0) <= int(key[1] == 7), "missing return")
    return roles


def audit(text, waves, code):
    ledger = re.findall(r"^LEDGER (\d+) (\d+) (\d+)$", text, re.M)
    require(len(ledger) == 1 and int(ledger[0][0]) == waves, "missing child completion")
    values = parse(text)
    roles = thread_roles(values, waves)
    counts, costs = Counter(), Counter()
    remaining = Counter(values["entries"])
    require(remaining, "no futex calls")
    rows = []
    for key, n in sorted(values["completed"].items()):
        tid, site, op, result = key
        wait = op & 127 in (0, 9)
        require(n > 0 and (op & 127) in (0, 1, 9, 10), "bad futex op")
        mode, rem = divmod(site, 10)
        require(mode in (0, 1, 2) and rem in SITES, "invalid source")
        label = ("scope", "once", "mutex")[mode]
        wall, off, switched = values["wall"][key], values["away"][key], values["switched"].get(key, 0)
        require(0 <= off <= wall and 0 <= switched <= n, "invalid off-CPU accounting")
        remaining[tid, site, op] -= n
        counts["completed"] += n
        if wait:
            counts["wait"] += n
            counts["eagain"] += n * (result == -11)
            counts["switched_wait"] += switched
        elif result == 0:
            counts["wake_zero"] += n
            if mode == 1 and rem in (6, 7):
                counts["once_zero"] += n
                costs["once_zero"] += wall - off
            if mode == 2 and rem == 8:
                counts["reader_mutex_zero"] += n
                costs["reader_mutex_zero"] += wall - off
        else:
            counts["wake_positive" if result > 0 else "wake_error"] += n
        costs["futex"] += wall - off
        if rem in (3, 5) and wait:
            costs[SITES[rem] + "_off"] += off
            counts[SITES[rem] + "_switched"] += switched
        rows.append(
            dict(
                thread=roles.get(tid, "other"),
                scope=SITES[rem],
                word=label,
                op=op,
                result=result,
                returns=n,
                wall_ns=wall,
                off_ns=off,
                switched=switched,
            )
        )
    pending = [tid for (tid, site, op), n in remaining.items() if n]
    require(
        len(pending) <= 2
        and len(set(pending)) == len(pending)
        and all(
            not n
            or (n == 1 and roles.get(tid, "").startswith("reader_") and site == 8 and op & 127 in (0, 9))
            for (tid, site, op), n in remaining.items()
        ),
        "unexpected censored calls",
    )
    counts["entered"] = sum(values["entries"].values())
    counts["censored"] = len(pending)
    return dict(
        code=code,
        waves=waves,
        ledger_wall_ns=int(ledger[0][1]),
        ledger_process_cpu_ns=int(ledger[0][2]),
        counts=dict(counts),
        per_wave={k: v / waves for k, v in counts.items()},
        ns_per_wave={k: v / waves for k, v in costs.items()},
        rows=rows,
        raw_sha256=hashlib.sha256(text.encode()).hexdigest(),
    )


def read(directory, waves, code, mutex):
    error = (directory / "err.private").read_text()
    require(
        not re.search("lost|dropped|ERROR|map_update_elem|WARNING: (?!Addrspace mismatch)", error, re.I),
        "probe lost data",
    )
    t = audit((directory / "raw.private").read_text(), waves, code)
    t["mutex_probe"] = mutex
    return t


def report(directory, waves, code, mutex):
    t = read(directory, waves, code, mutex)
    with (directory / "attribution.json").open("x") as f:
        json.dump(t, f, allow_nan=False, indent=2)
    print(json.dumps({k: v for k, v in t.items() if k != "rows"}, allow_nan=False))


def collect(folder, output, *, b089_only=False):
    builds = ("B",) if b089_only else ("B", "M")
    groups = [(ds, code, 512, False) for ds in builds for code in ("00", "10", "01", "11")]
    groups.extend(("B", code, 128, True) for code in ("00", "11"))
    results = []
    for ds, code, waves, mutex in groups:
        run = read(folder / f"{'mutex-' if mutex else ''}{ds}-{code}", waves, code, mutex)
        for row in run["rows"]:
            results.append(
                dict(
                    build=ds,
                    code=code,
                    mutex_probe=int(mutex),
                    waves=waves,
                    censored=run["counts"]["censored"],
                    raw_sha256=run["raw_sha256"],
                    **row,
                )
            )
    with output.open("x") as f:
        writer = csv.DictWriter(f, fieldnames=list(results[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(results)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path)
    p.add_argument("output", type=Path)
    p.add_argument("--b089-only", action="store_true")
    a = p.parse_args()
    collect(a.folder, a.output, b089_only=a.b089_only)
