"""Attribute individual SHM indexed-read waves to scheduler states in a private tracefs instance."""

import argparse
import csv
import json
import os
import re
import signal
import sys
from bisect import bisect_right
from collections import Counter, defaultdict
from contextlib import contextmanager
from hashlib import sha256
from math import ceil
from pathlib import Path
from time import get_clock_info
from uuid import uuid4

import bw17_trace as ts
from bw17_trace import require


def fields(lines, threads):
    """Record both sides of switches. All times use the workload's CLOCK_MONOTONIC."""
    entries = 0
    previous = 0
    expected = None
    for line in lines:
        if line.startswith("#") or not line.strip():
            h = ts.HEADER.match(line)
            if h:
                require(expected is None and int(h[1]) == int(h[2]), "trace wrapped or duplicate header")
                expected = int(h[1])
            continue
        match = ts.LINE.match(line)
        require(match and match[5] in ts.SCHED, "unrecognized trace event")
        stamp = int(match[3]) * 10**9 + int(match[4].ljust(9, "0"))
        require(stamp >= previous, "clock regression")
        previous = stamp
        entries += 1
        attrs = dict(re.findall(r"(?:^|\s)(\w+)=(\S+)", match[6]))
        if match[5] == "sched_switch":
            before, after = int(attrs["prev_pid"]), int(attrs["next_pid"])
            require(before != after and (before in threads or after in threads), "unfiltered switch")
            if before in threads:
                target = threads.get(after, "other")
                yield (stamp, threads[before], "out", attrs["prev_state"] + "@" + target)
            if after in threads:
                yield (stamp, threads[after], "in", None)
        else:
            tid = int(attrs["pid"])
            require(tid in threads, "unfiltered task")
            yield (stamp, threads[tid], "wake" if match[5] == "sched_wakeup" else "migrate", None)
    require(entries == expected, "incomplete trace")


def collect(threads, body, kib):
    tids = tuple(threads)
    before = ts.identity(tids)
    path = ts.ROOT / ("bw29-" + uuid4().hex)
    path.mkdir()
    try:
        control = path / "tracing_on"
        control.write_text("0")
        require((path / "current_tracer").read_text().strip() == "nop", "unexpected tracer")
        (path / "trace_clock").write_text("mono")
        require("[mono]" in (path / "trace_clock").read_text(), "tracefs lacks mono clock")
        stats = list((path / "per_cpu").glob("cpu*/stats"))
        budget = ts.buffer_kib(len(stats), kib)
        (path / "buffer_size_kb").write_text(str(budget))
        for event, expr in ts.filters(tids, False).items():
            child = path / "events" / event
            (child / "filter").write_text(expr)
            (child / "enable").write_text("1")
            require((child / "enable").read_text().strip() == "1", "enable failed")
        (path / "trace").write_text("")
        control.write_text("1")
        try:
            samples = body()
        finally:
            control.write_text("0")
        require(ts.identity(tids) == before, "thread replaced")
        for stat in stats:
            ts.check_stats(stat.read_text())
        with (path / "trace").open(errors="replace") as fp:
            events = list(fields(fp, threads))
        require(
            events and events[0][0] <= samples[0][0][0] and events[-1][0] >= samples[-1][0][3],
            "schedule did not bracket measured waves",
        )
        return events, samples, {"buffer_kib_per_cpu": budget, "lost": 0, "task_events": len(events)}
    finally:
        path.rmdir()


def intervals(events, stop):
    pending = {}
    for t, who, kind, state in events:
        if kind == "out":
            require(who not in pending, "duplicate switch-out")
            state, _, target = state.partition("@")
            reason = "preempt" if state == "R+" else "runnable" if state.startswith("R") else "blocked"
            if who == "caller" and target.startswith("reader") and reason != "blocked":
                reason += "_to_reader"
            pending[who] = t, reason
        elif kind == "wake":
            start, reason = pending.get(who, (t, None))
            if reason == "blocked":
                yield start, t, who, "blocked"
                pending[who] = t, "wake_run"
            else:
                # try_to_wake_up can win before the target deschedules.
                yield t, t, who, "unpaired_wake"
        elif kind == "in" and who in pending:
            start, reason = pending.pop(who)
            yield start, t, who, "unclassified" if reason == "blocked" else reason
    for who, (start, reason) in pending.items():
        if start < stop:
            yield start, stop, who, reason


def union(blocks):
    total = last = 0
    for a, b in sorted(blocks):
        total += max(0, b - max(a, last))
        last = max(last, b)
    return total


def attribute(events, samples):
    spans, rows = [], []
    for i, ((a, b, c, d), wave) in enumerate(samples):
        require(
            a < b <= c < d
            and wave["ns"] == b - a
            and wave["release_ns"] == d - c
            and (not spans or a >= spans[-1][1]),
            "invalid or mismatched wave",
        )
        spans.extend(((a, b, i, "read"), (c, d, i, "release")))
        start, end = min(x[0] for x in wave["jobs"]), max(x[1] for x in wave["jobs"])
        require(0 <= start < end <= b - a, "reader outside wave")
        rows.append(
            Counter(
                wave=i,
                total_ns=b - a + d - c,
                read_ns=b - a,
                release_ns=d - c,
                read_cpu_ns=wave["cpu_ns"],
                release_cpu_ns=wave["release_cpu_ns"],
                until_first_reader_ns=start,
                reader_span_ns=end - start,
                after_last_reader_ns=b - a - end,
                concurrent_jobs=wave["peak"],
            )
        )
    starts = [s[0] for s in spans]
    for t, who, kind, state in events:
        j = bisect_right(starts, t) - 1
        if j >= 0 and spans[j][0] <= t < spans[j][1]:
            _, _, i, phase = spans[j]
            rows[i][f"{phase}_{who}_{kind}"] += 1
            if state and state.partition("@")[0] == "R+":
                rows[i][f"{phase}_{who}_preemptions"] += 1
    stalled, queued = defaultdict(list), defaultdict(list)
    for left, right, who, reason in intervals(events, spans[-1][1]):
        j = max(0, bisect_right(starts, left) - 1)
        if reason == "unpaired_wake":
            first, last, i, phase = spans[j]
            if first <= left < last:
                rows[i][f"{phase}_{who}_wake_without_block"] += 1
            continue
        while j < len(spans) and spans[j][0] < right:
            first, last, i, phase = spans[j]
            j += 1
            a, b = max(left, first), min(right, last)
            if b <= a:
                continue
            rows[i][f"{phase}_{who}_{reason}_ns"] += b - a
            if reason.endswith("_to_reader"):
                rows[i][f"{phase}_{who}_{reason.removesuffix('_to_reader')}_ns"] += b - a
            if who == "caller" and reason == "blocked":
                stalled[i, phase].append((a, b))
            if who != "caller" and reason in ("wake_run", "preempt", "runnable"):
                queued[i, phase].append((a, b))
    for i, row in enumerate(rows):
        for phase in ("read", "release"):
            waits = queued[i, phase]
            row[phase + "_readers_runnable_union_ns"] = union(waits)
            row[phase + "_caller_blocked_reader_runnable_ns"] = union(
                (max(a, c), min(b, d))
                for a, b in waits
                for c, d in stalled[i, phase]
                if max(a, c) < min(b, d)
            )
    return rows


def report(rows, names):
    n = len(rows)
    require(n >= 128, "need at least 128 waves")
    ranked = sorted(rows, key=lambda r: r["total_ns"])
    p99 = ranked[ceil(0.99 * n) - 1]["total_ns"]
    sets = {
        "all": rows,
        "middle": ranked[n // 4 : 3 * n // 4],
        "tail": [r for r in ranked if r["total_ns"] >= p99],
    }
    keys = set().union(*rows) - {"wave"}
    for phase in ("read", "release"):
        keys.update(f"{phase}_caller_{kind}_to_reader_ns" for kind in ("preempt", "runnable"))
        for who in names:
            keys.update(
                f"{phase}_{who}_{key}"
                for key in (
                    "migrate",
                    "out",
                    "in",
                    "wake",
                    "wake_without_block",
                    "preemptions",
                    "preempt_ns",
                    "blocked_ns",
                    "wake_run_ns",
                    "runnable_ns",
                    "unclassified_ns",
                )
            )
    return {
        "p50_ns": ranked[(n - 1) // 2]["total_ns"],
        "p99_ns": p99,
        "max_ns": ranked[-1]["total_ns"],
        "tail_ids": [r["wave"] for r in sets["tail"]],
        "read_caller_runnable_gt50us": sum(r["read_caller_runnable_ns"] > 50000 for r in rows),
        "read_caller_runnable_to_reader_gt50us": sum(
            r["read_caller_runnable_to_reader_ns"] > 50000 for r in rows
        ),
        "mean_per_wave": {
            group: dict(
                count=len(values), **{k: sum(r[k] for r in values) / len(values) for k in sorted(keys)}
            )
            for group, values in sets.items()
        },
    }


@contextmanager
def pin(cpu):
    initial = os.sched_getaffinity(0)
    if cpu is not None:
        require(cpu in initial, "caller outside allowed set")
        os.sched_setaffinity(0, {cpu})
    try:
        yield
    finally:
        if cpu is not None:
            os.sched_setaffinity(0, initial)


def replay(args):
    import bw20_linear as sdk
    import bw21_shm as shm

    sys.path.insert(0, str(args.binding.resolve()))
    import rows_memory

    require(
        get_clock_info("perf_counter").implementation == get_clock_info("monotonic").implementation,
        "release and READ clock mismatch",
    )
    for name in (
        "COMPACT_CHUNKS",
        "BATCH_SCOPE",
        "SHARED_SNAPSHOT",
        "DENSE_PLAN",
        "COMPACT_PLAN",
        "PHYSICAL_INDEX",
        "LINEAR_PLAN",
        "FAST_ROWS",
        "SPARSE_TAIL",
        "OWNER_RETIRE",
        "PAIR_SNAPSHOT",
        "FUSED_ACQUIRE",
    ):
        os.environ["DS_NATIVE_READ_" + name] = "1"
    workers = args.workers
    require(args.batch >= workers and 0 <= args.seed < 2**32, "need a whole-page chunk and uint32 seed")
    os.environ.update(
        DS_NATIVE_READ_ASYNC_THREADS=str(workers),
        DS_NATIVE_READ_CONCURRENCY=str(workers),
        DS_NATIVE_READ_LANE_STATS="0",
        BW25_REFILL="0",
        DS_NATIVE_READ_LANE_NOTIFY=args.arm[0],
        DS_NATIVE_READ_LANE_TICKET=args.arm[1],
    )
    shape = sdk.Shape(args.batch, 16384, args.seed, args.turns, args.batch * 64 // workers)
    geometry = shm.Shape(args.batch, 64, 16384, shape.chunk, args.seed, "linear")
    inputs = [sdk.window(shape, i) for i in range(args.turns)]
    with shm.admitted(args.ds.resolve(), rows_memory, geometry, slots=workers) as (store, table, _):

        def one(i):
            timeline = []
            data = sdk.sample(store, table, shape, *inputs[i], None, workers, True, timeline=timeline)
            counters = data["sdk"]
            require(
                counters["read_index_async_retired"]
                == counters["read_index_async_owner"]
                == counters["read_index_async_calls"]
                == workers
                and not store.window_used,
                "unconfirmed read or release",
            )
            return timeline[0], data["waves"][0]

        for i in range(16):
            one(i)

        def body():
            for i in range(4):
                one(i)
            samples = [one(i) for i in range(args.turns)]
            for i in range(4):
                one(i)
            return samples

        readers = sorted(
            int(p.name)
            for p in Path("/proc/self/task").iterdir()
            if (p / "comm").read_text().strip() == "ds-row-reader"
        )
        require(len(readers) == workers, "reader count mismatch")
        threads = {os.getpid(): "caller", **{tid: f"reader{i}" for i, tid in enumerate(readers)}}
        with pin(args.caller_cpu):
            placement = {name: sorted(os.sched_getaffinity(tid)) for tid, name in threads.items()}
            nice = {name: os.getpriority(os.PRIO_PROCESS, tid) for tid, name in threads.items()}
            events, samples, stats = collect(threads, body, args.buffer)
    rows = attribute(events, samples)
    return rows, dict(
        arm=args.arm,
        batch=args.batch,
        workers=workers,
        turns=args.turns,
        seed=args.seed,
        allowed=placement,
        nice=nice,
        binding_sha256=sha256(Path(rows_memory.__file__).read_bytes()).hexdigest(),
        capture=stats,
        **report(rows, threads.values()),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("binding", type=Path)
    parser.add_argument("--arm", choices=("00", "10", "11", "01"), required=True)
    parser.add_argument("--turns", type=int, choices=(128, 256, 512, 1024), default=1024)
    parser.add_argument("--batch", type=int, choices=(4, 16, 64), default=16)
    parser.add_argument("--workers", type=int, choices=(2, 4, 8), default=2)
    parser.add_argument("--seed", type=int, default=2027)
    parser.add_argument("--caller-cpu", type=int)
    parser.add_argument("--buffer", type=int, default=4096)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    signal.signal(signal.SIGTERM, ts.interrupted)
    args.out.mkdir(mode=0o700)
    rows, report_data = replay(args)
    with (args.out / "waves.csv").open("x") as fp:
        writer = csv.DictWriter(
            fp, fieldnames=["wave", *sorted(report_data["mean_per_wave"]["all"].keys() - {"count"})]
        )
        writer.writeheader()
        writer.writerows({k: r[k] for k in writer.fieldnames} for r in rows)
    report_data["waves_sha256"] = sha256((args.out / "waves.csv").read_bytes()).hexdigest()
    with (args.out / "summary.json").open("x") as fp:
        json.dump(report_data, fp, indent=2, allow_nan=False)


if __name__ == "__main__":
    main()
