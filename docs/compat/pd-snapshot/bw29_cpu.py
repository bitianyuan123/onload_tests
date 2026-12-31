"""Reproduce BW28 with explicit caller placement and optional, separately scoped perf."""

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
from hashlib import sha256
import select
import signal
from statistics import mean, median
import subprocess
import sys
from time import monotonic_ns, process_time_ns, thread_time_ns

import bw20_linear as sdk
import bw21_shm as shm
from probe_pd import require
from bw29_placement import placed

EVENTS = (
    "cycles,instructions,cache-references,cache-misses,task-clock,context-switches,cpu-migrations,page-faults",
    "cycles,instructions,dTLB-loads,dTLB-load-misses,branches,branch-misses,task-clock",
)
TIMERS = (
    "async_wait",
    "async_submit",
    "result",
    "async_free",
    "async_unpin",
    "native",
    "plan",
    "copy",
    "select",
    "snapshot",
    "lock_wait",
    "dedup",
    "build",
    "sort",
    "merge",
    "reserve",
    "async_reap",
)
FIELDS = (
    "wall",
    "read",
    "release",
    "start",
    "service",
    "collect",
    "worker_cpu",
    "process",
    "release_cpu",
    "last_gap",
    "overlap",
    "verify",
    *TIMERS,
)


def phase(sample, owner=1, stats=True):
    (wave,) = sample["waves"]
    jobs = wave["jobs"]
    first = min(a for a, b in jobs)
    last = max(b for a, b in jobs)
    require(all(0 <= a < b <= wave["ns"] for a, b in jobs), "invalid reader clock")
    profile = sample["sdk"]
    require(
        len(jobs) == len(sample["calls"]) and all(c["cpu_ns"] > 0 for c in sample["calls"]), "missing jobs"
    )
    if stats:
        require(
            profile["read_index_async_calls"] == profile["read_index_async_retired"] == len(jobs)
            and profile.get("read_index_async_owner", 0) == len(jobs) * owner,
            "unbalanced tickets",
        )
    else:
        require(not profile, "unexpected counters")
    work = sum(c["cpu_ns"] for c in sample["calls"])
    return (
        wave["ns"] + wave["release_ns"],
        wave["ns"],
        wave["release_ns"],
        first,
        last - first,
        wave["ns"] - last,
        work,
        wave["cpu_ns"] + wave["release_cpu_ns"],
        wave["release_cpu_ns"],
        max(a for a, b in jobs) - first,
        max(0, min(b for a, b in jobs) - max(a for a, b in jobs)),
        sum(c["verify_ns"] for c in sample["calls"]),
        *[profile.get("read_index_" + k + "_ns", 0) for k in TIMERS],
    )


def summarize(values):
    rows = sorted(values)
    cut = len(rows) - len(rows) // 100 - 1
    mid = rows[len(rows) // 4 : 3 * len(rows) // 4]
    slow = rows[cut:]

    def breakdown(part):
        return {k: round(mean(x) / 1000, 3) for k, x in zip(FIELDS, zip(*part), strict=True)}

    return dict(
        p50=median(x[0] for x in rows) / 1000,
        p99=rows[cut][0] / 1000,
        n=len(rows),
        slow_count=len(slow),
        mean=breakdown(rows),
        middle=breakdown(mid),
        slow=breakdown(slow),
    )


@contextmanager
def observe(args, ids):
    if args.probe == "none":
        yield
        return
    folder = args.out
    folder.mkdir(mode=0o700)
    (folder / "roles.private").write_text(json.dumps(ids))
    rx, tx = os.pipe()
    ack, respond = os.pipe()
    command = ["perf"]
    if args.probe.startswith("stat"):
        command += [
            "stat",
            "-x",
            ";",
            "--no-big-num",
            "--per-thread",
            "-e",
            EVENTS[int(args.probe[-1])],
            "-o",
            str(folder / "counts.private"),
        ]
    else:
        command += [
            "record",
            "-e",
            args.probe + ":u",
            "-F",
            "1201",
            "-m",
            "128",
            "-o",
            str(folder / "perf.data"),
        ]
    command += ["-t", ",".join(map(str, ids)), "-D", "-1", "--control", f"fd:{rx},{respond}"]
    if args.observer is not None:
        command = ["taskset", "-c", str(args.observer)] + command

    def send(cmd):
        os.write(tx, cmd + b"\n")
        require(
            select.select([ack], [], [], 10)[0] and os.read(ack, 32).rstrip(b"\n\x00") == b"ack",
            "perf ack missing",
        )

    proc = None
    with (folder / "perf.log").open("xb") as log:
        try:
            proc = subprocess.Popen(
                command, stderr=log, stdout=log, pass_fds=(rx, respond), env=dict(os.environ, LC_ALL="C")
            )
            os.close(rx)
            os.close(respond)
            send(b"enable")
            try:
                yield
            finally:
                send(b"disable")
        finally:
            if proc:
                proc.send_signal(signal.SIGINT)
                try:
                    require(proc.wait(timeout=10) in (0, -signal.SIGINT, 130), "perf failed")
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise
            else:
                os.close(rx)
                os.close(respond)
            os.close(tx)
            os.close(ack)


def run(args):
    sys.path.insert(0, str(args.binding.resolve()))
    import rows_memory

    cpus = tuple(map(int, args.readers.split(",")))
    width = len(cpus)
    allowed = os.sched_getaffinity(0)
    require(0 < width <= 8 and len(set(cpus)) == width and set(cpus) <= allowed, "invalid reader CPU mask")
    require(args.caller is None or args.caller in allowed, "caller outside allowed mask")
    require(args.turns >= 128 and args.turns <= 65536 and args.batch * 64 % width == 0, "invalid wave")
    for key in (
        "COMPACT_CHUNKS",
        "BATCH_SCOPE",
        "SHARED_SNAPSHOT",
        "DENSE_PLAN",
        "COMPACT_PLAN",
        "PHYSICAL_INDEX",
        "LINEAR_PLAN",
        "FAST_ROWS",
        "SPARSE_TAIL",
        "PAIR_SNAPSHOT",
        "FUSED_ACQUIRE",
    ):
        os.environ["DS_NATIVE_READ_" + key] = "1"
    shape = sdk.Shape(args.batch, 16384, args.seed, 128, args.batch * 64 // width)
    geom = shm.Shape(shape.batch, 64, shape.context, shape.chunk, shape.seed, "linear")
    inputs = [sdk.window(shape, i) for i in range(args.period)]
    os.environ.update(
        DS_NATIVE_READ_ASYNC_THREADS=str(width),
        DS_NATIVE_READ_CONCURRENCY=str(width),
        DS_NATIVE_READ_ASYNC_CPUS=args.readers,
        DS_NATIVE_READ_LANE_STATS="0",
        BW25_REFILL="0",
        DS_NATIVE_READ_LANE_NOTIFY=args.mode[0],
        DS_NATIVE_READ_LANE_TICKET=args.mode[1],
        DS_NATIVE_READ_OWNER_RETIRE=str(args.owner),
        DS_NATIVE_READ_SHARED_SNAPSHOT=str(args.shared),
        DS_NATIVE_READ_DIRECT_STATS=str(args.direct_stats),
        DS_NATIVE_READ_PLAN_TRACE=str(int(args.trace)),
        DS_NATIVE_READ_SPARSE_MASK=str(args.mask),
        DS_NATIVE_READ_SPAN_VIEW=str(args.view),
        DS_NATIVE_READ_RETIRE_DEPTH="0",
    )
    with shm.admitted(
        args.ds.resolve(), rows_memory, geom, slots=max(2, width), profile=not args.profile_off
    ) as (store, index, raw):

        def one(i, skip):
            return sdk.sample(
                store, index, shape, *inputs[i % len(inputs)], None, width, True, diag_io_only=skip
            )

        for i in range(128):
            phase(one(i, False), args.owner, not args.profile_off)
        with placed(args.caller, cpus, allow_overlap=True) as workers:
            ids = [os.getpid(), *workers]
            for i in range(32):
                one(i, args.io)
            with observe(args, ids):
                start, caller, cpu = monotonic_ns(), thread_time_ns(), process_time_ns()
                data = [phase(one(i, args.io), args.owner, not args.profile_off) for i in range(args.turns)]
                done = monotonic_ns()
                total = (done - start, thread_time_ns() - caller, process_time_ns() - cpu)
        for i in range(16):
            phase(one(i, False), args.owner, not args.profile_off)
        require(not store.window_used, "retained windows")
    if args.trace:
        require(all(row[FIELDS.index("build")] > 0 for row in data), "missing native phase trace")
    return dict(
        binding_sha256=sha256(Path(rows_memory.__file__).read_bytes()).hexdigest(),
        mode=args.mode,
        io=args.io,
        view=args.view,
        owner=args.owner,
        mask=args.mask,
        stats=not args.profile_off,
        batch=args.batch,
        seed=args.seed,
        probe=args.probe,
        period=args.period,
        trace=args.trace,
        direct_stats=args.direct_stats,
        shared=args.shared,
        readers=cpus,
        caller=args.caller,
        **summarize(data),
        replay_us=[x / args.turns / 1000 for x in total],
        config={
            k: v
            for k, v in os.environ.items()
            if k.removeprefix("DS_NATIVE_READ_")
            in set(sdk.POLICY)
            | {
                "OWNER_RETIRE",
                "SPARSE_MASK",
                "DIRECT_STATS",
                "WIDE_ORDINALS",
                "BIND_OVERFLOW",
                "INSTALL_SLICES",
                "PARENT_SLOTS",
                "WIDE_DIRECTORY",
                "SPARSE_TAIL",
                "PAIR_SNAPSHOT",
                "FUSED_ACQUIRE",
                "LANE_STATS",
                "LANE_NOTIFY",
                "LANE_TICKET",
                "RETIRE_DEPTH",
                "LANE_SPIN_US",
            }
            and k.startswith("DS_NATIVE_READ_")
            and v.isdecimal()
        },
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("ds", type=Path)
    p.add_argument("binding", type=Path)
    p.add_argument("--mode", choices=("00", "01", "10", "11"), default="00")
    p.add_argument("--readers", required=True)
    p.add_argument("--caller", type=int)
    p.add_argument("--turns", type=int, default=1024)
    p.add_argument("--batch", type=int, choices=(4, 8, 16, 32, 64), default=16)
    p.add_argument("--seed", type=int, default=2027)
    p.add_argument("--view", type=int, choices=(0, 1), default=0)
    p.add_argument("--period", type=int, choices=(1, 4, 16, 128), default=128)
    p.add_argument("--trace", action="store_true")
    p.add_argument("--direct-stats", type=int, choices=(0, 1), default=0)
    p.add_argument("--shared", type=int, choices=(0, 1), default=1)
    p.add_argument("--owner", type=int, choices=(0, 1), default=1)
    p.add_argument("--mask", type=int, choices=(0, 1), default=0)
    p.add_argument("--profile-off", action="store_true")
    p.add_argument("--io", action="store_true")
    p.add_argument("--probe", choices=("none", "stat0", "stat1", "cycles", "cache-misses"), default="none")
    p.add_argument("--out", type=Path)
    p.add_argument("--observer", type=int)
    args = p.parse_args()
    if args.profile_off and (args.direct_stats or args.trace):
        p.error("diagnostic counters require the SDK profile")
    if args.probe != "none" and not args.out:
        p.error("perf needs a new --out directory")
    print(json.dumps(run(args), allow_nan=False))


if __name__ == "__main__":
    main()
