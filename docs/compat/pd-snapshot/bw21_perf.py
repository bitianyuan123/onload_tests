"""Linux perf stat around only the warmed ResidentSource.split loop, one calling thread."""

import argparse
import csv
import os
import select
import signal
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter_ns as now

from hisparse_onload import cpu_plan

from bw21_routes import case, compare

EVENTS = (
    "cycles:u",
    "instructions:u",
    "cache-references:u",
    "cache-misses:u",
    "branches:u",
    "branch-misses:u",
    "context-switches",
    "cpu-migrations",
    "page-faults",
)


def gate(control, ack, command):
    os.write(control, command + b"\n")
    if not select.select([ack], [], [], 10)[0] or os.read(ack, 64).strip(b"\x00\n\r ") != b"ack":
        raise RuntimeError("perf control failed")


def measure(path, layer, pairs, slots, reference, iterations):
    for _ in range(8):
        compare(reference, layer.split(pairs, slots))
    read, control = os.pipe()
    ack, write = os.pipe()
    args = [
        "perf",
        "stat",
        "-D",
        "-1",
        "--control",
        f"fd:{read},{write}",
        "-t",
        str(os.getpid()),
        "-x",
        ";",
        "-o",
        str(path),
        "-e",
        ",".join(EVENTS),
    ]
    with subprocess.Popen(args, pass_fds=(read, write), env=dict(os.environ, LC_ALL="C")) as proc:
        os.close(read)
        os.close(write)
        try:
            gate(control, ack, b"enable")
            start = now()
            for _ in range(iterations):
                result = layer.split(pairs, slots)
            elapsed = now() - start
            gate(control, ack, b"disable")
            proc.send_signal(signal.SIGINT)
            if proc.wait(timeout=10) not in (0, -signal.SIGINT, 130):
                raise RuntimeError("perf stat error")
        finally:
            os.close(control)
            os.close(ack)
            if proc.poll() is None:
                proc.terminate()
    compare(reference, result)
    values = {}
    for line in path.read_text().splitlines():
        fields = line.split(";")
        if len(fields) < 5 or fields[2] not in EVENTS:
            continue
        if float(fields[4]) < 95:
            raise ValueError(f"excessive PMU multiplexing: {line}")
        values[fields[2]] = int(fields[0])
    if values.keys() != set(EVENTS) or not values["instructions:u"] or not values["cycles:u"]:
        raise ValueError("missing perf counters")
    return dict(elapsed_ns=elapsed, **values)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--iterations", type=int, default=256)
    args = p.parse_args()
    lib = cpu_plan.library()
    if lib is None or not 32 <= args.iterations <= 4096 or len(os.sched_getaffinity(0)) != 1:
        p.error("pin one CPU, use 32..4096 iterations and enable native plans")
    rows = []
    with TemporaryDirectory() as tmp:
        for batch, miss in ((64, 64), (256, 256)):
            layer, pairs, slots = case(batch, miss, 50, 2027)
            layer.cpu_plan = None
            reference = layer.split(pairs, slots)
            for leg in ("a1", "b1", "b2", "a2"):
                layer.cpu_plan = lib if leg.startswith("b") else None
                stat = measure(Path(tmp) / f"{batch}-{leg}", layer, pairs, slots, reference, args.iterations)
                rows.append(
                    dict(
                        batch=batch,
                        miss=miss,
                        local_pct=50,
                        seed=2027,
                        leg=leg,
                        iterations=args.iterations,
                        **stat,
                    )
                )
    with args.out.open("x") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
