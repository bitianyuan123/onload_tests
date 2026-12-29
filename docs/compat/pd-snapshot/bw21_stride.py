"""Check the registration stride experiment before comparing its costs."""

import csv
import json
import sys
from dataclasses import asdict
from pathlib import Path
from statistics import median_low

from bw21_shm import WIDTH, Shape, require, summary


def compare(directory):
    traces, bindings, policies = {}, set(), set()
    for i, batch in enumerate([4] * 4 + [128] * 4):
        x = json.loads((directory / f"stride{i + 1}.json").read_text())
        samples = x["samples"]
        phase = x["phases_p50_p99_us"]
        bindings.add(x["binding_sha256"])
        policies.add(tuple(sorted(x["policy"].items())))
        require(
            x["schema"] == "bw21-cpu-shm"
            and x["plan_helper"]
            and x["helper"]
            and x["shape"] == asdict(Shape(batch, 64, 4096, 8192, 2027, "random"))
            and x["map_stride"] == (65536, 2097152, 2097152, 65536)[i % 4]
            and len(bindings) == len(policies) == 1
            and traces.setdefault(batch, x["trace"]) == x["trace"]
            and x["warmup"] == 8
            and len(samples) == 128
            and phase == summary(samples)
            and all(
                s["payload"] == batch * 64 * WIDTH and s["read_ds_map_linear_batches"] == 1 for s in samples
            ),
            f"invalid stride leg {i + 1}",
        )
        row = {k: x[k] for k in ("map_stride", "map_bytes", "trace", "binding_sha256")}
        row.update(
            batch=batch,
            leg=i % 4 + 1,
            steps=len(samples),
            descriptors=median_low(s["descriptors"] for s in samples),
        )
        for key in ("active", "map", "map_release", "shm_copy"):
            row[key + "_p50_us"] = phase[key + "_ns"][0]
        yield row


if __name__ == "__main__":
    out = Path(sys.argv[1])
    rows = list(compare(out))
    with (out / "stride.csv").open("x") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
