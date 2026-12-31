"""Keep all 128 steps of verified runs in bounded, numeric-only timing tables."""
import argparse
import csv
import json
from pathlib import Path

from bw23_review import digest, phase
from bw25_accept import matrix, round_report
from probe_pd import require

CORE = ["smoke", "batch", "mixed", "pressure", "boundary"]
TIMES = ("wall", "cpu", "process_cpu", "prepare", "onload", "write", "finish", "verify",
         "route", "plan", "acquire", "read_row_gather", "read_row_window_wait_release",
         "read_ds_map_prepare", "read_ds_map_register", "read_ds_map_submit",
         "gpu_span", "gpu_onload", "gpu_write", "pre_mirror_wait")
FIELDS = ("misses", "transport_bytes", "transport_wrs", "transport_posts", *(k + "_ns" for k in TIMES))
HEADER = ("sha", "order", "active", "step", "phase", *FIELDS, "final_wait_ns")


def series(doc, row, order):
    require(digest(doc) == row["sha"], "source changed after audit")
    steps = doc["samples"]
    require(len(steps) == 128 and sum(x["wall_ns"] for x in steps) == row["wall_ns"], "incorrect step sum")
    require(doc["drain_ns"] == row["drain_ns"], "incorrect final wait")
    for i, x in enumerate(steps):
        require(x["step"] == i and x["wall_ns"] == sum(x[k + "_ns"] for k in ("prepare", "onload", "write", "finish")),
                "step order or timing mismatch")
        values = [x.get(k) for k in FIELDS]
        require(all(v is None or type(v) is int and v >= 0 for v in values), "invalid timing or count")
        yield (row["sha"], order, int(not row["evidence"]["inactive"]), i, phase(i),
               *values, row["drain_ns"] if i == 127 else None)


def export(root, out, pair):
    if pair:
        group, index, variant, label = pair
        check = round_report(root, group, int(index), variant, label)
        rows = check["runs"]
        files = (p for i in range(4) for p in (root / label / str(i)).glob("*.json"))
    else:
        check = matrix(root, CORE)
        rows = check["rows"]
        require(len(rows) == 54 and not check["missing_core"], "unexpected matrix")
        files = (p for group in CORE for p in (root / group).glob("*.json"))
    lookup = {r["sha"]: (i, r) for i, r in enumerate(rows)}
    require(len(lookup) == len(rows), "repeated evidence")
    data = {}
    for path in files:
        doc = json.loads(path.read_text())
        token = digest(doc)
        require(token in lookup, "file changed or duplicated")
        i, row = lookup.pop(token)
        data[i] = list(series(doc, row, i))
    require(not lookup, "missing samples")
    out.mkdir(parents=True, exist_ok=False)
    for start in range(0, len(rows), 32):
        with (out / f"steps-{start:02d}.csv").open("x") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(HEADER)
            for i in range(start, min(start + 32, len(rows))):
                writer.writerows(data[i])
    inactive = [i for i, r in enumerate(rows) if r["evidence"]["inactive"]]
    print(json.dumps(dict(count=len(rows), steps=128*len(rows), inactive=inactive)))
    if inactive:
        raise SystemExit("inactive controls, time series retained for diagnosis only")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("root", type=Path)
    cli.add_argument("out", type=Path)
    cli.add_argument("--pair", nargs=4, metavar=("GROUP", "INDEX", "VARIANT", "ROUND"))
    args = cli.parse_args()
    export(args.root, args.out, args.pair)
