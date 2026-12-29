"""Paired CPU plan, pinned descriptor no-allocation and mapping-stride experiments."""

import csv
import json
import sys
from pathlib import Path

from bw5_native import check
from bw20_report import metrics
from bw20_runtime import cases

LEGS = ("a1", "b1", "b2", "a2")
AXES = {
    "plan": ("HISPARSE_CPU_PLANS", 0, 1),
    "slots": ("HISPARSE_PACK_SLOTS", 1, 3),
    "stride": ("HISPARSE_DS_MAP_STRIDE_BYTES", 65536, 2097152),
}


def settings(axis, leg):
    check(leg in LEGS and axis in AXES, "expected plan, slots or stride and an ABBA leg")
    values = {key: str(base) for key, base, _ in AXES.values()}
    values["HISPARSE_CPU_PLANS"] = "1"
    key, base, candidate = AXES[axis]
    values[key] = str(base if leg.startswith("a") else candidate)
    return values


def identity(doc, axis, leg):
    env = dict(doc["settings"])
    check(env.get("HISPARSE_VERIFY_MAPPED") == "1", "missing mapping gate")
    for k, v in settings(axis, leg).items():
        check(env.get(k) == v, f"unexpected {k} for {leg}")
    del env[AXES[axis][0]]
    return (
        env,
        doc["case"],
        doc["trace"],
        doc["builds"],
        doc["torch"],
        doc["device"],
        doc["runtime_sha"],
        doc["budget"],
        [s["misses_by_request"] for s in doc["samples"]],
    )


def audit(axis, group, root, local_mib, export):
    root = Path(root)
    result = []
    previous = {}
    build = None
    for case in cases(group, 2027, 256, export, 656, 0, int(local_mib)):
        reference = None
        for leg in LEGS:
            doc = json.loads((root / ("rt-" + leg) / (case.key() + ".json")).read_text())
            row = metrics(doc, case)
            current = identity(doc, axis, leg)
            if reference is None:
                reference = current
            if build is None:
                build = doc["builds"]
            check(
                doc["group"] == group and current == reference and doc["builds"] == build,
                "trace, configuration or build drift",
            )
            lo, hi = previous.get(leg, (doc["start"], doc["stop"]))
            previous[leg] = min(lo, doc["start"]), max(hi, doc["stop"])
            if case.mode in ("mixed", "local") and doc["settings"]["HISPARSE_CPU_PLANS"] == "1":
                check(row["native_route_batches_sum"] > 0, "fused routing did not run")
            result.append(dict(axis=axis, leg=leg, key=case.key(), **row))
    check(all(previous[a][1] <= previous[b][0] for a, b in zip(LEGS, LEGS[1:])), "interleaved ABBA legs")
    with (root / "compare.csv").open("w") as file:
        writer = csv.DictWriter(file, fieldnames=result[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(result)
    print(f"{axis} {group}: verified {len(result)} reports")


if __name__ == "__main__":
    if sys.argv[1] == "env":
        for var, val in settings(*sys.argv[2:]).items():
            print(f"export {var}={val}")
    elif sys.argv[1] == "audit":
        audit(*sys.argv[2:])
    else:
        raise SystemExit("expected env or audit")
