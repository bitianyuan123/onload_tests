"""Compare explicit Worker launch flags only. Inspect mappings, NUMA and live usage separately."""

import argparse
import csv
import hashlib
import json
import re
from pathlib import Path

ARMS = ("control", "small-A", "small-B")
SHM = "shared_memory_size_mb"
PIN = "native_read_pool_mb"
REQUIRED = {SHM, PIN, "enable_urma", "urma_register_whole_arena"}
POLICY = "shared_memory_distribution_policy"
OPTIONS = REQUIRED | {
    POLICY,
    "enable_huge_tlb",
    "urma_event_mode",
    "enable_urma_perf",
    "native_read_trusted_client",
}


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def parse_flags(cmdline):
    args = cmdline.decode(errors="replace").split("\0")[1:]
    flags = {}
    for i, arg in enumerate(args):
        if arg == "--":
            break
        if not arg.startswith("-"):
            continue
        name, sep, val = arg.lstrip("-").partition("=")
        if name not in OPTIONS:
            check(not (name.startswith("no") and name[2:] in OPTIONS), "use explicit boolean values")
            continue
        check(name not in flags, "duplicate Worker flag " + name)
        if not sep:
            val = args[i + 1] if i + 1 < len(args) else ""
        if name in (SHM, PIN):
            check(re.fullmatch("[1-9][0-9]{0,11}", val), "invalid Worker size " + name)
            flags[name] = int(val)
        elif name == POLICY:
            check(val in ("none", "interleave_all_numa", "interleave_affinity_numa"), "invalid NUMA policy")
            flags[name] = val
        else:
            check(val.lower() in ("0", "1", "true", "false"), "set explicit boolean " + name)
            flags[name] = val.lower() in ("true", "1")
    check(REQUIRED <= flags.keys(), "missing explicit Worker flags " + str(sorted(REQUIRED - flags.keys())))
    check(flags["enable_urma"] and flags["urma_register_whole_arena"], "whole-arena URMA required")
    return flags


def snapshot(folder, role, pid, proc=Path("/proc")):
    check(folder.name in ARMS and role in ("A", "B") and pid > 0, "invalid snapshot target")
    process = proc / str(pid)
    identity = process.stat().st_ino
    exe = process / "exe"
    check(exe.readlink().name in ("datasystem_worker", "datasystem_worker_bin"), "expected a DS Worker PID")
    flags = parse_flags((process / "cmdline").read_bytes())
    with exe.open("rb") as file:
        digest = hashlib.sha256()
        for block in iter(lambda: file.read(1 << 20), b""):
            digest.update(block)
    check(identity == process.stat().st_ino, "Worker restarted during snapshot")
    doc = dict(arm=folder.name, role=role, worker_sha256=digest.hexdigest(), flags=flags)
    folder.mkdir(parents=True, exist_ok=True)
    with (folder / (role + ".json")).open("x") as file:
        json.dump(doc, file, sort_keys=True)
        file.write("\n")


def audit(root, local_mib, export):
    from bw20_report import audit as runtime_audit
    from bw20_runtime import cases

    matrix = cases("pool", local_mib=local_mib, export=export)
    check(
        len(matrix) == 5 and {c.mode for c in matrix} == {"hbm", "pinned", "local", "remote", "mixed"},
        "pool matrix incomplete",
    )
    baseline, rows, intervals, misses = {}, [], [], {}
    reference = None
    for arm in ARMS:
        folder = root / arm
        capacities = {}
        for role in ("A", "B"):
            doc = json.loads((folder / (role + ".json")).read_text())
            flags = doc["flags"]
            check(doc["role"] == role and doc["arm"] == arm, "wrong Worker arm or role")
            check(re.fullmatch("[0-9a-f]{64}", doc["worker_sha256"]), "invalid Worker hash")
            check(
                REQUIRED <= flags.keys() <= OPTIONS
                and flags["enable_urma"] is True
                and flags["urma_register_whole_arena"] is True,
                "missing URMA flags",
            )
            check(all(type(flags[k]) is int and flags[k] > 0 for k in (SHM, PIN)), "invalid Worker budget")
            if arm == "control":
                baseline[role] = doc
            base = baseline[role]
            check(doc["worker_sha256"] == base["worker_sha256"], "Worker executable changed")
            expected = dict(base["flags"])
            if arm == "small-" + role:
                check(flags[SHM] < expected[SHM], "expected a smaller shared pool on " + role)
                expected[SHM] = flags[SHM]
            check(flags == expected, "uncontrolled Worker configuration drift on " + role)
            capacities[role + "_shared_mib"] = flags[SHM]
            capacities[role + "_pin_mib"] = flags[PIN]
        need = max(c.footprint()["remote_ds"] for c in matrix)
        check(
            min(capacities[k] for k in ("A_shared_mib", "B_shared_mib", "B_pin_mib")) * 2**20 >= need,
            "Worker storage or READ pin limit below payload floor",
        )
        run = folder / "rt-pool"
        check({p.stem for p in run.glob("*.json")} == {c.key() for c in matrix}, "unexpected pool cases")
        check(not any(run.glob("*.unchecked")) and not any(run.glob("*.private")), "unresolved recovery")
        runtime_audit(matrix, run, "pool")
        for case in matrix:
            doc = json.loads((run / (case.key() + ".json")).read_text())
            config = [
                doc[k] for k in ("builds", "runtime_sha", "torch", "device", "settings", "budget", "trace")
            ]
            if reference is None:
                reference = config
            check(
                config == reference and doc["budget"]["local_mib"] == local_mib,
                "different Runtime, budget or trace",
            )
            counts = [s["misses_by_request"] for s in doc["samples"]]
            check(counts == misses.setdefault(case.mode, counts), "actual miss counts changed")
            intervals.append((doc["start"], doc["stop"]))
        with (run / "pool.csv").open() as file:
            rows.extend(dict(arm=arm, **capacities, **r) for r in csv.DictReader(file))
    intervals.sort()
    check(all(a[1] <= b[0] for a, b in zip(intervals, intervals[1:])), "reused or overlapping Runtime trials")
    check(len(rows) == 15, "incomplete pool summary")
    with (root / "pool.csv").open("w") as file:
        writer = csv.DictWriter(file, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print("Verified 15 runs and explicit launch settings. Validate live memory usage separately.")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="action", required=True)
    snap = sub.add_parser("snapshot")
    snap.add_argument("folder", type=Path)
    snap.add_argument("role", choices=("A", "B"))
    snap.add_argument("pid", type=int)
    report = sub.add_parser("audit")
    report.add_argument("root", type=Path)
    report.add_argument("--local-mib", type=int, required=True)
    report.add_argument("--export", choices=("packed", "auto", "compact", "uva"), default="packed")
    args = cli.parse_args()
    if args.action == "snapshot":
        snapshot(args.folder, args.role, args.pid)
    else:
        audit(args.root, args.local_mib, args.export)
