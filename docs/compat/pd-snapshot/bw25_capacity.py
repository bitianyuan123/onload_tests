"""Physical memory limit on A. Same arrivals and rank-specific bytes across all scheduling policies."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
from time import time_ns

from bw20_runtime import Case, MIB, execute
from bw22_pool import parse_flags, SHM
from bw23_review import digest
from bw25_accept import summarize
from probe_pd import require

MODES = ("pinned", "local", "remote", "mixed")
TOTAL = 256
HISTORY = 131072 * 656
PREFIX = Path("/sys/fs/cgroup")


def cases(a, mode):
    width = {"pinned": a.pinned_batch, "local": a.local_batch}.get(mode, TOTAL)
    require(0 < width <= TOTAL and 0 < a.limit_mib * MIB < HISTORY * TOTAL, "A must exclude full history")
    require(0 < a.local_mib < a.limit_mib and a.remote_mib * MIB >= HISTORY * TOTAL, "invalid pool sizes")
    local_pct = dict(pinned=0, local=100, remote=0, mixed=25)[mode]
    for rank in range(0, TOTAL, width):
        n = min(TOTAL - rank, width)
        case = Case(
            mode,
            n,
            131072,
            1024,
            1024,
            f"queue-{rank}-{TOTAL}-reuse90",
            a.seed,
            local_pct,
            local_mib=a.local_mib,
        )
        f = case.footprint()
        require(
            f["pinned"] <= a.limit_mib * MIB
            and f["local_ds"] <= a.local_mib * MIB
            and f["remote_ds"] <= a.remote_mib * MIB,
            "a wave cannot fit the requested pools",
        )
        yield case


def pairs(path):
    return {k: int(v) for k, v in (line.split() for line in path.read_text().splitlines())}


def snapshot(a, mode):
    group = a.cgroup.resolve(strict=True)
    require(group != PREFIX and group.is_relative_to(PREFIX), "dedicated A cgroup v2 needed")
    members = set(map(int, (group / "cgroup.procs").read_text().split()))
    require(os.getpid() in members, "start Runtime in the constrained cgroup")

    def value(name):
        return int((group / name).read_text())

    stat = pairs(group / "memory.stat")
    result = dict(
        limit=value("memory.max"),
        current=value("memory.current"),
        swap=value("memory.swap.max"),
        peak=value("memory.peak") if (group / "memory.peak").exists() else None,
        events=pairs(group / "memory.events"),
        group_id=group.stat().st_ino,
        stat={k: stat[k] for k in ("anon", "file", "shmem")},
        hugetlb=sum(int(p.read_text()) for p in group.glob("hugetlb.*MB.current"))
        + sum(int(p.read_text()) for p in group.glob("hugetlb.*GB.current")),
    )
    if mode != "pinned":
        require(a.worker in members, "start A Worker in the same constrained cgroup")
        proc = Path("/proc") / str(a.worker)
        require(
            (proc / "exe").resolve().name in ("datasystem_worker", "datasystem_worker_bin"), "wrong worker"
        )
        result.update(worker=proc.stat().st_ino, flags=parse_flags((proc / "cmdline").read_bytes()))
    for pid in [os.getpid()] if mode == "pinned" else [os.getpid(), a.worker]:
        status = (Path("/proc") / str(pid) / "status").read_text()
        require(
            not any(
                int(line.split()[1])
                for line in status.splitlines()
                if line.startswith(("HugetlbPages:", "VmSwap:"))
            ),
            "unaccounted hugetlb or swap",
        )
    validate(result, a, mode)
    return result


def validate(s, a, mode):
    require(
        s["limit"] == a.limit_mib * MIB
        and s["swap"] == 0
        and s["hugetlb"] == 0
        and 0 < s["current"] <= s["limit"]
        and (s["peak"] is None or s["peak"] >= s["current"])
        and all(s["events"][key] == 0 for key in ("oom", "oom_kill")),
        "invalid or breached memory control",
    )
    if mode != "pinned":
        require(
            s["worker"] and s["flags"][SHM] == a.local_mib and not s["flags"].get("enable_huge_tlb"),
            "worker flags do not match budget",
        )


def audit(a):
    outcomes, match, identity, workers = {}, {}, None, set()
    intervals = []
    for mode in MODES:
        root = a.out / mode
        planned = list(cases(a, mode))
        require(
            set(root.glob("*.json")) == {root / (c.key() + ".json") for c in planned}
            and not any(root.glob("*.private"))
            and not any(root.glob("*.unchecked")),
            "incomplete constrained arm",
        )
        runner = json.loads((a.out / (mode + ".waves.json")).read_text())
        require(len(runner) == len(planned), "missing wave clock")
        total = lifecycle = cpu = 0
        done, stay, evidence = [], [], []
        previous = 0
        for c, timing in zip(planned, runner, strict=True):
            doc = json.loads((root / (c.key() + ".json")).read_text())
            require(
                doc["case"] == vars(c) and doc["group"] == "capacity" and doc["start"] > previous,
                "wrong capacity case or wave order",
            )
            require(timing["key"] == c.key() and previous < timing["begin"] <= doc["start"]
                    < doc["stop"] <= timing["end"], "wave clock does not cover child")
            previous = timing["end"]
            intervals.append((timing["begin"], timing["end"]))
            row = summarize(doc)
            signature = digest(
                [
                    doc[k]
                    for k in (
                        "device",
                        "torch",
                        "runtime_sha",
                        "builds",
                        "settings",
                        "cpu_placement",
                        "budget",
                    )
                ]
            )
            if not identity:
                identity = signature
            require(identity == signature, "arm build, budget, affinity or policy drift")
            states = doc["info"]["memory"]
            require(len(states) == 3 and len({s["group_id"] for s in states}) == 1, "missing cgroup samples")
            for state in states:
                validate(state, a, mode)
                if mode != "pinned":
                    workers.add((state["worker"], state["group_id"], digest(state["flags"])))
            charge = states[1]["stat"]
            floor = (
                c.footprint()["history_per_request"] * c.batch * c.local_pct // 100
                if mode != "pinned"
                else c.batch * HISTORY
            )
            require(
                charge["anon"] + charge["shmem"] >= floor and states[1]["current"] >= floor,
                "resident payload not proven charged to A",
            )
            duration = row["wall_ns"] + row["drain_ns"]
            total += duration
            lifecycle += doc["stop"] - doc["start"]
            cpu += row["process_cpu_ns"] + doc["info"]["drain_cpu_ns"]
            done.extend([total] * c.batch)
            stay.extend([lifecycle] * c.batch)
            for index, misses in enumerate(zip(*(r["misses_by_request"] for r in doc["samples"]))):
                rank = len(done) - c.batch + index
                require(match.setdefault(rank, misses) == misses, "different physical miss trace")
            evidence.append(
                dict(
                    hash=digest(doc),
                    batch=c.batch,
                    memory=states,
                    activation=row["evidence"],
                    active_ns=row["wall_ns"],
                    drain_ns=row["drain_ns"],
                    lifetime_ns=doc["stop"] - doc["start"],
                    process_finish_ns=timing["end"] - runner[0]["begin"],
                )
            )
        require(len(done) == TOTAL, "wrong arrival count")
        finishes = [r["process_finish_ns"] for r in evidence for _ in range(r["batch"])]
        outcomes[mode] = dict(
            waves=len(planned),
            process_finish_p50_ms=finishes[127] / 1e6,
            process_finish_p99_ms=finishes[253] / 1e6,
            process_steps_per_s=TOTAL * 128e9 / finishes[-1],
            steps_per_s=TOTAL * 128e9 / total,
            finish_p50_ms=done[127] / 1e6,
            finish_p99_ms=done[253] / 1e6,
            lifecycle_steps_per_s=TOTAL * 128e9 / lifecycle,
            lifecycle_finish_p99_ms=stay[253] / 1e6,
            process_cpu_ms=cpu / 1e6,
            evidence=evidence,
        )
    intervals.sort()
    require(all(a < b for (_, a), (b, _) in zip(intervals, intervals[1:])), "concurrent capacity replays")
    require(len(workers) == 1, "local A worker changed during comparison")
    return dict(
        status="verified",
        historical_bytes=HISTORY * TOTAL,
        limit_mib=a.limit_mib,
        arrivals=TOTAL,
        signature=identity,
        modes=outcomes,
    )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["plan", "one", "run", "audit"])
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--mode", choices=MODES)
    p.add_argument("--index", type=int)
    p.add_argument("--worker", type=int)
    p.add_argument("--cgroup", type=Path)
    p.add_argument("--config", type=Path)
    p.add_argument("--device", default="cuda:0")
    for k, v in dict(
        limit_mib=16384,
        local_mib=7168,
        remote_mib=32768,
        pinned_batch=128,
        local_batch=64,
        gpu_mib=18000,
        reserve_mib=2048,
        seed=3037,
    ).items():
        p.add_argument("--" + k.replace("_", "-"), type=int, default=v)
    a = p.parse_args()
    a.group, a.host_mib = "capacity", a.limit_mib
    if a.action == "plan":
        print(
            json.dumps(
                {
                    m: [dict(batch=c.batch, history=c.batch * HISTORY, **c.footprint()) for c in cases(a, m)]
                    for m in MODES
                }
            )
        )
        return
    if a.action == "audit":
        print(json.dumps(audit(a), allow_nan=False))
        return
    require(
        a.mode and a.cgroup and (a.mode == "pinned" or (a.config and a.worker)), "missing execution controls"
    )
    root = a.out / a.mode
    planned = list(cases(a, a.mode))
    root.mkdir(exist_ok=True, parents=True)
    if a.action == "one":
        require(a.index is not None and 0 <= a.index < len(planned), "bad wave")
        c = planned[a.index]
        path = root / (c.key() + ".json")
        require(not path.exists(), "wave already exists")
        a.memory_snapshot = lambda: snapshot(a, a.mode)
        execute(c, a, path)
        return
    require(a.index is None and sys.argv[1] == "run", "run takes no wave index")
    launch_waves(a.out, a.mode, planned, sys.argv[2:])


def launch_waves(out, mode, planned, args):
    ledger = out / (mode + ".waves.json")
    require(not ledger.exists(), "use fresh capacity output")
    runner = []
    for i, c in enumerate(planned):
        begin = time_ns()
        subprocess.run([sys.executable, "-B", __file__, "one", *args, "--index", str(i)], check=True)
        runner.append(dict(key=c.key(), begin=begin, end=time_ns()))
    with ledger.open("x") as handle:
        json.dump(runner, handle)


if __name__ == "__main__":
    main()
