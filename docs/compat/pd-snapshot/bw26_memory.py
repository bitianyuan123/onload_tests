"""Memory-controller and process evidence for the constrained Runtime comparison."""

import json
import os
from contextlib import contextmanager
from pathlib import Path
from threading import Event, Thread
from time import time_ns

from bw22_pool import PIN, SHM, parse_flags
from probe_pd import require

PREFIX = Path("/sys/fs/cgroup")
PROC = Path("/proc")


def pairs(path):
    return {k: int(v) for k, v in (line.split() for line in path.read_text().splitlines())}


def group_state(group):
    def value(name):
        return int((group / name).read_text())

    stat = pairs(group / "memory.stat")
    if (group / "memory.limit_in_bytes").exists():
        oom = pairs(group / "memory.oom_control")
        require("under_oom" in oom, "missing v1 oom diagnostics")
        events = dict(v1_failcnt=value("memory.failcnt"), under_oom=oom["under_oom"])
        if "oom_kill" in oom:
            events["oom_kill"] = oom["oom_kill"]
        memsw = group / "memory.memsw.limit_in_bytes"
        swap = stat.get("total_swap", stat.get("swap"))
        if swap is None or not memsw.exists():
            require(len((PROC / "swaps").read_text().splitlines()) == 1, "v1 swap usage unobservable")
            swap = swap or 0
        result = dict(
            version=1,
            limit=value("memory.limit_in_bytes"),
            current=value("memory.usage_in_bytes"),
            swap=swap,
            memsw_limit=int(memsw.read_text()) if memsw.exists() else None,
            swappiness=value("memory.swappiness"),
            peak=value("memory.max_usage_in_bytes"),
            events=events,
            stat={
                key: stat.get("total_" + k, stat.get(k))
                for key, k in (("anon", "rss"), ("file", "cache"), ("shmem", "shmem"))
            },
        )
    else:
        result = dict(
            version=2,
            limit=value("memory.max"),
            current=value("memory.current"),
            swap=value("memory.swap.current"),
            swap_max=value("memory.swap.max"),
            peak=value("memory.peak") if (group / "memory.peak").exists() else None,
            events=pairs(group / "memory.events"),
            stat={k: stat[k] for k in ("anon", "file", "shmem")},
        )
    require(None not in result["stat"].values(), "missing memory.stat charge breakdown")
    result.update(
        group_id=group.stat().st_ino,
        hugetlb=sum(int(p.read_text()) for p in group.glob("hugetlb.*.current") if ".rsvd." not in p.name),
    )
    return result


@contextmanager
def monitor(group, before, interval=0.1):
    done = Event()
    stats = dict(
        samples=0, period_ms=interval * 1000, peak=0, swap=0, hugetlb=0, controller=before["version"]
    )

    def watch():
        try:
            if os.getenv("BW26_OBSERVER_CPU"):
                cpu = int(os.environ["BW26_OBSERVER_CPU"])
                require(cpu in os.sched_getaffinity(0), "observer CPU not allowed")
                os.sched_setaffinity(0, {cpu})
                stats["cpu"] = cpu
            while not done.is_set():
                sample = group_state(group)
                require(
                    sample["group_id"] == before["group_id"] and sample["limit"] == before["limit"],
                    "memory control changed",
                )
                stats["samples"] += 1
                stats["peak"] = max(stats["peak"], sample["current"])
                for key in ("swap", "hugetlb"):
                    stats[key] = max(stats[key], sample[key])
                done.wait(interval)
        except (OSError, RuntimeError, ValueError, KeyError) as exc:
            stats["error"] = type(exc).__name__

    thread = Thread(target=watch, name="capacity-observer", daemon=True)
    thread.start()
    try:
        yield stats
    finally:
        done.set()
        thread.join()


def process_state(proc):
    def fields(path, keys):
        return {
            line.split(":")[0]: int(line.split()[1]) * 1024
            for line in path.read_text().splitlines()
            if line.split(":")[0] in keys
        }

    data = fields(proc / "status", {"VmRSS", "VmHWM", "VmLck", "VmPin", "HugetlbPages", "VmSwap"})
    require({"VmRSS", "VmSwap", "HugetlbPages"} <= data.keys(), "incomplete process page counters")
    rollup = proc / "smaps_rollup"
    if rollup.exists():
        data.update(fields(rollup, {"Pss", "Locked", "AnonHugePages", "Swap"}))
    return data


def validate_control(state, a, mode):
    require(state["version"] in (1, 2), "unknown memory controller")
    require(
        state["current"] <= state["limit"] and (state["peak"] is None or state["peak"] <= state["limit"]),
        "memory peak exceeded the limit",
    )
    if state["version"] == 1:
        require(
            state["swappiness"] == 0
            and state["memsw_limit"] in (None, state["limit"])
            and state["events"]["under_oom"] == 0
            and state["events"]["v1_failcnt"] >= 0,
            "invalid v1 memory policy",
        )
    else:
        require(
            state["swap_max"] == 0 and {"oom", "oom_kill"} <= state["events"].keys(),
            "invalid v2 memory policy",
        )
    require(
        state["swap"] == state["hugetlb"] == 0
        and not any(state["events"].get(k) for k in ("oom", "oom_kill")),
        "OOM or usage outside the memory limit",
    )
    if mode != "pinned":
        require(
            state["flags"][PIN] == a.local_mib
            and state["flags"]["enable_huge_tlb"] is False
            and state["flags"][SHM] == a.local_mib,
            "worker pool flags do not match",
        )
    require(set(state["processes"]) == ({"D"} if mode == "pinned" else {"D", "A"}), "missing A or D sample")
    for proc in state["processes"].values():
        require(
            proc["HugetlbPages"] == proc["VmSwap"] == proc.get("Swap", 0) == 0, "unaccounted hugetlb or swap"
        )


def snapshot(a, mode):
    group = a.cgroup.resolve(strict=True)
    require(
        group != PREFIX and group.is_relative_to(PREFIX) and group.name.startswith(("bw25-", "bw26-")),
        "dedicated memory group required",
    )
    members = set(map(int, (group / "cgroup.procs").read_text().split()))
    require(os.getpid() in members, "start Runtime in the constrained cgroup")
    processes = {"D": process_state(PROC / "self")}
    result = group_state(group)
    if mode != "pinned":
        require(a.worker in members, "start A Worker in the same constrained cgroup")
        proc = PROC / str(a.worker)
        require(
            (proc / "exe").resolve().name in ("datasystem_worker", "datasystem_worker_bin"), "wrong worker"
        )
        identity = proc.stat().st_ino
        processes["A"] = process_state(proc)
        result.update(worker=identity, flags=parse_flags((proc / "cmdline").read_bytes()))
        require(proc.stat().st_ino == identity, "A worker changed during sample")
    result["processes"] = processes
    return result


def append_record(path, record):
    with path.open("a") as handle:
        print(json.dumps(record, allow_nan=False, separators=(",", ":")), file=handle, flush=True)


def checkpoint(a, output, stage):
    state = snapshot(a, a.mode)
    append_record(output.with_suffix(".memory.jsonl"), dict(stage=stage, time_ns=time_ns(), **state))
    return state


def failure_report(before, after, rc):
    old, new = before["events"], after["events"]
    delta = {k: v - old[k] for k, v in new.items() if k in old}
    if delta.get("oom_kill", 0) > 0:
        reason = "group_oom_kill_observed"
    elif rc in (-9, 137):
        reason = "sigkill_unattributed"
    else:
        reason = "child_failed"
    return dict(reason=reason, returncode=rc, event_delta=delta, limits_before=before, limits_after=after)
