"""Physical memory limit on A. Same arrivals and rank-specific bytes across all scheduling policies."""

import argparse
import json
import os
import subprocess
import sys
from contextlib import nullcontext
from pathlib import Path
from time import monotonic_ns, time_ns

import bw26_memory as memory
from bw20_report import pct
from bw20_runtime import MIB, Case, execute
from bw22_pool import SHM
from bw23_review import digest
from bw25_accept import summarize
from probe_pd import require

MODES = ("pinned", "local", "remote", "mixed")
TOTAL = 256
HISTORY = 131072 * 656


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


def validate(s, a, mode):
    if getattr(a, "control", None) == 26 or "version" in s:
        memory.validate_control(s, a, mode)
    require(
        s["limit"] == a.limit_mib * MIB
        and s["swap"] == 0
        and s["hugetlb"] == 0
        and 0 < s["current"] <= s["limit"]
        and (s["peak"] is None or s["peak"] >= s["current"])
        and all(s["events"].get(key, 0) == 0 for key in ("oom", "oom_kill")),
        "invalid or breached memory control",
    )
    if mode != "pinned":
        require(
            s["worker"] and s["flags"][SHM] == a.local_mib and not s["flags"].get("enable_huge_tlb"),
            "worker flags do not match budget",
        )


def audit(a):
    outcomes, match, identity, workers = {}, {}, None, set()
    intervals, group_ids = [], {}
    modern = getattr(a, "control", None) == 26
    if modern:
        require(a.allocator in ("torch", "vllm"), "missing capacity allocator")
    versions = set()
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
        done, stay, evidence, queue, service = [], [], [], [], []
        start_clock = runner[0].get("begin_mono", runner[0]["begin"])
        wave_end = start_clock
        previous = 0
        for c, timing in zip(planned, runner, strict=True):
            doc = json.loads((root / (c.key() + ".json")).read_text())
            require(
                doc["case"] == vars(c) and doc["group"] == "capacity" and doc["start"] > previous,
                "wrong capacity case or wave order",
            )
            require(
                timing["key"] == c.key()
                and previous < timing["begin"] <= doc["start"] < doc["stop"] <= timing["end"],
                "wave clock does not cover child",
            )
            previous = timing["end"]
            if modern:
                require(
                    "begin_mono" in timing and "end_mono" in timing and "control_after" in timing,
                    "missing external supervisor clock or charge",
                )
                observed = timing["observed"]
                require(
                    observed["samples"]
                    and not observed.get("error")
                    and observed["swap"] == observed["hugetlb"] == 0
                    and 0 < observed["peak"] <= a.limit_mib * MIB,
                    "bad continuous memory observation",
                )
                require(doc["info"].get("probe") is False, "diagnostic probe entered capacity results")
                if mode == "pinned":
                    verify_pool(doc["info"]["allocation"], c, a.allocator)
            begin = timing.get("begin_mono", timing["begin"])
            end = timing.get("end_mono", timing["end"])
            require(wave_end <= begin < end, "overlapping wave monotonic times")
            require(abs((end - begin) - (timing["end"] - timing["begin"])) < 100_000_000, "wave clock jump")
            wave_end = end
            queue.extend([begin - start_clock] * c.batch)
            service.extend([end - begin] * c.batch)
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
            if modern:
                after = timing["control_after"]
                require(
                    after["group_id"] == states[0]["group_id"]
                    and after["swap"] == after["hugetlb"] == 0
                    and after["limit"] == a.limit_mib * MIB
                    and not any(after["events"].get(k) for k in ("oom", "oom_kill", "under_oom")),
                    "supervisor detected a changed group, OOM, swap or hugetlb",
                )
            for state in states:
                validate(state, a, mode)
                versions.add(state.get("version"))
                require(
                    group_ids.setdefault(mode, state["group_id"]) == state["group_id"], "memory group changed"
                )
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
                    queue_ns=begin - start_clock,
                    service_ns=end - begin,
                    process_finish_ns=end - start_clock,
                    replay_ns=doc.get("replay_ns"),
                    admit_ns=sum(doc["info"].get(k + "_admit_ns", 0) for k in ("local", "remote")),
                    retire_ns=doc["info"].get("retire_ns", 0),
                    allocation=doc["info"].get("allocation"),
                    control_after=timing.get("control_after"),
                    observed=timing.get("observed"),
                )
            )
        require(len(done) == TOTAL, "wrong arrival count")
        finishes = [r["process_finish_ns"] for r in evidence for _ in range(r["batch"])]
        charges = [s for e in evidence for s in e["memory"]]
        charges.extend(e["control_after"] for e in evidence if e.get("control_after"))
        outcomes[mode] = dict(
            waves=len(planned),
            process_total_ms=finishes[-1] / 1e6,
            process_gap_ms=(finishes[-1] - sum(e["service_ns"] for e in evidence)) / 1e6,
            launcher_ms=(sum(e["service_ns"] for e in evidence) - lifecycle) / 1e6,
            queue_p50_ms=pct(queue, 50) / 1e6,
            queue_p99_ms=pct(queue, 99) / 1e6,
            service_p50_ms=pct(service, 50) / 1e6,
            service_p99_ms=pct(service, 99) / 1e6,
            peak_observed=max(
                max(s["current"] for s in charges),
                max((e["observed"] or {}).get("peak", 0) for e in evidence),
            ),
            group_peak=max((s["peak"] for s in charges if s["peak"] is not None), default=None),
            active_ms=sum(e["active_ns"] for e in evidence) / 1e6,
            drain_ms=sum(e["drain_ns"] for e in evidence) / 1e6,
            admit_ms=sum(e["admit_ns"] for e in evidence) / 1e6,
            retire_ms=sum(e["retire_ns"] for e in evidence) / 1e6,
            replay_ms=sum(e["replay_ns"] for e in evidence) / 1e6,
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
    require(len(versions) == 1, "mixed memory-controller provenance")
    if modern:
        require(group_ids["pinned"] != group_ids["local"], "pinned shares the A worker group")
    return dict(
        status="verified",
        controller=next(iter(versions)),
        allocator=getattr(a, "allocator", "legacy"),
        historical_bytes=HISTORY * TOTAL,
        limit_mib=a.limit_mib,
        arrivals=TOTAL,
        signature=identity,
        modes=outcomes,
    )


def verify_pool(allocation, case, allocator):
    size = case.footprint()["pinned"]
    require(
        allocation["allocator"] == allocator and allocation["bytes"] == size,
        "wrong pinned allocator or payload",
    )
    expected = ((size + 4095) // 4096) * 4096 if allocator == "vllm" else None
    require(allocation["registered_bytes"] == expected, "missing exact-size registration")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=["plan", "one", "probe", "run", "audit"])
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--mode", choices=MODES)
    p.add_argument("--allocator", choices=("vllm", "torch"), default="vllm")
    p.add_argument("--probe-sample", action="store_true", help=argparse.SUPPRESS)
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
    a.group, a.host_mib, a.control = "capacity", a.limit_mib, 26
    require(not a.probe_sample or a.action == "one", "probe sample is internal")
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

        def sample(stage):
            state = memory.checkpoint(a, path, stage)
            validate(state, a, a.mode)
            return state

        labels = iter(("after_cuda", "history_resident", "after_release"))
        sample("before_cuda")
        a.memory_snapshot = lambda: sample(next(labels))
        if a.probe_sample:
            a.memory_checkpoint = sample
        execute(c, a, path)
        return
    require(a.index is None and sys.argv[1] == a.action, "run takes no wave index")
    if a.action == "probe":
        require(a.mode == "pinned", "probe the pinned allocator")
        planned = planned[:1]
    group = a.cgroup.resolve(strict=True)
    require(
        group.is_relative_to(memory.PREFIX) and group.name.startswith(("bw25-", "bw26-")),
        "invalid memory group",
    )
    members = set(map(int, (group / "cgroup.procs").read_text().split()))
    require(os.getpid() not in members, "the supervisor must run outside the tested cgroup")
    require(not members if a.mode == "pinned" else a.worker in members, "wrong initial worker group")
    require(not any(root.iterdir()), "fresh arm directory required")
    launch_waves(a.out, a.mode, planned, sys.argv[2:], a)


def launch_waves(out, mode, planned, args, a=None):
    ledger = out / (mode + ".waves.json")
    require(not ledger.exists(), "use fresh capacity output")
    runner = []
    for i, c in enumerate(planned):
        command = [sys.executable, "-B", __file__, "one", *args, "--index", str(i)]
        if a is not None:
            before = memory.group_state(a.cgroup)
            require(
                not any(before["events"].get(k) for k in ("oom_kill", "oom", "under_oom")),
                "use a fresh memory group after an OOM",
            )
            command = [
                "bash",
                str(Path(__file__).with_name("bw25-limit.sh")),
                "exec",
                str(a.cgroup),
                str(a.limit_mib),
                *command,
            ]
            if a.action == "probe":
                command.append("--probe-sample")
        record = dict(key=c.key(), begin=time_ns())
        begin = monotonic_ns()
        monitor = memory.monitor(a.cgroup, before) if a is not None else nullcontext()
        try:
            with monitor as observed:
                subprocess.run(command, check=True)
                record.update(end=time_ns())
                end = monotonic_ns()
        except subprocess.CalledProcessError as exc:
            if a is not None:
                report = memory.failure_report(before, memory.group_state(a.cgroup), exc.returncode)
                memory.append_record(
                    out / (mode + ".failure.jsonl"),
                    dict(**record, end=time_ns(), observed=observed, **report),
                )
            raise
        if a is not None:
            record.update(
                begin_mono=begin, end_mono=end, control_after=memory.group_state(a.cgroup), observed=observed
            )
            memory.append_record(out / (mode + ".progress.jsonl"), record)
            require(
                observed["samples"]
                and not observed.get("error")
                and observed["swap"] == observed["hugetlb"] == 0,
                "bad continuous memory observation",
            )
        runner.append(record)
    with ledger.open("x") as handle:
        json.dump(runner, handle)


if __name__ == "__main__":
    main()
