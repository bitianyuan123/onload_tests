"""CPU charged to the replay cgroup and its A worker processes during an isolated capture."""

import json
import os
from pathlib import Path
import subprocess
from time import monotonic_ns

from . import replay_pressure


def snapshot(group, pids):
    ticks, started = [], []
    for pid in sorted(set(pids)):
        stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        ticks.append((int(stat[11]), int(stat[12])))
        started.append(int(stat[19]))
    if len(ticks) != len(pids) or not ticks:
        raise ValueError("supply distinct A worker PIDs")
    hierarchy = [p for p in (group, *group.parents) if p.is_relative_to(Path("/sys/fs/cgroup"))]
    quota = [f.read_text().strip() for p in hierarchy if (f := p / "cpu.max").is_file()]
    cpusets = [f for p in hierarchy if (f := p / "cpuset.cpus.effective").is_file()]
    return dict(time_ns=monotonic_ns(), worker_starts=started, worker_ticks=ticks,
                group_inode=group.stat().st_ino, cpu_stat=replay_pressure.values(group / "cpu.stat"),
                cpu_max=quota or ["unlimited"], cpus=(cpusets[0].read_text().strip() if cpusets else "inherited"),
                worker_affinities=sorted(sorted(os.sched_getaffinity(pid)) for pid in pids),
                hz=os.sysconf("SC_CLK_TCK"))


def delta(before, after):
    for key in ("worker_starts", "hz", "group_inode", "cpus", "cpu_max", "worker_affinities"):
        if not before.get(key) or before[key] != after[key]:
            raise ValueError("CPU accounting boundary changed: " + key)
    cg = {}
    for key in ("usage_usec", "user_usec", "system_usec"):
        cg[key] = after["cpu_stat"][key] - before["cpu_stat"][key]
    if "throttled_usec" in before["cpu_stat"] and "throttled_usec" in after["cpu_stat"]:
        cg["throttled_usec"] = after["cpu_stat"]["throttled_usec"] - before["cpu_stat"]["throttled_usec"]
    worker_ticks = [[end[i] - start[i] for i in range(2)]
                    for start, end in zip(before["worker_ticks"], after["worker_ticks"], strict=True)]
    if any(min(w) < 0 for w in worker_ticks):
        raise ValueError("worker CPU counter reset during capture")
    ticks = list(map(sum, zip(*worker_ticks)))
    elapsed = after["time_ns"] - before["time_ns"]
    if min(*cg.values(), *ticks) < 0 or elapsed <= 0:
        raise ValueError("CPU counter reset during capture")
    return dict(cgroup_cpu_ms=cg["usage_usec"] / 1000, cgroup_user_ms=cg["user_usec"] / 1000,
                cgroup_system_ms=cg["system_usec"] / 1000, cgroup_throttled_ms=(cg["throttled_usec"] / 1000 if "throttled_usec" in cg else None),
                worker_user_ms=ticks[0] * 1000 / before["hz"], worker_system_ms=ticks[1] * 1000 / before["hz"],
                elapsed_ms=elapsed / 1e6, worker_tick_ms=1000 / before["hz"])


def site_snapshot(command):
    try:
        result = subprocess.run([str(command.resolve())], capture_output=True, check=True, timeout=60)
    except subprocess.SubprocessError as exc:
        raise RuntimeError("site counter sampler did not return a snapshot") from exc
    return json.loads(result.stdout)


def site_delta(before, after):
    if not before.get("counter_set_id") or before["counter_set_id"] != after["counter_set_id"]:
        raise ValueError("B owner incarnation or physical counter set changed")
    ports = before["ports"]
    if not ports or ports.keys() != after["ports"].keys():
        raise ValueError("physical member ports changed during capture")

    def change(start, end):
        if type(start) is not int or type(end) is not int or not 0 <= start <= end:
            raise ValueError("invalid or reset site counter")
        return end - start

    return dict(b_owner_cpu_ms=change(before["b_owner_cpu_ns"], after["b_owner_cpu_ns"]) / 1e6,
                ports={k: {f: change(ports[k][f], after["ports"][k][f]) for f in ("b_tx_bytes", "a_rx_bytes")}
                       for k in ports})
