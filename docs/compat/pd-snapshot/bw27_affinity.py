"""Plan paired CPU placements for one fixed producer and N peers. No affinity changes."""

import argparse
from collections import defaultdict
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re

ROOT = Path("/sys/devices/system/cpu")


def cpulist(text):
    values = set()
    for item in text.strip().split(","):
        m = re.fullmatch(r"(\d+)(?:-(\d+))?", item)
        if not m:
            raise ValueError("invalid CPU list")
        left, right = int(m[1]), int(m[2] or m[1])
        if not left <= right <= 1048575:
            raise ValueError("invalid CPU range")
        values.update(range(left, right + 1))
    return frozenset(values)


@dataclass(frozen=True)
class Core:
    cpu: int
    node: int
    package: int
    cluster_id: int
    cluster: frozenset
    siblings: frozenset


def core(root, cpu):
    folder = root / f"cpu{cpu}"
    nodes = [int(d.name[4:]) for d in folder.glob("node[0-9]*") if d.name[4:].isdigit() and d.is_dir()]
    if len(nodes) != 1:
        raise ValueError("missing_or_ambiguous_numa_node")
    topology = folder / "topology"
    cluster_id = int((topology / "cluster_id").read_text())
    package = int((topology / "physical_package_id").read_text())
    if cluster_id in (65535, 4294967295) or cluster_id < 0 or package < 0:
        raise ValueError("unknown_cluster_or_package")
    cluster = cpulist((topology / "cluster_cpus_list").read_text())
    sibling_file = topology / "thread_siblings_list"
    if not sibling_file.exists():
        sibling_file = topology / "core_cpus_list"
    siblings = cpulist(sibling_file.read_text())
    if cpu not in siblings or not siblings <= cluster:
        raise ValueError("inconsistent_cluster_or_siblings")
    return Core(cpu, nodes[0], package, cluster_id, cluster, siblings)


def plan(root, allowed, requested, exclude, anchor, widths, node=None):
    online = cpulist((root / "online").read_text())
    eligible = allowed & online
    if requested is not None:
        eligible &= requested
    report = dict(
        status="gap",
        allowed_online=sorted(eligible),
        excluded=sorted(exclude),
        anchor=anchor,
        pairs=[],
        missing_widths=sorted(widths),
    )
    cpus, missing = {}, defaultdict(list)
    for cpu in sorted(eligible - exclude):
        try:
            c = core(root, cpu)
        except OSError:
            missing["missing_topology_files"].append(cpu)
            continue
        except ValueError as e:
            reason = str(e) if re.fullmatch("[a-z_]+", str(e)) else "invalid_sysfs_field"
            missing[reason].append(cpu)
            continue
        if c.siblings & exclude:
            missing["excluded_smt_sibling"].append(cpu)
        elif node is None or c.node == node:
            cpus[cpu] = c
    report["omitted"] = dict(missing)
    for c in cpus.values():
        for other in c.cluster & cpus.keys():
            t = cpus[other]
            if (
                t.cluster != c.cluster
                or t.cluster_id != c.cluster_id
                or t.package != c.package
                or (other in c.siblings and t.siblings != c.siblings)
            ):
                return dict(report, reason="inconsistent_topology")
    groups = defaultdict(dict)
    for c in cpus.values():
        key = c.node, c.package, c.cluster_id, c.cluster
        if c.siblings not in groups[key] or anchor == c.cpu:
            groups[key][c.siblings] = c.cpu
    groups = {key: sorted(reps.values()) for key, reps in groups.items()}
    report["clusters"] = [
        dict(node=k[0], package=k[1], cluster_id=k[2], eligible_cores=v) for k, v in groups.items()
    ]
    options = []
    for a, near in groups.items():
        if anchor is not None and anchor not in near:
            continue
        for b, far in groups.items():
            if a[:2] != b[:2] or a[2] == b[2] or not a[3].isdisjoint(b[3]):
                continue
            fixed = anchor if anchor is not None else near[0]
            peers = [c for c in near if c != fixed]
            options.append((min(len(peers), len(far)), fixed, peers, far))
    if not options:
        return dict(report, reason="no_distinct_cluster_pair_on_same_node_and_package")
    capacity, fixed, near, far = max(options, key=lambda x: x[0])
    report.update(anchor=fixed, node=cpus[fixed].node, package=cpus[fixed].package, max_peers=capacity)
    report["pairs"] = [
        dict(width=n, same_cluster=near[:n], other_cluster=far[:n]) for n in sorted(widths) if n <= capacity
    ]
    report["missing_widths"] = sorted(w for w in widths if w > capacity)
    if report["pairs"]:
        report["status"] = "partial" if report["missing_widths"] else "ready"
    else:
        report["reason"] = "insufficient_distinct_physical_cores"
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cpus", type=cpulist, help="subset of current task's allowed online CPUs")
    parser.add_argument("--exclude", type=cpulist, default=frozenset(), help="reserve whole physical cores")
    parser.add_argument("--anchor", type=int)
    parser.add_argument("--node", type=int)
    parser.add_argument("--widths", type=cpulist, default=cpulist("1,2,4,8"))
    args = parser.parse_args()
    if min(args.widths) < 1:
        parser.error("width excludes the fixed anchor and must be positive")
    result = plan(ROOT, os.sched_getaffinity(0), args.cpus, args.exclude, args.anchor, args.widths, args.node)
    print(json.dumps(result, separators=(",", ":")))
    return int(result["status"] == "gap")


if __name__ == "__main__":
    raise SystemExit(main())
