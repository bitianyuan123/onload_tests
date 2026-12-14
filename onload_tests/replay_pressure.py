"""Plan and compare bounded-host HiSparse replays. All cgroup access is read-only."""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from uuid import uuid4


ARMS = ("local-low", "pool-low", "pool-high")


def plan(host_limit, reserve, request_bytes, pool_budget, window, active_high):
    if min(host_limit, request_bytes, pool_budget, active_high) <= 0 or min(reserve, window) < 0:
        raise ValueError("invalid byte budget or admission limit")
    available = host_limit - reserve
    low = min(active_high, max(0, available // request_bytes))
    reasons = []
    if low == 0:
        reasons.append("one local request does not fit")
    if low == active_high:
        reasons.append("all requested streams fit the local KV budget")
    if pool_budget < active_high * request_bytes:
        reasons.append("owner KV budget is smaller than the full active set")
    if available < window:
        reasons.append("reader window exceeds remaining A memory")
    return {
        "status": "READY" if not reasons else "INFEASIBLE", "reasons": reasons,
        "host_limit_bytes": host_limit, "a_non_kv_reserve_bytes": reserve,
        "local_available_bytes": available, "max_request_bytes": request_bytes,
        "pool_kv_budget_bytes": pool_budget, "pool_window_bytes": window, "pool_active_bytes": active_high * request_bytes,
        "admission": {"local-low": low, "pool-low": low, "pool-high": active_high},
    }


def read_limit(path):
    value = path.read_text().strip()
    return None if value == "max" else int(value)


def values(path):
    return {key: int(value) for key, value in (line.split() for line in path.read_text().splitlines())}


def snapshot(group):
    stat = values(group / "memory.stat")
    return {
        "limit_bytes": read_limit(group / "memory.max"),
        "high_bytes": read_limit(group / "memory.high"),
        "swap_limit_bytes": read_limit(group / "memory.swap.max"),
        "current_bytes": read_limit(group / "memory.current"),
        "lifetime_peak_bytes": read_limit(group / "memory.peak") if (group / "memory.peak").exists() else None,
        "events": values(group / "memory.events"),
        "swap_bytes": read_limit(group / "memory.swap.current"),
        "stat_bytes": {k: stat[k] for k in ("anon", "file", "shmem", "unevictable", "kernel") if k in stat},
        "hugetlb_bytes": {p.name: read_limit(p) for p in group.glob("hugetlb.*.current") if ".rsvd." not in p.name},
    }


def member(pid, group):
    # An ancestor's cgroup.procs omits tasks in its children.
    path = next(s[3:] for s in Path(f"/proc/{pid}/cgroup").read_text().splitlines() if s.startswith("0::"))
    mount = Path("/sys/fs/cgroup")
    leaf = (mount / path.lstrip("/")).resolve()
    if not leaf.is_relative_to(group) or str(pid) not in (leaf / "cgroup.procs").read_text().splitlines():
        raise ValueError("process is outside the measured cgroup subtree")
    return leaf, Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]


def check_limits(group, leaves, limit):
    mount = Path("/sys/fs/cgroup")
    for leaf in [group, *leaves]:
        for path in (leaf, *leaf.parents):
            if path == mount:
                break
            if (path / "memory.max").is_file():
                bound = read_limit(path / "memory.max")
                if bound is not None and limit is not None and bound < limit:
                    raise ValueError("a tighter ancestor or leaf memory.max can bias the comparison")


def capture_gaps(record):
    """Check the saved boundaries again when consuming a field or historical capture."""
    gaps = list(record.get("evidence_gaps", ["missing capture checks"]))
    tag = record.get("capture_id")
    echo = record["run"].get("capture_id")
    if not tag or not echo or not record["run"].get("run_id"):
        gaps.append("missing capture/replay identity or child acknowledgement")
    elif echo != tag:
        raise ValueError("replay belongs to a different capture")
    if not record.get("cgroup_inode") or not record.get("environment_id"):
        gaps.append("missing physical scope or deployment identity")
    before, after = record.get("before", {}), record.get("after", {})
    limit = before.get("limit_bytes")
    if type(limit) is not int or limit <= 0 or after.get("limit_bytes") != limit:
        gaps.append("missing or unstable finite memory.max")
    if "high_bytes" not in before or "high_bytes" not in after or before["high_bytes"] != after["high_bytes"]:
        gaps.append("missing or unstable memory.high")
    for state in (before, after):
        if state.get("swap_bytes") != 0 or state.get("swap_limit_bytes") != 0:
            gaps.append("swap was not shown disabled and empty")
        if not isinstance(state.get("hugetlb_bytes"), dict) or any(state["hugetlb_bytes"].values()):
            gaps.append("missing or nonempty explicit HugeTLB accounting")
        current, peak = state.get("current_bytes"), state.get("lifetime_peak_bytes")
        if (type(current) is not int or current < 0 or type(peak) is not int or peak < current
                or (state is after and peak == 0)):
            gaps.append("missing or inconsistent cgroup current/peak")
    old, new, delta = before.get("events"), after.get("events"), record.get("event_deltas")
    if not all(isinstance(d, dict) for d in (old, new, delta)) or not {"oom", "oom_kill"} <= old.keys():
        gaps.append("missing raw memory.events or captured deltas")
    elif (new.keys() != old.keys() or delta != {k: new[k] - old[k] for k in old}
          or any(n < 0 for n in delta.values())):
        gaps.append("inconsistent cgroup event deltas")
    elif any(delta.get(k, 0) for k in ("oom", "oom_kill", "oom_group_kill")):
        gaps.append("OOM during the replay")
    return sorted(set(gaps))


def capture(group, worker_pids, command, environment_id, arm, *, local_client_only=False):
    if local_client_only and (arm != "local-low" or worker_pids):
        raise ValueError("--local-client-only requires local-low with no A worker PID")
    report = {"capture_id": uuid4().hex, "local_client_only": local_client_only, "arm": arm,
              "environment_id": environment_id, "evidence_gaps": [], "worker_count": len(worker_pids)}
    gaps = report["evidence_gaps"]
    if not group:
        gaps.append("no dedicated A cgroup supplied")
    if not worker_pids and not local_client_only:
        gaps.append("A worker membership not checked")
    if not environment_id:
        gaps.append("common deployment identity not recorded")
    if group:
        group = group.resolve()
        if group == Path("/sys/fs/cgroup") or not group.is_relative_to(Path("/sys/fs/cgroup")):
            raise ValueError("expected a dedicated subtree under /sys/fs/cgroup")
    initial_workers = {}
    if group:
        try:
            before = report["before"] = snapshot(group)
            report["cgroup_inode"] = group.stat().st_ino
            # A plain subprocess inherits this placement; verify the actual replay PID as well.
            own_leaf, _ = member(os.getpid(), group)
            initial_workers = {pid: member(pid, group) for pid in worker_pids}
            check_limits(group, [own_leaf, *(v[0] for v in initial_workers.values())], before["limit_bytes"])
        except (OSError, ValueError, StopIteration) as exc:
            gaps.append(f"pre-run cgroup check: {exc}")
    with tempfile.TemporaryFile() as output:
        env = {**os.environ, "HISPARSE_CAPTURE_ID": report["capture_id"]}
        with subprocess.Popen(command, env=env, stdout=output) as process:
            if group:
                try:
                    member(process.pid, group)
                except (OSError, ValueError, StopIteration) as exc:
                    gaps.append(f"replay PID check: {exc}")
            rc = process.wait()
        output.seek(0)
        try:
            run = report["run"] = json.load(output)
            if not isinstance(run, dict) or run.get("capture_id") != report["capture_id"]:
                gaps.append("child did not acknowledge this capture")
        except (ValueError, UnicodeError):
            gaps.append("replay produced no complete JSON result")
            rc = rc or 1
    report["returncode"] = rc
    if group:
        try:
            after = report["after"] = snapshot(group)
            if report.get("cgroup_inode") != group.stat().st_ino:
                gaps.append("A cgroup changed during the replay")
            if any(member(pid, group) != identity for pid, identity in initial_workers.items()):
                gaps.append("A worker changed process or cgroup")
            before = report.get("before")
            if before:
                if before["limit_bytes"] is None or before["limit_bytes"] != after["limit_bytes"]:
                    gaps.append("common finite memory.max not held at both boundaries")
                if before["high_bytes"] != after["high_bytes"]:
                    gaps.append("memory.high changed during the replay")
                if before["swap_limit_bytes"] != 0 or after["swap_limit_bytes"] != 0 or before["swap_bytes"] or after["swap_bytes"]:
                    gaps.append("swap was not disabled and empty")
                if any(before["hugetlb_bytes"].values()) or any(after["hugetlb_bytes"].values()):
                    gaps.append("explicit HugeTLB use needs separate accounting")
                delta = {k: v - before["events"].get(k, 0) for k, v in after["events"].items()}
                report["event_deltas"] = delta
                if delta.get("oom", 0) or delta.get("oom_kill", 0) or delta.get("oom_group_kill", 0):
                    gaps.append("OOM during the replay")
                if after["lifetime_peak_bytes"] is None:
                    gaps.append("missing cgroup peak")
        except (OSError, ValueError, StopIteration) as exc:
            gaps.append(f"post-run cgroup check: {exc}")
    return report


def pool_read_gaps(run):
    if (run.get("host_cache_policy") or {}).get("capacity_bytes"):
        return ["host-cache reads need independent hybrid route accounting"]
    data = run["data"]
    reads, sdk = data.get("transfer", {}), data.get("sdk", {})
    shards, payload = data.get("issued_shards"), data.get("selected_onload_bytes")
    if (not shards or not payload or reads.get("read_pages") != shards
            or reads.get("read_selected_bytes") != payload or not sdk.get("commits")
            or sdk["commits"] != data.get("created_objects") or data.get("sdk_current_window_bytes") != 0):
        return ["missing or inconsistent pool delivery, SDK profiling or window evidence"]
    direct = reads.get("read_rh2d_pages", 0)
    host = sum(reads.get(f"read_{source}_pages", 0) for source in ("staging", "mixed", "mapped"))
    if reads.get("read_rh2d_fallback_pages"):
        return ["pool used an unexpected fallback"]
    if run["mode"] == "staged":
        if direct or host != shards or not sdk.get("materializations") or not sdk.get("materialized_bytes"):
            return ["missing host materialization or mixed pool read paths"]
    elif run["mode"] == "required":
        if (host or direct != shards or sdk.get("materializations") or sdk.get("materialized_bytes")
                or run["capacity"].get("consumer_replica_pages_after_read") != 0):
            return ["required route lacks clean direct delivery or has A replicas"]
    return []


def compare(records):
    runs = {}
    gaps = []
    for arm in ARMS:
        record = records[arm]
        if record["arm"] != arm or record["returncode"]:
            raise ValueError(f"{arm}: wrong arm or failed replay")
        run = record["run"]
        if arm == "local-low" and run["backend"] != "local":
            raise ValueError("local-low must use real local backing")
        if arm != "local-low" and run["backend"] not in ("fixture", "datasystem"):
            raise ValueError(f"{arm}: expected a pool backend")
        gaps.extend(f"{arm}: {reason}" for reason in capture_gaps(record))
        if run.get("layer_trace_enabled"):
            gaps.append(f"{arm}: diagnostic layer trace enabled on a timing run")
        if run["device"] != "cuda":
            gaps.append(f"{arm}: CUDA consumption not measured")
        if arm != "local-low" and run["backend"] != "datasystem":
            gaps.append(f"{arm}: fixture has no remote pool")
        cap = run["capacity"]
        expected = run["workload"]["requests"]
        data = run["data"]
        if (data["created_object_bytes"] != expected * run["request_kv_bytes"] or
                data["max_live_requests"] != cap["observed_peak_active"]):
            raise ValueError(f"{arm}: allocated histories disagree with the request and admission records")
        if (run.get("status") != "OK" or cap["completed_requests"] != expected or
                cap["generated_tokens"] != expected * run["workload"]["steps"] or
                not 0 < cap["observed_peak_active"] <= min(expected, run["max_active"]) or
                cap["initial_kv_bytes_per_request"] != run["request_kv_bytes"]):
            raise ValueError(f"{arm}: incomplete workload or inconsistent capacity records")
        runs[arm] = run
    low, matched, high = (runs[a] for a in ARMS)
    for other in (matched, high):
        for field in ("shape", "workload", "device", "gpu", "torch", "batch_size", "io_workers", "request_kv_bytes", "verify"):
            if low[field] != other[field]:
                raise ValueError(f"unmatched {field}")
        for field in ("trace_id", "completed_requests", "generated_tokens", "initial_kv_bytes_per_request"):
            if not low["capacity"][field] or low["capacity"][field] != other["capacity"][field]:
                raise ValueError(f"unmatched {field}")
    if low["max_active"] != matched["max_active"] or low["max_active"] >= high["max_active"]:
        raise ValueError("expected equal low admission limits and a strictly higher pool limit")
    if (matched["backend"], matched["mode"], matched["window_bytes"]) != (high["backend"], high["mode"], high["window_bytes"]):
        raise ValueError("pool arms must use the same backend and transfer mode")
    if matched["backend"] == "datasystem" and matched["mode"] not in ("staged", "required"):
        gaps.append("the pool route is not fixed")
    if len({r["environment_id"] for r in records.values()}) != 1:
        raise ValueError("deployment identities differ")
    for label, ids in (("capture", [r.get("capture_id") for r in records.values()]),
                       ("replay", [r.get("run_id") for r in runs.values()])):
        present = [tag for tag in ids if tag]
        if len(set(present)) != len(present):
            raise ValueError(f"duplicate {label} ID across admission arms")
    before, after = (r.get("provenance") or {} for r in (matched, high))
    for key in ("software_id", "common_config_id", "route_config_id", "placement_id"):
        if not before.get(key) or not after.get(key):
            gaps.append(f"pool arms: missing {key} for matched settings")
        elif before[key] != after[key]:
            raise ValueError(f"pool arms differ in {key}")
    for arm in ARMS[1:]:
        run = runs[arm]
        gaps.extend(f"{arm}: {g}" for g in (run.get("provenance") or {}).get("evidence_gaps", []))
        gaps.extend(f"{arm}: {g}" for g in pool_read_gaps(run))
    local_only = records["local-low"].get("local_client_only", False)
    if any(records[a].get("local_client_only", False) for a in ARMS[1:]):
        raise ValueError("pool arms require an A worker")
    pool_workers = records["pool-low"]["worker_count"]
    if records["pool-high"]["worker_count"] != pool_workers:
        raise ValueError("pool A worker counts differ")
    if pool_workers < 1:
        gaps.append("no A worker was accounted for in the pool arms")
    if records["local-low"]["worker_count"] != (0 if local_only else pool_workers):
        raise ValueError("A worker count differs from the declared local deployment")
    limits = {r.get("before", {}).get("limit_bytes") for r in records.values()}
    if len(limits) > 1:
        raise ValueError("host memory limits differ")
    if len({r.get("before", {}).get("high_bytes") for r in records.values()}) > 1:
        raise ValueError("host memory.high limits differ")
    groups = [r.get("cgroup_inode") for r in records.values() if r.get("cgroup_inode") is not None]
    if len(groups) != len(set(groups)):
        gaps.append("reused A cgroup; peak or worker cache may cover an earlier run")
    limit = next(iter(limits))
    if low["verify"]:
        gaps.append("verification enabled; run a separate timing comparison")
    high_live = high["capacity"]["observed_peak_active"]
    if high_live <= low["max_active"]:
        gaps.append("offered load never crossed the local admission limit")
    per = high["capacity"]["initial_kv_bytes_per_request"]
    if limit is None or high_live * per <= limit:
        gaps.append("simultaneous full local backing was not shown to exceed the hard A limit")
    local_cap = low["max_active"]
    local_peak = low["capacity"]["observed_peak_active"]
    reached = local_peak == local_cap
    next_history = (local_cap + 1) * per
    exceeds = None if limit is None else next_history > limit
    if limit is not None and local_peak * per > limit:
        gaps.append("local completed active histories exceed the reported hard limit; verify charging")
    for arm in ("pool-low", "pool-high"):
        cap = runs[arm]["capacity"]
        pre = cap.get("owner_checked_pages")
        if not pre or cap.get("owner_only_pages_at_admission") != pre or pre != runs[arm]["data"]["created_objects"]:
            gaps.append(f"{arm}: missing initial owner-only placement")
        replicas = cap.get("consumer_replica_pages_after_read")
        sampled = cap.get("post_read_checked_pages")
        if not sampled or replicas is None or not 0 <= replicas <= sampled:
            gaps.append(f"{arm}: post-read A replica count unavailable")
    def slo_limits(run):
        slo = run["replay"].get("slo", {})
        return slo.get("ttft_proxy_limit_ms"), slo.get("tpot_limit_ms")

    if any(slo_limits(run) != slo_limits(low) for run in (matched, high)):
        raise ValueError("SLO thresholds differ")
    metrics = ("decode_active_tokens_per_s", "tokens_per_s", "requests_per_s", "queue_ms", "ttft_proxy_ms", "tpot_ms", "itl_ms")
    return {
        "status": "FUNCTIONAL_ONLY" if gaps else "BOUNDED_HOST_REPLAY", "evidence_gaps": gaps,
        "comparison_kind": "deployment_level" if local_only else "path_matched",
        "local_admission": {
            "configured": local_cap, "observed_peak": local_peak, "reached_configured": reached,
            "next_full_histories_bytes": next_history, "next_exceeds_hard_limit": exceeds,
            "scope": "maximum_full_history_concurrency" if reached and exceeds and not gaps else "selected_concurrency_only",
        },
        "host_limit_bytes": limit, "peak_active_full_local_kv_lower_bound_bytes": high_live * per,
        "trace_id": low["capacity"]["trace_id"],
        "arms": {arm: {"capacity": run["capacity"], "slo": run["replay"].get("slo"), "metrics": {k: run["replay"][k] for k in metrics},
                        "cgroup_before": records[arm].get("before"), "cgroup_after": records[arm].get("after"),
                        "event_deltas": records[arm].get("event_deltas"),
                        "cuda_peak_allocated_bytes": run.get("cuda_peak_allocated_bytes"),
                        "peak_window_bytes": run.get("peak_window_bytes"),
                        "local_memory": run.get("local_memory"), "local_copy": run.get("local_copy"),
                        "selected_onload_bytes": run["data"]["selected_onload_bytes"],
                        "process_maxrss_bytes": run.get("process_maxrss_bytes")}
                 for arm, run in runs.items()},
    }


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    commands = p.add_subparsers(dest="action", required=True)
    plan_cmd = commands.add_parser("plan")
    for name in ("host-limit-bytes", "a-non-kv-reserve-bytes", "request-bytes", "pool-budget-bytes",
                 "pool-window-bytes", "active-high"):
        plan_cmd.add_argument("--" + name, required=True, type=int)
    cap = commands.add_parser("capture")
    cap.add_argument("--arm", required=True, choices=ARMS)
    cap.add_argument("--cgroup", type=Path)
    cap.add_argument("--a-worker-pid", type=int, action="append", default=[])
    cap.add_argument("--local-client-only", action="store_true",
                     help="measure local-low in a fresh A scope without a DataSystem worker")
    cap.add_argument("--environment-id")
    cap.add_argument("--output", type=Path, required=True)
    cap.add_argument("command", nargs=argparse.REMAINDER)
    comp = commands.add_parser("compare")
    for arm in ARMS:
        comp.add_argument("--" + arm, required=True, type=Path)
    comp.add_argument("--require-pressure", action="store_true")
    args = p.parse_args(argv)
    if args.action == "plan":
        report = plan(args.host_limit_bytes, args.a_non_kv_reserve_bytes, args.request_bytes,
                      args.pool_budget_bytes, args.pool_window_bytes, args.active_high)
        print(json.dumps(report))
        return 0 if report["status"] == "READY" else 2
    if args.action == "capture":
        if args.command[:1] != ["--"] or len(args.command) < 2:
            p.error("pass -- followed by the replay command")
        if len(set(args.a_worker_pid)) != len(args.a_worker_pid):
            p.error("A worker PIDs must be distinct")
        if args.local_client_only and (args.arm != "local-low" or args.a_worker_pid):
            p.error("--local-client-only requires local-low with no A worker PID")
        with args.output.open("x") as dest:
            report = capture(args.cgroup, args.a_worker_pid, args.command[1:], args.environment_id, args.arm,
                             local_client_only=args.local_client_only)
            json.dump(report, dest)
            dest.write("\n")
        if report["returncode"]:
            return 1
        return 0
    files = {arm: getattr(args, arm.replace("-", "_")) for arm in ARMS}
    report = compare({arm: json.loads(path.read_text()) for arm, path in files.items()})
    print(json.dumps(report))
    return 77 if args.require_pressure and report["status"] != "BOUNDED_HOST_REPLAY" else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError) as error:
        print(json.dumps({"status": "INVALID", "reason": str(error)}), file=sys.stderr)
        sys.exit(2)
