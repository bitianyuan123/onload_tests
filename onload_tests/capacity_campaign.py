"""Collect frozen capacity points and attest the completion of each field scope."""

import argparse
import fcntl
import hashlib
import json
from pathlib import Path
import subprocess
import sys

from . import capacity_sweep, field_campaign, replay_pressure


def frozen_points(plan_path):
    plan = json.loads(plan_path.read_bytes())
    if plan.get("status") != "PLAN" or plan["order"] != capacity_sweep.job_order() or not plan["points"]:
        raise ValueError("expected frozen capacity sweep plan and phase order")
    cells = set()
    for point in plan["points"]:
        cell = capacity_sweep.point_name(point["workload"]["context_rows"], point["requested_high_active"])
        directory = plan_path.parent / cell
        if cell in cells or point != capacity_sweep.read_point(directory / "point.json"):
            raise ValueError("duplicate capacity point or mismatched point file")
        cells.add(cell)
        yield directory, point


def check_gate(gate, routes, identity):
    if gate["condition_id"] != identity:
        raise ValueError("live gate conditions differ from capacity campaign")
    needed = ("staged", "required") if routes == "both" else ("staged",)
    modes = gate.get("modes", {})
    if gate["status"] == "STAGED_FUNCTIONAL_READY":
        if set(modes) != {"staged"} or modes["staged"].get("status") != "VERIFIED" or not modes["staged"].get("run_id"):
            raise ValueError("incomplete staged-only live gate evidence")
        return None if routes == "staged" else "BLOCKED"
    if gate["status"] == "FAILED" or any(modes.get(m, {}).get("status") == "FAILED" for m in needed):
        return "FAILED"
    if any(modes.get(m, {}).get("status") != "VERIFIED" for m in needed):
        return "BLOCKED"
    ids = [modes[m].get("run_id") for m in needed]
    if not all(ids) or len(set(ids)) != len(ids):
        raise ValueError("incomplete independent live gate evidence")
    if gate["status"] != "PAIRED_FUNCTIONAL_READY" and (routes == "both" or gate["status"] != "BLOCKED"):
        raise ValueError("inconsistent live gate status")
    return None


def capture_job(args, directory, point, phase, variant, tag):
    path = directory / f"{phase}-{variant}.json"
    receipt = path.with_suffix(".scope-ok")
    pending = path.with_suffix(".pending")
    if path.exists() or receipt.exists() or pending.exists():
        capacity_sweep.verify_receipt(path)
    else:
        with pending.open("x") as file:
            file.write("Scope completion has not been confirmed.\n")
        flags = ["--point", str(directory / "point.json"), "--phase", phase, "--variant", variant,
                 "--config", str(args.config), "--owner-id", args.owner_id, "--consumer-id", args.consumer_id,
                 "--environment-id", args.environment_id, "--deployment-manifest", str(args.deployment_manifest),
                 "--evidence-key-file", str(args.evidence_key_file)]
        result = subprocess.run([str(args.scope_runner), sys.executable, "-m", "onload_tests.capacity_sweep",
                                 "run", *flags], stdout=sys.stderr)
        if result.returncode:
            return {"status": "FUNCTIONAL_ONLY" if result.returncode == 77 else "FAILED",
                    "returncode": result.returncode, "capture": str(path)}
    record = capacity_sweep.read_capture(directory, point, phase, variant)
    run = record["run"]
    gaps = replay_pressure.capture_gaps(record)
    if run["backend"] == "datasystem":
        gaps.extend(replay_pressure.pool_read_gaps(run))
        gaps.extend(run.get("provenance", {}).get("evidence_gaps", ["missing provenance"]))
    if gaps:
        return {"status": "FUNCTIONAL_ONLY", "capture": str(path), "evidence_gaps": gaps}
    if pending.exists():
        if conditions(args) != tag or capacity_sweep.read_point(directory / "point.json") != point:
            raise ValueError("capacity conditions changed during the scope")
        with receipt.open("x") as file:
            file.write(hashlib.sha256(path.read_bytes()).hexdigest())
        pending.unlink()
    return None


def conditions(args):
    return {"condition_id": field_campaign.conditions(args), **field_campaign.scope_settings(args),
            "plan_sha256": hashlib.sha256(args.plan.read_bytes()).hexdigest()}


def campaign(a):
    points = list(frozen_points(a.plan))
    a.ttft_slo_ms = points[0][1]["ttft_slo_ms"]
    a.tpot_slo_ms = points[0][1]["tpot_slo_ms"]
    tag = conditions(a)
    status = check_gate(json.loads(a.gate.read_bytes()), a.routes, tag["condition_id"])
    if status:
        return {"status": status, "reason": "required live gate checks did not succeed", "routes": a.routes}
    state = a.plan.parent / "capacity-campaign.json"
    with (a.plan.parent / ".capacity-campaign.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if state.exists():
            if json.loads(state.read_bytes()) != tag:
                raise ValueError("capacity release, plan or scope differs; use a new collection")
        else:
            for directory in a.plan.parent.glob("ctx-*-high-*"):
                if any(p for p in directory.iterdir() if p.name != "point.json"):
                    raise ValueError("choose a fresh campaign directory for existing manual or incomplete captures")
            with state.open("x") as file:
                json.dump(tag, file)
        completed, unavailable = 0, []
        for directory, point in points:
            for job in capacity_sweep.job_order():
                variant = job["variant"]
                if a.routes == "staged" and variant.startswith("required"):
                    continue
                blockers = point["variants"][variant]["blockers"]
                if blockers:
                    if job["phase"] == "check":
                        unavailable.append({"cell": point["cell"], "variant": variant, "reasons": blockers})
                    continue
                result = capture_job(a, directory, point, **job, tag=tag)
                if result:
                    return {**result, "cell": point["cell"], **job}
                completed += 1
        if conditions(a) != tag:
            raise ValueError("field conditions changed during the campaign")
        return {"status": "CAPACITY_SCOPES_COMPLETE" if completed else "BLOCKED",
                "routes": a.routes, "completed_captures": completed, "infeasible_variants": unavailable}


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("plan", "gate", "config", "scope-runner", "deployment-manifest", "evidence-key-file"):
        p.add_argument("--" + key, type=lambda s: Path(s).resolve(), required=True)
    for key in ("owner-id", "consumer-id", "environment-id"):
        p.add_argument("--" + key, required=True)
    p.add_argument("--routes", choices=("staged", "both"), required=True)
    a = p.parse_args(argv)
    try:
        result = campaign(a)
        print(json.dumps(result, allow_nan=False))
        return {"CAPACITY_SCOPES_COMPLETE": 0, "FAILED": 1, "BLOCKED": 77, "FUNCTIONAL_ONLY": 77}[result["status"]]
    except (KeyError, OSError, TypeError, ValueError) as exc:
        print(json.dumps({"status": "INVALID", "reason": str(exc)}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
