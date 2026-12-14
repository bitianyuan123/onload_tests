"""Run the live two-route gate, then collect paired cells in a site's fresh worker scopes."""

import argparse
import fcntl
import hashlib
import hmac
import json
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

from . import replay_evidence, route_matrix


def conditions(args):
    key = args.evidence_key_file.read_bytes()
    if len(key) < 32:
        raise ValueError("use the same site evidence key (at least 32 bytes) as the replay")
    cfg = replay_evidence.resolve_client_options(json.loads(args.config.read_bytes()))
    manifest = json.loads(args.deployment_manifest.read_bytes())
    if (not isinstance(manifest, dict) or type(manifest.get("schema")) is not int or manifest["schema"] != 1
            or not replay_evidence._valid_section(manifest.get("software"), replay_evidence.SOFTWARE_FIELDS)
            or not replay_evidence._valid_section(manifest.get("deployment"), replay_evidence.DEPLOYMENT_FIELDS)):
        raise ValueError("incomplete site deployment manifest")
    root = Path(__file__).resolve().parents[1]
    code = hashlib.sha256()
    for folder in ("onload_tests", "hisparse_onload"):
        for source in sorted((root / folder).glob("*.py")):
            if not source.name.startswith("test_"):
                code.update(source.name.encode() + b"\0" + hashlib.sha256(source.read_bytes()).digest())
    env = {k: os.environ.get(k) for k in replay_evidence._TUNING_VARIABLES}
    value = [cfg, manifest, args.environment_id, args.owner_id, args.consumer_id, code.hexdigest(),
             sys.executable, sorted(os.sched_getaffinity(0)), env]
    return hmac.new(key, json.dumps(value, sort_keys=True).encode(), hashlib.sha256).hexdigest()


def execute_step(directory, label, module, flags):
    with (directory / (label + ".json")).open("x") as out, (directory / (label + ".stderr")).open("x") as err:
        rc = subprocess.run([sys.executable, "-m", "onload_tests." + module, *flags], stdout=out, stderr=err).returncode
    if rc == 0 or (rc == 77 and label.endswith("-preflight")):
        return rc, json.loads((directory / (label + ".json")).read_bytes())
    return rc, {}


def gate_arm(directory, args, mode):
    cfg = ["--config", str(args.config), "--mode", mode]
    run_id = uuid4().hex
    worker = ["--owner-id", args.owner_id, "--consumer-id", args.consumer_id, "--run-id", run_id]
    workload = ["--backend", "datasystem", "--source", "pool", "--rows", "8", "--width", "16",
                "--pages", "3", "--topk", "4", "--pages-per-step", "2", "--iterations", "4",
                "--warmup", "0", "--bench-workload", "attention"]
    steps = [
        ("preflight", "provider_preflight", cfg),
        ("view", "provider_view_probe", cfg + worker),
        ("smoke", "two_host", cfg + worker + workload + ["--device", "cuda", "--phase", "all"]),
        ("purge", "two_host", cfg + worker + workload + ["--device", "cpu", "--phase", "purge"]),
    ]
    for label, module, flags in steps:
        rc, result = execute_step(directory, f"{mode}-{label}", module, flags)
        if label == "preflight" and rc == 77 and result.get("status") == "BLOCKED":
            reasons = {check.get("detail") for check in result.get("checks", []) if check.get("status") == "BLOCKED"}
            if reasons == {"native_capability_unconfirmed_without_session"}:
                continue
        if rc:
            return dict(status="BLOCKED" if rc == 77 else "FAILED", step=label, returncode=rc, run_id=run_id)
        if label == "preflight":
            valid = result.get("status") == "PREFLIGHT_OK" and result.get("mode") == mode
        elif label == "view":
            valid = (result.get("status") == "OK" and result.get("mode") == mode
                     and result.get("initial_placement_checked") is True and result.get("private_request_closed") is True
                     and result.get("checked_guard_bytes") == 320 and result.get("selected_bytes") == 256
                     and result.get("window_bytes") == 0 and result.get("route_pages", {}).get("rh2d_fallback") == 0
                     and ((mode == "staged" and result.get("materialized_bytes") == 1024)
                          or (mode == "required" and result.get("materialized_bytes") == 0
                              and result.get("route_pages", {}).get("rh2d") == 1
                              and result.get("sampled_consumer_replica_after_read") is False)))
        elif label == "smoke":
            check = result.get("check", {})
            valid = (result.get("run_id") == run_id and result.get("rh2d_mode") == mode
                     and result.get("device") == "cuda" and result.get("prefill_pages") == 3
                     and check.get("matched_tokens") == 24 and check.get("attention") == "passed")
        else:
            valid = result.get("run_id") == run_id and result.get("purged_test_pages") == 3
        if not valid:
            return dict(status="FAILED", step=label, reason="unexpected evidence in command output", run_id=run_id)
    return dict(status="VERIFIED", run_id=run_id)


def gate(args):
    identity = conditions(args)
    directory = args.out / "gates" / uuid4().hex
    directory.mkdir(mode=0o700, parents=True)
    arms = {}
    staged_only = getattr(args, "routes", "both") == "staged"
    for mode in (("staged",) if staged_only else route_matrix.MODES):
        arms[mode] = gate_arm(directory, args, mode)
        if arms[mode]["status"] == "FAILED":
            break
    if identity != conditions(args):
        raise ValueError("deployment or configuration changed during live checks")
    statuses = [arm["status"] for arm in arms.values()]
    ready = "STAGED_FUNCTIONAL_READY" if staged_only else "PAIRED_FUNCTIONAL_READY"
    status = "FAILED" if "FAILED" in statuses else "BLOCKED" if "BLOCKED" in statuses else ready
    result = dict(status=status, condition_id=identity, modes=arms, device_payload_overlap="UNASSESSED",
                  report=str(directory / "readiness.json"))
    Path(result["report"]).write_text(json.dumps(result, indent=2) + "\n")
    return result


def scope_settings(args):
    hooks = {name: hashlib.sha256(Path(os.environ[name]).read_bytes()).hexdigest()
             for name in ("HS_A_WORKER_START", "HS_A_WORKER_FINISH") if os.environ.get(name)}
    return dict(scope_runner_sha256=hashlib.sha256(args.scope_runner.read_bytes()).hexdigest(),
                worker_hooks=hooks, scope_limit=os.environ.get("HS_MEMORY_MAX_BYTES"),
                slo_ms=[args.ttft_slo_ms, args.tpot_slo_ms])


def sweep(args):
    observations = json.loads(args.gate.read_bytes())
    identity = conditions(args)
    if observations["condition_id"] != identity:
        raise ValueError("gate conditions differ from the sweep; run a fresh gate")
    if observations["status"] != "PAIRED_FUNCTIONAL_READY":
        status = "BLOCKED" if observations["status"] == "STAGED_FUNCTIONAL_READY" else observations["status"]
        return {"status": status, "reason": "live paired gate did not pass", "modes": observations["modes"]}
    arms = observations.get("modes", {})
    if (set(arms) != set(route_matrix.MODES)
            or any(a.get("status") != "VERIFIED" or not a.get("run_id") for a in arms.values())
            or len({a["run_id"] for a in arms.values()}) != len(arms)):
        raise ValueError("incomplete independent live gate receipts")
    if args.owner_id == args.consumer_id:
        raise ValueError("expected distinct worker identities")
    cells = list(route_matrix.CELLS) if args.all_cells else list(dict.fromkeys(args.cell or ["split"]))
    args.out.mkdir(parents=True, exist_ok=True)
    with (args.out / ".campaign.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = args.out / "campaign.json"
        tag = {"condition_id": identity, **scope_settings(args)}
        if not state.exists():
            if any((args.out / cell).exists() for cell in route_matrix.CELLS):
                raise ValueError("choose a new campaign directory for previously unbound captures")
            with state.open("x") as f:
                json.dump(tag, f)
        elif json.loads(state.read_bytes()) != tag:
            raise ValueError("use a new output directory for changed capture conditions")
        return run_cells(args, cells, tag)


def run_cells(args, cells, tag):
    runner = str(args.scope_runner.resolve(strict=True))
    order = route_matrix.plan("split")["order"]
    results = {}
    for cell in cells:
        for job in order:
            mode, phase = job["mode"], job["phase"]
            path = route_matrix.capture_path(args.out, cell, phase, mode)
            receipt = path.with_suffix(".scope-ok")
            pending = path.with_suffix(".pending")
            if pending.exists():
                raise ValueError(f"reconcile incomplete worker scope before recollecting {path}")
            fresh = not path.exists()
            if fresh:
                if receipt.exists():
                    raise ValueError(f"missing capture for {receipt}")
                path.parent.mkdir(exist_ok=True)
                with pending.open("x") as file:
                    file.write("Worker scope completion has not been confirmed.\n")
                flags = ["--out", str(args.out), "--cell", cell, "--phase", phase, "--mode", mode,
                         "--config", str(args.config), "--environment-id", args.environment_id,
                         "--owner-id", args.owner_id, "--consumer-id", args.consumer_id,
                         "--deployment-manifest", str(args.deployment_manifest),
                         "--evidence-key-file", str(args.evidence_key_file)]
                if args.ttft_slo_ms is not None:
                    flags.extend(["--ttft-slo-ms", str(args.ttft_slo_ms), "--tpot-slo-ms", str(args.tpot_slo_ms)])
                rc = subprocess.run([runner, sys.executable, "-m", "onload_tests.route_matrix", "run", *flags],
                                    stdout=sys.stderr).returncode
                if rc:
                    return dict(status="FUNCTIONAL_ONLY" if rc == 77 else "FAILED", cell=cell, **job,
                                capture=str(path), returncode=rc)
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            if not fresh and (not receipt.exists() or receipt.read_text() != digest):
                raise ValueError(f"scope completion or capture digest unconfirmed for {path}")
            record = route_matrix.read_capture(args.out, cell, phase, mode)
            gaps = route_matrix.arm_gaps(record, mode, phase == "check")
            if gaps:
                return dict(status="FUNCTIONAL_ONLY", cell=cell, **job, gaps=gaps, capture=str(path))
            if fresh:
                if {"condition_id": conditions(args), **scope_settings(args)} != tag:
                    raise ValueError("capture conditions changed during the scope")
                with receipt.open("x") as file:
                    file.write(digest)
                pending.unlink()
        result = route_matrix.summarize(args.out, cell)
        if {"condition_id": conditions(args), **scope_settings(args)} != tag:
            raise ValueError("capture conditions changed during the sweep")
        summary = args.out / cell / "comparison.json"
        summary.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
        results[cell] = str(summary)
        if result["status"] != "MATCHED_ROUTE_REPLAY":
            return dict(status=result["status"], comparisons=results)
    return dict(status="MATCHED_ROUTE_REPLAY", comparisons=results)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    subs = p.add_subparsers(dest="action", required=True)
    live, collect = subs.add_parser("gate"), subs.add_parser("sweep")
    for sub in (live, collect):
        for name in ("out", "config", "deployment-manifest", "evidence-key-file"):
            sub.add_argument("--" + name, type=lambda s: Path(s).resolve(), required=True)
        for name in ("environment-id", "owner-id", "consumer-id"):
            sub.add_argument("--" + name, required=True)
    live.add_argument("--routes", choices=("both", "staged"), default="both",
                      help="stage-only workflows can gate host reads without invoking GPU direct write")
    collect.add_argument("--gate", type=Path, required=True, help="readiness.json from the live gate")
    collect.add_argument("--scope-runner", type=Path, required=True, help="launch command in a fresh A worker scope")
    cells = collect.add_mutually_exclusive_group()
    cells.add_argument("--cell", choices=route_matrix.CELLS, action="append")
    cells.add_argument("--all-cells", action="store_true")
    collect.add_argument("--ttft-slo-ms", type=float)
    collect.add_argument("--tpot-slo-ms", type=float)
    args = p.parse_args(argv)
    try:
        if args.owner_id == args.consumer_id:
            raise ValueError("owner and consumer must be distinct")
        if args.action == "sweep" and (args.ttft_slo_ms is None) != (args.tpot_slo_ms is None):
            raise ValueError("supply both SLO limits together")
        result = gate(args) if args.action == "gate" else sweep(args)
        print(json.dumps(result, allow_nan=False))
        return {"PAIRED_FUNCTIONAL_READY": 0, "STAGED_FUNCTIONAL_READY": 0, "MATCHED_ROUTE_REPLAY": 0, "BLOCKED": 77,
                "FUNCTIONAL_ONLY": 77, "FAILED": 1}[result["status"]]
    except (OSError, ValueError, TypeError, KeyError) as exc:
        print(json.dumps(dict(status="INVALID", reason=str(exc))), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
