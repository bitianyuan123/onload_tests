"""Run the small DRAM and GPU topology probes before collecting field benchmarks."""

import argparse
import json
from pathlib import Path
import subprocess
import sys


TOPOLOGIES = {"first": (0,), "second": (1,), "both": (0, 1)}


def probe_plan(args):
    base = json.loads(args.config.read_bytes())
    options = base.get("rh2d_multirail", {})
    if base.get("rh2d_mode") != "required" or base.get("rh2d_provider") != "multirail":
        raise ValueError("use the required multirail configuration of the test deployment")
    if (len(args.rail) != 2 or len(set(args.rail)) != 2 or not set(args.rail).issubset(options.get("rails", []))
            or not args.run_id.strip() or not args.owner_id.strip() or not args.consumer_id.strip()
            or args.owner_id == args.consumer_id):
        raise ValueError("specify two distinct configured connections, two worker identities and a new run ID")
    counters = args.traffic_counter
    if len(set(counters)) != len(counters) or len(counters) != (0 if args.endpoint_only else 2):
        raise ValueError("provide distinct A RX counters in rail order, or choose --endpoint-only")
    if (args.message_bytes < max(2, options.get("stripe_threshold_bytes", 65536))
            or args.total_depth < 2 or args.total_depth % 2 or args.total_depth > options.get("queue_depth", 8)
            or min(args.counter_unit_bytes, args.min_traffic_bytes) < 1):
        raise ValueError("size must reach the stripe threshold; use an even total depth supported by either single rail and positive counter units")
    jobs = []
    for target in ("dram", "gpu"):
        for topology, indices in TOPOLOGIES.items():
            name = target + "-" + topology
            run_id = args.run_id + "-" + name
            rails = [args.rail[i] for i in indices]
            command = [sys.executable, "-m", "onload_tests.rail_field", "--config", str(args.config),
                       "--target", target, "--owner-id", args.owner_id, "--consumer-id", args.consumer_id,
                       "--run-id", run_id, "--iterations", "1", "--warmup", "0", "--concurrency", "1",
                       "--message-bytes", str(args.message_bytes), "--total-depth", str(args.total_depth),
                       "--counter-unit-bytes", str(args.counter_unit_bytes), "--min-traffic-bytes", str(args.min_traffic_bytes)]
            for i in indices:
                command.extend(["--rail", args.rail[i]])
                if not args.endpoint_only:
                    command.extend(["--traffic-counter", str(counters[i])])
            if args.endpoint_only:
                command.append("--endpoint-only")
            if target == "gpu":
                command.append("--single-gpu-view")
            jobs.append(dict(name=name, target=target, topology=topology, rails=rails, run_id=run_id, command=command))
    return jobs


def collect(job, directory, endpoint_only):
    path = directory / (job["name"] + ".json")
    with path.open("x") as out, path.with_suffix(".stderr").open("x") as err:
        rc = subprocess.run(job["command"], stdout=out, stderr=err).returncode
    receipt = dict(run_id=job["run_id"], file=path.name, returncode=rc)
    try:
        raw = json.loads(path.read_text())
        if (raw["run_id"] != job["run_id"] or raw["rails"] != job["rails"] or raw["target"] != job["target"]
                or raw["physical_counters_requested"] is not (not endpoint_only)):
            raise ValueError("child result does not match the requested operation")
        if rc == 77 and raw["status"] == "BLOCKED":
            return dict(**receipt, status="BLOCKED")
        expected = ("GPU_VIEW_VERIFIED" if job["target"] == "gpu" else
                    "FUNCTIONAL_ONLY" if endpoint_only else "MEASURED")
        if (rc or raw["status"] != expected or raw["iterations"] != 1 or raw["warmup"] != 0
                or raw["concurrency"] != 1 or (job["target"] == "gpu" and not raw["result"]["single_gpu_view"])):
            raise ValueError("operation did not produce the expected successful probe")
    except (ValueError, KeyError, TypeError) as exc:
        return dict(**receipt, status="FAILED", reason=str(exc))
    return dict(**receipt, status="VERIFIED")


def run(args, jobs):
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    rows = {}
    result = dict(status="IN_PROGRESS", run_id=args.run_id, endpoint_only=args.endpoint_only,
                  device_payload_overlap="UNASSESSED", probes=rows)
    summary = args.out / "summary.json"

    def save():
        tmp = summary.with_suffix(".tmp")
        tmp.write_text(json.dumps(result, indent=2) + "\n")
        tmp.replace(summary)

    save()
    for job in jobs:
        name, target = job["name"], job["target"]
        if job["topology"] == "both" and any(rows[target + "-" + t]["status"] != "VERIFIED" for t in ("first", "second")):
            rows[name] = dict(status="DEPENDENCY_BLOCKED", run_id=job["run_id"])
        else:
            rows[name] = dict(status="IN_PROGRESS", run_id=job["run_id"])
            save()
            try:
                rows[name] = collect(job, args.out, args.endpoint_only)
            except OSError as exc:
                rows[name] = dict(status="FAILED", reason=type(exc).__name__, run_id=job["run_id"])
            if rows[name]["status"] == "FAILED":
                result["status"] = "FAILED"
                save()
                return result
        save()
    result["status"] = "GPU_VIEW_PROBES_COMPLETE" if rows["gpu-both"]["status"] == "VERIFIED" else "BLOCKED"
    save()
    return result


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("plan", "run"))
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True, help="new private output directory for run")
    for name in ("owner-id", "consumer-id", "run-id"):
        p.add_argument("--" + name, required=True)
    p.add_argument("--rail", action="append", required=True)
    p.add_argument("--traffic-counter", type=Path, action="append", default=[])
    p.add_argument("--endpoint-only", action="store_true")
    p.add_argument("--message-bytes", type=int, default=8 << 20)
    p.add_argument("--total-depth", type=int, default=2)
    p.add_argument("--counter-unit-bytes", type=int, default=1)
    p.add_argument("--min-traffic-bytes", type=int, default=1)
    args = p.parse_args(argv)
    try:
        jobs = probe_plan(args)
        result = dict(status="PLAN", probes=jobs) if args.action == "plan" else run(args, jobs)
        print(json.dumps(result))
        return {"PLAN": 0, "GPU_VIEW_PROBES_COMPLETE": 0, "BLOCKED": 77, "FAILED": 1}[result["status"]]
    except (ValueError, TypeError, OSError, KeyError, AttributeError) as exc:
        print(json.dumps(dict(status="INVALID", reason=str(exc))), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
