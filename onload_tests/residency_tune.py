"""Select training candidates with explicit CPU and throughput guardrails. Always retest on a held-out trace."""
import argparse
import json
from pathlib import Path
from statistics import stdev, mean
import sys

from .residency_matrix import ARMS, _hash, compare, require


def select(directories, arms, *, cpu_pct=5, throughput_pct=3, itl_pct=5, cv_pct=5):
    require(len(directories) >= 2 and arms and set(arms) <= set(ARMS[2:]), "supply baseline and candidates")
    require(all(0 <= x < 100 for x in (cpu_pct, throughput_pct, itl_pct, cv_pct)), "invalid percentage")
    results, identities, selected, trials = {}, {}, {}, set()
    for path in directories:
        p = json.loads((path / "plan.json").read_bytes())
        require(p["rounds"] >= 3 and not p["diagnostic"] and p["trial_id"] not in trials,
                "expected independent uninstrumented runs with at least 3 repeats")
        trials.add(p["trial_id"])
        report = compare(path)
        for arm in arms:
            require(arm in p["arms"], "every matrix must contain each requested arm")
            data = json.loads((path / ("check-" + arm + ".json")).read_bytes())
            ids = data["provenance"]
            replay = data["replay"]
            key = (_hash(p["workload"]), replay["trace_id"], replay["batch_schedule_id"], ids["software_id"],
                   ids["client_id"], ids["residency_environment_id"], ids["route_config_id"], data["gpu"],
                   p["rounds"], arm == "required" and bool(p["policies"][arm]["host_cache_bytes"]))
            require(identities.setdefault(arm, key) == key, "mixed workload, SDK, route, machine or pure/hybrid modes")
            summary = report["medians"][arm]
            require(summary["samples"] >= 1000 and summary["steady_itl_samples"] >= 1000,
                    "need at least 1000 steady layers and ITLs per trial")
            rows = report["trials"][arm]
            cv = {}
            for name in ("onload_p99_ms", "steady_itl_p99_ms", "tokens_per_s"):
                values = [r[name] for r in rows]
                require(mean(values) > 0, "zero cost or throughput")
                cv[name] = 100 * stdev(values) / mean(values)
            results.setdefault(arm, []).append(dict(plan_id=report["plan_id"], cv_pct=cv, metrics=summary,
                                                      policy=p["policies"][arm]))
    for arm, candidates in results.items():
        base = candidates[0]["metrics"]
        for entry in candidates:
            m = entry["metrics"]
            rejected = []
            if max(entry["cv_pct"].values()) > cv_pct:
                rejected.append("variation")
            if m["cpu_ms_per_token"] > base["cpu_ms_per_token"] * (1 + cpu_pct / 100):
                rejected.append("cpu")
            if m["tokens_per_s"] < base["tokens_per_s"] * (1 - throughput_pct / 100):
                rejected.append("throughput")
            if m["steady_itl_p99_ms"] > base["steady_itl_p99_ms"] * (1 + itl_pct / 100):
                rejected.append("itl")
            entry["excluded"] = rejected
        require(not candidates[0]["excluded"], f"unstable {arm} baseline, repeat before selection")
        best = min((c for c in candidates if not c["excluded"]),
                   key=lambda c: (c["metrics"]["onload_p99_ms"], c["metrics"]["steady_itl_p99_ms"],
                                  -c["metrics"]["tokens_per_s"]))
        selected[arm] = best["policy"]
    return dict(status="TRAINING_ONLY", candidates=results, policies=selected)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--matrix", type=Path, action="append", required=True)
    parser.add_argument("--arms", default="ds-local,staged,required")
    parser.add_argument("--save", type=Path, required=True)
    for name, limit in (("cpu", 5), ("throughput", 3), ("itl", 5), ("cv", 5)):
        parser.add_argument(f"--{name}-pct", default=limit, type=float)
    a = parser.parse_args(argv)
    try:
        result = select(a.matrix, a.arms.split(","), cpu_pct=a.cpu_pct, throughput_pct=a.throughput_pct,
                        itl_pct=a.itl_pct, cv_pct=a.cv_pct)
        with a.save.open("x") as stream:
            json.dump(result["policies"], stream, allow_nan=False, indent=2)
        print(json.dumps(result, allow_nan=False))
    except (OSError, ValueError, TypeError, KeyError, ZeroDivisionError) as exc:
        print(f"Selection rejected: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
