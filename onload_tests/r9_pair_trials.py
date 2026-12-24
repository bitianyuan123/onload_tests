"""Pair five interleaved independent R9 runs without changing their eligibility."""
import argparse
from collections import Counter
import json
from pathlib import Path
from statistics import fmean

from .field_archive import strict_json
from .r9_v10_evidence import METRICS, paired, number
from .residency_matched import trial_rows
from .residency_matrix import _hash


def compare(before, after):
    if len(before) != 5 or len(after) != 5 or len({p.resolve() for p in before+after}) != 10:
        raise ValueError("expected ten distinct trial directories")
    shape = None
    trial_ids, run_ids, values, reasons = set(), set(), {}, Counter()
    policies, plans, proofs = {}, {}, {}
    for label, paths in (("A", before), ("B", after)):
        plans[label] = []
        proofs[label] = {}
        for path in paths:
            plan = strict_json((path / "plan.json").read_bytes())
            rows = list(trial_rows(path, "strategy", 5))
            trial = plan["trial_id"]
            if trial in trial_ids:
                raise ValueError("reused trial id")
            trial_ids.add(trial)
            plan_id = _hash(plan)
            if any(row["plan_id"] != plan_id for row in rows):
                raise ValueError("foreign trial plan")
            plans[label].append(plan_id)
            policy = _hash({k: v for k, v in plan.items() if k != "trial_id"})
            if policies.setdefault(label, policy) != policy:
                raise ValueError("policy drift within side")
            if (len(rows) != len(plan["arms"]) or not rows or any(
                    r["phase"] != "r1" or r["diagnostic"] or r["case"] != "origin" for r in rows)):
                raise ValueError("one non-diagnostic origin round per directory required")
            if [r["arm"] for r in rows] != [a for phase, a in plan["jobs"] if phase == "r1"]:
                raise ValueError("wrong trial order")
            counts = {}
            for row in sorted(rows, key=lambda r: r["arm"]):
                arm, m = row["arm"], row["metrics"]
                run = strict_json((path / ("r1-" + arm + ".json")).read_bytes())
                if run["run_id"] in run_ids:
                    raise ValueError("reused run id")
                run_ids.add(run["run_id"])
                proof, replay = run["provenance"], run["replay"]
                if proofs[label].setdefault(arm, proof) != proof:
                    raise ValueError("runtime drift within side")
                reasons.update(row["exclusions"])
                counts[arm] = tuple(number(m, k) for k in (
                    "samples", "steady_batch_samples", "steady_itl_samples", "selected_bytes"))
                counts[arm] += (replay["trace_id"], replay["batch_schedule_id"], proof["placement_id"],
                                run["gpu"], run["torch"], _hash(run["source_layouts"]))
                if min(counts[arm][:3]) < 1000:
                    raise ValueError("insufficient steady samples")
                values.setdefault(arm, {"A": [], "B": []})[label].append(m)
            signature = (plan["workload"], plan["arms"], plan.get("pinned_copy"), counts)
            if shape is not None and signature != shape:
                raise ValueError("workload, arms, placement, device, demand or population drift")
            shape = signature
    changes = {}
    for arm, sides in values.items():
        changes[arm] = {}
        for key in (*METRICS, "tokens_per_s_with_teardown"):
            a, b = ([number(m, key) for m in sides[label]] for label in ("A", "B"))
            if key == "onload_p99_ms" and arm == "hbm" and not any(a+b):
                continue
            changes[arm][key] = dict(before=fmean(a), after=fmean(b), **paired(a, b))
    return dict(scope="paired_estimates_only", plan_ids=plans, policy_ids=policies,
                matching_runtime={arm: proofs["A"][arm] == proofs["B"][arm] for arm in values},
                original_exclusions=reasons, arms=changes)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("before", "after"):
        parser.add_argument("--" + option, nargs=5, required=True, type=Path)
    print(json.dumps(compare(**vars(parser.parse_args())), allow_nan=False, sort_keys=True))


if __name__ == "__main__":
    main()
