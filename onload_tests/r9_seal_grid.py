"""Generate and validate matched staged/required seal policies under one tail budget."""

import argparse
import json
from pathlib import Path

from .residency_matched import plan


def grid(case, workload, shared):
    shape = plan(case, workload=workload, shared_policy=shared)
    w = shape["workload"]
    if not w["decode_writeback"] or w["page_rows"] <= 1 or w["steps"] < w["page_rows"]:
        raise ValueError("the test must cross a seal boundary")
    page = shape["request_kv_bytes"] // (w["context_rows"] // w["page_rows"]) // w["layers"]
    limit = max(page * (w["layers"] * min(w["max_active"], w["requests"]) + 16),
                shared.get("env", {}).get("HISPARSE_PRIVATE_TAIL_BYTES", 0))
    if any("SEAL" in name for name in shared.get("env", {})):
        raise ValueError("supply the common read policy without seal overrides")
    result = {}
    for label, depth, workers, borrow in (("sync", 0, 1, 0), ("d4", 4, 1, 0), ("d16", 16, 1, 0),
                                           ("d16w2", 16, 2, 0), ("d16w2borrow", 16, 2, 1)):
        policies = {}
        for arm in ("staged", "required"):
            env = {**shared.get("env", {}), "HISPARSE_PRIVATE_TAIL_BYTES": limit}
            if depth:
                env.update(HISPARSE_ASYNC_SEAL_DEPTH=depth, HISPARSE_ASYNC_SEAL_WORKERS=workers,
                           HISPARSE_SEAL_BORROW=borrow)
                if arm == "required":
                    env["HISPARSE_DIRECT_ASYNC_SEAL"] = 1
            policies[arm] = dict(shared, env=env)
        plan(case, workload=workload, policies=policies, group="strategy")
        result[label] = policies
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("screen", "origin", "split"), default="screen")
    parser.add_argument("--workload", type=Path)
    parser.add_argument("--shared-policy", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    cases = grid(args.case, json.loads(args.workload.read_bytes()) if args.workload else {},
                 json.loads(args.shared_policy.read_bytes()) if args.shared_policy else {})
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name, policies in cases.items():
        (args.out / (name + ".json")).write_text(json.dumps(policies, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
