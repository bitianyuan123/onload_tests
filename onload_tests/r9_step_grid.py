"""Generate one-factor write and READ policies without mixing token and page visibility."""

import argparse
import json
from pathlib import Path

from . import residency_matched as matched, residency_matrix as matrix
from .r9_seal_grid import grid as seals


def grid(case, work, shared, *, join_requests=0):
    ref = matched.plan(case, workload=work, shared_policy=shared)
    args = ref["workload"]
    budget = 2 * ref["final_kv_bytes_per_request"]
    layers = min(4, args["layers"])
    base = dict(shared.get("env", {}), HISPARSE_PRIVATE_TAIL_BYTES=0, HISPARSE_PRIVATE_DATA_RECEIPT=1,
                HISPARSE_INTEGRITY_MODE=1, HISPARSE_READ_POLICY=3)
    retirement = dict(HISPARSE_RETIRE_BYTES=budget, HISPARSE_ASYNC_CLOSE_DEPTH=2)
    result = {}

    def add(name, flags):
        policies = {arm: dict(shared, env=dict(base, **flags)) for arm in matched.PAIR}
        result[name] = policies

    def step(name, width, depth, **extra):
        add(name, dict(HISPARSE_DELTA_LAYERS=width, HISPARSE_DELTA_DEPTH=depth, **extra))

    if args["steps"] >= args["page_rows"] > 1:
        sealed = seals(case, work, shared, extended=True)["g4d1"]
        result["page"] = sealed
        result["page-close"] = {k: dict(v, env=dict(v["env"], **retirement)) for k, v in sealed.items()}
    step("row", 1, 1)
    step("pipe", 1, 2)
    step("grant", 1, 2, HISPARSE_DELTA_PREPARE_STEP=1)
    step("group", layers, 2)
    step("bound", layers, 2, HISPARSE_DELTA_BOUND=1)
    step("close", layers, 2, HISPARSE_DELTA_BOUND=1, **retirement)
    step("nx", layers, 2, HISPARSE_DELTA_BOUND=1, HISPARSE_DELTA_NX_WORKERS=4, **retirement)
    step("publish", layers, 2, HISPARSE_DELTA_BOUND=1, HISPARSE_PUBLISH_LAYERS=4,
         HISPARSE_PUBLISH_WORKERS=4, **retirement)
    for policies in result.values():
        if join_requests:
            direct = policies["required"]
            policies["pull-gpu"] = dict(direct, env=dict(direct["env"], HISPARSE_PULL_JOIN_REQUESTS=join_requests))
        for paths in ("full", "direct"):
            matched.plan(case, group="strategy", workload=work, read_matrix=paths, policies=policies,
                         join_read=True, rounds=1)
    for name, flags in (("cow", {}), ("cow-retire", retirement)):
        policy = dict(staged=dict(shared, env=dict(base, **flags)))
        matrix.plan(case, ["staged"], args, policy, rounds=1)
        result[name] = policy
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=matrix.CASES, default="screen")
    parser.add_argument("--workload", required=True, type=Path)
    parser.add_argument("--shared-policy", type=Path)
    parser.add_argument("--join-requests", type=int, default=0)
    parser.add_argument("--out", required=True, type=Path)
    a = parser.parse_args()
    sets = grid(a.case, json.loads(a.workload.read_bytes()),
                json.loads(a.shared_policy.read_bytes()) if a.shared_policy else {},
                join_requests=a.join_requests)
    a.out.mkdir(mode=0o700)
    for name, policies in sets.items():
        (a.out / (name + ".json")).write_text(json.dumps(policies, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
