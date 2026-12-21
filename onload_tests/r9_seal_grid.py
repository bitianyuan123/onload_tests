"""Generate and validate matched staged/required seal policies under one tail budget."""

import argparse
import json
from pathlib import Path

from .residency_matched import plan


def grid(case, workload, shared, *, extended=False, trace_limit=0):
    if type(trace_limit) is not int or not 0 <= trace_limit <= 4096 or (trace_limit and not extended):
        raise ValueError("group tracing requires --extended and a limit between 1 and 4096")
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
    if extended:
        if any(k in shared.get("env", {}) for k in ("HISPARSE_PRIVATE_DATA_RECEIPT", "HISPARSE_TAIL_ARENA")):
            raise ValueError("extended grid varies receipts and tail arena")

        def add(label, base, **options):
            policy = {arm: dict(opts, env={**opts["env"], **{"HISPARSE_" + k: v for k, v in options.items()}})
                      for arm, opts in result[base].items()}
            if trace_limit:
                for arm in policy.values():
                    if arm["env"].get("HISPARSE_SEAL_BATCH_PAGES", 1) > 1:
                        arm["env"]["HISPARSE_SEAL_TRACE_LIMIT"] = trace_limit
            plan(case, workload=workload, policies=policy, group="strategy", diagnostic=bool(trace_limit))
            result[label] = policy

        add("d1sync", "sync", PRIVATE_DATA_RECEIPT=1)
        add("one", "d16w2borrow", ASYNC_SEAL_WORKERS=1)
        add("g4", "one", SEAL_BATCH_PAGES=4)
        add("g4fence", "g4", REPLAY_SEAL_FENCE=1)
        add("g4d1", "g4", PRIVATE_DATA_RECEIPT=1)
        add("g4d1fence", "g4d1", REPLAY_SEAL_FENCE=1)
        if shared.get("env", {}).get("HISPARSE_PUBLISH_WORKERS", 1):
            add("g4d1layers4", "g4d1", PUBLISH_LAYERS=4)
            add("g4d1pub4", "g4d1", PUBLISH_WORKERS=4)
            add("g4d1pub4layers4", "g4d1pub4", PUBLISH_LAYERS=4)
        add("g4nx", "g4d1", SEAL_NX_WORKERS=4)
        add("g4nxfence", "g4nx", REPLAY_SEAL_FENCE=1)
        add("g16nx", "g4nx", SEAL_BATCH_PAGES=16, SEAL_BATCH_POLLS=4)
        add("g4multi", "g4d1", SEAL_MULTI_PUBLISH=1)
        add("g4multifence", "g4multi", REPLAY_SEAL_FENCE=1)
        add("g16multi", "g4multi", SEAL_BATCH_PAGES=16, SEAL_BATCH_POLLS=4)
        for base in ("g4nx", "g4multi"):
            add(base + "host", base, TAIL_ARENA=1)
            add(base + "pin", base, TAIL_ARENA=2)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=("screen", "origin", "split"), default="screen")
    parser.add_argument("--workload", type=Path)
    parser.add_argument("--shared-policy", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--extended", action="store_true")
    parser.add_argument("--trace-limit", type=int, default=0)
    args = parser.parse_args()
    cases = grid(args.case, json.loads(args.workload.read_bytes()) if args.workload else {},
                 json.loads(args.shared_policy.read_bytes()) if args.shared_policy else {}, extended=args.extended,
                 trace_limit=args.trace_limit)
    args.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name, policies in cases.items():
        (args.out / (name + ".json")).write_text(json.dumps(policies, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
