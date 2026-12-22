"""Generate matched arm policies for the READ and local-mapping ablations."""
import argparse
import json
from pathlib import Path

from . import read_replay, residency_matched as matched, residency_matrix as matrix
from .r9_step_grid import grid as write_grid


def grid(case, work, *, write="group", shared=None, routes="pull", local=False, join_limit=2,
         row_bytes=1048576, fill_bps=268435456, granule=128, mapped_bytes=0):
    base = write_grid(case, work, shared or {})[write]
    if set(base) != {"staged", "required"} or routes not in ("pull", "full"):
        raise ValueError("choose a common write policy and two or five remote routes")
    width = matrix.spec({**matrix.COMMON, **matrix.CASES[case], **work}).topk
    if min(row_bytes, fill_bps, join_limit, granule) <= 0 or mapped_bytes and not local:
        raise ValueError("expected positive budgets, with local arm for mapping")
    variants = {}

    def add(name, *, join=True, bound=0, native=False, queue=False, rows=False, overlap=False, mapped=False, scatter=True):
        policies = {}
        for arm in (*(("ds-local",) if local else ()), *read_replay.MATRICES[routes]):
            source = base["required" if arm in read_replay.DIRECT else "staged"]
            env = dict(source["env"])
            if arm in read_replay.PULL:
                env.update(HISPARSE_PULL_JOIN=int(join), HISPARSE_PULL_JOIN_REQUESTS=bound,
                           HISPARSE_MISS_QUEUE_WIDTH=width if queue else 0, HISPARSE_NATIVE_READ=int(native))
                if rows:
                    env.update(HISPARSE_JOIN_ROW_BYTES=row_bytes,
                               HISPARSE_JOIN_OVERLAP_GRANULE=granule if overlap else 0,
                               HISPARSE_JOIN_SLOT_ALIGN=granule, HISPARSE_JOIN_ROW_SCATTER=int(scatter),
                               HISPARSE_JOIN_FILL_BPS=fill_bps if arm == "pull-gpu" else 0)
            if mapped and arm == "ds-local":
                env.update(HISPARSE_MAPPED_HISTORY_BYTES=mapped_bytes)
            policies[arm] = dict(source, env=env)
        matched.plan(case, workload=work, group="strategy", read_matrix=routes, five=local, policies=policies, rounds=1)
        variants[name] = policies

    add("serial", join=False)
    add("bounded", bound=join_limit)
    add("joined")
    add("native", native=True)
    add("queue", queue=True)
    add("queue-native", native=True, queue=True)
    add("cache-legacy", rows=True, scatter=False)
    add("cache", rows=True)
    add("overlap", rows=True, overlap=True)
    add("native-overlap", rows=True, overlap=True, native=True)
    add("combined", native=True, queue=True, rows=True, overlap=True)
    if mapped_bytes:
        add("mapped", mapped=True)
        add("combined-mapped", native=True, queue=True, rows=True, overlap=True, mapped=True)
    return variants


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=matrix.CASES, default="screen")
    parser.add_argument("--workload", type=Path, required=True)
    parser.add_argument("--write", default="group")
    parser.add_argument("--shared", type=Path)
    parser.add_argument("--routes", choices=("pull", "full"), default="pull")
    parser.add_argument("--local", action="store_true")
    for field, value in (("join-limit", 2), ("row-bytes", 1048576), ("fill-bps", 268435456),
                         ("granule", 128), ("mapped-bytes", 0)):
        parser.add_argument("--" + field, type=int, default=value)
    parser.add_argument("--out", type=Path, required=True)
    args = vars(parser.parse_args())
    out = args.pop("out")
    work = json.loads(args.pop("workload").read_bytes())
    if args["shared"]:
        args["shared"] = json.loads(args["shared"].read_bytes())
    policies = grid(work=work, **args)
    out.mkdir(mode=0o700)
    for name, opts in policies.items():
        (out / (name + ".json")).write_text(json.dumps(opts, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
