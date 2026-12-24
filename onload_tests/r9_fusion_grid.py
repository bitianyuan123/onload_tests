"""Generate matched arm policies for the READ and local-mapping ablations."""
import argparse
import json
from pathlib import Path

from . import read_replay, residency_matched as matched, residency_matrix as matrix
from .r9_step_grid import grid as write_grid


def _write(case, work, common, strategy):
    controls = write_grid(case, work, common)
    if strategy in controls:
        return controls[strategy]
    flags = {
        "batch": dict(SEAL_MULTI_PUBLISH=1),
        "batch-bound": dict(DELTA_BOUND=1, SEAL_MULTI_PUBLISH=1),
        "both-bound": dict(DELTA_BOUND=1, HISTORY_BOUND=1),
        "both-nx": dict(DELTA_BOUND=1, HISTORY_BOUND=1, DELTA_NX_WORKERS=4, PUBLISH_WORKERS=4),
        "both-batch": dict(DELTA_BOUND=1, HISTORY_BOUND=1, SEAL_MULTI_PUBLISH=1),
        "both-pipe": dict(DELTA_BOUND=1, HISTORY_BOUND=1, SEAL_MULTI_PUBLISH=1,
                          DELTA_LAYERS=2, DELTA_PREPARE_STEP=1),
        "both-concurrent": dict(DELTA_BOUND=1, HISTORY_BOUND=1, SEAL_MULTI_PUBLISH=1,
                                DELTA_LAYERS=2, DELTA_PREPARE_STEP=1, DELTA_WORKERS=2),
        "both-layers": dict(DELTA_BOUND=1, HISTORY_BOUND=1, SEAL_MULTI_PUBLISH=1,
                            PUBLISH_LAYERS=4, PUBLISH_WORKERS=1),
    }
    if strategy not in flags:
        raise ValueError("unknown write strategy")
    return {arm: dict(opts, env={**opts["env"], **{"HISPARSE_" + k: v for k, v in flags[strategy].items()}})
            for arm, opts in controls["group"].items()}


def grid(case, work, *, write="group", shared=None, routes="pull", local=False, join_limit=2,
         row_bytes=1048576, fill_bps=268435456, granule=128, mapped_bytes=0, append_chunk_steps=None, append_depth=None,
         append_workers=None, append_native_single=False, worker_control=None):
    if worker_control is not None and (routes != "client" or worker_control not in ("packed", "demand", "prepare")):
        raise ValueError("select a Worker control only in the client matrix")
    append = write in ("append-private", "append-owner")
    if append and (routes != "pull" or local):
        raise ValueError("append needs the joined READ pair without local controls")
    if not append and (append_chunk_steps is not None or append_depth is not None or append_workers is not None or append_native_single):
        raise ValueError("append budgets require an append write policy")
    base = _write(case, work, shared or {}, "group" if append else write)
    if append:
        layers = {**matrix.COMMON, **matrix.CASES[case], **work}["layers"]
        for opts in base.values():
            opts["env"] = dict(opts["env"], HISPARSE_DELTA_LAYERS=layers,
                               HISPARSE_APPEND_MODE=write.removeprefix("append-"),
                               HISPARSE_APPEND_CHUNK_STEPS=64 if append_chunk_steps is None else append_chunk_steps,
                               HISPARSE_APPEND_NATIVE_SINGLE=int(append_native_single),
                               HISPARSE_APPEND_WORKERS=1 if append_workers is None else append_workers,
                               HISPARSE_APPEND_DEPTH=2 if append_depth is None else append_depth)
    if set(base) != {"staged", "required"} or routes not in ("pull", "full", "client"):
        raise ValueError("choose a common write policy and a supported remote route set")
    width = matrix.spec({**matrix.COMMON, **matrix.CASES[case], **work}).topk
    if min(row_bytes, fill_bps, join_limit, granule) <= 0 or mapped_bytes and not local:
        raise ValueError("expected positive budgets, with local arm for mapping")
    variants = {}

    def add(name, *, join=True, bound=0, native=False, worker=False, signal=0, queue=False, rows=False, overlap=False, mapped=False, scatter=True):
        policies = {}
        for arm in (*(("ds-local",) if local else ()), *read_replay.MATRICES[routes]):
            source = base["required" if arm in read_replay.DIRECT else "staged"]
            env = dict(source["env"])
            if arm == "packed" and routes == "client":
                env["HISPARSE_PACKED_SINGLETONS"] = 1
                if worker_control != "packed":
                    env.update(HISPARSE_WORKER_READ=1, HISPARSE_WORKER_PREPARE=int(worker_control != "demand"))
            if arm in read_replay.PULL:
                env.update(HISPARSE_PULL_JOIN=int(join), HISPARSE_PULL_JOIN_REQUESTS=bound,
                           HISPARSE_MISS_QUEUE_WIDTH=width if queue else 0, HISPARSE_NATIVE_READ=int(native))
                if signal:
                    env["HISPARSE_MISS_SIGNAL"] = signal
                if worker:
                    env["HISPARSE_READ_THREAD"] = 1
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

    if not append:
        add("serial", join=False)
    add("bounded", bound=join_limit)
    add("joined")
    add("native", native=True)
    add("queue", queue=True)
    add("queue-native", native=True, queue=True)
    add("queue-signal", native=True, queue=True, signal=2048)
    add("signal-worker", native=True, queue=True, signal=2048, worker=True)
    add("queue-worker", native=True, queue=True, worker=True)
    add("worker", native=True, worker=True)
    if append:
        return variants
    add("cache-legacy", rows=True, scatter=False)
    add("cache", rows=True)
    add("overlap", rows=True, overlap=True)
    add("native-overlap", rows=True, overlap=True, native=True)
    add("combined", native=True, queue=True, rows=True, overlap=True)
    add("combined-worker", native=True, worker=True, queue=True, rows=True, overlap=True)
    if mapped_bytes:
        add("mapped", mapped=True)
        add("combined-mapped", native=True, queue=True, rows=True, overlap=True, mapped=True)
    return variants


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case", choices=matrix.CASES, default="screen")
    parser.add_argument("--workload", type=Path, required=True)
    parser.add_argument("--write", default="group")
    parser.add_argument("--append-chunk-steps", type=int)
    parser.add_argument("--append-depth", type=int)
    parser.add_argument("--append-workers", type=int, choices=(1, 2, 4, 8))
    parser.add_argument("--append-native-single", action="store_true")
    parser.add_argument("--shared", type=Path)
    parser.add_argument("--routes", choices=("pull", "full", "client"), default="pull")
    parser.add_argument("--worker-control", choices=("packed", "demand", "prepare"))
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
