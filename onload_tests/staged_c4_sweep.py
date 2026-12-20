"""Paired C4 trials. Each arm receives fresh immutable keys and the same data and trace."""

import argparse
from contextlib import contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import random

from .field_budget import Budget, Deferred, budget_args
from .staged_c4_probe import ProbeError, Unsupported, probe


@dataclass(frozen=True)
class Case:
    policy: str
    pattern: str = "fixed"
    acquire: int = 28
    submit: int = 2
    budget: int = 0
    scoped: bool = True
    integrity: str = "standard"
    threshold: int = 1

    def settings(self, device):
        return dict(HISPARSE_READ_POLICY=self.policy, HISPARSE_INTEGRITY_MODE=self.integrity,
                    HISPARSE_PACKED_INTERVALS="1", HISPARSE_BATCH_ACQUIRE="1", HISPARSE_MAP_HOST="0",
                    HISPARSE_SCOPED_READS=str(int(self.scoped)), HISPARSE_PACK_READS=str(int(device == "cuda")),
                    HISPARSE_STAGED_ACQUIRE_PAGES=str(self.acquire), HISPARSE_STAGED_SUBMIT_PAGES=str(self.submit),
                    HISPARSE_STAGED_CACHE_ADMISSION_HITS=str(self.threshold),
                    HISPARSE_STAGED_CACHE_BYTES=str(self.budget), HISPARSE_STAGED_CACHE_ENTRIES="512")


def cases(study):
    if study == "screen":
        return [Case("exact", acquire=acq, submit=sub) for acq, sub in ((2, 2), (28, 2), (28, 28))]
    plan = {}
    if study in ("widths", "all"):
        for policy in ("exact", "page"):
            plan[Case(policy, scoped=False)] = None
            for width in (2, 4, 8, 14, 28):
                for submit in (2, width):
                    plan[Case(policy, acquire=width, submit=submit)] = None
        plan[Case("page", integrity="strict")] = None
    if study in ("reuse", "all"):
        for pattern in ("fixed", "shift", "switch"):
            for policy in ("exact", "page"):
                for budget in (0, 63072, 126144, 1048320):
                    plan[Case(policy, pattern, budget=budget)] = None
            plan[Case("exact", pattern, budget=63072, threshold=2)] = None
    return list(plan)


@contextmanager
def settings(values):
    original = {k: os.environ.get(k) for k in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for k, value in original.items():
            if value is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = value


def run(config, owner_id, consumer_id, *, device, study, rounds, warmup, iterations, seed, budget_seconds=None, deadline_unix=None):
    budget = Budget(budget_seconds, deadline_unix)
    if not 1 <= rounds <= 100 or not 0 <= seed <= 2**63 - rounds:
        raise ProbeError("invalid round count or seed")
    if config is not None and not (owner_id and consumer_id):
        raise ProbeError("DataSystem sweeps require both placement IDs")
    if not config and device != "cpu":
        raise ProbeError("CUDA acceptance requires DataSystem configuration")
    base = cases(study)
    for turn in range(rounds):
        order = base.copy()
        random.Random(seed + turn // 2).shuffle(order)
        if turn % 2:
            order.reverse()
        pairs = {}
        for index, case in enumerate(order):
            with budget.job(case.policy), settings(case.settings(device)):
                report = probe(config, owner_id, consumer_id, device=device, pattern=case.pattern,
                               private_scopes=True, warmup=warmup, iterations=iterations, seed=seed + turn)
            identity = report["workload_sha256"], report["output_sha256"]
            if pairs.setdefault(case.pattern, identity) != identity:
                raise ProbeError("unpaired C4 trace or output")
            if (report["policy"] != case.policy or report["integrity"] != case.integrity
                    or report["scoped_reads"] != case.scoped or not report["packed_intervals"]):
                raise ProbeError("reader settings or scoped SDK capability mismatch")
            tx = report["transfer"]
            logical = iterations * report["pages_per_step"]
            selected = iterations * report["selected_bytes_per_step"]
            if tx.get("read_selected_bytes") != selected or tx.get("read_staged_acquire_pages") != logical:
                raise ProbeError("incomplete read accounting")
            if case.budget and (tx.get("read_staged_cache_hits", 0) + tx.get("read_staged_cache_misses", 0) != logical
                                or tx["read_staged_cache_peak_bytes"] > case.budget):
                raise ProbeError("selection cache accounting mismatch")
            if case.policy == "exact" and (tx.get("read_sparse_planned_bytes", 0)
                                           != tx.get("read_sparse_raw_cold_bytes", 0)
                                           or report["sdk"].get("materialized_bytes", 0)
                                           + tx.get("read_staged_cache_hit_bytes", 0) != selected):
                raise ProbeError("unexpected amplification or missing exact bytes")
            if case.policy == "exact" and any(report.get(k) for k in (
                    "consumer_replicas_before", "consumer_replicas_after_warmup", "consumer_replicas_after")):
                raise ProbeError("exact reads created or reused a local full-page replica")
            packed = (device == "cuda" and tx.get("read_pack_pages") == logical
                      and tx.get("read_pack_fences") == tx.get("read_staged_submit_batches")
                      and not tx.get("read_pack_fallback_batches"))
            if study == "screen":
                for name in ("wall_ns", "thread_cpu_ns", "warmup_wall_ns"):
                    if report[name]:
                        report[name].pop("p99", None)
            yield dict(report, round=turn + 1, order=index + 1, cache_budget=case.budget,
                       exploratory=study == "screen" or rounds < 3 or iterations < 1000,
                       packed_gpu_confirmed=packed, width_split=bool(tx.get("read_window_splits")
                                                                     or tx.get("read_scoped_window_splits")))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    budget_args(parser)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--owner-id")
    parser.add_argument("--consumer-id")
    parser.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    parser.add_argument("--study", choices=("screen", "widths", "reuse", "all"), default="all")
    for key, default in (("warmup", 4), ("iterations", 32), ("seed", 917), ("rounds", 1)):
        parser.add_argument("--" + key, type=int, default=default)
    parser.add_argument("--output", type=Path, required=True)
    args = vars(parser.parse_args(argv))
    path, config = args.pop("output"), args.pop("config")
    if path.exists():
        parser.error("choose a new report path")
    with path.open("x", encoding="utf-8") as out:
        try:
            for record in run(json.loads(config.read_bytes()) if config else None, **args):
                print(json.dumps(record, sort_keys=True, allow_nan=False), file=out, flush=True)
        except Deferred as exc:
            print(json.dumps(dict(status="DEFERRED_BUDGET", **exc.args[0])), file=out)
            return exc.report()
        except Exception as exc:
            code = 77 if isinstance(exc, Unsupported) else 1
            report = dict(status="BLOCKED" if code == 77 else "FAILED",
                          reason=str(exc) if isinstance(exc, ProbeError) else type(exc).__name__)
            print(json.dumps(report), file=out)
            return code
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
