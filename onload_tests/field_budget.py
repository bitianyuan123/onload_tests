"""Read a running replay directory without launching work. Bound new jobs only at safe boundaries."""

import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager
import json
import math
from pathlib import Path
from statistics import median
import sys
import time


class Deferred(Exception):
    exit_code = 75

    def report(self):
        print(json.dumps(dict(status="DEFERRED_BUDGET", **self.args[0])), file=sys.stderr)
        return self.exit_code


def budget_args(parser):
    parser.add_argument("--budget-seconds", type=int, help="soft limit across all jobs of this invocation")
    parser.add_argument("--deadline-unix", type=int, help="shared Unix deadline across invocations")


class Budget:
    def __init__(self, budget_seconds=None, deadline_unix=None):
        limits = []
        if budget_seconds is not None:
            if type(budget_seconds) is not int or budget_seconds <= 0:
                raise ValueError("budget must be positive")
            limits.append(budget_seconds)
        if deadline_unix is not None:
            if type(deadline_unix) is not int or deadline_unix <= 0:
                raise ValueError("expected positive Unix seconds")
            limits.append(deadline_unix - time.time())
        self.start = time.monotonic()
        self.limit = min(limits, default=None)
        self.peak = {}
        self.completed = 0

    @contextmanager
    def job(self, group):
        if self.limit is None:
            yield
            return
        begin = time.monotonic()
        left = self.limit - (begin - self.start)
        estimate = self.peak.get(group, 0)
        if left <= estimate:
            raise Deferred(dict(next_group=group, completed=self.completed, remaining_s=round(max(left, 0), 3),
                                next_estimate_s=round(estimate, 3) if estimate else None))
        yield
        end = time.monotonic()
        self.completed += 1
        self.peak[group] = max(estimate, end - begin)
        print(json.dumps(dict(completed=self.completed, group=group, job_s=round(end-begin, 3),
                              elapsed_s=round(end-self.start, 3))), file=sys.stderr, flush=True)


def inspect(directory):
    plan = json.loads((directory / "plan.json").read_bytes())
    planned, done = Counter(), Counter()
    times = defaultdict(list)
    totals = Counter()
    captures = []
    for phase, arm in plan["jobs"]:
        if arm not in ("hbm", "pinned", "ds-local", "staged", "required", "packed", "pull-host", "pull-gpu") or phase not in (
                "check", "r1", "r2", "r3", "r4", "r5"):
            raise ValueError("unknown job")
        planned[arm] += 1
        try:
            row = json.loads((directory / f"{phase}-{arm}.json").read_bytes())
        except (FileNotFoundError, json.JSONDecodeError, UnicodeError):
            continue
        if row.get("status") != "OK" or row.get("residency_arm") != arm or row.get("verify") is not (phase == "check"):
            continue
        replay, data = row["replay"], row["data"]
        wall = replay["wall_s"]
        if not math.isfinite(wall) or wall <= 0:
            raise ValueError("invalid replay time")
        done[arm] += 1
        times[arm].append(wall)
        totals["wall_s"] += wall
        totals["check_s" if phase == "check" else "trial_s"] += wall
        phases = {k[:-3] + "_s": round(data[k] / 1e9, 6) for k in (
            "publish_ns", "onload_ns", "attention_ns", "verification_ns", "decode_writeback_ns",
            "release_pool_ns") if k in data}
        phases.update({k: data[k] for k in ("verified_attention_outputs", "decode_commits", "decode_tail_updates",
                                              "decode_written_bytes", "decode_committed_bytes") if k in data})
        if data.get("decode_written_bytes") and "decode_committed_bytes" in data:
            phases["committed_over_new_kv"] = data["decode_committed_bytes"] / data["decode_written_bytes"]
        q = data.get("residency_timings", {}).get("onload_ns", {})
        captures.append(dict(phase=phase, arm=arm, replay_s=round(wall, 6),
                             layer_onload_p50_ms=q["p50"] / 1e6 if "p50" in q else None, **phases))
    pending = planned - done
    unknown = {a: n for a, n in pending.items() if not times[a]}
    estimate = sum(n * median(times[a]) for a, n in pending.items() if times[a])
    w = plan["workload"]
    tokens = w["requests"] * w["steps"]
    minimum_batches = math.ceil(tokens / min(w["batch_size"], w["max_active"]))
    return dict(status="PROGRESS_ONLY", jobs=len(plan["jobs"]), completed=len(captures),
                request_layers_per_job=tokens * w["layers"],
                minimum_batch_layers_per_job=minimum_batches * w["layers"],
                observed_replay_s={k: round(v, 3) for k, v in totals.items()},
                pending_jobs=dict(pending), unpriced_jobs=unknown,
                pending_known_replay_s=None if unknown and not estimate else round(estimate, 3), captures=captures)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args(argv)
    print(json.dumps(inspect(args.directory), allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
