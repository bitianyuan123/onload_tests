"""Paired, fixed-payload READ and WRITE aggregation experiments on a site provider.

The factory accepts the r9_read_probe keywords and aggregation=dict(...). Return
the applied configuration as probe.aggregation and cumulative native counter
snapshots in probe.control_counts(). Take snapshots locally, outside the timed
region. posts and post_calls count native submissions, not RPCs or doorbells.
"""

import argparse
from collections import defaultdict
from hashlib import sha256
from inspect import signature
from itertools import product
import json
from pathlib import Path
from statistics import median
from types import SimpleNamespace
from uuid import uuid4

from . import r9_read_probe as probe
from .field_budget import Budget, Deferred, budget_args


_LISTS = (1, 2, 4, 8, 16, 32)
_SGES = (1, 2, 4, 5, 6, 9, 13)
_COUNTS = ("read_wrs", "write_wrs", "post_calls", "sges", "cqes", "poll_calls", "copy_bytes",
           "fallbacks", "payload_bytes", "owner_rpc", "worker_get", "query_meta")
_OPTIONAL = ("doorbells", "post_cpu_ns", "post_ns", "cq_wait_ns", "copy_ns", "wqe_bytes")
_AXIS = ("route", "strategy", "post_chain", "max_sge", "cq_batch", "total_depth")


def _json(data):
    return json.dumps(data, sort_keys=True, allow_nan=False, separators=(",", ":"))


def _id(data):
    return sha256(_json(data).encode()).hexdigest()


def _check(ok, message):
    if not ok:
        raise ValueError(message)


def _integer(n, lo, hi):
    return type(n) is int and lo <= n <= hi


def plan(*, target, routes=("read", "write"), patterns=("clustered",), layouts=("guarded",),
         strategies=("zero-copy",), lists=_LISTS, sges=_SGES, read_sge_limit=6, write_sge_limit=13,
         cq_batch=16, cq_batches=(1, 8, 16, 32, 64), total_depth=32, depths=(1, 2, 4, 8, 16, 32, 64),
         rails=1, max_wr_bytes=8192, iterations=1000, warmup=100, rounds=3):
    for values, choices in ((routes, ("read", "write")), (patterns, ("clustered", "isolated", "linear")),
                            (layouts, ("guarded", "compact")), (strategies, ("zero-copy", "pack"))):
        _check(values and len(values) == len(set(values)) and set(values) <= set(choices), "invalid experiment arms")
    for values, maximum in ((lists, 32), (sges, 13), (cq_batches, 64), (depths, 65536)):
        _check(values and len(set(values)) == len(values) and all(_integer(v, 1, maximum) for v in values),
               "invalid sweep values")
    _check(1 in lists and 1 in sges, "include list=1 and SGE=1 for paired controls")
    _check(target in ("host", "gpu") and _integer(rails, 1, 256) and _integer(total_depth, 1, 65536)
           and not total_depth % rails and _integer(cq_batch, 1, 64) and _integer(max_wr_bytes, 1, 2**32-1)
           and _integer(read_sge_limit, 1, 6) and _integer(write_sge_limit, 1, 13), "invalid provider limits")
    _check(_integer(iterations, 1, 1000000) and _integer(warmup, 0, 100000) and _integer(rounds, 1, 100),
           "invalid sample counts")
    limits = {"read": read_sge_limit, "write": write_sge_limit}
    anchor = dict(post_chain=max(n for n in lists if n <= 4),
                  max_sge=max(n for n in sges if n <= min(4, *(limits[r] for r in routes))),
                  cq_batch=cq_batch, total_depth=total_depth)
    settings = [dict(anchor, post_chain=n, max_sge=s) for n, s in product(lists, sges)]
    settings += [dict(anchor, cq_batch=n) for n in cq_batches if n != cq_batch]
    settings += [dict(anchor, total_depth=n) for n in depths if n != total_depth and not n % rails]
    cells = []
    for pattern, layout, knobs, strategy, route in product(patterns, layouts, settings, strategies, routes):
        if knobs["max_sge"] <= limits[route]:
            cells.append(dict(pattern=pattern, layout=layout, route=route, strategy=strategy,
                              rails=rails, max_wr_bytes=max_wr_bytes, **knobs))
    return dict(version=1, target=target, iterations=iterations, warmup=warmup, rounds=rounds,
                limits=limits, anchor=anchor, cells=cells)


def _schedule(spec):
    cells = spec["cells"]
    for repeat in range(spec["rounds"]):
        indices = range(len(cells))
        for i in (reversed(indices) if repeat % 2 else indices):
            yield repeat + 1, i, cells[i]


def _check_applied(site, requested):
    actual = site.aggregation
    _check(isinstance(actual, dict) and _json(actual) == _json(requested), "provider changed settings")


def _snapshot(site, requested):
    _check_applied(site, requested)
    snapshot = site.control_counts()
    _check(isinstance(snapshot, dict) and set(_COUNTS) <= snapshot.keys(), "missing provider counters")
    counters = {k: snapshot[k] for k in (*_COUNTS, *_OPTIONAL) if k in snapshot}
    _check(all(_integer(n, 0, 2**64-1) for n in counters.values()), "invalid provider counter")
    return counters


def _verify(row, spec, cell):
    trace = row["result"]
    counts = row["native"]
    route, strategy = cell["route"], cell["strategy"]
    n = spec["iterations"]
    _check(trace["status"] == "VERIFIED" and trace["target"] == spec["target"] and trace["route"] == route
           and trace["pattern"] == cell["pattern"] and trace["layout"] == cell["layout"]
           and trace["iterations"] == n and trace["warmup"] == spec["warmup"]
           and trace["physical_path_verified"] is False, "mismatched probe")
    _check(set(_COUNTS) <= counts.keys() <= set(_COUNTS + _OPTIONAL)
           and all(_integer(v, 0, 2**64-1) for v in counts.values()), "invalid native delta")
    _check(not counts["fallbacks"] and not counts["worker_get"] and not counts["query_meta"]
           and (route != "read" or not counts["owner_rpc"]), "fallback or steady control operation")
    _check(trace["control_complete"] and all(trace["control_delta"][k] == counts[k]
           for k in ("owner_rpc", "worker_get", "query_meta")), "control count mismatch")
    _check((counts["copy_bytes"] == 0) == (strategy == "zero-copy"), "copy policy mismatch")
    totals = trace["totals"]
    _check(counts["payload_bytes"] == totals["nbytes"] == n * 4672
           and counts[route + "_wrs"] == totals["wrs"] == counts["cqes"] == totals["completions"]
           and counts["read_wrs"] + counts["write_wrs"] == counts["cqes"]
           and counts["post_calls"] == totals["posts"] and counts["sges"] == totals["sges"]
           and 0 < totals["posts"] <= totals["wrs"] <= totals["sges"] <= totals["nbytes"],
           "receipt and native counters disagree")
    _check(counts["post_calls"] * min(cell["post_chain"], cell["total_depth"] // cell["rails"]) >= totals["wrs"]
           and counts["cqes"] <= counts["poll_calls"] * cell["cq_batch"]
           and counts["sges"] <= totals["wrs"] * cell["max_sge"]
           and totals["nbytes"] <= totals["wrs"] * cell["max_wr_bytes"]
           and len(trace["rail_bytes"]) == cell["rails"] and sum(trace["rail_bytes"]) == totals["nbytes"],
           "queue limits or rail coverage inconsistent")
    latency = trace[f"session_{route}_ns"]
    times = [latency[k] for k in ("p50", "p95", "p99", "max")]
    _check(latency["samples"] == n and all(_integer(t, 1, 2**63-1) for t in times) and sorted(times) == times,
           "invalid latency sample")


def _trial(factory, spec, cell):
    knobs = {k: v for k, v in cell.items() if k not in ("pattern", "layout")}
    snapshots = []

    def bind(**kwargs):
        site = factory(aggregation=knobs.copy(), **kwargs)

        def capture():
            snapshots.append(_snapshot(site, knobs))
            return snapshots[-1]

        try:
            _check_applied(site, knobs)
            return SimpleNamespace(target=site.target, generation=site.generation, session=site.session,
                                   reset=site.reset, snapshot=site.snapshot, control_counts=capture)
        except BaseException:
            site.session.close()
            raise

    result = probe.run(bind, target=spec["target"], route=cell["route"], pattern=cell["pattern"],
                       layout=cell["layout"], iterations=spec["iterations"], warmup=spec["warmup"])
    before, after = snapshots
    _check(before.keys() == after.keys(), "provider counter set changed")
    row = dict(result=result, native={k: after[k] - v for k, v in before.items()})
    _verify(row, spec, cell)
    return row


def run(spec, factory, stream, *, budget_seconds=None, deadline_unix=None):
    budget = Budget(budget_seconds, deadline_unix)
    campaign, digest = uuid4().hex, _id(spec)
    outputs = {}
    for repeat, i, cell in _schedule(spec):
        prefix = dict(plan=digest, campaign=campaign, round=repeat, cell=i)
        try:
            with budget.job(cell["route"]):
                row = _trial(factory, spec, cell)
                _match(outputs, cell, row)
        except Deferred as exc:
            print(_json(dict(prefix, status="DEFERRED_BUDGET", **exc.args[0])), file=stream, flush=True)
            raise
        except Exception as exc:
            print(_json(dict(prefix, status="STOPPED", error_type=type(exc).__name__)), file=stream, flush=True)
            raise
        print(_json(dict(prefix, **row)), file=stream, flush=True)


def _match(outputs, cell, row):
    trace = row["result"]
    key = cell["pattern"], cell["layout"]
    pair = trace["source_sha256"], trace["output_sha256"]
    _check(outputs.setdefault(key, pair) == pair, "probe trajectories differ")
    plan_key = key + (cell["strategy"], cell["route"], cell["max_sge"])
    shape = row["native"]["cqes"], row["native"]["sges"]
    _check(outputs.setdefault(plan_key, shape) == shape, "WR or SGE workload changed at fixed SGE limit")


def summary(spec, stream):
    groups, outputs = defaultdict(list), {}
    digest, campaign = _id(spec), None
    for (repeat, i, cell), line in zip(_schedule(spec), stream, strict=True):
        row = json.loads(line)
        if campaign is None:
            campaign = row["campaign"]
        _check("status" not in row and row["plan"] == digest and row["campaign"] == campaign
               and row["cell"] == i and row["round"] == repeat, "mixed, incomplete or out-of-order sweep")
        _verify(row, spec, cell)
        _match(outputs, cell, row)
        groups[i].append(row)
    index = {_json(c): i for i, c in enumerate(spec["cells"])}
    base = dict(spec["anchor"], post_chain=1, max_sge=1, route="write", strategy="zero-copy")
    for i, cell in enumerate(spec["cells"]):
        data = groups[i]
        exploratory = spec["iterations"] < 1000 or spec["rounds"] < 3
        quantile = "p50" if exploratory else "p99"
        times = [r["result"][f"session_{cell['route']}_ns"][quantile] for r in data]
        counters = [r["native"] for r in data]
        totals = {k: sum(c[k] for c in counters) for k in set.intersection(*(set(c) for c in counters))}
        compare = {}
        for axis in _AXIS:
            if cell[axis] == base[axis]:
                continue
            j = index.get(_json(dict(cell, **{axis: base[axis]})))
            if j is None:
                continue
            control = groups[j]
            control_route = spec["cells"][j]["route"]
            ratios = [t / c["result"][f"session_{control_route}_ns"][quantile] for t, c in zip(times, control)]
            compare[axis] = dict(control=j, wins=sum(x < 1 for x in ratios),
                                 **{quantile + "_ratio_median": median(ratios)})
            if axis in ("post_chain", "max_sge"):
                measure = "post_calls" if axis == "post_chain" else "cqes"
                compare[axis]["reduced_" + measure + "_rounds"] = sum(
                    observed[measure] < baseline["native"][measure]
                    for observed, baseline in zip(counters, control, strict=True))
        yield dict(plan=digest, campaign=campaign, cell=i, config=cell, target=spec["target"],
                   iterations=spec["iterations"], rounds=spec["rounds"], **{quantile + "_ns": times},
                   exploratory=exploratory, paired=compare,
                   wrs_per_post=totals["cqes"] / totals["post_calls"],
                   sges_per_wr=totals["sges"] / totals["cqes"],
                   cqes_per_poll=totals["cqes"] / totals["poll_calls"],
                   bytes_per_wr=totals["payload_bytes"] / totals["cqes"],
                   native=totals, physical_path_verified=False)


def _parse(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    make = actions.add_parser("plan")
    make.add_argument("--target", required=True, choices=("host", "gpu"))
    for key in ("routes", "patterns", "layouts", "strategies", "lists", "sges", "cq-batches", "depths"):
        kind = int if key in ("lists", "sges", "cq-batches", "depths") else str
        make.add_argument("--" + key, type=kind, nargs="+", default=argparse.SUPPRESS)
    for key in ("read-sge-limit", "write-sge-limit", "cq-batch", "total-depth", "rails", "max-wr-bytes",
                "warmup", "iterations", "rounds"):
        make.add_argument("--" + key, type=int, default=argparse.SUPPRESS)
    launch = actions.add_parser("run")
    budget_args(launch)
    launch.add_argument("--factory", required=True, metavar="module:function")
    report = actions.add_parser("summary")
    report.add_argument("--runs", type=Path, required=True)
    for cmd in (launch, report):
        cmd.add_argument("--plan", type=Path, required=True)
    for cmd in (make, launch, report):
        cmd.add_argument("--output", type=Path, required=True)
    return vars(parser.parse_args(argv))


def main(argv=None):
    args = _parse(argv)
    output, action = args.pop("output"), args.pop("action")
    try:
        if action == "plan":
            options = signature(plan).bind(**args)
            options.apply_defaults()
            spec = plan(**options.arguments)
            record = dict(options=options.arguments, plan=_id(spec), anchor=spec["anchor"], cells=len(spec["cells"]),
                          trials=spec["rounds"] * len(spec["cells"]))
            with output.open("x") as stream:
                print(_json(record), file=stream)
            return 0
        recipe = json.loads(args["plan"].read_bytes())
        spec = plan(**recipe["options"])
        _check(recipe["plan"] == _id(spec), "plan changed")
        if action == "run":
            factory = probe._factory(args["factory"])
            with output.open("x") as stream:
                run(spec, factory, stream, budget_seconds=args["budget_seconds"], deadline_unix=args["deadline_unix"])
        else:
            with args["runs"].open() as stream:
                rows = list(summary(spec, stream))
            with output.open("x") as stream:
                for row in rows:
                    print(_json(row), file=stream)
        return 0
    except Deferred as exc:
        return exc.report()
    except (ImportError, NotImplementedError):
        print(_json(dict(status="BLOCKED", reason="provider_unavailable")))
        return 77
    except Exception as exc:
        print(_json(dict(status="STOPPED", error_type=type(exc).__name__)))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
