"""Probe pre-bound URMA READ or an explicit owner WRITE control on the same spans.

The site factory receives target, source and destination_bytes as keywords. It
owns setup and returns target, a positive generation, session, synchronous local
reset(byte) and snapshot() operations, and optional local control_counts().
The session owns all registrations and releases them in close().
"""

import argparse
from collections import Counter
from hashlib import sha256, shake_256
from importlib import import_module
import json
from time import perf_counter_ns


_SOURCE = shake_256(b"r9-read-c4-v1").digest(37440)
_DEST_BYTES = 64 + 8 * (640 + 64)
_CONTROLS = ("owner_rpc", "worker_get", "query_meta")
_FIELDS = ("nbytes", "wrs", "sges", "posts", "completions")


class ProbeError(ValueError):
    pass


def _spans(step, pattern="clustered", layout="guarded"):
    start = step * 7 % 29
    rows = [start + bank + i for bank in (0, 32) for i in range(4)]
    if pattern == "isolated":
        rows = [(step * 7 + slot * 8) % 64 for slot in range(8)]
    if pattern == "linear":
        rows = list(range(step * 7 % 57, step * 7 % 57 + 8))
    value_stride, scale_stride = (640, 64) if layout == "guarded" else (576, 8)
    return ([(576 * row, 64 + value_stride * slot, 576) for slot, row in enumerate(rows)]
            + [(36864 + 8 * row, 64 + 8 * 640 + scale_stride * slot, 8) for slot, row in enumerate(rows)])


def _controls(probe):
    sample = getattr(probe, "control_counts", None)
    counts = sample() if sample is not None else {}
    if not isinstance(counts, dict):
        raise ProbeError("invalid_control_snapshot")
    counters = {k: counts[k] for k in _CONTROLS if k in counts}
    if any(type(v) is not int or v < 0 for v in counters.values()):
        raise ProbeError("invalid_control_counter")
    return counters


def _delta(before, after):
    delta = {k: after[k] - before[k] if k in before and k in after else None for k in _CONTROLS}
    if any(n is not None and n < 0 for n in delta.values()):
        raise ProbeError("control_counter_reset")
    return delta


def _account(result, nbytes, totals, rails):
    values = {k: getattr(result, k, None) for k in _FIELDS}
    by_rail = getattr(result, "by_rail", None)
    if (any(type(v) is not int or v < 1 for v in values.values()) or values["nbytes"] != nbytes
            or values["wrs"] != values["completions"]
            or not values["posts"] <= values["wrs"] <= values["sges"] <= nbytes
            or not isinstance(by_rail, dict) or len(by_rail) > values["posts"]
            or any(type(k) is not str or not k or type(v) is not int or v < 1 for k, v in by_rail.items())
            or sum(by_rail.values()) != nbytes):
        raise ProbeError("invalid_read_accounting")
    totals.update(values)
    rails.update(by_rail)


def _latency(samples):
    ordered = sorted(samples)
    n = len(ordered)
    return dict(samples=n, first=samples[0], mean=sum(samples) / n, max=ordered[-1],
                **{f"p{q}": ordered[(q*n - 1) // 100] for q in (50, 95, 99)})


def run(factory, *, target, iterations, route="read", warmup=0, pattern="clustered", layout="guarded"):
    if target not in ("host", "gpu") or type(iterations) is not int or not 1 <= iterations <= 1_000_000:
        raise ProbeError("invalid_probe_options")
    if route not in ("read", "write") or type(warmup) is not int or not 0 <= warmup <= 100000:
        raise ProbeError("invalid_route_or_warmup")
    if pattern not in ("clustered", "isolated", "linear"):
        raise ProbeError("invalid_source_pattern")
    if layout not in ("guarded", "compact"):
        raise ProbeError("invalid_layout")
    probe = factory(target=target, source=_SOURCE, destination_bytes=_DEST_BYTES)
    session = getattr(probe, "session", None)
    if session is None:
        raise NotImplementedError("missing registered READ session")
    try:
        generation = probe.generation
        if probe.target != target or type(generation) is not int or generation <= 0:
            raise ProbeError("invalid_probe_binding")
        transfer = getattr(session, route, None)
        if not callable(transfer):
            raise NotImplementedError("no matching transfer method")
        output, elapsed = sha256(), []
        totals, rails = Counter(), Counter()
        for step in range(-warmup, iterations):
            if step == 0:
                before = _controls(probe)
            spans = _spans(step, pattern, layout)
            poison = 0xA5 if step % 2 == 0 else 0x5A
            expected = bytearray([poison]) * _DEST_BYTES
            for src, dst, n in spans:
                expected[dst:dst+n] = _SOURCE[src:src+n]
            probe.reset(poison)
            start = perf_counter_ns()
            result = transfer(spans, generation=generation)
            duration = perf_counter_ns() - start
            if step >= 0:
                elapsed.append(duration)
                _account(result, 8 * (576 + 8), totals, rails)
            else:
                _account(result, 8 * (576 + 8), Counter(), Counter())
            actual = probe.snapshot()
            if type(actual) is not bytes or actual != expected:
                raise ProbeError("destination_or_guard_mismatch")
            if step >= 0:
                output.update(actual)
        changes = _delta(before, _controls(probe))
    finally:
        session.close()

    return dict(status="VERIFIED", route=route, pattern=pattern, layout=layout, warmup=warmup,
                workload="c4-scatter-v1", target=target, iterations=iterations,
                source_bytes=len(_SOURCE), destination_bytes=_DEST_BYTES,
                source_sha256=sha256(_SOURCE).hexdigest(), output_sha256=output.hexdigest(),
                **{f"session_{route}_ns": _latency(elapsed)}, p99_exploratory=iterations < 1000,
                totals=dict(totals), rail_bytes=sorted(rails.values(), reverse=True),
                sges_per_wr=totals["sges"] / totals["wrs"], wrs_per_post=totals["wrs"] / totals["posts"],
                multi_sge_observed=totals["sges"] > totals["wrs"],
                control_delta=changes, control_complete=None not in changes.values(),
                evidence="synthetic_bytes_and_provider_counters_only", physical_path_verified=False)


def _factory(spec):
    module, _, name = spec.partition(":")
    if not module or not name.isidentifier():
        raise ProbeError("invalid_factory_spec")
    fn = getattr(import_module(module), name, None)
    if not callable(fn):
        raise NotImplementedError("missing site factory")
    return fn


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--factory", required=True, metavar="module:function")
    parser.add_argument("--target", required=True, choices=("host", "gpu"))
    parser.add_argument("--iterations", type=int, default=100)
    parser.add_argument("--route", choices=("read", "write"), default="read")
    parser.add_argument("--warmup", type=int, default=0)
    parser.add_argument("--pattern", choices=("clustered", "isolated", "linear"), default="clustered")
    parser.add_argument("--layout", choices=("guarded", "compact"), default="guarded")
    args = parser.parse_args(argv)
    try:
        row = run(_factory(args.factory), target=args.target, iterations=args.iterations,
                  route=args.route, warmup=args.warmup, pattern=args.pattern, layout=args.layout)
        rc = 0
    except (ImportError, NotImplementedError):
        row, rc = dict(status="BLOCKED", reason="read_provider_unavailable"), 77
    except ProbeError as exc:
        row, rc = dict(status="FAILED", reason=str(exc)), 1
    except Exception:
        row, rc = dict(status="FAILED", reason="read_provider_error"), 1
    print(json.dumps(row, sort_keys=True, allow_nan=False))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
