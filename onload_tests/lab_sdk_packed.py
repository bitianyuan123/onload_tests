"""Verify packed SDK interval routing independently of the resident Lab data plane."""

import argparse
from contextlib import closing
from hashlib import sha256
from inspect import signature
import json
import os
from pathlib import Path
from random import Random
import subprocess
import sys

from hisparse_onload.lab_rpc import ClientTrace
from . import lab_campaign as campaign, lab_review, lab_staged
from .packed_interval_probe import _verify
from .sparse_probe import ProbeError, Unsupported, _expect, _placement


_MODES = {"legacy": (False, False), "packed": (True, False), "singletons": (True, True)}
_CASES = tuple(f"{p}-exact-{n}" for p in ("local", "remote") for n in (2, 28))
_VALUE = ((576, 576),)
_ROW = _VALUE + ((64 * 576 + 8, 8),)
_SHAPES = {"single": (_VALUE, _VALUE), "split": (_ROW, _ROW), "mixed": (_VALUE, _ROW)}


def _settings(mode):
    packed, singletons = _MODES[mode]
    return dict(HISPARSE_PACKED_INTERVALS=str(int(packed)), HISPARSE_PACKED_SINGLETONS=str(int(singletons)))


def _sdk():
    try:
        from yr.datasystem import hisparse, kv_client
    except ImportError as exc:
        raise Unsupported("cannot import the DataSystem SDK") from exc

    setter = getattr(kv_client.KVClient, "set_packed_intervals", None)
    if not setter or "singletons" not in signature(setter).parameters:
        raise Unsupported("this SDK lacks R9 packed singletons")
    paths = {"hisparse": Path(hisparse.__file__), "kv_client": Path(kv_client.__file__)}
    maps = Path("/proc/self/maps")
    if maps.is_file():
        for line in maps.read_text().splitlines():
            entry = line.split(maxsplit=5)
            if len(entry) != 6:
                continue
            lib = Path(entry[-1])
            if lib.name in ("libds_client_py.so", "libdatasystem.so"):
                if paths.setdefault(lib.name, lib) != lib:
                    raise Unsupported("multiple DataSystem library versions are loaded")
    hashes = {}
    for name, path in paths.items():
        digest = sha256()
        with path.open("rb") as stream:
            for block in iter(lambda: stream.read(1 << 20), b""):
                digest.update(block)
        hashes[name] = digest.hexdigest()
    return hashes


def _trace(calls, mode, totals):
    packed, singletons = _MODES[mode]
    native = keys = single_calls = single_keys = 0
    for call in calls:
        if (call["kind"] != "interval" or not call["ok"] or not 0 < call["keys"] <= call["ranges"]
                or not call.get("binding_calls")):
            raise ProbeError("expected successful interval reads with observed native bindings")
        single = call["keys"] == call["ranges"]
        binding = "ReadPackedIntervals" if packed and (singletons or not single) else "ReadIntervals"
        if call["binding"] != binding or (packed and call["binding_calls"] != 1):
            raise ProbeError("wrong native route or unexpected retry")
        native += call["binding_calls"]
        keys += call["keys"] if packed else call["ranges"]
        if single:
            single_calls += 1
            single_keys += call["keys"]
    if not native:
        raise ProbeError("no SDK reads observed")
    _expect(totals, read_native_calls=native, read_native_keys=keys,
            read_packed_singleton_calls=single_calls if singletons else 0,
            read_packed_singleton_keys=single_keys if singletons else 0)
    return dict(single_interval_batches=single_calls, single_interval_keys=single_keys,
                native_calls=native, native_keys=keys)


def _check_shape(scope, refs, pages, mode, shape):
    items = list(zip(refs, shape, strict=True))
    size = sum(n for ranges in shape for _, n in ranges)
    intervals = sum(map(len, shape))
    before = scope.profile_snapshot()
    with ClientTrace(scope) as trace:
        leases, stats = scope.acquire_sparse_reads(items)
        _verify(scope, leases, list(zip(pages, shape, strict=True)), size)
    totals = lab_staged._delta(before, scope.profile_snapshot())
    packed = _MODES[mode][0]
    _expect(stats, native_calls=1 if packed else max(map(len, shape)),
            native_keys=len(refs) if packed else intervals, sparse_ranges=intervals,
            sparse_pages=len(refs), sparse_fallback_pages=0, materialized_bytes=size, exact_bytes=size)
    calls = trace.snapshot()
    if trace.dropped or len(calls) != 1 or calls[0]["bytes"] != size or calls[0]["ranges"] != intervals:
        raise ProbeError("incomplete controlled SDK trace")
    observed = _trace(calls, mode, totals)
    return dict(**observed, binding=calls[0]["binding"], selected_bytes=size,
                packed_singleton_calls=totals.get("read_packed_singleton_calls", 0),
                packed_singleton_keys=totals.get("read_packed_singleton_keys", 0))


def probe(args):
    source = args.consumer_id if args.placement == "local" else args.owner_id
    rng = Random(4090)
    pages = [rng.randbytes(37440) for _ in range(2)]
    results = {}
    for mode, flags in _MODES.items():
        settings = lab_staged._options(args)
        settings.update(_settings(mode))
        with lab_staged.settings(settings):
            store = lab_staged._store(args)
            with closing(store.private_request()) as request:
                scope = request.store
                reader = scope._reader
                if (reader.packed_intervals, getattr(reader, "packed_singletons", None)) != flags:
                    raise ProbeError("SDK ignored requested packed mode")
                refs = [request.put(f"page-{i}", page) for i, page in enumerate(pages)]
                if any(ref.chunk_bytes or ".m.data3." not in ref.key for ref in refs):
                    raise ProbeError("expected exact immutable in-memory pages")
                _placement(scope, refs, source, args.consumer_id, initial=args.placement == "remote")
                try:
                    results[mode] = {name: _check_shape(scope, refs, pages, mode, ranges)
                                     for name, ranges in _SHAPES.items()}
                except RuntimeError as exc:
                    if mode != "singletons" or "Packed read needs a multi-interval object" not in str(exc):
                        raise
                    if store.window_used:
                        raise ProbeError("rejected singleton leaked a read reservation") from exc
                    return dict(status="BLOCKED", reason="native_client_rejects_singletons",
                                placement=args.placement, controlled_reads=results, physical_urma_verified=None)
                _placement(scope, refs, source, args.consumer_id, initial=args.placement == "remote")
            if store.window_used:
                raise ProbeError("SDK read window did not drain")
    return dict(status="VERIFIED", placement=args.placement, controlled_reads=results, physical_urma_verified=None)


def _worker_evidence(summary, mode, calls=None):
    t = summary["totals"]
    if (summary.get("status") != "VERIFIED" or summary["arm"] != "exact"
            or summary.get("direct_options") or t.get("direct_transfers")
            or summary["env"].get("HISPARSE_PACKED_INTERVALS") != "1"
            or not t.get("read_sparse_pages") or t.get("read_sparse_fallback_pages")
            or not t.get("read_native_calls") or summary.get("trace_dropped")):
        raise ProbeError("only verified packed SDK exact reads can establish singleton routing")
    n = t.get("read_packed_singleton_calls", 0)
    keys = t.get("read_packed_singleton_keys", 0)
    native, pages = t["read_native_calls"], t["read_sparse_pages"]
    selected, ranges = t.get("read_selected_bytes", 0), t.get("read_sparse_ranges", 0)
    if not 0 < native <= pages <= ranges or selected <= 0:
        raise ProbeError("invalid exact read counts")
    _expect(t, read_native_keys=pages, read_exact_bytes=selected, read_sparse_bytes=selected)
    if (not 0 <= n <= native or not n <= keys <= pages - (native - n)
            or bool(n) != bool(keys) or (mode == "packed" and n)):
        raise ProbeError("impossible packed singleton counters")
    evidence = dict(packed_singleton_calls=n, packed_singleton_keys=keys,
                    native_calls=native, native_keys=pages, ranges=ranges, selected_bytes=selected)
    if calls is not None:
        reads = [c for c in calls if not c["warmup"] and c["stage"] == "read"]
        evidence.update(_trace(reads, mode, t))
        if sum(c["ranges"] for c in reads) != ranges or sum(c["bytes"] for c in reads) != selected:
            raise ProbeError("SDK trace does not cover all selected intervals")
    return evidence


def _worker_args(a, path, env):
    if a.device == "cuda":
        return campaign.args_for(a, a.case, path, env)
    arm, place, *flags = campaign.cases()[a.case]
    return ["--worker", "--arm", arm, "--placement", place, "--device", "cpu", "--sequence", "decode",
            "--steps", str(a.steps), "--lab-root", env["LAB"], "--vllm-root", env["VLLM"], "--out", str(path),
            "--config", env["DS_BASE"], "--consumer-id", env["A_ID"], "--owner-id", env["B_ID"],
            "--verify-reclaim", "--window-bytes", str(68 * 37440), *flags] + (["--diagnose"] if a.diagnose else [])


def worker(a):
    modes = ("packed", "singletons")
    orders = campaign.plan(modes, a.rounds, known=_MODES)
    env = campaign.child_env(os.environ)
    evidence = {mode: [] for mode in modes}
    schedule = dict(orders=orders, case=a.case, device=a.device, steps=a.steps, diagnose=a.diagnose,
                    owner_sessions_by_config={}, settings={mode: _settings(mode) for mode in modes})
    (a.out / "schedule.json").write_text(json.dumps(schedule, indent=2))
    for r, order in enumerate(orders):
        root = a.out / f"r{r:03d}"
        for mode in order:
            path = root / mode
            cmd = _worker_args(a, path, env)
            subprocess.run([sys.executable, "-B", "-m", "onload_tests.lab_staged", *cmd],
                           check=True, env={**env, **_settings(mode)})
            summary = json.loads((path / "summary.json").read_text())
            if (summary["device"] != a.device or summary["placement"] != campaign.cases()[a.case][1]
                    or summary["samples"] != a.steps or summary["diagnostic"] != a.diagnose):
                raise ProbeError("Worker configuration differs from requested SDK replay")
            calls = lab_review._load(path / "client.jsonl") if a.diagnose else None
            evidence[mode].append(_worker_evidence(summary, mode, calls))
        if any(evidence["packed"][r][k] != evidence["singletons"][r][k]
               for k in ("native_keys", "ranges", "selected_bytes")):
            raise ProbeError("different SDK read workloads in a pair")
        checked = lab_review.compare([root / mode for mode in order])
        (root / "comparison.json").write_text(json.dumps(checked, allow_nan=False))
    result = campaign.report(a.out, orders)
    exercised = sum(e["packed_singleton_calls"] > 0 for e in evidence["singletons"])
    status = "EXERCISED" if exercised == a.rounds else "PARTIAL" if exercised else "UNEXERCISED"
    result.update(status=status, exercised_pairs=exercised, sdk_evidence=evidence, physical_urma_verified=None,
                  evidence_type="diagnostic_bindings" if a.diagnose else "counter_only")
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser("probe", help="audit native methods on synthetic singleton, split and mixed reads")
    check.add_argument("--placement", choices=("local", "remote"), default="remote")
    bench = commands.add_parser("worker", help="compare packed singletons off/on with installed DataSystem workers")
    bench.add_argument("--case", choices=_CASES, required=True)
    bench.add_argument("--device", choices=("cuda", "cpu"), default="cuda",
                       help="CPU uses the reference resolver and attention, still requiring real DataSystem workers")
    bench.add_argument("--rounds", type=int, default=1)
    bench.add_argument("--steps", type=int, default=128)
    bench.add_argument("--diagnose", action="store_true")
    bench.set_defaults(sequence="decode", tile_pages=8, iterations=1024, warmup=32, fixture=False, fence=False)
    for cmd in (check, bench):
        cmd.add_argument("--out", type=Path, required=True)
    a = parser.parse_args(argv)
    a.out.mkdir(mode=0o700, parents=True, exist_ok=False)
    filename = "probe.json" if a.command == "probe" else "paired.json"
    sdk = {}
    try:
        sdk = _sdk()
        if a.command == "probe":
            args = lab_staged.arguments(["--lab-root", ".", "--vllm-root", ".", "--arm", "exact",
                                         "--placement", a.placement, "--config", os.environ["DS_BASE"],
                                         "--owner-id", os.environ["B_ID"], "--consumer-id", os.environ["A_ID"],
                                         "--out", str(a.out)])
            result = probe(args)
        else:
            result = worker(a)
    except Unsupported:
        result = dict(status="BLOCKED", reason="required_R9_SDK_capability_unavailable", physical_urma_verified=None)
    result["sdk_sha256"] = sdk
    (a.out / filename).write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
    print(result["status"])
    return 77 if result["status"] == "BLOCKED" else 0


if __name__ == "__main__":
    raise SystemExit(main())
