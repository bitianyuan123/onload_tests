"""Count worker metadata lookups for the R6 legacy 16-Get trace. Packed intervals must be disabled."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
import hashlib
import json
import os
from pathlib import Path
import random
import re
from uuid import UUID, uuid4, uuid5

from hisparse_onload import open_store
from .sparse_probe import ProbeError, Unsupported, _packed_requested, _placement, _verify_mode


_PHASES = {
    "intervals": tuple(f"sparse_{i}" for i in range(5)),
    "disjoint": ("three_disjoint",),
    "first_page": ("page_cold",),
    "repeat_page": tuple(f"page_hot_{i}" for i in range(4)),
    "interval_after_page": tuple(f"sparse_after_page_{i}" for i in range(3)),
}
_GUARDS = ("guard_before", "guard_after")
_PARTIAL = _GUARDS + _PHASES["intervals"] + _PHASES["disjoint"]
_COLD = _PARTIAL + _PHASES["first_page"]
_HINTED = _PHASES["intervals"][1:] + _PHASES["disjoint"]
_OFFSETS = {"guard_before": (0,), "guard_after": (15,), "three_disjoint": (0, 6, 13),
            **{name: (i,) for i, name in enumerate(_PHASES["intervals"])},
            **{name: (i,) for i, name in enumerate(_PHASES["interval_after_page"])}}
_QUERY = re.compile(r"Query metadata from master: .*?, object_count: (\d+)")
_PULL = re.compile(r"Processing pull obj(?:ect)?\[.*?\] offset\[(\d+)\] size\[(\d+)\]")
_HINT = re.compile(r"HiSparse owner hints: hits=(\d+), misses=(\d+)")
_BATCH = re.compile(r"\[Get\] Remote pull, count: (\d+), path: ")


def _tags(run_id):
    if not re.fullmatch("[0-9a-f]{32}", run_id):
        raise ProbeError("invalid run ID")
    return {name: str(uuid5(UUID(run_id), name)) for name in (*_GUARDS, *sum(_PHASES.values(), ()))}


def _calls(name):
    return len(_OFFSETS.get(name, (0,)))


def _open_probe_store(config, owner_id, consumer_id, chunk_bytes):
    if config.get("backend", "datasystem") != "datasystem":
        raise ProbeError("DataSystem worker probes require the datasystem backend")
    if (not owner_id.strip() or not consumer_id.strip() or owner_id == consumer_id
            or not config.get("owner") or not config.get("local") or config["owner"] == config["local"]
            or config.get("expected_owner_id") not in (None, owner_id)):
        raise ProbeError("configure distinct A/B workers matching the expected owner")
    if type(chunk_bytes) is not int or not 1 <= chunk_bytes <= 65536:
        raise ProbeError("chunk_bytes must be between 1 and 65536")
    options = dict(config, namespace="worker-meta-" + uuid4().hex, durable=False, profile=False,
                   rh2d_mode="staged", expected_owner_id=owner_id)
    options.pop("candidate_journal_dir", None)
    with ExitStack() as restore:
        for key, value in (("HISPARSE_SPARSE_CHUNK_BYTES", str(chunk_bytes)), ("HISPARSE_CHUNK_INDEX_MAX_BPS", "0")):
            if key in os.environ:
                restore.callback(os.environ.__setitem__, key, os.environ[key])
            else:
                restore.callback(os.environ.pop, key, None)
            os.environ[key] = value
        return open_store(options, host_only=True)


def probe(config, owner_id, consumer_id, chunk_bytes=576):
    """Use raw KVClient reads to isolate the worker from SDK and framework data caches."""
    if _packed_requested(config):
        raise ProbeError("R6 traces require packed_intervals=false. Use packed_interval_probe for packed reads.")
    from yr.datasystem.util import Context

    store = _open_probe_store(config, owner_id, consumer_id, chunk_bytes)
    _verify_mode(store, False)
    run_id = uuid4().hex
    tags = _tags(run_id)
    page = random.Random(917).randbytes(16 * chunk_bytes)
    if store.window_bytes < len(page):
        raise ProbeError("window_bytes must cover one page")
    counts = Counter()
    with closing(store.private_request()) as request, ThreadPoolExecutor(max_workers=1) as worker:
        scope = request.store
        reader = scope._reader
        if not getattr(reader, "supports_read_intervals", lambda: False)():
            raise Unsupported("missing native interval binding or local worker route")
        ref = request.put("page", page)
        guards = {name: request.put(name, page[::-1]) for name in _GUARDS}
        refs = [ref, *guards.values()]
        if any(getattr(item, "chunk_bytes", 0) != chunk_bytes for item in refs) or len({r.key for r in refs}) != 3:
            raise ProbeError("three independent indexed objects are required")
        _placement(scope, refs, owner_id, consumer_id, initial=True)

        def get(name):
            Context.set_trace_id(tags[name])
            source, data = (guards[name], page[::-1]) if name in guards else (ref, page)
            offsets = _OFFSETS.get(name)
            if offsets:
                ranges = [(source.key, i * chunk_bytes, chunk_bytes) for i in offsets]
                buffers = reader.read_intervals(ranges)
                expected = [data[pos:pos+n] for _, pos, n in ranges]
                calls = buffers.native_calls
            else:
                buffers = reader.get_read_only_buffers([source.key])
                expected, calls = [data], 1
            if calls != _calls(name) or [bytes(b.immutable_data()) for b in buffers] != expected:
                raise ProbeError("incorrect bytes or unexpected native batch count")
            return calls

        def read(name):
            counts[name] = worker.submit(get, name).result()

        # Keep thread-local trace context off the setup, placement and cleanup calls.
        read("guard_before")
        for name in _PHASES["intervals"]:
            read(name)
        read("three_disjoint")
        _placement(scope, refs, owner_id, consumer_id, initial=True)
        read("page_cold")
        for name in _PHASES["repeat_page"]:
            read(name)
        for name in _PHASES["interval_after_page"]:
            read(name)
        read("guard_after")
        _placement(scope, list(guards.values()), owner_id, consumer_id, initial=True)
        replicas = _placement(scope, [ref], owner_id, consumer_id)
    if store.window_used:
        raise ProbeError("worker probe did not drain its window")
    return dict(status="VERIFIED", evidence="functional_only", packed_intervals=False, run_id=run_id,
                page_bytes=len(page),
                chunk_bytes=chunk_bytes, consumer_replicas_after_intervals=0, consumer_replicas_final=replicas,
                native_gets={phase: sum(counts[n] for n in names) for phase, names in _PHASES.items()},
                calibration_gets=2, indexed_objects=len(refs))


def _trace_records(paths, tags):
    for path in paths:
        with Path(path).open(encoding="utf-8", errors="replace") as stream:
            for line in stream:
                parts = line.split(" | ", 9)
                if len(parts) < 8:
                    continue
                trace = parts[5].strip()
                name = tags.get(trace.partition(";")[0])
                if name is not None:
                    yield name, trace, parts


def _collect(paths, source, tags, rows):
    for name, trace, parts in _trace_records(paths, tags):
        if source == "access":
            if len(parts) >= 9 and parts[8].strip() == "DS_POSIX_GET":
                rows[name][trace]["get" if parts[7].strip() == "0" else "error"] += 1
        elif source == "consumer":
            if match := _QUERY.search(parts[7]):
                rows[name][trace]["query"] += 1
                rows[name][trace]["query_keys"] += int(match[1])
            elif match := _HINT.search(parts[7]):
                rows[name][trace]["hint"] += 1
                rows[name][trace]["hits"] += int(match[1])
                rows[name][trace]["misses"] += int(match[2])
            elif match := _BATCH.search(parts[7]):
                rows[name][trace]["remote_get"] += 1
                rows[name][trace]["batch_get"] += 1
                rows[name][trace]["invalid_batch"] += int(int(match[1]) != 1)
            elif "Remote get request:[" in parts[7]:
                rows[name][trace]["remote_get"] += 1
        elif match := _PULL.search(parts[7]):
            counts = rows[name][trace]
            counts["pull"] += 1
            size = int(match[2])
            counts[(int(match[1]), size)] += 1
            counts["explicit_bytes"] += size
            counts["size_zero"] += int(size == 0)


def scan(run_id, *, a_access=(), a_info=(), b_info=(), expect_owner_hints=False, expect_batch=False, chunk_bytes=576):
    """Match the full trace, including DataSystem's per-call suffix. Never export raw identifiers."""
    if bool(a_access) != bool(a_info) or not (a_info or b_info):
        raise ProbeError("supply A access and INFO together, B INFO, or all three")
    if type(chunk_bytes) is not int or not 1 <= chunk_bytes <= 65536:
        raise ProbeError("chunk_bytes must be between 1 and 65536")
    tags = {value: name for name, value in _tags(run_id).items()}
    rows = defaultdict(lambda: defaultdict(Counter))
    for paths, source in ((a_access, "access"), (a_info, "consumer"), (b_info, "owner")):
        _collect(paths, source, tags, rows)

    def traces(names, metric):
        return {trace for name in names for trace, row in rows[name].items() if row[metric]}

    def covered(names, metric):
        return all(len(traces([n], metric)) == total([n], metric) == _calls(n) for n in names)

    def total(names, metric):
        return sum(row[metric] for n in names for row in rows[n].values())

    def ranges(name):
        observed = Counter()
        for row in rows[name].values():
            observed.update({k: count for k, count in row.items() if isinstance(k, tuple)})
        return observed

    names = tuple(tags.values())
    access_ok = (covered(names, "get") and total(names, "get") == 18 and not total(names, "error"))
    hinted = _HINTED if expect_owner_hints else ()
    lookup = tuple(n for n in _COLD if n not in hinted)
    miss = tuple(n for n in _PARTIAL if n not in hinted) if expect_owner_hints else ()
    hint_ok = (access_ok and covered(hinted, "hits") and covered(miss, "misses")
               and covered(hinted + miss, "hint")
               and all(traces(names, metric) == traces(steps, "get") for metric, steps in (
                   ("hits", hinted), ("misses", miss), ("hint", hinted + miss))))
    query_ok = (hint_ok and covered(lookup, "query") and covered(lookup, "query_keys")
                and traces(names, "query") == traces(lookup, "get"))
    remote_ok = (access_ok and covered(_PARTIAL, "remote_get") and not total(names, "invalid_batch")
                 and (not expect_batch or covered(_PARTIAL, "batch_get"))
                 and total(_PHASES["first_page"], "remote_get") <= 1
                 and traces(_PARTIAL, "get") <= traces(names, "remote_get") <= traces(_COLD, "get"))
    ranges_ok = (ranges("page_cold") in (Counter({(0, 0): 1}), Counter({(0, 16 * chunk_bytes): 1}))
                 and all(ranges(n) == Counter((off * chunk_bytes, chunk_bytes) for off in _OFFSETS[n])
                         for n in _PARTIAL))
    pull_ok = covered(_COLD, "pull") and not traces(set(names) - set(_COLD), "pull") and ranges_ok
    if a_info and b_info:
        pull_ok = pull_ok and access_ok and traces(_COLD, "pull") == traces(_COLD, "get")
    complete = (not a_info or (query_ok and remote_ok)) and (not b_info or pull_ok)
    report = dict(status="OBSERVED" if complete else "INCOMPLETE", run_id=run_id,
                  expect_owner_hints=expect_owner_hints, expect_batch=expect_batch, chunk_bytes=chunk_bytes,
                  evidence="matched log events, not physical RPCs or wire bytes", phases={})
    if a_info:
        report.update(consumer_access_complete=access_ok, query_controls_complete=query_ok,
                      remote_get_controls_complete=remote_ok, owner_hint_controls_complete=hint_ok)
    if b_info:
        report.update(owner_controls_complete=pull_ok, owner_range_controls_complete=ranges_ok)
    for phase, steps in _PHASES.items():
        stage = dict(expected_gets=sum(_calls(n) for n in steps))
        report["phases"][phase] = stage

        def count(metric, calibrated):
            observed = total(steps, metric)
            return observed if observed or calibrated else None

        if a_info:
            stage.update(get_events=count("get", access_ok), query_meta_events=count("query", query_ok),
                         query_key_events=count("query_keys", query_ok), remote_get_events=count("remote_get", remote_ok),
                         remote_batch_events=count("batch_get", remote_ok),
                         owner_hint_hits=count("hits", hint_ok), owner_hint_misses=count("misses", hint_ok))
        if b_info:
            stage.update(pull_events=count("pull", pull_ok), zero_size_pulls=count("size_zero", pull_ok),
                         explicit_pull_bytes=count("explicit_bytes", pull_ok) if not total(steps, "size_zero") else None)
    for label, metric, enabled in (("consumer", "get", a_info), ("owner", "pull", b_info)):
        if enabled:
            ids = traces(_COLD, metric)
            digest = hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest() if ids else None
            report[label + "_cold_trace_sha256"] = digest
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    run = commands.add_parser("run", help="run on A with a fixed owner on B")
    run.add_argument("--config", type=Path, required=True)
    run.add_argument("--owner-id", required=True)
    run.add_argument("--consumer-id", required=True)
    analyze = commands.add_parser("scan", help="read local uncompressed logs, repeat flags for rotations")
    analyze.add_argument("--run-id", required=True)
    analyze.add_argument("--expect-owner-hints", action="store_true", help="require exactly seven cached owner reads on A")
    analyze.add_argument("--expect-batch", action="store_true", help="require worker batch pull traces for cold ranges on A")
    for flag in ("--a-access", "--a-info", "--b-info"):
        analyze.add_argument(flag, action="append", type=Path, default=[])
    for command in (run, analyze):
        command.add_argument("--chunk-bytes", type=int, default=576)
        command.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.output and args.output.exists():
        parser.error("choose a new path for the report")
    try:
        if args.action == "run":
            report = probe(json.loads(args.config.read_bytes()), args.owner_id, args.consumer_id, args.chunk_bytes)
        else:
            report = scan(args.run_id, a_access=args.a_access, a_info=args.a_info, b_info=args.b_info,
                          expect_owner_hints=args.expect_owner_hints, expect_batch=args.expect_batch, chunk_bytes=args.chunk_bytes)
        status = 77 if report["status"] == "INCOMPLETE" else 0
    except Unsupported:
        report, status = dict(status="BLOCKED", reason="interval binding or worker route unavailable"), 77
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ProbeError) else type(exc).__name__
        report, status = dict(status="FAILED", reason=reason), 1
    line = json.dumps(report, allow_nan=False, sort_keys=True)
    if args.output:
        with args.output.open("x", encoding="utf-8") as out:
            print(line, file=out)
    else:
        print(line)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
