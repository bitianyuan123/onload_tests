"""Prove owner hint reuse, mixed lookup, stale version rejection and expiry on isolated CPU workers."""

import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import re
import time
from uuid import UUID, uuid4, uuid5

from .sparse_probe import ProbeError, Unsupported, _placement
from .worker_metadata_probe import _BATCH, _HINT, _PULL, _QUERY, _open_probe_store, _trace_records


_CHUNK = 576
_PACKED_A = re.compile(r"HiSparse packed keys=(\d+) intervals=(\d+) hits=(\d+) cold=(\d+) owners=(\d+)")
_PACKED_B = re.compile(r"HiSparse packed source keys=(\d+) intervals=(\d+) dma=([01])\b")
_PACKED_ERROR = re.compile(r"HiSparse packed rejected code=(\d+)")
_READS = {
    "cold": ((0, 0),),
    "mixed": ((0, 1), (1, 12)),
    "hot": ((0, 4), (1, 6)),
    "recreated": ((0, 7),),
    "new_hint": ((0, 1),),
    "expired": ((0, 10),),
}
_HINTS = {
    "cold": [(0, 1)], "mixed": [(1, 1)], "hot": [(2, 0)],
    "recreated": [(1, 0), (0, 1)], "new_hint": [(1, 0)], "expired": [(0, 1)],
}
_VERSION_ERROR = "Indexed object version changed before remote read"


def _tags(run_id):
    if not re.fullmatch("[0-9a-f]{32}", run_id):
        raise ProbeError("invalid run ID")
    return {phase: str(uuid5(UUID(run_id), "recovery/" + phase)) for phase in _READS}


def probe(config, owner_id, consumer_id, *, allow_ephemeral_purge=False, ttl_ms=2000, packed=False):
    if allow_ephemeral_purge is not True:
        raise ProbeError("explicit permission required to purge this probe's own disposable keys")
    if type(ttl_ms) is not int or not 1 <= ttl_ms <= 60000:
        raise ProbeError("expected worker hint TTL in 1..60000 ms")
    from yr.datasystem.util import Context

    store = _open_probe_store(dict(config, packed_intervals=packed), owner_id, consumer_id, _CHUNK)
    if packed and getattr(store, "packed_intervals", False) is not True:
        raise Unsupported("packed reads unavailable")
    reader = store._reader
    if not getattr(reader, "supports_read_intervals", lambda: False)():
        raise Unsupported("missing interval binding")
    if store.window_bytes < 16 * _CHUNK:
        raise ProbeError("window must hold one complete object")
    run_id = uuid4().hex
    tags = _tags(run_id)
    page = bytes(i % 237 for i in range(16 * _CHUNK))
    data = (page, page[::-1])
    ops = (uuid4().hex, uuid4().hex)
    active = {}

    def put(index):
        op = ops[index]
        ref = store.put(op, data[index])
        if ref.op_id != op or ref.durable:
            raise ProbeError("unexpected write identity")
        active[index] = ref
        if getattr(ref, "chunk_bytes", 0) != _CHUNK:
            raise ProbeError("indexed object required")
        return ref

    def purge():
        if not active:
            return
        if store.window_used:
            raise ProbeError("read or write window not drained")
        keys = [ref.key for ref in active.values()]
        completed = [ops[i] for i in active]
        active.clear()
        store.purge_offline(completed)
        if list(store._present(store._writer, keys)) != [False] * len(keys):
            raise ProbeError("probe payload still present after cleanup")

    def read(phase):
        Context.set_trace_id(tags[phase])
        reads = [(i, row + delta) for i, row in _READS[phase] for delta in ((0, 2) if packed else (0,))]
        ranges = [(active[i].key, row * _CHUNK, _CHUNK) for i, row in reads]
        buffers = reader.read_intervals(ranges)
        expected = [data[i][row * _CHUNK:(row + 1) * _CHUNK] for i, row in reads]
        if buffers.native_calls != 1 or [bytes(b.immutable_data()) for b in buffers] != expected:
            raise ProbeError("incorrect interval bytes or native call count")

    def check_placement():
        _placement(store, list(active.values()), owner_id, consumer_id, initial=True)

    try:
        with ThreadPoolExecutor(max_workers=1) as worker:
            original = put(0)
            put(1)
            check_placement()
            for phase in ("cold", "mixed", "hot"):
                worker.submit(read, phase).result()
            check_placement()
            purge()
            time.sleep(0.02)
            if put(0) != original:
                raise ProbeError("immutable identity changed on recreation")
            worker.submit(read, "recreated").result()
            worker.submit(read, "new_hint").result()
            time.sleep(ttl_ms / 1000 + 0.2)
            worker.submit(read, "expired").result()
            check_placement()
    finally:
        purge()
    return dict(status="VERIFIED", evidence="functional_only", run_id=run_id, ttl_ms=ttl_ms,
                native_gets=len(_READS), verified_ranges=sum(map(len, _READS.values())) * (2 if packed else 1),
                consumer_replicas=0, same_ref_recreated=True, purged_writes=3)


def _expected_a(phase, batch):
    events = []
    for hit, miss in _HINTS[phase]:
        events.append(("hint", hit, miss))
        if miss:
            events.append(("query", miss))
        if batch:
            events.append(("batch", hit + miss))
        else:
            events.extend([("get",)] * (hit + miss))
    return events


def _owner_ok(phase, events):
    expected = Counter(("pull", row * _CHUNK, _CHUNK) for _, row in _READS[phase])
    if phase == "recreated":
        # B089 logs the pull before version validation. Mainline may log only a successful pull.
        pull = next(iter(expected))
        return events in ([("stale",), pull], [pull, ("stale",), pull])
    return Counter(events) == expected


def scan(run_id, *, a_access=(), a_info=(), b_info=(), expect_batch=False, packed=False, expect_dma=False):
    if expect_dma and not packed:
        raise ProbeError("DMA markers are available for packed reads only")
    if bool(a_access) != bool(a_info) or not (a_info or b_info):
        raise ProbeError("supply A access and INFO together, B INFO, or all three")
    tags = {tag: phase for phase, tag in _tags(run_id).items()}
    accesses, consumer, owner = defaultdict(list), defaultdict(list), defaultdict(list)
    for name, trace, fields in _trace_records(a_access, tags):
        if len(fields) >= 9 and fields[8].strip() == "DS_POSIX_GET":
            accesses[name].append((trace, fields[7].strip()))
    for name, trace, fields in _trace_records(a_info, tags):
        message = fields[7]
        if packed and (match := _PACKED_A.search(message)):
            event = ("packed", *map(int, match.groups()))
        elif match := _HINT.search(message):
            event = ("hint", int(match[1]), int(match[2]))
        elif match := _QUERY.search(message):
            event = ("query", int(match[1]))
        elif match := _BATCH.search(message):
            event = ("batch", int(match[1]))
        elif "Remote get request:[" in message:
            event = ("get",)
        else:
            continue
        consumer[name].append((trace, event))
    for name, trace, fields in _trace_records(b_info, tags):
        if packed and (match := _PACKED_B.search(fields[7])):
            owner[name].append((trace, ("pull", *map(int, match.groups()))))
        elif packed and (match := _PACKED_ERROR.search(fields[7])):
            owner[name].append((trace, ("stale",) if int(match[1]) == 2005 else ("other",)))
        elif match := _PULL.search(fields[7]):
            owner[name].append((trace, ("pull", int(match[1]), int(match[2]))))
        elif _VERSION_ERROR in fields[7]:
            owner[name].append((trace, ("stale",)))

    complete = True
    result = dict(run_id=run_id, expect_batch=expect_batch, phases={})
    if packed:
        result.update(packed=True, expect_dma=expect_dma)
    for phase in _READS:
        row = result["phases"][phase] = {}
        if a_info:
            events = [e for _, e in consumer[phase]]
            trace = consumer[phase][0][0] if events else None
            expected = _expected_a(phase, expect_batch)
            if packed:
                expected = []
                for hit, miss in _HINTS[phase]:
                    if miss:
                        expected.append(("query", miss))
                    expected.append(("packed", hit + miss, 2 * (hit + miss), hit, miss, 1))
            ok = (events == expected and accesses[phase] == [(trace, "0")]
                  and all(t == trace for t, _ in consumer[phase]))
            complete &= ok
            row.update(consumer_complete=ok, query_meta_events=sum(e[0] == "query" for e in events) if ok else None,
                       hint_sequence=[e[3:5] if packed else e[1:] for e in events if e[0] in ("hint", "packed")])
        if b_info:
            events = [e for _, e in owner[phase]]
            if packed:
                n = len(_READS[phase])
                expected = [("pull", n, 2 * n, int(expect_dma))]
                if phase == "recreated":
                    expected.insert(0, ("stale",))
                ok = events == expected
            else:
                ok = _owner_ok(phase, events)
            ok &= len({t for t, _ in owner[phase]}) == 1
            complete &= ok
            row.update(owner_complete=ok, pull_events=sum(e[0] == "pull" for e in events) if ok else None,
                       rejected_old_version=bool(("stale",) in events) if ok else None)
    for label, enabled, groups in (("consumer", a_info, consumer), ("owner", b_info, owner)):
        if enabled:
            traces = [groups[name][0][0] for name in _READS if groups[name]]
            result[label + "_trace_sha256"] = (hashlib.sha256("\n".join(traces).encode()).hexdigest()
                                                if len(traces) == len(_READS) else None)
    if a_info and b_info:
        complete &= result["consumer_trace_sha256"] == result["owner_trace_sha256"]
    result["status"] = "OBSERVED" if complete else "INCOMPLETE"
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    run = commands.add_parser("run")
    run.add_argument("--config", type=Path, required=True)
    run.add_argument("--consumer-id", required=True)
    run.add_argument("--owner-id", required=True)
    run.add_argument("--ttl-ms", type=int, default=2000)
    run.add_argument("--allow-ephemeral-purge", action="store_true", required=True,
                     help="authorize cleanup of only this run's generated keys")
    analyze = commands.add_parser("scan")
    analyze.add_argument("--run-id", required=True)
    analyze.add_argument("--expect-batch", action="store_true")
    for flag in ("--a-access", "--a-info", "--b-info"):
        analyze.add_argument(flag, action="append", type=Path, default=[])
    analyze.add_argument("--expect-dma", action="store_true", help="expect packed owner to report URMA")
    for action in (run, analyze):
        action.add_argument("--packed", action="store_true")
        action.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.output and args.output.exists():
        parser.error("choose a new path for the report")
    try:
        if args.action == "run":
            report = probe(json.loads(args.config.read_bytes()), args.owner_id, args.consumer_id,
                           allow_ephemeral_purge=args.allow_ephemeral_purge, ttl_ms=args.ttl_ms, packed=args.packed)
        else:
            report = scan(args.run_id, expect_batch=args.expect_batch, a_access=args.a_access, a_info=args.a_info,
                          b_info=args.b_info, packed=args.packed, expect_dma=args.expect_dma)
        status = 77 if report["status"] == "INCOMPLETE" else 0
    except Unsupported:
        report, status = dict(status="BLOCKED", reason="missing interval binding"), 77
    except Exception as exc:
        report, status = dict(status="FAILED", reason=str(exc) if isinstance(exc, ProbeError) else type(exc).__name__), 1
    line = json.dumps(report, sort_keys=True, allow_nan=False)
    if args.output:
        with args.output.open("x", encoding="utf-8") as out:
            print(line, file=out)
    else:
        print(line)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
