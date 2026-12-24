"""Check native staged DS Worker READ, release and reacquisition without GPU or external provider."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
from time import monotonic, perf_counter_ns, sleep, thread_time_ns
from uuid import uuid4

from hisparse_onload import open_store
from .exact_interval_probe import _FULL, _OPS, _PAGE, _PARTS
from .owner_hint_bench import _latency
from .packed_interval_probe import _verify
from .sparse_probe import ProbeError, Unsupported, _expect, _placement, _verify_mode


_HOT = tuple((row * 576, 576) for row in (1, 15, 63))
_CAPABILITY = "check the Python SDK, native client and local Worker READ binding"
_ACK = "check both Worker binaries, authenticated URMA, registered arenas and Worker READ enablement"


def _open(config, owner_id, consumer_id):
    if (config.get("backend", "datasystem") != "datasystem" or not owner_id.strip()
            or not consumer_id.strip() or owner_id.strip() == consumer_id.strip()
            or config.get("expected_owner_id") not in (None, owner_id)):
        raise ProbeError("expected distinct A/B DataSystem workers and the configured owner")
    endpoints = [(config.get(k, {}).get("host"), config.get(k, {}).get("port")) for k in ("local", "owner")]
    if not all(all(ep) for ep in endpoints) or endpoints[0] == endpoints[1]:
        raise ProbeError("specify distinct local and owner endpoints")
    if type(config.get("window_bytes")) is not int or config["window_bytes"] < 2 * _PAGE:
        raise ProbeError("window_bytes must cover two 36864-byte pages")
    if any(int(os.getenv(k, "0")) for k in ("HISPARSE_SPARSE_CHUNK_BYTES", "HISPARSE_CHUNK_INDEX_MAX_BPS")):
        raise ProbeError("disable chunk indexing and its budget")
    options = dict(config, namespace="worker-read-" + uuid4().hex, expected_owner_id=owner_id,
                   durable=False, profile=True, rh2d_mode="staged", packed_intervals=True,
                   integrity_mode="standard", worker_read=config.get("worker_read", {}))
    options.pop("candidate_journal_dir", None)
    if not isinstance(options["worker_read"], dict):
        raise ProbeError("worker_read must be an object")
    try:
        store = open_store(options)
    except (ImportError, NotImplementedError) as exc:
        raise Unsupported(_CAPABILITY) from exc
    except RuntimeError as exc:
        if any(msg in str(exc) for msg in ("Worker READ requires a compatible", "upgrade DataSystem",
                                           "Packed reads require", "upgrade the DataSystem SDK")):
            raise Unsupported(_CAPABILITY) from exc
        raise
    _verify_mode(store, True)
    if getattr(store, "worker_read_enabled", False) is not True:
        raise Unsupported(_CAPABILITY)
    return store


def _read(store, records, ranges, mark):
    if mark is not None:
        mark()
    items = [(ref, ranges[::-1]) for ref, _ in records]
    selected = len(records) * sum(size for _, size in ranges)
    cpu = thread_time_ns()
    start = perf_counter_ns()
    leases, stats = store.acquire_sparse_reads(items)
    wall = perf_counter_ns() - start
    cpu = thread_time_ns() - cpu
    _verify(store, leases, [(page, ranges) for _, page in records], selected)
    full = ranges == _FULL
    _expect(stats, native_calls=1, native_keys=len(records), materialized_bytes=selected,
            exact_bytes=0 if full else selected, verified_bytes=selected if full else 0,
            sparse_selected_bytes=selected, sparse_copy_bytes=0, sparse_fallback_pages=0,
            sparse_ranges=0 if full else len(items) * len(ranges))
    return dict(wall_ns=wall, thread_cpu_ns=cpu, native_ns=stats["native_ns"], checksum_ns=stats["checksum_ns"])


def _release(store):
    start = perf_counter_ns()
    store.release_worker_reads()
    elapsed = perf_counter_ns() - start
    _expect(store.worker_read_stats(), live_keys=0, live_bytes=0, retiring=0, inflight=0)
    return elapsed


def probe(config, owner_id, consumer_id, *, warmup=4, iterations=128, mark=None):
    for name, value, low in (("warmup", warmup, 0), ("iterations", iterations, 1)):
        if type(value) is not int or not low <= value <= 100000:
            raise ProbeError(f"{name} must be an integer in {low}..100000")
    store = _open(config, owner_id, consumer_id)
    pages = [random.Random(seed).randbytes(_PAGE) for seed in (917, 918)]
    total = warmup + iterations
    times = {}
    try:
        start = perf_counter_ns()
        refs = store.put_batch(list(zip(_OPS, pages, strict=True)))
        times["write_ns"] = perf_counter_ns() - start
        records = list(zip(refs, pages, strict=True))
        if len({r.key for r in refs}) != 2 or any(
                ".m.data3." not in r.key or r.durable or r.chunk_bytes or
                r.digest != hashlib.sha256(page).hexdigest() for r, page in records):
            raise ProbeError("expected two independent volatile data3 objects")
        _placement(store, refs, owner_id, consumer_id, initial=True)
        if store.worker_preauthorize:
            start = perf_counter_ns()
            if store.prepare_worker_reads(refs) != len(refs):
                raise ProbeError("insufficient capacity for both preauthorizations")
            times["preauthorize_ns"] = perf_counter_ns() - start
            snap = store.worker_read_stats()
            _expect(snap, prepared_keys=2, live_keys=2)
            if snap.get("data_bytes", 0) or snap.get("confirmed", 0):
                raise ProbeError("payload during preauthorization")
        times["first_unaligned"] = _read(store, records, _PARTS, mark)
        _placement(store, refs, owner_id, consumer_id, initial=True)
        bins = {name: [] for name in times["first_unaligned"]}
        for step in range(total):
            sample = _read(store, records[::-1] if step % 2 else records, _HOT, mark)
            if step >= warmup:
                for name in bins:
                    bins[name].append(sample[name])
        times["steady"] = {name: _latency(samples) for name, samples in bins.items()}
        _placement(store, refs, owner_id, consumer_id, initial=True)
        times["full"] = _read(store, records, _FULL, mark)
        _placement(store, refs, owner_id, consumer_id, initial=True)
        _expect(store.worker_read_stats(), live_keys=2, live_bytes=2 * _PAGE, first_touches=2,
                confirmed=total + 2, retiring=0, inflight=0)
        times["release_ns"] = _release(store)
        times["reacquire_last_byte"] = _read(store, records[1:], _PARTS[-1:], mark)
        _placement(store, refs, owner_id, consumer_id, initial=True)
        times["final_release_ns"] = _release(store)
        stats = store.worker_read_stats()
        expected = dict(calls=total + 3, confirmed=total + 3, keys=2 * (total + 2) + 1,
                        ranges=2 * (len(_PARTS) + total * len(_HOT) + 1) + 1,
                        data_bytes=2 * (sum(n for _, n in _PARTS) + total * sum(n for _, n in _HOT) + _PAGE) + 1,
                        first_touches=3, releases=2, released_keys=3, peak_bytes=2 * _PAGE,
                        live_keys=0, live_bytes=0, retiring=0, inflight=0)
        _expect(stats, **expected)
    finally:
        store.release_worker_reads()
        start = perf_counter_ns()
        store.purge_offline(_OPS)
        times["purge_ns"] = perf_counter_ns() - start
    if store.window_used or store._present(store._writer, [ref.key for ref in refs]) != [False, False]:
        raise ProbeError("probe left window reservations or payloads")
    return dict(status="VERIFIED", preauthorized=store.worker_preauthorize, evidence="staged_native_worker_read_ack_and_bytes",
                worker_telemetry_required=["physical_pin_hits", "directory_queries", "remote_rpc", "urma_completions"],
                fixture_sha256=hashlib.sha256(b"".join(pages)).hexdigest(), page_bytes=_PAGE, objects=2,
                warmup=warmup, iterations=iterations, quantile="nearest_rank", elapsed=times,
                timed_bytes=iterations * 2 * sum(n for _, n in _HOT), timed_ranges=iterations * 2 * len(_HOT),
                client_inventory={k: stats[k] for k in expected}, placement_checks=5,
                consumer_replicas_observed=0, peak_window_bytes=store.peak_window_bytes,
                window_used=store.window_used, cleanup="completed")


_WORKER = re.compile(
    rb"HiSparse worker_read keys=(\d+) acquired=(\d+) intervals=(\d+) bytes=(\d+) events=(\d+) "
    rb"grant_us=([\d.eE+-]+) alloc_us=([\d.eE+-]+) elapsed_us=([\d.eE+-]+)(?=\s|$)"
)
_WAIT_SECONDS = 3.0


def _worker_evidence(path, stream, start, anchor, tags, report):
    warmup, timed = report["warmup"], report["iterations"]
    if len(tags) != warmup + timed + 3 or len(set(tags)) != len(tags):
        raise ProbeError("incomplete Worker trace inventory")
    wanted = set(tags)
    rows = {}
    deadline = monotonic() + _WAIT_SECONDS
    while True:
        offset = stream.tell()
        if offset - start > 256 << 20:
            raise ProbeError("excessive Worker INFO volume, reduce the diagnostic run")
        line = stream.readline(1 << 20)
        if not line or not line.endswith(b"\n"):
            current = path.stat()
            if not os.path.samestat(os.fstat(stream.fileno()), current) or current.st_size < stream.tell():
                raise ProbeError("Worker INFO rotated or truncated")
            if os.pread(stream.fileno(), len(anchor), start - len(anchor)) != anchor:
                raise ProbeError("Worker INFO prefix changed")
            if len(line) == 1 << 20:
                raise ProbeError("oversized Worker INFO line")
            if not line and current.st_size == offset and len(rows) == len(tags):
                break
            if monotonic() >= deadline:
                raise ProbeError("incomplete Worker READ trace, check INFO flush and hisparse_owner_hint_trace")
            stream.seek(offset)
            sleep(0.05)
            continue
        if b"HiSparse worker_read " not in line:
            continue
        parts = line.split(b" | ", 8)
        if len(parts) < 8:
            raise ProbeError("unknown Worker INFO format")
        tag = parts[5].strip().partition(b";")[0]
        if tag not in wanted:
            continue
        match = _WORKER.search(parts[7])
        if not match or tag in rows or line.count(b"HiSparse worker_read ") != 1:
            raise ProbeError("duplicate or malformed Worker READ trace")
        keys, acquired, count, size, events = map(int, match.groups()[:5])
        grant, alloc, elapsed = map(float, match.groups()[5:])
        if (not events or any(not math.isfinite(v) or v < 0 for v in (grant, alloc, elapsed))
                or elapsed * 1.00002 < grant + alloc):
            raise ProbeError("missing completions or invalid Worker timings")
        rows[tag] = ((keys, acquired, count, size), dict(events=events, grant_us=grant, alloc_us=alloc,
                                                        elapsed_us=elapsed))
    expected = [(2, 0 if report.get("preauthorized") else 2, 6, 86)] + [(2, 0, 6, 3456)] * (warmup + timed) + [(2, 0, 2, 2 * _PAGE), (1, 1, 1, 1)]
    if [rows[tag][0] for tag in tags] != expected:
        raise ProbeError("Worker lease acquisition, interval count or byte count differs from the probe")
    steady = [rows[tag][1] for tag in tags[1 + warmup:-2]]
    return dict(matched_calls=len(rows), acquired_keys=sum(v[0][1] for v in rows.values()),
                steady_acquired_keys=sum(rows[tag][0][1] for tag in tags[1 + warmup:-2]),
                first_unaligned=rows[tags[0]][1], full=rows[tags[-2]][1], reacquire_last_byte=rows[tags[-1]][1],
                steady={k: _latency([row[k] for row in steady]) for k in steady[0]})


def _traced_probe(path, config, **args):
    try:
        from yr.datasystem.util import Context
    except ImportError as exc:
        raise Unsupported(_CAPABILITY) from exc

    tags = []

    def mark():
        tag = str(uuid4())
        Context.set_trace_id(tag)
        tags.append(tag.encode("ascii"))

    with path.open("rb") as stream:
        start = stream.seek(0, os.SEEK_END)
        anchor = os.pread(stream.fileno(), min(start, 256), max(0, start - 256))
        if start and not anchor.endswith(b"\n"):
            raise ProbeError("Worker INFO does not end at a record boundary")
        with ThreadPoolExecutor(max_workers=1) as pool:
            report = pool.submit(probe, config, mark=mark, **args).result()
        report["worker"] = _worker_evidence(path, stream, start, anchor, tags, report)
    report["worker_telemetry_required"] = ["directory_queries", "remote_rpc", "physical_port_bytes"]
    report["evidence"] = "staged_native_worker_read_ack_bytes_and_matched_worker_traces"
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    parser.add_argument("--warmup", type=int, default=4)
    parser.add_argument("--iterations", type=int, default=128)
    parser.add_argument("--preauthorize", action="store_true", help="pin both sources before the first data READ")
    parser.add_argument("--worker-log", type=Path, help="active A Worker INFO with --hisparse_owner_hint_trace=true")
    parser.add_argument("--output", type=Path)
    args = vars(parser.parse_args(argv))
    output, config = args.pop("output"), args.pop("config")
    log = args.pop("worker_log")
    if output and output.exists():
        parser.error("choose a new path for the report")
    try:
        settings = json.loads(config.read_bytes())
        if args.pop("preauthorize"):
            settings["worker_read"] = dict(settings.get("worker_read", {}), preauthorize=True)
        report = _traced_probe(log, settings, **args) if log else probe(settings, **args)
        code = 0
    except Unsupported:
        report, code = dict(status="BLOCKED", reason=_CAPABILITY), 77
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ProbeError) else type(exc).__name__
        report, code = dict(status="FAILED", reason=reason, check=_ACK, cleanup="unconfirmed"), 1
    line = json.dumps(report, sort_keys=True, allow_nan=False)
    if output:
        with output.open("x", encoding="utf-8") as out:
            print(line, file=out)
    else:
        print(line)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
