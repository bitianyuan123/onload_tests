"""Check verified interval reads from worker B through worker A using CPU buffers."""

import argparse
from contextlib import ExitStack, closing, contextmanager
import hashlib
import json
import os
from pathlib import Path
import random
from uuid import uuid4

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout, open_store


class ProbeError(RuntimeError):
    pass


class Unsupported(ProbeError):
    pass


@contextmanager
def _stage(label):
    try:
        yield
    except ProbeError:
        raise
    except Exception as exc:
        raise ProbeError(f"{label}: {type(exc).__name__}") from exc


def _expect(counts, **expected):
    for key, value in expected.items():
        if counts.get(key, 0) != value:
            raise ProbeError(f"{key}: expected {value}, got {counts.get(key, 0)}")


def _packed_requested(config):
    enabled = config.get("packed_intervals")
    if enabled is not None:
        if type(enabled) is not bool:
            raise ProbeError("packed_intervals must be boolean")
        return enabled
    setting = os.getenv("HISPARSE_PACKED_INTERVALS", "0")
    if setting not in ("0", "1"):
        raise ProbeError("HISPARSE_PACKED_INTERVALS must be 0 or 1")
    return setting == "1"


def _verify_mode(store, packed):
    if packed and not getattr(store._reader, "supports_packed_intervals", lambda: False)():
        raise Unsupported("packed interval binding unavailable")
    if getattr(store, "packed_intervals", False) is not packed:
        raise ProbeError("SDK did not select the requested interval mode")


def _placement(store, refs, owner, consumer, *, initial=False):
    locations = store.locations(refs)
    if len(locations) != len(refs):
        raise ProbeError("incomplete placement response")
    replicas = 0
    for ref, (size, workers) in zip(refs, locations):
        holders = set(workers)
        if size != ref.size or owner not in holders or holders - {owner, consumer}:
            raise ProbeError("unexpected object placement or length")
        replicas += int(consumer in holders)
    if initial and replicas:
        raise ProbeError("cold objects must start exclusively on worker B")
    return replicas


def _read(store, refs, data, chunk, shift):
    # Reverse one request, cross a checksum boundary, then repeat on disjoint chunks.
    base = shift * chunk
    requests = (
        [(base + 8 * chunk + 3, 29), (base + 2 * chunk - 9, 17)],
        [(base + 3 * chunk + 13, 19), (base + 12 * chunk - 23, 23)],
    )
    aligned = (
        ((base + chunk, 2 * chunk), (base + 8 * chunk, chunk)),
        ((base + 3 * chunk, chunk), (base + 11 * chunk, chunk)),
    )
    leases, stats = store.acquire_sparse_reads(list(zip(refs, requests)))
    with ExitStack() as cleanup:
        for lease in leases:
            cleanup.callback(lease.release)
        for lease, ranges, page in zip(leases, aligned, data, strict=True):
            if tuple(lease.ranges) != ranges or bytes(lease.view) != b"".join(page[i:i+n] for i, n in ranges):
                raise ProbeError("incorrect compact bytes or original source offsets")
        packed = getattr(store, "packed_intervals", False)
        _expect(stats, native_calls=1 if packed else 2, native_keys=2 if packed else 4,
                materialized_bytes=5 * chunk, sparse_selected_bytes=88, sparse_pages=2, sparse_ranges=4,
                sparse_fallback_pages=0, sparse_copy_bytes=0 if packed else 5 * chunk,
                sparse_contiguous_bytes=5 * chunk if packed else 0)
    return dict(requests=requests, verified_ranges=aligned, sdk=stats)


def _gather(store, refs, data, chunk, mode):
    width = chunk // 4
    src, dst = RowLayout.linear(64, width), RowLayout.linear(8, width)
    pairs = ([(63, 1), (7, 4), (63, 6)], [(0, 2), (45, 3)])
    output = bytearray([0xa5]) * dst.page_bytes
    expected = output.copy()
    for page, plan in zip(data, pairs):
        for row, slot in plan:
            expected[slot*width:(slot+1)*width] = page[row*width:(row+1)*width]
    tx = PageTransfer(store, profile=True, mapped=False, read_policy=ReadPolicy(mode))
    before = store.profile_snapshot()
    tx.gather_batch([(ref, output, src, dst, plan) for ref, plan in zip(refs, pairs)])
    if output != expected:
        raise ProbeError(f"{mode}: wrong row, page boundary or guard bytes")
    after = store.profile_snapshot()
    sdk = {k: after.get(k, 0) - before.get(k, 0) for k in (
        "read_native_calls", "read_native_keys", "materializations", "materialized_bytes",
        "read_native_ns", "read_checksum_ns", "sparse_copy_bytes", "sparse_copy_ns", "sparse_contiguous_bytes")}
    compact = mode != "page"
    packed = compact and getattr(store, "packed_intervals", False)
    copied = 4 * chunk if compact and not packed else 0
    _expect(sdk, read_native_calls=2 if copied else 1, read_native_keys=4 if copied else 2,
            materializations=2, materialized_bytes=(4 if compact else 32) * chunk,
            sparse_copy_bytes=copied, sparse_contiguous_bytes=4 * chunk if packed else 0)
    stats = tx.stats()
    _expect(stats, read_pages=2, read_host_pages=2, read_selected_bytes=5 * width,
            read_object_bytes=32 * chunk, read_sparse_pages=2 if compact else 0,
            read_sparse_fallback_pages=0)
    if compact:
        _expect(stats, read_sparse_policy_pages=2, read_sparse_auto_pages=2 if mode == "auto" else 0,
                read_sparse_capable_pages=2, read_sparse_ranges=4, read_sparse_bytes=4 * chunk,
                read_sparse_saved_bytes=28 * chunk, read_sparse_pack_bytes=copied)
    return dict(output_sha256=hashlib.sha256(output).hexdigest(), sdk=sdk, transfer=stats)


def check(store, owner_id, consumer_id, chunk):
    if store.rh2d_mode != "staged" or store.window_bytes < 64 * chunk:
        raise ProbeError("requires staged mode and window_bytes >= 64 * chunk_bytes")
    if not callable(getattr(store, "acquire_sparse_reads", None)):
        raise Unsupported("SDK lacks verified interval reads")
    data = [random.Random(1234 + i).randbytes(16 * chunk) for i in range(2)]
    results = {}
    packed = getattr(store, "packed_intervals", False)
    for mode in ("intervals", "sparse", "auto", "page"):
        with _stage(mode), closing(store.private_request()) as request:
            scope = request.store
            _verify_mode(scope, packed)
            refs = [request.put(f"probe-{i}", page) for i, page in enumerate(data)]
            _placement(scope, refs, owner_id, consumer_id, initial=True)
            if any(ref.chunk_bytes != chunk or not ref.chunk_digests for ref in refs):
                raise ProbeError("writer did not publish indexed objects")
            if any(scope.sparse_read_granularity(ref) != chunk for ref in refs):
                raise Unsupported("missing native ReadIntervals or wrong reader route")
            replicas = []
            if mode == "intervals":
                rounds = []
                for shift in (0, 4):
                    rounds.append(_read(scope, refs, data, chunk, shift))
                    replicas.append(_placement(scope, refs, owner_id, consumer_id))
                result = dict(rounds=rounds)
            else:
                result = _gather(scope, refs, data, chunk, mode)
                replicas.append(_placement(scope, refs, owner_id, consumer_id))
            if mode != "page" and any(replicas):
                raise ProbeError("partial reads unexpectedly registered a consumer replica")
            results[mode] = dict(result, initial_owner_only_pages=len(refs), consumer_replicas_after=replicas)
        if store.window_used:
            raise ProbeError("reader window not drained")
    if len({results[m]["output_sha256"] for m in ("sparse", "auto", "page")}) != 1:
        raise ProbeError("staged outputs differ between read policies")
    return dict(status="VERIFIED", mode="staged_cpu", packed_intervals=packed, page_bytes=16 * chunk, chunk_bytes=chunk,
                private_requests_closed=4, window_used=store.window_used, **results)


def probe(config, owner_id, consumer_id, chunk_bytes=4096):
    if (not owner_id.strip() or not consumer_id.strip() or owner_id == consumer_id
            or not config.get("owner") or not config.get("local") or config["owner"] == config["local"]
            or config.get("expected_owner_id") not in (None, owner_id)):
        raise ProbeError("configure distinct A/B workers matching the expected owner")
    if type(chunk_bytes) is not int or not 256 <= chunk_bytes <= 65536 or chunk_bytes % 4:
        raise ProbeError("chunk_bytes must be a multiple of four from 256 through 65536")
    packed = _packed_requested(config)
    options = dict(config, namespace="sparse-probe-" + uuid4().hex, durable=False, profile=True,
                   rh2d_mode="staged", expected_owner_id=owner_id)
    options.pop("candidate_journal_dir", None)
    with ExitStack() as cleanup:
        for key, value in (("HISPARSE_SPARSE_CHUNK_BYTES", str(chunk_bytes)),
                           ("HISPARSE_CHUNK_INDEX_MAX_BPS", "0"), ("HISPARSE_BATCH_ACQUIRE", "1")):
            if key in os.environ:
                cleanup.callback(os.environ.__setitem__, key, os.environ[key])
            else:
                cleanup.callback(os.environ.pop, key, None)
            os.environ[key] = value
        with _stage("open_store"):
            store = open_store(options, host_only=True)
            _verify_mode(store, packed)
        return check(store, owner_id, consumer_id, chunk_bytes)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, epilog=(
        'Example: python -m onload_tests.sparse_probe --config ab.json --owner-id "$B_ID" '
        '--consumer-id "$A_ID" --chunk-bytes 4096 --output sparse.json'))
    parser.add_argument("--config", required=True, type=Path, help="A local, B owner, window_bytes >= 64 * chunk-bytes")
    parser.add_argument("--owner-id", required=True, help="directory worker ID of B")
    parser.add_argument("--consumer-id", required=True, help="directory worker ID of A")
    parser.add_argument("--chunk-bytes", type=int, default=4096, help="multiple of four, 256..65536 (default 4096)")
    parser.add_argument("--output", type=Path, help="local JSON report, default stdout")
    args = parser.parse_args(argv)
    if args.output and args.output.resolve() == args.config.resolve():
        parser.error("use a different path for the report")
    try:
        report = probe(json.loads(args.config.read_bytes()), args.owner_id, args.consumer_id, args.chunk_bytes)
        status = 0
    except Unsupported as exc:
        report, status = dict(status="BLOCKED", reason=str(exc)), 77
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ProbeError) else type(exc).__name__
        report, status = dict(status="FAILED", reason=reason), 1
    line = json.dumps(report, allow_nan=False, sort_keys=True)
    if args.output:
        args.output.write_text(line + "\n", encoding="utf-8")
    else:
        print(line)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
