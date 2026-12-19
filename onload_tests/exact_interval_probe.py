"""Exercise R9 staged data3 reads from owner B through A, including the native split boundary."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import random
from uuid import uuid4

from hisparse_onload import open_store
from .packed_interval_probe import _verify
from .sparse_probe import ProbeError, Unsupported, _expect, _placement, _verify_mode


_PAGE = 64 * 576
_PARTS = ((1, 5), (1795, 37), (_PAGE - 1, 1))
_SPLIT = tuple((2 * i, 1) for i in range(259))
_FULL = ((0, _PAGE),)
_OPS = ("first", "second")


def _open(config, owner_id, consumer_id):
    if (config.get("backend", "datasystem") != "datasystem" or not owner_id.strip()
            or not consumer_id.strip() or owner_id == consumer_id
            or config.get("expected_owner_id") not in (None, owner_id)):
        raise ProbeError("configure distinct DataSystem A/B workers and the expected owner ID")
    endpoints = [(config[k].get("host"), config[k].get("port")) for k in ("local", "owner")]
    if not all(all(ep) for ep in endpoints) or endpoints[0] == endpoints[1]:
        raise ProbeError("specify distinct local and owner endpoints")
    if type(config.get("window_bytes")) is not int or config["window_bytes"] < 2 * _PAGE:
        raise ProbeError("window_bytes must cover two 36864-byte pages")
    if any(int(os.getenv(k, "0")) for k in ("HISPARSE_SPARSE_CHUNK_BYTES", "HISPARSE_CHUNK_INDEX_MAX_BPS")):
        raise ProbeError("disable sparse chunk indexing and its budget for this probe")
    options = dict(config, namespace="exact-probe-" + uuid4().hex, durable=False, profile=True,
                   rh2d_mode="staged", expected_owner_id=owner_id, packed_intervals=True,
                   integrity_mode="standard", integrity_sample_bps=10000)
    options.pop("candidate_journal_dir", None)
    try:
        store = open_store(options, host_only=True)
    except (NotImplementedError, RuntimeError) as exc:
        if any(msg in str(exc) for msg in ("exact-capable packed reader", "Packed reads require",
                                           "upgrade the DataSystem SDK to configure integrity")):
            raise Unsupported("missing local R9 packed support") from exc
        raise
    _verify_mode(store, True)
    if not getattr(store._reader, "supports_exact_packed_intervals", lambda: False)():
        raise Unsupported("missing local R9 packed support")
    return store, options["namespace"]


def _read(store, refs, pages, ranges, *, full=False):
    # Reverse input order to check the SDK's canonical source-offset mapping.
    leases, stats = store.acquire_sparse_reads([(ref, ranges[::-1]) for ref in refs])
    expected = _FULL if full else ranges
    selected = len(refs) * sum(n for _, n in ranges)
    size = len(refs) * sum(n for _, n in expected)
    _verify(store, leases, [(p, expected) for p in pages], size)
    split = int(len(ranges) > 256)
    counters = dict(native_calls=1 + split, native_keys=len(refs) + split,
                    materialized_bytes=size, verified_bytes=size if full else 0,
                    exact_bytes=0 if full else size, sparse_selected_bytes=selected,
                    sparse_sampled_pages=len(refs) if store.integrity_mode == "sample" else 0,
                    sparse_pages=0 if full else len(refs), sparse_fallback_pages=len(refs) if full else 0,
                    sparse_ranges=0 if full else len(refs) * len(ranges), sparse_split_plans=split,
                    sparse_split_bytes=size * split, sparse_copy_bytes=size * split,
                    sparse_contiguous_bytes=0 if full or split else size)
    if counters.keys() - stats.keys():
        raise ProbeError("missing SDK coverage counters")
    _expect(stats, **counters)
    return {key: stats[key] for key in counters}


def probe(config, owner_id, consumer_id, *, expect_legacy_rejection=False):
    store, namespace = _open(config, owner_id, consumer_id)
    pages = [random.Random(seed).randbytes(_PAGE) for seed in (917, 918)]
    report = dict(evidence="staged_sdk_functional_only", page_bytes=_PAGE, objects=len(pages),
                  fixture_sha256=hashlib.sha256(b"".join(pages)).hexdigest(), exact_consumer_replicas=0)
    try:
        refs = store.put_batch(list(zip(_OPS, pages)))
        if len({ref.key for ref in refs}) != len(pages) or any(
                ".m.data3." not in ref.key or ref.durable or ref.chunk_digests
                or ref.digest != hashlib.sha256(page).hexdigest() for ref, page in zip(refs, pages, strict=True)):
            raise ProbeError("expected two committed volatile data3 objects")
        report["write_confirm_bytes"] = store.profile_snapshot().get("write_confirm_bytes")
        _expect(report, write_confirm_bytes=2 * _PAGE)
        _placement(store, refs, owner_id, consumer_id, initial=True)
        try:
            report["unaligned"] = _read(store, refs, pages, _PARTS)
        except RuntimeError as exc:
            if "Invalid packed key or group size" not in str(exc):
                raise
            if not expect_legacy_rejection:
                raise Unsupported("worker rejected data3 packed keys") from exc
            _placement(store, refs, owner_id, consumer_id, initial=True)
            report.update(status="REJECTION_VERIFIED", placement_checks=2)
        else:
            if expect_legacy_rejection:
                raise ProbeError("worker accepted data3 in a legacy rejection test")
            _placement(store, refs, owner_id, consumer_id, initial=True)
            report["split"] = _read(store, refs[:1], pages[:1], _SPLIT)
            _placement(store, refs, owner_id, consumer_id, initial=True)
            # Full-object controls can make a complete replica on A. Run them only after the cold checks.
            for mode in ("sample", "strict"):
                reader = type(store)(store._reader, store.window_bytes, owner_client=store._writer,
                                     namespace=namespace, packed_intervals=True, integrity_mode=mode,
                                     integrity_sample_bps=10000, sparse_chunk_bytes=0, sparse_index_max_bps=0)
                report[mode] = _read(reader, refs, pages, _PARTS, full=True)
                report[mode]["consumer_replicas_after_full_read"] = _placement(reader, refs, owner_id, consumer_id)
            report.update(status="VERIFIED", placement_checks=5, sample_bps=10000)
    finally:
        store.purge_offline(_OPS)
    if store.window_used:
        raise ProbeError("undrained SDK window")
    report.update(window_used=store.window_used, cleanup="completed")
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    parser.add_argument("--expect-legacy-rejection", action="store_true",
                        help="require an explicit packed-key rejection from a pre-R9 worker pair")
    parser.add_argument("--output", type=Path)
    args = vars(parser.parse_args(argv))
    output, config = args.pop("output"), args.pop("config")
    if output and output.exists():
        parser.error("choose a new report path")
    try:
        report = probe(json.loads(config.read_bytes()), **args)
        code = 0
    except Unsupported as exc:
        report, code = dict(status="BLOCKED", reason=str(exc)), 77
    except Exception as exc:
        report, code = dict(status="FAILED", reason=str(exc) if isinstance(exc, ProbeError) else type(exc).__name__), 1
    line = json.dumps(report, sort_keys=True, allow_nan=False)
    if output:
        with output.open("x", encoding="utf-8") as stream:
            print(line, file=stream)
    else:
        print(line)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
