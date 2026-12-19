"""Measure prefix admission and verify that decode uses only retained page metadata."""

import argparse
from collections import Counter
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
from time import perf_counter_ns
from uuid import uuid4

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout, open_store

from hisparse_onload.prefix_snapshot import retain_resolved

from .sparse_probe import ProbeError, Unsupported, _expect, _placement, _stage


ROWS, WIDTH = 16, 576
PAGE_BYTES = ROWS * WIDTH
_GAUGES = ("live_manifest_pages", "live_manifest_bytes")
_COUNTS = (
    "resolve_calls", "resolve_keys", "resolve_unique_keys", "resolve_hits", "resolve_ns",
    "resolve_manifest_hits", "resolve_manifest_fetch_keys", "resolve_manifest_fetch_calls",
    "resolve_manifest_get_keys", "resolve_manifest_get_calls", "live_manifest_rejections",
    "retain_snapshot_calls", "retain_validation_calls", "retain_validation_keys", "retain_validation_ns",
    "read_native_calls", "read_native_keys", "read_native_ns", "read_checksum_ns",
    "materializations", "materialized_bytes",
)


def _delta(before, after):
    return {key: after.get(key, 0) - before.get(key, 0) for key in _COUNTS}


def _gauges(stats):
    return {key: stats.get(key, 0) for key in _GAUGES}


def _decode(tx, held, data, request, steps, digest):
    src = RowLayout.linear(ROWS, WIDTH)
    dst = RowLayout.linear(len(data) + 2, WIDTH)
    elapsed = 0
    for step in range(steps):
        output = bytearray([0xa5]) * dst.page_bytes
        expected = output.copy()
        batch = []
        for i, ((page, role), payload) in enumerate(data.items()):
            row = (5 * request + 7 * step + 3 * i) % ROWS
            slot = i + 1
            batch.append((held[page][role], output, src, dst, [(row, slot)]))
            expected[slot * WIDTH:(slot + 1) * WIDTH] = payload[row * WIDTH:(row + 1) * WIDTH]
        started = perf_counter_ns()
        tx.gather_batch(batch)
        elapsed += perf_counter_ns() - started
        if output != expected:
            raise ProbeError("wrong page, role, row or guard bytes")
        digest.update(output)
    return elapsed


def _exercise(store, published, data, requests, steps, overlap, limit, group_refs=False):
    tx = PageTransfer(store, mapped=False, profile=True, read_policy=ReadPolicy("page"))
    digest = hashlib.sha256()
    admission, decode = Counter(), Counter()
    observations = []
    pages, objects = len(published), len(data)
    with ExitStack() as shared:
        for request in range(requests):
            with ExitStack() as current:
                active = shared if overlap else current
                before = store.profile_snapshot()
                hits = before.get("live_manifest_pages", 0)
                if not overlap and hits:
                    raise ProbeError("logical metadata survived a serial request")
                started = perf_counter_ns()
                snapshot = store.resolve_snapshot(published)
                if group_refs and not callable(getattr(type(snapshot), "retain_group", None)):
                    raise Unsupported("upgrade the DataSystem SDK for grouped references")
                held = retain_resolved(active, snapshot, published, grouped=group_refs)
                elapsed = perf_counter_ns() - started
                del snapshot
                if any(dict(held[key]) != expected for key, expected in published.items()):
                    raise ProbeError("retained role map differs from the publication")
                admitted = store.profile_snapshot()
                if "resolve_manifest_get_keys" not in admitted or "retain_validation_calls" not in admitted:
                    raise Unsupported("upgrade the DataSystem SDK to profile live manifests")
                counts = _delta(before, admitted)
                _expect(counts, resolve_calls=1, resolve_keys=pages, resolve_hits=pages, resolve_manifest_hits=hits,
                        resolve_manifest_fetch_keys=pages - hits, resolve_manifest_get_keys=pages - hits,
                        retain_snapshot_calls=pages, retain_validation_keys=objects + pages, read_native_calls=0,
                        retain_validation_calls=(objects + pages + 9999) // 10000 if group_refs
                        else pages * ((objects // pages + 10000) // 10000))
                live = _gauges(admitted)
                if live["live_manifest_bytes"] > limit or (not limit and live["live_manifest_pages"]):
                    raise ProbeError("live manifest budget exceeded")
                if limit and live["live_manifest_pages"] + counts["live_manifest_rejections"] != pages:
                    raise ProbeError("live metadata missing without capacity rejection")
                admission.update(counts, wall_ns=elapsed)
                observations.append(dict(request=request, wall_ns=elapsed, **live, **counts))
                elapsed = _decode(tx, held, data, request, steps, digest)
                after = store.profile_snapshot()
                work = _delta(admitted, after)
                _expect(work, resolve_calls=0, resolve_manifest_fetch_calls=0, resolve_manifest_get_calls=0,
                        retain_snapshot_calls=0, retain_validation_calls=0, read_native_keys=steps * objects,
                        materializations=steps * objects, materialized_bytes=steps * objects * PAGE_BYTES)
                if _gauges(after) != live or work["read_native_calls"] < steps or store.window_used:
                    raise ProbeError("unexpected metadata lifetime, native reads or undrained read window")
                decode.update(work, gather_wall_ns=elapsed)
    released = store.profile_snapshot()
    _expect(released, live_manifest_pages=0, live_manifest_bytes=0)
    fresh = store.resolve_snapshot(published)
    if any(fresh[key] != refs for key, refs in published.items()):
        raise ProbeError("manifest changed after the last release")
    after_release = _delta(released, store.profile_snapshot())
    _expect(after_release, resolve_calls=1, resolve_manifest_hits=0, resolve_manifest_get_keys=pages,
            resolve_manifest_fetch_keys=pages, retain_snapshot_calls=0, read_native_calls=0)
    if not after_release["resolve_manifest_get_calls"]:
        raise ProbeError("no fresh manifest GET after last release")
    copied = requests * steps * objects
    transfer = tx.stats()
    _expect(transfer, read_selected_bytes=copied * WIDTH, read_pages=copied, read_host_pages=copied)
    return dict(admission=dict(admission), admission_by_request=observations, decode=dict(decode),
                released=_gauges(released), after_release=after_release, transfer=transfer,
                output_sha256=digest.hexdigest(), verified_rows=copied)


def probe(config, owner_id, consumer_id, *, pages=4, roles=2, requests=4, steps=6, overlap=False,
          live_manifest_bytes=None, group_refs=False):
    if (not owner_id.strip() or not consumer_id.strip() or owner_id == consumer_id
            or not config.get("owner") or not config.get("local") or config["owner"] == config["local"]
            or config.get("expected_owner_id") not in (None, owner_id)):
        raise ProbeError("configure distinct A/B workers matching the expected owner")
    if type(group_refs) is not bool or type(overlap) is not bool or any(type(n) is not int or n < 1 for n in (pages, roles, requests, steps)):
        raise ProbeError("positive page, role, request and step counts required")
    if config.get("window_bytes", 0) < PAGE_BYTES:
        raise ProbeError("window_bytes must hold at least one 9216-byte object")
    name = "HISPARSE_LIVE_MANIFEST_BYTES"
    if live_manifest_bytes is None:
        live_manifest_bytes = int(os.getenv(name, "0"))
    if type(live_manifest_bytes) is not int or not 0 <= live_manifest_bytes < 1 << 63:
        raise ProbeError("invalid live manifest budget")
    options = dict(config, namespace="manifest-probe-" + uuid4().hex, profile=True, durable=False,
                   rh2d_mode="staged", expected_owner_id=owner_id)
    options.pop("candidate_journal_dir", None)
    with _stage("open_store"), ExitStack() as env:
        if name in os.environ:
            env.callback(os.environ.__setitem__, name, os.environ[name])
        else:
            env.callback(os.environ.pop, name, None)
        os.environ[name] = str(live_manifest_bytes)
        store = open_store(options, host_only=True)
    data = {(f"page-{i}", f"role-{j}"): hashlib.shake_256(f"{i}/{j}".encode()).digest(PAGE_BYTES)
            for i in range(pages) for j in range(roles)}
    with _stage("publish"):
        refs = store.put_batch((f"{page}/{role}", payload) for (page, role), payload in data.items())
        published = {}
        for (page, role), ref in zip(data, refs, strict=True):
            published.setdefault(page, {})[role] = ref
        operations = [ref.op_id for ref in refs]
        for page, shards in published.items():
            operations.append("publish/" + page)
            store.publish_manifest(page, shards, op_id=operations[-1], required_roles=set(shards))
        _placement(store, refs, owner_id, consumer_id, initial=True)
        publication = {k: v for k, v in store.profile_snapshot().items() if k.startswith("write_")}
    with _stage("admission and decode"):
        result = _exercise(store, published, data, requests, steps, overlap, live_manifest_bytes, group_refs)
    with _stage("purge"):
        if store.window_used:
            raise ProbeError("window still in use before cleanup")
        store.purge_offline(operations)
        if any(item is not None for item in store.resolve(published)) or store.window_used:
            raise ProbeError("isolated manifest cleanup did not drain")
    return dict(status="VERIFIED", mode="staged_cpu", pages=pages, roles=roles, requests=requests,
                steps=steps, overlap=overlap, group_refs=group_refs, live_manifest_bytes=live_manifest_bytes,
                page_rows=ROWS, row_bytes=WIDTH, initial_owner_only_objects=len(refs), publication=publication,
                window_used=store.window_used, purged_operations=len(operations), **result)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    for name, default in (("pages", 4), ("roles", 2), ("requests", 4), ("steps", 6)):
        parser.add_argument("--" + name, type=int, default=default)
    parser.add_argument("--group-refs", action="store_true", help="retain all admitted pages in one scope")
    parser.add_argument("--overlap", action="store_true", help="retain earlier requests until all have decoded")
    parser.add_argument("--live-manifest-bytes", type=int, help="override HISPARSE_LIVE_MANIFEST_BYTES")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    if args.output and args.output.resolve() == args.config.resolve():
        parser.error("use a different path for the report")
    try:
        work = {k: getattr(args, k) for k in ("pages", "roles", "requests", "steps", "overlap", "live_manifest_bytes", "group_refs")}
        report = probe(json.loads(args.config.read_bytes()), args.owner_id, args.consumer_id, **work)
        status = 0
    except Unsupported as exc:
        report, status = dict(status="BLOCKED", reason=str(exc)), 77
    except Exception as exc:
        reason = str(exc) if isinstance(exc, ProbeError) else type(exc).__name__
        report, status = dict(status="FAILED", reason=reason), 1
    line = json.dumps(report, sort_keys=True, allow_nan=False)
    if args.output:
        args.output.write_text(line + "\n", encoding="utf-8")
    else:
        print(line)
    return status


if __name__ == "__main__":
    raise SystemExit(main())
