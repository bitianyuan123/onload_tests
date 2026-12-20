"""Verify B's native DataSystem SHM leases with process-local READ registration and copy stand-ins."""

import argparse
from contextlib import ExitStack
import ctypes
from hashlib import sha256
import json
from mmap import PAGESIZE
from pathlib import Path
from unittest.mock import patch

import numpy as np

from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.read_segments import OwnerReadPool, ReadPoolImports
from .r9_lease_probe import _audit, _open
from .sparse_probe import ProbeError, Unsupported
from .staged_c4_probe import _C4
from .staged_c4_sweep import settings


_PAGES = 4
_RESERVE = 1 << 20
_COUNTERS = ("read_native_calls", "read_native_keys", "resolve_calls", "materialized_bytes")


class _Region:
    isolated = read_only = True

    def __init__(self, descriptor, base, size):
        self.descriptor, self.base, self.size = descriptor, base, size
        self.registered_bytes = (size + PAGESIZE - 1) // PAGESIZE * PAGESIZE

    def revoke_and_drain(self):
        self.base = None

    def read(self, offset, size):
        if self.base is None or not 0 <= offset <= self.size - size:
            raise ProbeError("invalid simulated READ")
        return ctypes.string_at(self.base + offset, size)


class _Loopback:
    def __init__(self):
        self.segments = {}

    def register(self, base, size, guard):
        if not guard.base <= base < base + size <= guard.base + guard.size:
            raise ProbeError("registration beyond mapping")
        name = f"segment-{len(self.segments)}"
        self.segments[name] = _Region(name, base, size)
        return self.segments[name]

    def borrow(self, name, size):
        source = self.segments[name]
        if source.base is None or size != source.size:
            raise ProbeError("invalid simulated import")
        return _Region(name, source.base, size)


def _replay(imports, refs, sources, steps):
    digest = sha256()
    spans = selected = 0
    for step in range(steps):
        expected = bytearray([255])
        requests = []
        for i, (ref, page) in enumerate(zip(refs, sources, strict=True)):
            row = (step + 17 * i) % 64
            for offset, size in ((row * 576, 576), (36864 + row * 8, 8)):
                requests.append((ref, offset, len(expected), size))
                expected.extend(page[offset:offset + size])
                expected.append(255)
        actual = bytearray([255]) * len(expected)
        with imports.window(refs) as window:
            for index, src, dst, n in window.spans(requests):
                actual[dst:dst + n] = window.regions[index].read(src, n)
                spans += 1
                selected += n
        if expected != actual:
            raise ProbeError("C4 payload or guard mismatch")
        digest.update(actual)
    if spans != steps * _PAGES * 2 or selected != steps * _PAGES * 584:
        raise ProbeError("unexpected transfer geometry")
    return dict(spans=spans, selected_bytes=selected, output_sha256=digest.hexdigest())


def _delta(store, prior):
    now = store.profile_snapshot()
    return {k: now.get(k, 0) - prior.get(k, 0) for k in _COUNTERS}


def probe(config, *, owner_id, steps=128, chunk_bytes=65536, max_registered_bytes=8 << 20):
    if (not owner_id.strip() or config.get("expected_owner_id") not in (None, owner_id)
            or not 1 <= steps <= 10000 or not 0 <= chunk_bytes <= max_registered_bytes
            or chunk_bytes % PAGESIZE):
        raise ProbeError("check owner, step count, and page-aligned chunk size")
    from yr.datasystem.hisparse import ReadLease
    if not callable(getattr(ReadLease, "shm_region", None)):
        raise Unsupported("SHM lease API unavailable")

    options = dict(max_bytes=_PAGES * _C4.page_bytes, max_registered_bytes=max_registered_bytes,
                   max_entries=_PAGES, max_segments=_PAGES, isolated=True)
    loopback, metadata = _Loopback(), OwnerMetadata()
    flags = dict(HISPARSE_PRIVATE_DATA_RECEIPT="0", HISPARSE_SPARSE_CHUNK_BYTES="0",
                 HISPARSE_CHUNK_INDEX_MAX_BPS="0")
    with settings(flags):
        store = _open(dict(config, expected_owner_id=owner_id), "owner", 2 * _RESERVE,
                      "standard", False, "configured")
    owner = OwnerReadPool(metadata, loopback.register, reserve_bytes=_RESERVE,
                          chunk_bytes=chunk_bytes, owner_id=owner_id, **options)
    imports = ReadPoolImports(loopback.borrow, **options)
    refs, sources, entries, keys = [], [], [], []
    with ExitStack() as requests, ExitStack() as resources:
        for obj in (metadata, owner, imports):
            resources.callback(obj.close)
        for i in range(_PAGES):
            request = store.private_request()
            requests.callback(request.close)
            page = np.random.default_rng(917 + i).bytes(_C4.page_bytes)
            ref = request.put("history", page)
            refs.append(ref)
            sources.append(page)
            keys.extend((ref.key, request.store._key("intent", ref.op_id), request.store._key("receipt", ref.op_id)))
            token = metadata.install(f"scope-{i}", 0, request.store, [ref], is_live=lambda r, ref=ref: r == ref)
            number, = metadata.describe(token, [ref])
            entries.append((token, ref, number))
        _audit(store, keys, live=True)
        before = store.profile_snapshot()
        manifest = owner.prepare(entries)
        imports.install(manifest, refs)
        admission = _delta(store, before)
        counters = owner.stats()
        if (admission["read_native_calls"] != 1 or admission["read_native_keys"] != _PAGES
                or admission["materialized_bytes"] != options["max_bytes"]
                or counters["location_batches"] != 1 or counters["source_copy_bytes"]):
            raise ProbeError("unexpected admission accounting")
        before = store.profile_snapshot()
        with patch.object(store._reader, "get_object_locations",
                          side_effect=ProbeError("directory lookup during steady reads")):
            replay = _replay(imports, refs, sources, steps)
        steady = _delta(store, before)
        if any(steady.values()) or counters != owner.stats():
            raise ProbeError("unexpected SDK or owner activity")
        owner.retire(imports.retire(refs))
    _audit(store, keys, live=False)
    if (store.window_used or any(pool.stats()[k] for pool in (owner, imports)
                                 for k in ("objects", "segments", "used_bytes", "registered_bytes", "quarantined"))):
        raise ProbeError("outstanding reads after drain")
    return dict(status="VERIFIED", transport="cpu_simulated", physical_transport_verified=False,
                steps=steps, pages=_PAGES, seed=917, admission=admission, steady=steady, **replay,
                chunk_bytes=chunk_bytes, registered_limit=max_registered_bytes, owner=counters,
                reclaimed_keys=len(keys), window_used=store.window_used, drained=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--chunk-bytes", type=int, default=65536)
    parser.add_argument("--max-registered-bytes", type=int, default=8 << 20)
    parser.add_argument("--output", type=Path)
    args = vars(parser.parse_args(argv))
    config, output = args.pop("config"), args.pop("output")
    if output and output.exists():
        parser.error("choose a new report path")
    try:
        report = probe(json.loads(config.read_bytes()), **args)
        code = 0
    except (Unsupported, NotImplementedError, ImportError) as exc:
        report, code = dict(status="BLOCKED", error=type(exc).__name__), 77
    except Exception as exc:
        report, code = dict(status="FAILED", error=type(exc).__name__), 1
        if isinstance(exc, ProbeError):
            report["reason"] = str(exc)
    line = json.dumps(report, sort_keys=True)
    if output:
        with output.open("x", encoding="utf-8") as stream:
            print(line, file=stream)
    else:
        print(line)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
