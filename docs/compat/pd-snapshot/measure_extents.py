"""Run the real HSP2/HSP3/HSP4 codecs with synthetic identities. No KV allocation or device work."""

import argparse
import json
import resource
from hashlib import sha256
from math import ceil
from time import perf_counter_ns as now

from hisparse_onload.testing import NativeKVFixture
from yr.datasystem import hisparse as sdk

from probe_pd import PAGE


def measure(mib, width, fmt="hsp4"):
    if not 1 <= width <= 1024 or mib < 1 or fmt not in ("hsp3", "hsp4"):
        raise ValueError("invalid test shape or format")
    pages = ceil((mib << 20) / PAGE)
    root = sdk.HiSparseStore(
        NativeKVFixture(),
        64 << 20,
        extent_pages=width,
        request_index_format="hsp3" if fmt == "hsp3" else "compact",
    )
    store = root.private_request().store
    source = store._source_scope
    roles = {}
    for first in range(0, pages, width):
        count = min(width, pages - first)
        op = f"extent/{first}"
        size = count * PAGE
        digest = sha256(op.encode()).hexdigest()
        parent = sdk.ObjectRef(
            store._data_key(op, digest, size), size, digest, False, op
        )
        for i in range(count):
            ref = (
                sdk.PageSlice(parent, i * PAGE, PAGE, digest if fmt == "hsp3" else None)
                if count > 1
                else parent
            )
            roles[f"source/0/{first + i}"] = store, ref
    start = now()
    objects, runs = sdk._SliceTable.pack(roles) if width > 1 else (roles, None)
    index = {name: (source, ref) for name, (_, ref) in objects.items()}
    payload = sdk._RequestIndex.encode(index, {"pages": pages})
    if runs:
        payload = sdk._SliceTable.wrap(payload, runs)
    packed = now()
    body, directory = sdk._SliceTable.unpack(bytes(payload))
    _, entries = sdk._RequestIndex.decode(root, body)
    physical = {name: ref for name, _, ref in entries}
    table = (
        sdk._SliceTable(physical, directory, {source: physical.values()})
        if directory
        else physical
    )
    end = now()
    encoding = payload[:4].decode().lower()
    assert encoding == (fmt if width > 1 else "hsp2")
    assert len(table) == pages and len(physical) == ceil(pages / width)
    for i in set(range(0, pages, 97)) | {0, pages - 1, min(width, pages - 1)}:
        name = f"source/0/{i}"
        assert table[name] == roles[name][1]
    return {
        "source": "cpu-codec-only",
        "index_format": encoding,
        "logical_pages": pages,
        "logical_bytes": pages * PAGE,
        "extent_pages": width,
        "objects": len(physical),
        "index_bytes": len(payload),
        "pack_ns": packed - start,
        "unpack_ns": end - packed,
        "process_peak_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    }


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mib", type=int, default=10240)
    ap.add_argument("--extent-pages", type=int, required=True)
    ap.add_argument("--index-format", choices=["hsp3", "hsp4"], default="hsp4")
    args = ap.parse_args()
    print(json.dumps(measure(args.mib, args.extent_pages, args.index_format)))
