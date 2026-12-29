"""Check the real SDK and C++ sparse plan against a CPU memory transport. No hardware timings."""

import argparse
import importlib
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import numpy as np

from measure_rows_cpu import build, load_client
from probe_pd import delta, require
from row_decode import (
    DESTINATION, LAYOUTS, PATTERNS, SHAPES, Lifecycle, access_spec, check_lifecycle, check_sdk,
    materialize, measure, row_indexes, trace,
)
from shared_decode import marker, prepare, retire
from test_adaptive_decode import Endpoint, LocalEndpoint


def check_offsets(store, indexes, planes):
    source = LAYOUTS["interleaved"]
    for adjacent in (False, True):
        # Two parents. One repeated source row. Adjacent rows in either parent disable plane splitting.
        ids = (65, 4099, 66 if adjacent else 130, 4170, 65)
        rows = np.array([[0, logical, pos] for pos, logical in enumerate(ids)], dtype=np.int64)
        layout = {}
        base = 0
        for parent in (0, 1):
            distinct = sorted({v for v in ids if v // 4096 == parent})
            for i, v in enumerate(distinct):
                if planes and not adjacent:
                    layout[v] = base + i * 576, base + len(distinct) * 576 + i * 8
                else:
                    layout[v] = base + i * 584, base + i * 584 + 576
            base += len(distinct) * 584
        bound = len(rows) * 584
        pairs = getattr(store, "supports_indexed_pairs", lambda: False)()
        if pairs:
            for dtype in (np.int32, np.int64):
                narrow = np.ascontiguousarray(rows[:, 1:], dtype=dtype)
                with store.acquire_indexed_rows(narrow, indexes, source, DESTINATION, [bound], len(rows)) as pair:
                    current = (bytes(pair.view), bytes(pair.spans))
                    if dtype == np.int32:
                        saved = current
                    require(current == saved, "int32/int64 row pair mismatch")
            for bad in (rows[:, 1:], narrow.astype(np.uint32), narrow.astype(np.float64)):
                try:
                    invalid = store.acquire_indexed_rows(bad, indexes, source, DESTINATION, [bound], len(rows))
                except ValueError:
                    continue
                if invalid is not None:
                    invalid.release()
                raise ValueError("accepted invalid native row pair buffer")
        with store.acquire_indexed_rows(rows, indexes, source, DESTINATION, [bound], len(rows)) as lease:
            if pairs:
                require((bytes(lease.view), bytes(lease.spans)) == saved, "pair/triple data differ")
            require(len(lease.view) == base, "duplicate row was materialized twice")
            spans = np.frombuffer(lease.spans, np.int64).reshape(-1, 3).tolist()
            require(len(spans) == 2 * len(ids), "missing value or scale span")
            for i, v in enumerate(ids):
                page, row = divmod(v, 64)
                value, scale = layout[v]
                require(spans[2*i:2*i+2] == [[value, i * 584, 576], [scale, i * 584 + 576, 8]],
                        "wrong compact or two-plane offsets")
                require(lease.view[value:value + 576] == marker(0, page, row) * 72
                        and lease.view[scale:scale + 8] == marker(0, page, row + 64), "wrong plane data")


def verify(sdk, client, mode, layout, planes):
    objects = {}
    endpoint = Endpoint(objects, "deep")
    for method in ("native_read_groups", "native_read_intervals", "native_row_backend", "select_native_rows",
                   "plan_native_rows", "native_read_rows", "supports_native_rows"):
        setattr(endpoint, method, getattr(client, method))
    opts = dict(integrity_mode="standard", native_read_mode=mode, native_read_trusted=mode == "client",
                extent_pages=64, request_index_format="compact", profile=True)
    p = sdk.HiSparseStore(LocalEndpoint(objects), 8 << 20, **opts)
    d = sdk.HiSparseStore(endpoint, 8 << 20, native_read_prebind="all", **opts)
    args = SimpleNamespace(requests=4, pages=128, mode=mode, layout=layout)
    life = Lifecycle()
    sources = prepare(p, d, args, lambda *_: None, layout=layout, recorder=life)
    for key, data in objects.items():
        client._client.Save(key, data)
    local, _ = materialize(sources, 128, "local")
    for arm in ("grouped", "native_rows", "indexed"):
        with row_indexes(d, arm, local) as (indexes, _):
            for pattern in PATTERNS:
                for step, (n, misses) in enumerate(SHAPES * 4, 12):
                    rows, expected = trace(128, n, misses, step, pattern)
                    spec = access_spec(rows, layout)
                    start = d.profile_snapshot()
                    _, raw = measure(d, arm, local, rows, True, indexes, layout=layout,
                                     access=spec if pattern != "scatter" else None)
                    require(raw == expected and not d.window_used, "bad payload or live window")
                    check_sdk(arm, mode, n, misses, delta(start, d.profile_snapshot()), access=spec)
            if arm == "indexed" and layout == "interleaved":
                check_offsets(d, indexes, planes)
    life.call("retire", retire, p, d, sources)
    check_lifecycle(dict(**vars(args), page_bytes=LAYOUTS[layout][1], lifecycle=life.summary(args)))
    require(not objects and not d.window_used, "unretired CPU fixture")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("--binding-dir", type=Path, help="reuse a matching local rows_memory build")
    parser.add_argument("--includes", type=Path, help="directory containing pybind11/pybind11.h")
    args = parser.parse_args()
    os.environ.update(HISPARSE_NATIVE_READ_GROUPS="1", HISPARSE_NATIVE_READ_SHARD_BYTES="0")
    planes = os.getenv("DS_NATIVE_READ_C4_PLANES", "0") == "1" and os.getenv("DS_NATIVE_READ_COMPACT_PLAN", "1") != "0"
    with TemporaryDirectory() as directory:
        if args.binding_dir:
            sys.path.insert(0, str(args.binding_dir.resolve(strict=True)))
            binding = importlib.import_module("rows_memory")
            require(Path(binding.__file__).resolve().parent == args.binding_dir.resolve(), "wrong memory binding")
        else:
            if args.includes is None:
                import pybind11
                args.includes = Path(pybind11.get_include())
            binding = build(args.ds.resolve(), directory, args.includes)
        client = load_client(args.ds.resolve(), binding)
        from yr.datasystem import hisparse
        for mode in ("worker", "client"):
            for layout in LAYOUTS:
                verify(hisparse, client, mode, layout, planes)
                print(json.dumps(dict(transport="CPU memory only", mode=mode, layout=layout,
                                      two_planes=planes and layout == "interleaved", status="pass")))


if __name__ == "__main__":
    main()
