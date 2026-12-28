"""Check the actual indexed SDK against a RAM transport, including reservation pressure."""
import argparse
import gc
import os
from pathlib import Path
from subprocess import run
import sys
from types import SimpleNamespace

import numpy as np

from measure_rows_cpu import load_client
from probe_pd import delta, require
from row_decode import DESTINATION, LAYOUTS, materialize, row_indexes
from shared_decode import marker, prepare, retire
from test_adaptive_decode import Endpoint, LocalEndpoint


def check_read(d, indexes, want_extra, invalid):
    # Page 0 has a 2-row and a 1-row hole. The last two pages have a one-row gap across a boundary.
    tokens = (0, 3, 5, 13, 18, 22, 62, 64, 5)
    rows = np.array([[0, token, pos] for pos, token in enumerate(tokens)], dtype=np.int64)
    before = d.profile_snapshot()
    try:
        lease = d.acquire_indexed_rows(rows, indexes, LAYOUTS["interleaved"], DESTINATION,
                                       [len(rows) * 584], len(rows))
    except ValueError as failure:
        if invalid and "gap" in str(failure):
            return
        raise
    require(not invalid and lease is not None, "config was not enforced")
    with lease:
        view = lease.spans
        spans = np.frombuffer(view, dtype=np.int64).reshape(-1, 2, 3)
        require(not spans.flags.writeable, "span table must be immutable")
        require(isinstance(view, memoryview) == (os.getenv("DS_NATIVE_READ_SPAN_VIEW") == "1"), "wrong view mode")
        require(len(lease.view) == (8 + want_extra) * 584, "unexpected receive bytes")
        for pos, token in enumerate(tokens):
            page, row = divmod(token, 64)
            value, scale = spans[pos]
            require(tuple(value[1:]) == (pos * 584, 576) and tuple(scale[1:]) == (pos * 584 + 576, 8),
                    "wrong destinations")
            expected = marker(0, page, row) * 72 + marker(0, page, row + 64)
            require(scale[0] == value[0] + 576 and lease.view[value[0]:scale[0] + 8] == expected,
                    "wrong payload or scale")
    raw = bytes(view)
    del lease
    gc.collect()
    require(not d.window_used and bytes(view) == raw, "window or span lifetime failure")
    stats = delta(before, d.profile_snapshot())
    require(stats["read_index_unique_bytes"] == 8 * 584 and stats.get("read_index_extra_bytes", 0) == want_extra * 584,
            "incorrect traffic counters")
    require(stats.get("read_index_saved_intervals", 0) == (want_extra + 1) // 2, "incorrect interval counters")
    trace = os.getenv("DS_NATIVE_READ_PLAN_TRACE") == "1"
    require((stats.get("read_index_build_ns", 0) > 0) == trace, "wrong trace mode")
    if trace:
        require(stats["read_index_sort_ns"] + stats["read_index_merge_ns"] <= stats["read_index_build_ns"],
                "sort/merge time exceeds Build")
        require(stats["read_index_lock_wait_ns"] <= stats["read_index_snapshot_ns"], "lock wait exceeds snapshot")


def exercise(sdk, client, mode, shape):
    objects = {}
    endpoint = Endpoint(objects, "deep")
    for method in ("native_read_groups", "native_read_intervals", "native_row_backend", "select_native_rows",
                   "plan_native_rows", "native_read_rows", "supports_native_rows"):
        setattr(endpoint, method, getattr(client, method))
    opts = dict(integrity_mode="standard", native_read_mode=mode, native_read_trusted=mode == "client",
                extent_pages=64, request_index_format="compact", profile=True)
    p = sdk.HiSparseStore(LocalEndpoint(objects), 64 << 20, **opts)
    d = sdk.HiSparseStore(endpoint, 64 << 20, native_read_prebind="all", **opts)
    args = SimpleNamespace(requests=1, pages=64, mode=mode)
    sources = []
    try:
        prepare(p, d, args, lambda *_: None, layout="interleaved", sources=sources)
        for key, data in objects.items():
            client._client.Save(key, data)
        local, _ = materialize(sources, args.pages, "local")
        with row_indexes(d, "indexed", local) as (indexes, _):
            check_read(d, indexes, CASES[shape][2], shape == "invalid")
            if shape == "full":
                d._window.limit = 8 * 584
                check_read(d, indexes, 0, False)
                require(d.profile_snapshot()["read_index_exact_retries"] == 1, "exact recovery missing")
                d._window.limit = 7 * 584
                rows = np.array([[0, i * 2, i] for i in range(8)], dtype=np.int64)
                require(d.acquire_indexed_rows(rows, indexes, LAYOUTS["interleaved"], DESTINATION,
                                               [8 * 584], 8) is None and not d.window_used, "window overrun")
    finally:
        if sources:
            retire(p, d, sources)
    require(not objects, "leaked extents")
    print("CPU memory", mode, shape, "passed")


CASES = {"exact": (0, 0, 0), "single": (584, 50, 1), "limited": (1168, 25, 1),
         "full": (1168, 50, 3), "invalid": (1168, 0, 0)}

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("--binding-dir", required=True, type=Path)
    parser.add_argument("--case", choices=CASES)
    opts = parser.parse_args()
    if opts.case is None:
        for name in CASES:
            run([sys.executable, "-B", __file__, *sys.argv[1:], "--case", name], check=True)
        sys.exit(0)
    gap, pct, _ = CASES[opts.case]
    os.environ.update(HISPARSE_NATIVE_READ_GROUPS="1", HISPARSE_NATIVE_READ_SHARD_BYTES="0",
                      DS_NATIVE_READ_COALESCE_GAP=str(gap), DS_NATIVE_READ_MAX_EXTRA_PCT=str(pct),
                      DS_NATIVE_READ_COMPACT_PLAN="1", DS_NATIVE_READ_C4_PLANES="0",
                      DS_NATIVE_READ_PLAN_TRACE=str(int(bool(gap))), DS_NATIVE_READ_SPAN_VIEW=str(int(bool(gap))))
    sys.path.insert(0, str(opts.binding_dir.resolve(strict=True)))
    import rows_memory
    require(Path(rows_memory.__file__).resolve().parent == opts.binding_dir.resolve(), "wrong binding")
    client = load_client(opts.ds.resolve(), rows_memory)
    from yr.datasystem import hisparse
    for route in ("client", "worker"):
        exercise(hisparse, client, route, opts.case)
