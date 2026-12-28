"""Exercise the concurrent indexed replay on real SDK row plans with a CPU memory transport."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import os
from pathlib import Path
import sys
from types import SimpleNamespace

from indexed_bandwidth import PATTERNS, ROW, materialize, measure, oracle, plans, prepare, retire, row_indexes
from measure_rows_cpu import load_client
from probe_pd import delta, require
from test_adaptive_decode import Endpoint, LocalEndpoint


def verify(sdk, client, mode, layout, large, single=False):
    objects = {}
    endpoint = Endpoint(objects, "deep")
    for method in ("native_read_groups", "native_read_intervals", "native_row_backend", "select_native_rows",
                   "plan_native_rows", "native_read_rows", "supports_native_rows"):
        setattr(endpoint, method, getattr(client, method))
    opts = dict(integrity_mode="standard", native_read_mode=mode, native_read_trusted=mode == "client",
                extent_pages=64, request_index_format="compact", profile=True)
    p = sdk.HiSparseStore(LocalEndpoint(objects), 64 << 20, **opts)
    d = sdk.HiSparseStore(endpoint, 64 << 20, native_read_prebind="all", **opts)
    args = SimpleNamespace(mode=mode, layout=layout, requests=1 if large else 4, pages=1024 if large else 128,
                           verify_compact=layout == "interleaved" and os.getenv("FAST_CHECK") == "1",
                           submitters=8 if large else 4, burst=1 if large else 4, plan_rows=4096, seed=123,
                           gap=int(os.getenv("DS_NATIVE_READ_COALESCE_GAP", "0")) if layout == "interleaved" else 0,
                           extra_pct=int(os.getenv("DS_NATIVE_READ_MAX_EXTRA_PCT", "0")))
    if single:
        args.submitters, args.pages, args.plan_rows = 1, 2048, 8192
    sources = []
    count = 0
    try:
        prepare(p, d, args, lambda *_: None, layout=layout, sources=sources)
        for key, data in objects.items():
            client._client.Save(key, data)
        local, _ = materialize(sources, args.pages, "local")
        with row_indexes(d, "indexed", local) as (indexes, _), ThreadPoolExecutor(args.submitters) as pool:
            for args.schedule in (("split",) if large else ("batches", "split")):
                for args.pattern in (("scatter", "random") if single else (("scatter",) if large else PATTERNS)):
                    for args.rows in ((8192 if single else 65536,) if large else (64, 512)):
                        jobs = plans(args, 7, hashlib.sha256())
                        before = d.profile_snapshot()
                        measure(pool, d, indexes, jobs, {}, layout)
                        profile = delta(before, d.profile_snapshot())
                        work = oracle([task for lane in jobs for task in lane])
                        for key, value in (("intervals", work["intervals"] - work["saved_intervals"]),
                                           ("keys", work["parent_keys"]), ("pages", work["unique_pages"]),
                                           ("bytes", work["unique_bytes"] + work["extra_bytes"]),
                                           ("unique_bytes", work["unique_bytes"]), ("extra_bytes", work["extra_bytes"]),
                                           ("saved_intervals", work["saved_intervals"])):
                            require(profile.get("read_index_" + key, 0) == value, f"incorrect {args.pattern} {key}")
                        require(not d.window_used, "live receive window")
                        if large and args.pattern == "scatter":
                            require(work["intervals"] == args.rows
                                    and profile["read_index_batches"] == (1 if single else 16)
                                    and work["unique_bytes"] == args.rows * ROW, "single-request scatter changed")
                        count += 1
    finally:
        if sources:
            retire(p, d, sources)
    require(not objects, "unretired KV objects")
    print("CPU memory only", mode, layout, "large" if large else "regular", count, "passed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("--binding-dir", type=Path, required=True, help="matching rows_memory build")
    args = parser.parse_args()
    os.environ.update(HISPARSE_NATIVE_READ_GROUPS="1", HISPARSE_NATIVE_READ_SHARD_BYTES="0")
    sys.path.insert(0, str(args.binding_dir.resolve(strict=True)))
    import rows_memory
    require(Path(rows_memory.__file__).resolve().parent == args.binding_dir.resolve(), "wrong CPU memory binding")
    client = load_client(args.ds.resolve(), rows_memory)
    from yr.datasystem import hisparse
    for mode in ("worker", "client"):
        for layout in ("c4", "interleaved"):
            verify(hisparse, client, mode, layout, False)
        verify(hisparse, client, mode, "interleaved", True, single=True)
    verify(hisparse, client, "client", "interleaved", True)
