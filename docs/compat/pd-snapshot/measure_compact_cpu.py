"""One process per SDK revision / compact flag. Pair identical generated C4 payloads offline."""
import argparse
import csv
from hashlib import sha256
import os
from pathlib import Path
from types import SimpleNamespace

import measure_rows_cpu as fixture
from probe_pd import delta, require
import row_decode as replay
from shared_decode import prepare, retire
from test_adaptive_decode import Endpoint, LocalEndpoint


def benchmark(root, mode, cycles, out, binding):
    client = fixture.load_client(root, binding)
    from yr.datasystem import hisparse as sdk

    objects = {}
    ep = Endpoint(objects, "deep")
    for attr in ("native_read_groups", "native_read_intervals", "select_native_rows", "plan_native_rows",
                 "native_read_rows", "supports_native_rows", "native_row_backend"):
        setattr(ep, attr, getattr(client, attr))
    options = dict(integrity_mode="standard", native_read_mode=mode, native_read_trusted=mode == "client",
                   extent_pages=64, request_index_format="compact", profile=True)
    p = sdk.HiSparseStore(LocalEndpoint(objects), 8 << 20, **options)
    d = sdk.HiSparseStore(ep, 8 << 20, native_read_prebind="all", **options)
    sources = prepare(p, d, SimpleNamespace(requests=4, pages=128, mode=mode), lambda *_: None)
    try:
        for key, value in objects.items():
            client._client.Save(key, value)
        pages, _ = replay.materialize(sources, 128, "local")
        with replay.row_indexes(d, "indexed", pages) as (indexes, setup):
            for n, misses in ((1, 1), (4, 1), (4, 16), (4, 64)):
                for i in range(8 + cycles):
                    rows, expected = replay.trace(128, n, misses, i)
                    before = d.profile_snapshot()
                    sample, raw = replay.measure(d, "indexed", pages, rows, True, indexes)
                    stats = delta(before, d.profile_snapshot())
                    replay.check_sdk("indexed", mode, n, misses, stats)
                    require(raw == expected and not d.window_used, "mismatched payload or live lease")
                    if i >= 8:
                        out.writerow([mode, n, misses, i - 8, sha256(raw).hexdigest(), stats["read_index_keys"],
                                      stats["read_index_intervals"], *[sample[k] for k in replay.TIMINGS]])
    finally:
        retire(p, d, sources)
    require(not objects, "objects remain after retirement")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--cycles", type=int, default=512)
    args = parser.parse_args()
    if not 1 <= args.cycles <= 512 or os.environ.get("DS_NATIVE_READ_COMPACT_PLAN") not in ("0", "1"):
        parser.error("set DS_NATIVE_READ_COMPACT_PLAN=0 or 1 and --cycles 1..512")
    import rows_memory  # build once per tree with measure_rows_cpu.build and put its directory on PYTHONPATH

    with args.output.open("x", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["mode", "requests", "misses", "step", "digest", "keys", "intervals", *replay.TIMINGS])
        for arm in ("worker", "client"):
            benchmark(args.ds.resolve(), arm, args.cycles, writer, rows_memory)
