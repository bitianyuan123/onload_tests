"""Replay real indexed acquire and PageTransfer window retirement on CPU MAP_SHARED buffers."""

import argparse
import json
import os
import sys
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from statistics import median
from time import perf_counter_ns as now
from time import process_time_ns
from types import SimpleNamespace

import numpy as np
from hisparse_onload import ops, row_batch
from hisparse_onload.bridge import PageTransfer

from bw20_linear import LAYOUT, verify
from bw21_shm import ROW, WIDTH, Shape, admitted, check_overlap
from bw23_windows import waves
from probe_pd import require


def replay(stores, shape, runs, readers, steps):
    store, table, raw = stores
    dest = np.empty((shape.rows + 64) * WIDTH, np.uint8)
    lock = threading.Lock()
    totals = Counter()
    q = row_batch.RowIndex.__new__(row_batch.RowIndex)
    q._lock, q._layout, q.sdk, q.tails = lock, ROW, table, {}
    with ThreadPoolExecutor(2, thread_name_prefix="hs-read") as pool:
        tx = SimpleNamespace(
            store=store,
            native_index=True,
            indexed_pairs=True,
            _lock=lock,
            profile=True,
            index_readers=pool if readers else None,
            index_min_windows=2,
            index_stages=2,
            index_chunk=shape.chunk,
            ds_map_bytes=0,
            ds_map_required=False,
            _counts=totals,
            _release_read=PageTransfer._release_read,
            mapped=False,
            _record=lambda a, b, c, d, e, t, **k: totals.update(t),
        )
        pairs, tags = shape.trace(3)
        cap = shape.rows + 64
        if readers:
            calls, ledger = waves(
                store, [{0: table}], LAYOUT, [cap * WIDTH], cap, pairs, tags, shape.chunk, pool, 2, verify,
                native=bool(int(os.getenv("DS_NATIVE_READ_ASYNC_THREADS", "0")))
            )
            require(
                len(calls) == len(range(0, len(pairs), shape.chunk)) and not store.window_used, "wave leak"
            )
            peak = max(t["peak"] for t in ledger)
        else:
            peak = 1
        records = []
        for i in range(-8, steps):
            pairs, tags = shape.trace(i + 8)
            dest.fill(0xA5)
            if not i:
                totals.clear()
                before = store.profile_snapshot()
            cpu = process_time_ns()
            start = now()
            ok = row_batch.gather(tx, pairs, [(dest, ROW)], None, None, ROW, [{0: q}])
            cost = now() - start
            cpu = process_time_ns() - cpu
            require(ok and not store.window_used, "incomplete gather or leaked lease")
            data = dest.view(np.uint32).reshape(-1, WIDTH // 4)
            words = tags * np.uint32(1664525) + np.uint32(1013904223)
            mask = np.arange(WIDTH // 4, dtype=np.uint32) * np.uint32(2654435761)
            require(
                np.all(dest[: 64 * WIDTH] == 0xA5) and np.all((data[pairs[:, 1]] ^ words[:, None]) == mask),
                "wrong SHM bytes or sentinel",
            )
            if i >= 0:
                records.append((cost, cpu))
    after = store.profile_snapshot()
    nbytes = after["read_index_bytes"] - before.get("read_index_bytes", 0)
    require(
        nbytes == steps * shape.rows * WIDTH and not totals.get("read_row_prefetch_declines"),
        "unexpected extra READ",
    )
    require(bool(totals.get("read_row_prefetch_calls")) == bool(readers), "wrong pipeline")
    fused = after.get("read_index_fused_calls", 0) - before.get("read_index_fused_calls", 0)
    if os.environ.get("DS_NATIVE_READ_FUSED_ACQUIRE") == "1":
        require(fused == steps * len(range(0, shape.rows, shape.chunk)), "fused acquire declined")
    async_calls = after.get("read_index_async_calls", 0) - before.get("read_index_async_calls", 0)
    retired = after.get("read_index_async_retired", 0) - before.get("read_index_async_retired", 0)
    if int(os.getenv("DS_NATIVE_READ_ASYNC_THREADS", "0")) and readers:
        require(async_calls == retired == steps * len(range(0, shape.rows, shape.chunk)), "native pipeline bypass")
    runs.append(
        dict(
            native_calls=async_calls, retired=retired, fused=fused,
            sdk={k: v - before.get(k, 0) for k, v in after.items() if k.startswith("read_index_")},
            readers=readers,
            steps=steps,
            rows=shape.rows,
            window=shape.chunk,
            peak_call_overlap=peak,
            p50_us=median(t[0] for t in records) / 1000,
            cpu_us=median(t[1] for t in records) / 1000,
            p99_us=sorted(t[0] for t in records)[(99 * steps - 1) // 100] / 1000,
            bytes=nbytes,
            counters=dict(totals),
        )
    )


def trace_test(stores, shape):
    import tempfile

    from bw23_trace import Capture, read_trace
    from bw23_trace import replay as replay_trace

    store, table, _ = stores
    case = SimpleNamespace(
        mode="remote",
        row_bytes=WIDTH,
        cache_pages=0,
        pattern="reuse90",
        context=shape.context,
        batch=shape.batch,
    )
    cap = shape.rows + 64
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "pairs.npz"
        with Capture(case, store) as recorder:
            for step in range(128):
                pairs, tags = shape.trace(step)
                # Rotating hits can leave several misses on one source page.
                n = min(shape.miss, 32)
                if step % 2:
                    start = pairs[0, 0] // 64 * 64
                    pairs[:n, 0] = start + np.arange(n)
                    tags[:n] = start - 64 + np.arange(n)
                for i in range(0, len(pairs), shape.chunk):
                    batch = pairs[i : i + shape.chunk]
                    with store.acquire_indexed_rows(
                        batch, [{0: table}], LAYOUT, LAYOUT, [cap * WIDTH], cap
                    ) as lease:
                        verify(
                            lease,
                            batch,
                            tags[i : i + shape.chunk],
                            expected_pages=len(np.unique(batch[:, 0] // 64)),
                        )
                recorder.step(len(pairs))
        recorder.save(path)
        samples, counters = replay_trace(store, table, read_trace(path))
        require(
            len(samples) == 128 and sum(i["rows"] for i in samples) == 128 * shape.rows,
            "capture lost actual misses",
        )
        if os.getenv("DS_NATIVE_READ_FUSED_ACQUIRE") == "1":
            require(
                counters.get("read_index_fused_calls") == sum(i["calls"] for i in samples),
                "fused replay declined",
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("binding", type=Path)
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--batch", type=int, default=16)
    parser.add_argument("--miss", type=int, default=128)
    parser.add_argument("--chunk", type=int, default=512)
    parser.add_argument("--trace-test", action="store_true")
    args = parser.parse_args()
    sys.path.insert(0, str(args.binding.resolve()))
    import rows_memory

    for k in (
        "COMPACT_PLAN",
        "FAST_ROWS",
        "LINEAR_PLAN",
        "DENSE_PLAN",
        "PHYSICAL_INDEX",
        "SPAN_VIEW",
        "PARENT_SLOTS",
    ):
        os.environ.setdefault("DS_NATIVE_READ_" + k, "1")
    os.environ["DS_NATIVE_READ_CONCURRENCY"] = "2"
    require(ops._native() and args.steps >= 1, "need native CPU copy")
    shape = Shape(args.batch, args.miss, 16384, args.chunk, 2027, "random")
    require(shape.rows > shape.chunk, "need multiple windows")
    runs = []
    with admitted(args.ds.resolve(), rows_memory, shape) as stores:
        check_overlap(*stores, shape)
        if args.trace_test:
            trace_test(stores, shape)
        for readers in (0, 2, 2, 0):
            replay(stores, shape, runs, readers, args.steps)
    print(json.dumps(runs, allow_nan=False))


if __name__ == "__main__":
    main()
