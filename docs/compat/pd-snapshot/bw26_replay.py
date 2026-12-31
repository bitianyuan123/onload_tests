"""Exercise the Runtime row scheduler and DS C++ leases, substituting SHM for UB and CUDA DMA."""
import argparse
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from statistics import median
from time import perf_counter_ns
from unittest.mock import patch

import numpy as np

from bw21_shm import Shape, ROW, WIDTH, admitted, mapped_window, Registration
from hisparse_onload import ops, mapped_read
from hisparse_onload.bridge import PageTransfer
from hisparse_onload.row_batch import RowIndex
from probe_pd import require


class Destination(np.ndarray):
    is_cuda = True

    def numel(self):
        return self.size

    def element_size(self):
        return 1

    def is_contiguous(self):
        return True


def replay(d, table, cache, shape, steps, lead):
    os.environ["HISPARSE_INDEX_LOOKAHEAD"] = str(lead)
    tx = PageTransfer(d, profile=True)
    index = RowIndex.__new__(RowIndex)
    index._lock, index._layout, index.sdk, index.tails = tx._lock, ROW, table, {}
    dst = np.empty((64 + shape.rows) * WIDTH, np.uint8).view(Destination)
    expected = np.empty(shape.rows, np.uint32)
    column = np.arange(WIDTH // 4, dtype=np.uint32) * np.uint32(2654435761)
    elapsed = []
    active = peak = 0
    submitted, confirmed, waits = [], 0, 0
    ordered = SimpleNamespace(device=0, cuda_stream=7)

    class Marker:
        def __init__(self):
            self.position = len(submitted)

        def synchronize(self):
            nonlocal confirmed, waits
            waits += 1
            while confirmed < self.position:
                submitted[confirmed]()
                submitted[confirmed] = None
                confirmed += 1

    def copy(transfer, leases, items, stream, *, pending):
        nonlocal active, peak
        counts = tx._counts
        obj, size = pending.enter_context(cache.plan(leases, items, dst.size, counts, direct=True))
        if isinstance(obj, mapped_read._DirectPlan):
            buf = np.empty(obj.wire_bytes, np.uint8)
            obj.pack(buf)
            runs = buf.view(np.uint64).reshape(-1, 3)
        else:
            runs = obj
        wire = np.frombuffer(leases[0].view, np.uint8)
        rel = runs.astype(np.int64)
        rel[:, 0] -= wire.ctypes.data
        active += 1
        peak = max(active, peak)

        def complete():
            nonlocal active
            require(len(leases[0].view) == size, "source released before completion")
            ops._host_copy(wire, dst.view(np.ndarray), rel)
            active -= 1
        fences = getattr(pending, "_window_fences", None)
        if fences is None:
            pending.callback(complete)
        else:
            submitted.append(complete)
            marker = Marker()
            ticket = ops.Completion(marker, finalize=lambda: require(
                confirmed >= marker.position, "premature window release"))
            pending.callback(ticket.wait)
            fences.attach(pending, ticket, ordered)
        return size, 0

    def unexpected(*args):
        raise AssertionError("unexpected per-page lookup")

    try:
        with patch.object(ops, "_tensor", lambda x: isinstance(x, Destination)), patch.object(
            mapped_read, "gather_registered", copy
        ):
            for step in range(steps):
                pairs, tags = shape.trace(step)
                dst.fill(0xA5)
                start = perf_counter_ns()
                require(tx.try_native_rows(pairs, [(dst, ROW)], unexpected, layout=ROW, indexes=[{0:index}]),
                        "indexed READ declined")
                elapsed.append(perf_counter_ns() - start)
                expected[pairs[:, 1] - 64] = tags * np.uint32(1664525) + np.uint32(1013904223)
                payload = dst[64 * WIDTH:].view(np.uint32).reshape(-1, WIDTH // 4)
                require(np.all(dst[:64*WIDTH] == 0xA5) and np.all((payload ^ expected[:, None]) == column),
                        "bad gather data or red zone")
                require(not active and not d.window_used and all(not x.users for x in cache.regions.values()),
                        "unfinished DMA, registration or read lease")
    finally:
        tx.close_index_readers()
    s = tx.stats()
    windows = (shape.rows + shape.chunk - 1) // shape.chunk
    n = s.get("read_row_prefetch_native", 0)
    require(s["read_row_mapped_layers"] == s["read_row_layers"] == steps * windows, f"partial mapping {shape.rows} expected={windows} got={s['read_row_mapped_layers']}")
    require(n == (windows * steps if windows >= 4 else 0), "native threshold")
    early = s.get("read_row_early_refills", 0)
    require(bool(early) == bool(lead and windows > 4), "early refill was not exercised")
    saved = s.get("read_row_gpu_waits_saved", 0)
    require(confirmed == len(submitted) == waits + saved, "unconfirmed events")
    if tx.index_gpu_group > 1 and windows >= 4:
        require(saved > 0, "no window waits were coalesced")
    return dict(modeled_events=confirmed, modeled_waits=waits, rows=shape.rows, windows=windows, steps=steps, lookahead=lead, early_refill=early,
                peak_held=peak, native=n, direct=s.get("read_ds_map_direct_batches", 0),
                verified_bytes=steps*shape.rows*WIDTH, p50_us=median(elapsed)/1e3)


def main():
    import json
    p = argparse.ArgumentParser()
    p.add_argument("ds", type=Path)
    p.add_argument("binding", type=Path)
    p.add_argument("ops", type=Path)
    p.add_argument("--steps", type=int, default=128)
    a = p.parse_args()
    require(1 <= a.steps <= 1024, "invalid steps")
    sys.path.insert(0, str(a.binding.resolve()))
    import rows_memory
    os.environ.update(
        HISPARSE_OPS_LIBRARY=str(a.ops.resolve()), HISPARSE_NATIVE_INDEX="required", HISPARSE_NATIVE_ROWS="required",
        HISPARSE_INDEXED_PAIRS="1", HISPARSE_INDEX_READERS="4", HISPARSE_INDEX_STAGES="4", HISPARSE_INDEX_ADAPTIVE="1",
        HISPARSE_INDEX_NATIVE_MIN_WINDOWS="4", HISPARSE_INDEX_CHUNK="4096", HISPARSE_INDEX_READY_FIRST="1",
        HISPARSE_INDEX_STRIPE="32", HISPARSE_DS_MAP_BYTES=str(64 << 20), HISPARSE_DS_MAP_REQUIRED="1",
        DS_NATIVE_READ_ASYNC_THREADS="4", DS_NATIVE_READ_ASYNC_CPUS="", DS_NATIVE_READ_CONCURRENCY="4",
        DS_NATIVE_READ_LANE_BALANCE="1", DS_NATIVE_READ_LANE_STATS="1", DS_NATIVE_READ_RETIRE_DEPTH="3",
    )
    for key in ("COMPACT_CHUNKS","BATCH_SCOPE","WIDE_DIRECTORY","SHARED_SNAPSHOT","SPARSE_TAIL",
                "COMPACT_PLAN","DENSE_PLAN","ROW_MASK","FAST_ROWS","OWNER_RETIRE","SPAN_VIEW",
                "PHYSICAL_INDEX","PARENT_SLOTS","PAIR_SNAPSHOT","FUSED_ACQUIRE","LINEAR_PLAN"):
        os.environ["DS_NATIVE_READ_"+key] = "1"
    Registration.hisparse_copy_registered = None
    result = []
    fixture = Shape(32, 128, 16384, 4096, 2027, "random")
    with admitted(a.ds.resolve(), rows_memory, fixture, slots=8) as (d, table, _):
        for n in (102, 408, 4095, 4096, 4097, 6528, 32768):
            # Vary the logical count while keeping the same authorized table and extent geometry.
            class Work:
                rows = n
                chunk = 4096

                @staticmethod
                def trace(step):
                    dst = np.arange(n, dtype=np.int32)
                    rank, pos = dst % 32, (dst // 32 * 173 + step * 79) % 16384
                    pairs = np.column_stack((64 + rank * (16384 + 128) + pos, 64 + (dst * (n - 1)) % n))
                    return pairs, ((rank << 22) | pos).astype(np.uint32)

            for lead in (0, 2, 2, 0) if n == 32768 else (2,):
                os.environ["HISPARSE_DS_MAP_DIRECT"] = str(int(bool(lead)))
                os.environ["HISPARSE_DS_MAP_STRIDE_BYTES"] = str((8 << 20) if lead else 65536)
                with mapped_window(64 << 20) as cache:
                    result.append(replay(d, table, cache, Work, a.steps, lead))
        stats = d.profile_snapshot()
        require(stats["read_index_async_calls"] == stats["read_index_async_owner"]
                == stats["read_index_async_retired"], "unbalanced ownership")
    print(json.dumps(dict(cases=result, lane={k:v for k,v in stats.items() if "lane_" in k})))


if __name__ == "__main__":
    main()
