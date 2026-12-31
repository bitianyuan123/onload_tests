"""Replay two seals on the real client table and MAP_SHARED reads, without hardware or RPC."""

import argparse
import json
import os
from mmap import PAGESIZE
from pathlib import Path
from statistics import median
import sys
from time import perf_counter_ns
from types import SimpleNamespace

import numpy as np

from bw20_linear import history, LAYOUT, verify, WIDTH
from probe_pd import require


def aligned(size):
    return (size + PAGESIZE - 1) // PAGESIZE * PAGESIZE


def replay(client, batch, sparse):
    os.environ["DS_NATIVE_READ_SPARSE_TAIL"] = str(sparse)
    domain = client.NewClientRowDomain()
    table = domain.table(64)
    clocks, checkpoints = [], []
    stride = 256 + 2
    scopes, tails = [], []
    for rank in range(batch):
        scope = domain.scope()
        scopes.append(scope)
        base = 1 + rank * stride
        for start in range(0, 256, 64):
            parent = scope.parent(f"{rank}/{start}", 4096 * WIDTH, 64 * WIDTH)
            for slot in range(64):
                table.set(base + start + slot, parent, slot * 64 * WIDTH, (1 << 64) - 1)
        for slot in (256, 257):
            parent = scope.parent(f"{rank}/{slot}", 64 * WIDTH, 64 * WIDTH)
            tails.append((base + slot, parent))
    require(table.storage_stats()["sparse_tail"] == sparse, "wrong compression mode")
    ranks, slots = np.divmod(np.arange(batch * 64), 64)
    layers = [{0: table}]
    capacity = len(ranks) + 64
    bounds = [capacity * WIDTH]
    install = []
    for step in range(129):
        sealed = step // 64
        if step in (64, 128):
            start = perf_counter_ns()
            for page, parent in tails[sealed - 1::2]:
                table.set(page, parent, 0, (1 << 64) - 1)
            install.append(perf_counter_ns() - start)
        if step in (0, 63, 64, 65, 127, 128):
            checkpoints.append(dict(step=step, **table.storage_stats()))
        if not step:
            continue
        page = (step * 17 + ranks * 31 + slots * 67) % 256
        page = np.where(slots < sealed, 256 + slots, page)
        position = page * 64 + (step + slots * 13 + ranks) % 64
        src = 64 + ranks * (stride * 64) + position
        pairs = np.column_stack((src, np.arange(len(src)) + 64)).astype(np.int32)
        tags = ((ranks << 22) | position).astype(np.uint32)
        start = perf_counter_ns()
        work, status, buf, _ = client.AcquireIndexedPairs(
            domain, pairs, layers, LAYOUT, LAYOUT, bounds, capacity, len(pairs) * WIDTH
        )
        clocks.append(perf_counter_ns() - start)
        require(work is not None and not status.is_error(), "acquire failed")
        try:
            with memoryview(buf).cast("B") as view:
                verify(SimpleNamespace(view=view, spans=work.plan.spans, indexed_pages=work.pages,
                                       indexed_count=work.count, copied=work.plan.copied), pairs, tags)
        finally:
            work.release()
            del buf, work
    if batch == 64:
        final = checkpoints[-1]
        require(final["dense_chunks"] == (0 if sparse else 62), "unexpected dense expansion")
        require(final["tail_chunks"] == (62 if sparse else 0), "unexpected tail coverage")
    for page, parent in reversed(tails):
        table.erase(page)
        require(parent.retire(), "tail still pinned")
    after = table.storage_stats()
    require(not after["dense_chunks"] and not after["tail_entries"], "failed to compact after erase")
    table.clear()
    require(not table.storage_bytes and all(s.close() for s in scopes), "table still live")
    return dict(sparse_tail=sparse, checkpoints=checkpoints, install_ns=install,
                p50_us=median(clocks) / 1000, verified_bytes=len(clocks) * batch * 64 * WIDTH)


def main(binding, batch):
    sys.path.insert(0, str(binding.resolve()))
    import rows_memory

    for key in ("DENSE_PLAN", "FAST_ROWS", "LINEAR_PLAN", "PHYSICAL_INDEX", "COMPACT_PLAN",
                "COMPACT_CHUNKS", "BATCH_SCOPE", "SHARED_SNAPSHOT", "WIDE_DIRECTORY"):
        os.environ["DS_NATIVE_READ_" + key] = "1"
    client = rows_memory.KVClient()
    client.ConfigureShm(aligned(batch * (16384 + 128) * WIDTH), aligned(batch * 64 * WIDTH), 2)
    for rank in range(batch):
        for start in (0, 64, 128, 192, 256, 257):
            client.Save(f"{rank}/{start}", history(rank, start * 64, 4096 if start < 256 else 64).tobytes())
    return dict(backend="MAP_SHARED", batch=batch, context=16384, rows_per_request=64, steps=128,
                abba=[replay(client, batch, sparse) for sparse in (0, 1, 1, 0)])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binding", type=Path)
    parser.add_argument("--batch", type=int, choices=(1, 4, 16, 64), default=64)
    print(json.dumps(main(**vars(parser.parse_args()))))
