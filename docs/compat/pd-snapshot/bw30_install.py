"""Compare scalar and extent installation through vLLM, PageTransfer, the SDK and full SHM payloads."""

import argparse
from contextlib import ExitStack
import csv
import os
from pathlib import Path
import sys
from time import perf_counter_ns, thread_time_ns
from unittest.mock import patch

import numpy as np

import bw21_shm as shm
from bw20_sources import History
from hisparse_onload import PageTransfer
from probe_pd import require


def replay(stores, shape, history, cache, batch, steps, sequence):
    from vllm.v1.hisparse.external_source import Page, SourceLayer

    store, _, raw = stores
    width = shm.WIDTH
    stride = shape.context // 64 + 2
    tx = PageTransfer(store)
    with patch.dict(os.environ, DS_NATIVE_READ_INSTALL_SLICES=str(int(batch))):
        layer = SourceLayer(tx, 64, width, shape.batch * stride + 1)
    require(layer._row_index is not None, "derived vLLM index missing")
    sdk = layer._row_index.sdk
    owners = []
    target = np.empty((shape.rows + 64) * width, np.uint8)
    try:
        start = perf_counter_ns()
        cpu = thread_time_ns()
        for rank, (reader, refs, _) in enumerate(history):
            owner = tx.for_store(reader)
            held = History(len(refs))
            owners.append(held)
            first = 1 + stride * rank
            if batch:
                layer.install_history(
                    [
                        (i, Page(ref, owner, layer.full_mask, binding=held, users=1))
                        for i, ref in enumerate(refs, first)
                    ]
                )
            else:
                for i, ref in enumerate(refs, first):
                    layer.install_page(i, Page(ref, owner, layer.full_mask, binding=held, users=1))
        install_cpu = thread_time_ns() - cpu
        install = perf_counter_ns() - start
        require(
            layer._row_index is not None
            and sdk.history_batches == (shape.batch * shape.context // 4096 if batch else 0),
            "batch failed or silently fell back to scalar",
        )
        checked = 0
        for step in range(steps):
            pairs, tags = shape.trace(step)
            stats = shm.replay((store, sdk, raw), shape, cache, target, pairs, tags)
            checked += stats["payload"]
        require(checked == steps * shape.rows * width, "incomplete validation")
        row = dict(
            sequence=sequence,
            batch=shape.batch,
            context=shape.context,
            enabled=int(batch),
            pages=len(layer.pages),
            calls=sdk.history_batches if batch else len(layer.pages),
            payload_checked=checked,
            install=install,
            install_cpu=install_cpu,
            index_bytes=sdk.storage_bytes,
        )
    finally:
        cpu = thread_time_ns()
        layer.close()
        close = thread_time_ns() - cpu
    require(not any(h.count for h in owners), "logical references leaked")
    return dict(**row, close_cpu=close)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("ds", type=Path)
    cli.add_argument("binding", type=Path)
    cli.add_argument("--batch", type=int, default=1)
    cli.add_argument("--context", type=int, default=131072)
    cli.add_argument("--steps", type=int, default=8)
    cli.add_argument("--rounds", type=int, default=3)
    args = cli.parse_args()
    sys.path.insert(0, str(args.binding.resolve()))
    import rows_memory

    shape = shm.Shape(args.batch, 64, args.context, 512, 13, "random")
    require(0 < args.steps and 0 < args.rounds and shape.history_bytes <= 192 << 20, "check SHM footprint")
    flags = dict(
        HISPARSE_NATIVE_INDEX="required",
        HISPARSE_NATIVE_ROWS="required",
        HISPARSE_SCOPED_READS="1",
        DS_NATIVE_READ_INSTALL_SLICES="0",
        DS_NATIVE_READ_FAST_ROWS="1",
        DS_NATIVE_READ_COMPACT_PLAN="1",
        DS_NATIVE_READ_COMPACT_CHUNKS="1",
        DS_NATIVE_READ_LINEAR_PLAN="1",
    )
    history = []
    claim = shm.remote_claim

    def capture(*a, **kw):
        record = claim(*a, **kw)
        history.append(record)
        return record

    with ExitStack() as stack:
        stack.enter_context(patch.dict(os.environ, flags))
        stack.enter_context(patch.object(shm, "remote_claim", capture))
        stores = stack.enter_context(shm.admitted(args.ds.resolve(), rows_memory, shape))
        cache = stack.enter_context(shm.mapped_window(16 * shm.MIB))
        if len(history) > 1:
            store = stores[0]
            with patch.dict(os.environ, DS_NATIVE_READ_INSTALL_SLICES="1"):
                test = store.new_row_index(64)
            try:
                owner, refs, _ = history[0]
                foreign = history[1][1][0]
                try:
                    test.install_history([7, 8], owner, [refs[0], foreign], [1, 1])
                except ValueError as error:
                    require("outside transferred snapshot" in str(error), "wrong rejection")
                else:
                    raise RuntimeError("unauthorized foreign slice")
                require(not test.history_batches and not test.storage_bytes, "partial foreign publication")
            finally:
                test.clear()
        writer = None
        for arm in (False, True):
            replay(stores, shape, history, cache, arm, 1, -1)
        for n in range(4 * args.rounds):
            row = replay(stores, shape, history, cache, (n % 4 in (1, 2)) ^ bool(n // 4 % 2), args.steps, n)
            if not writer:
                writer = csv.DictWriter(sys.stdout, fieldnames=row, lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)


if __name__ == "__main__":
    main()
