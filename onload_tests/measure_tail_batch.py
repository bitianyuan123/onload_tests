"""CPU-only vLLM SourceLayer comparison, including seal enqueue and terminal drain.

Run with both the external-source vLLM checkout and the selected DS SDK on PYTHONPATH.
The in-process KV fixture models immutable receipts. It does not model RPC or CUDA latency.
"""

import argparse
import json
import os
from statistics import median
from time import perf_counter_ns
from unittest.mock import patch

import numpy as np


def trial(kv, steps, enhanced, slab, depth, batch):
    from vllm.v1.hisparse.external_source import SourceLayer

    from hisparse_onload import PageTransfer
    from hisparse_onload.testing import ConfirmedKVFixture, load_test_sdk

    n, page_rows, width = kv.shape
    window = 64 << 20
    total = n * steps // page_rows
    client = ConfirmedKVFixture()
    settings = {
        "HISPARSE_PRIVATE_TAIL_BYTES": str(window),
        "HISPARSE_CONFIRM_CREATED": "1",
        "HISPARSE_TAIL_BATCH": "1",
        "HISPARSE_TAIL_BOUNDARIES": str(int(enhanced)),
        "HISPARSE_REUSE_PRIVATE_CONFIG": str(int(enhanced)),
        "HISPARSE_TAIL_SLAB_PAGES": str(slab if enhanced else 0),
        "HISPARSE_ASYNC_SEAL_DEPTH": str(depth if enhanced else 32),
        "HISPARSE_ASYNC_SEAL_WORKERS": "2",
        "HISPARSE_SEAL_BATCH": str(batch if enhanced else 1),
    }
    with patch.dict(os.environ, **settings):
        store = load_test_sdk().HiSparseStore(client, window, profile=True, integrity_mode="standard")
        tx = PageTransfer(store, profile=True)
        layer = SourceLayer(tx, page_rows, width, total + 1)
        samples = []
        try:
            for step in range(steps):
                group, off = divmod(step, page_rows)
                runs = [(r * page_rows + off, (1 + group * n + r) * page_rows + off, 1) for r in range(n)]
                start = perf_counter_ns()
                layer.mirror(kv, runs)
                samples.append(perf_counter_ns() - start)
            draining = perf_counter_ns()
            layer.guard.poll_seals(drain=True)
            drain = perf_counter_ns() - draining
            stats = tx.stats()
            if stats.get("seal_confirmed") != total or tx.tail_pool.used or store.window_used:
                raise RuntimeError("incomplete receipt or live tail/window")
            if enhanced and (stats["write_tail_new_pages"] != total or stats["write_tail_full_pages"] != total):
                raise RuntimeError("batch boundary bypassed")
            if enhanced and min(batch, depth) > 1 and not stats.get("seal_batch_calls"):
                raise RuntimeError("the selected SDK did not batch the frozen write leases")
            if enhanced and n <= slab and stats.get("write_tail_slab_rows") != steps * n:
                raise RuntimeError("slab writeback was not exercised on every step")
            for i in range(total):
                page = layer.pages[i + 1]
                with page.transfer.store.acquire_read(page.ref) as lease:
                    if not np.array_equal(np.frombuffer(lease.view, dtype=np.uint8), kv[i % n].numpy().reshape(-1)):
                        raise RuntimeError("KV mismatch")
        finally:
            layer.close()
    if client.objects or any(client.refcounts.values()):
        raise RuntimeError("retained private KV objects")
    return {
        "batch": n,
        "configuration": settings,
        "steps": steps,
        "arm": "group" if enhanced else "baseline",
        "append_p50_us": median(t for i, t in enumerate(samples) if i % page_rows not in (0, page_rows - 1)) / 1e3,
        "new_mean_us": sum(samples[::page_rows]) * page_rows / (1e3 * steps),
        "seal_mean_us": sum(samples[page_rows - 1::page_rows]) * page_rows / (1e3 * steps),
        "terminal_drain_us": drain / 1e3,
        "mean_with_drain_us": (sum(samples) + drain) / (steps * 1e3),
        "sample_ns": samples,
        "metrics": {k: v for k, v in stats.items() if k.startswith(("seal_", "write_tail_"))},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batches", nargs="+", type=int, default=[4, 64, 256])
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--slab", type=int, default=256)
    parser.add_argument("--depth", type=int, default=256)
    parser.add_argument("--group", type=int, default=32)
    args = parser.parse_args()
    if args.steps < 64 or args.steps % 64 or any(not 2 <= b <= 256 for b in args.batches):
        parser.error("expected complete 64-row pages and batch in [2, 256]")
    import torch

    torch.set_num_threads(1)
    for n in args.batches:
        kv = torch.randint(256, (n, 64, 656), dtype=torch.uint8, generator=torch.Generator().manual_seed(2027))
        for enabled in [False, True]:
            trial(kv, 64, enabled, args.slab, args.depth, args.group)
        for enabled in [False, True, True, False]:
            row = trial(kv, args.steps, enabled, args.slab, args.depth, args.group)
            print(json.dumps(row, allow_nan=False), flush=True)


if __name__ == "__main__":
    main()
