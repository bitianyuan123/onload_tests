"""Run 128 real vLLM SourceLayer mirrors with DS SDK leases and an anonymous SHM NX store."""

import argparse
import json
import mmap
import os
from time import perf_counter_ns, thread_time_ns, process_time_ns
from unittest.mock import patch

import torch
from hisparse_onload import PageTransfer
from hisparse_onload.testing import Buffer, ConfirmedKVFixture
from vllm.v1.hisparse.external_source import SourceLayer
from yr.datasystem.hisparse import HiSparseStore

ROWS, WIDTH, STEPS = 64, 656, 128


class SharedKV(ConfirmedKVFixture):
    def __init__(self, pool):
        super().__init__()
        self.pool = pool
        self.cursor = 0

    def set_immutable(self, key, value, *, durable, dependencies=()):
        with self.lock:
            if durable or dependencies:
                raise ValueError("expected private, non-durable pages")
            if key not in self.objects:
                end = self.cursor + len(value)
                if end > len(self.pool):
                    raise MemoryError("SHM exhausted")
                self.pool[self.cursor:end] = value
                self.objects[key] = memoryview(self.pool)[self.cursor:end].toreadonly()
                self.cursor = end

    def get(self, keys):
        return [None if v is None else bytes(v) for v in super().get(keys)]

    def get_read_only_buffers(self, keys):
        return [None if v is None else Buffer(v) for v in super().get(keys)]

    def get_object_locations(self, keys):
        return [(size, ["mock"] if size else []) for size in self.query_object_sizes(keys)]


def run(batch, data_receipt, delayed=False, *, attach=None):
    size = batch * STEPS * WIDTH
    with patch.dict(
        os.environ,
        HISPARSE_REUSE_PRIVATE_CONFIG="1",
        HISPARSE_CONFIRM_CREATED="1",
        HISPARSE_PRIVATE_DATA_RECEIPT="0",
        HISPARSE_DECODE_DATA_RECEIPT=str(int(data_receipt)),
        HISPARSE_DECODE_IDENTITY="0",
        HISPARSE_PRIVATE_TAIL_BYTES=str(size),
        HISPARSE_TAIL_BATCH="1",
        HISPARSE_TAIL_BOUNDARIES="1",
        HISPARSE_ASYNC_SEAL_DEPTH="256",
        HISPARSE_ASYNC_SEAL_WORKERS="2",
        HISPARSE_SEAL_BATCH="32",
        HISPARSE_SEAL_READY_DRAIN="1",
        DS_NATIVE_SEAL_WRITERS="0",
    ), mmap.mmap(-1, size + (2 << 20)) as pool:
        kv = SharedKV(pool)
        store = HiSparseStore(kv, 4 * size, profile=True, integrity_mode="standard")
        transfer = PageTransfer(store, profile=True)
        source = SourceLayer(transfer, ROWS, WIDTH, 2 * batch + 1)
        probe = attach(source, transfer) if attach else None
        cached = None
        if delayed:
            from bw27_runtime import LocalUntilBarrier
            pipeline = source.guard.writes
            cached = pipeline.seals = LocalUntilBarrier(pipeline.seals, 2 * batch, size)
        rows = torch.randint(
            256, (batch * 2, ROWS, WIDTH), dtype=torch.uint8, generator=torch.Generator().manual_seed(3037)
        )
        out = torch.empty_like(rows)
        flat, dest = rows.view(-1, WIDTH), out.view(-1, WIDTH)
        wall = 0
        ordinary = []
        sampled = os.getenv("BW28_MIRROR_CPU") == "1"
        ordinary_cpu = ordinary_process = mirror_cpu = mirror_process = 0
        try:
            for step in range(STEPS):
                selected = [i * STEPS + step for i in range(batch)]
                entries = [(i, i + ROWS, 1) for i in selected]
                if sampled:
                    tc, pc = thread_time_ns(), process_time_ns()
                start = perf_counter_ns()
                source.mirror(rows, entries)
                delta = perf_counter_ns() - start
                if sampled:
                    dc, dp = thread_time_ns() - tc, process_time_ns() - pc
                    mirror_cpu += dc
                    mirror_process += dp
                wall += delta
                if 2 <= step <= 62 or 66 <= step <= 126:
                    ordinary.append(delta)
                    if sampled:
                        ordinary_cpu += dc
                        ordinary_process += dp
                if step in (0, 62, 63, 64, 126, 127):
                    source.gather(out, [(i + ROWS, i) for i in selected])
                    if not torch.equal(flat[selected], dest[selected]):
                        raise RuntimeError(f"wrong tail while sealing step {step + 1}")
            if cached and (cached.flushed or cached.queued != 2 * batch or kv.objects):
                raise RuntimeError("private pages published early or missing")
            start = perf_counter_ns()
            source.guard.poll_seals(drain=True)
            drain = perf_counter_ns() - start
            private = cached.verify() if cached else None
            stats = store.profile_snapshot()
            expected = 2 * batch
            if not (
                stats["write_intent_set_keys"] == stats["write_data_set_keys"] == expected
                and stats.get("write_receipt_set_keys", 0) == (0 if data_receipt else expected)
                and stats.get("write_data_receipts", 0) == (expected if data_receipt else 0)
                and transfer.stats()["seal_confirmed"] == expected
                and not store.window_used
            ):
                raise RuntimeError("unexpected decode write or drain accounting")
            for block in range(1, expected + 1):
                page = source.pages[block]
                writer = page.owner.store
                if writer.query_commit(page.ref.op_id) != page.ref:
                    raise RuntimeError("cannot recover confirmed receipt")
                with writer.acquire_read(page.ref) as lease:
                    if lease.view != memoryview(rows[block - 1].numpy()).cast("B"):
                        raise RuntimeError("sealed bytes differ")
        finally:
            try:
                if probe:
                    snapshot = probe.snapshot()
                    probe.close()
            finally:
                source.close()
        if kv.objects or store.window_used:
            raise RuntimeError("incomplete reclamation")
        extra = dict(getattr(source.guard.writes.seals, "notify_stats", {}))
        if sampled:
            extra.update(ordinary_cpu_ns=ordinary_cpu, ordinary_process_ns=ordinary_process,
                         mirror_cpu_ns=mirror_cpu, mirror_process_ns=mirror_process)
        return dict(**extra, data_receipt=data_receipt, private_cache=private, index_sample=snapshot if probe else None, pages=expected, payload_bytes=size, shm_used=kv.cursor,
                    writes=sum(stats.get(f"write_{k}_set_keys", 0) for k in ("intent", "data", "receipt")),
                    mirror_ns=wall, drain_ns=drain, ordinary_ns=sum(ordinary), ordinary_count=len(ordinary))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--batch", type=int, choices=(4, 16, 64, 256), default=64)
    cli.add_argument("--compare-local", action="store_true", help="compare normal publication with retention until close")
    args = cli.parse_args()
    batch = args.batch
    run(4, False)
    run(4, True)
    samples = [run(batch, enabled and not args.compare_local, delayed=enabled and args.compare_local)
               for enabled in (False, True, True, False)]
    print(json.dumps(dict(backend="anonymous_shm_nx", batch=batch, steps=STEPS, samples=samples)))
