"""Write-only control using vLLM's real mirror call. Equal measured bytes and seals, varied initial tail."""

import argparse
import json
import os
from contextlib import nullcontext
from pathlib import Path
from statistics import median
from time import perf_counter_ns as now
from time import process_time_ns as cpu
from uuid import uuid4

import numpy as np

from bw20_report import pct
from probe_pd import require

WIDTH = 656
PAGE = 64


def make_store(mode, config, path):
    if mode == "fixture":
        from hisparse_onload.testing import ConfirmedKVFixture, load_test_sdk

        client = ConfirmedKVFixture()
        return load_test_sdk().HiSparseStore(
            client, 64 << 20, profile=True, integrity_mode="standard"
        ), client
    from hisparse_onload import open_store

    cfg = json.loads(config.read_text())
    require(
        cfg["owner"] != cfg["local"]
        and cfg.get("native_read_trusted") is False
        and cfg.get("integrity_mode") == "standard"
        and cfg.get("backend", "datasystem") == "datasystem"
        and not cfg.get("durable"),
        "need fixed, untrusted B089 base configuration",
    )
    cfg.update(namespace="seal-" + uuid4().hex, profile=True, native_read_prebind="lazy")
    if mode == "local":
        cfg.update(owner=cfg["local"], native_read_mode="off", native_commit_bind=False)
        cfg.pop("expected_owner_id", None)
    else:
        require(
            os.getenv("BW5_TRUSTED") == "1" and os.getenv("BW12_MODE") == "client", "need D direct read setup"
        )
        cfg.update(native_read_mode="client", native_read_trusted=True, native_commit_bind=True)
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as fp:
        json.dump({"namespace": cfg["namespace"]}, fp)
    return open_store(cfg), None


def measure(args):
    import torch
    from hisparse_onload import PageTransfer
    from hisparse_onload.private_tail import PrivateTail
    from vllm.v1.hisparse.external_source import SourceLayer

    n, steps = args.batch, args.steps
    offsets = [(r * PAGE // n if args.stagger else 0) for r in range(n)]
    stride = steps // PAGE + 1
    data = torch.randint(
        256, (n * stride, PAGE, WIDTH), dtype=torch.uint8, generator=torch.Generator().manual_seed(2027)
    )
    device = data.to(args.device)
    expected = data.numpy()

    def block(r, i):
        return r * stride + i // PAGE

    def moves(step):
        return [
            (src, src + PAGE, 1) for r, off in enumerate(offsets) for src in [r * stride * PAGE + off + step]
        ]

    warm = [(r * stride * PAGE, r * stride * PAGE + PAGE, o) for r, o in enumerate(offsets) if o]
    plan = [moves(t) for t in range(steps)]

    def sync():
        if device.is_cuda:
            torch.cuda.synchronize(device.device)

    private = args.out.with_suffix(".private")
    store, fixture = make_store(args.mode, args.config, private)
    tx = PageTransfer(store, profile=True)
    layer = SourceLayer(tx, PAGE, WIDTH, n * stride + 1)
    samples = []
    try:
        if warm:
            layer.mirror(device, warm)
        sync()
        before = tx.stats()
        for t, runs in enumerate(plan):
            start_cpu = cpu()
            stamp = now()
            layer.mirror(device, runs)
            sync()
            samples.append(
                dict(
                    wall_ns=now() - stamp,
                    cpu_ns=cpu() - start_cpu,
                    step=t,
                    seals=sum((o + t + 1) % PAGE == 0 for o in offsets),
                )
            )
        stamp = now()
        layer.guard.poll_seals(drain=True)
        sync()
        drain = now() - stamp
        stats = tx.stats()
        require(
            sum(s["seals"] for s in samples)
            == stats.get("seal_confirmed", 0) + stats.get("seal_inline", 0)
            == steps * n // PAGE,
            "incomplete seals",
        )
        for r, off in enumerate(offsets):
            for pos in range(0, steps + off, PAGE):
                i = block(r, pos)
                page = layer.pages[i + 1]
                count = min(PAGE, steps + off - pos)
                require(page.valid == (1 << count) - 1, "wrong tail mask")
                if count < PAGE:
                    require(isinstance(page.ref, PrivateTail), "unsealed tail changed representation")
                    view = nullcontext(page.ref.data)
                else:
                    require(not isinstance(page.ref, PrivateTail), "completed page missing receipt")
                    view = page.transfer.store.acquire_read(page.ref)
                with view as value:
                    payload = value.view if count == PAGE else value
                    require(
                        np.array_equal(
                            np.frombuffer(payload, np.uint8, count * WIDTH), expected[i, :count].reshape(-1)
                        ),
                        "mirrored or sealed KV changed",
                    )
                    del payload
                del page, view, value
    finally:
        stamp = now()
        layer.close()
        store.release_native_reads()
        retire = now() - stamp
    require(not store.window_used and not tx.tail_pool.used, "tail or window leak")
    if fixture is not None:
        require(not fixture.objects and not any(fixture.refcounts.values()), "fixture retained objects")
    else:
        require(
            not any(
                store.native_read_stats().get(k)
                for k in ("resident_keys", "pending_drops", "held_keys", "inflight", "grant_sets")
            ),
            "unreleased grants",
        )
        private.unlink()
    times = [s["wall_ns"] for s in samples]
    return dict(
        mode=args.mode,
        batch=n,
        device=args.device,
        stagger=args.stagger,
        steps=steps,
        measured_bytes=n * steps * WIDTH,
        primed_bytes=sum(offsets) * WIDTH,
        terminal_rows=sum(offsets),
        p50_us=median(times) / 1000,
        p99_us=pct(times, 99) / 1000,
        mean_us=(sum(times) + drain) / (steps * 1000),
        drain_ns=drain,
        retire_ns=retire,
        samples=samples,
        before=before,
        after=stats,
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=("fixture", "local", "remote"))
    p.add_argument("--config", type=Path)
    p.add_argument("--device", choices=("cpu", "cuda"), default="cpu")
    p.add_argument("--batch", type=int, default=64)
    p.add_argument("--steps", type=int, default=128)
    p.add_argument("--stagger", action="store_true")
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    require(
        2 <= a.batch <= 256
        and 64 <= a.steps <= 1024
        and not a.steps % 64
        and not a.out.exists()
        and (a.mode == "fixture" or a.config is not None)
        and int(os.getenv("HISPARSE_ASYNC_SEAL_DEPTH", "0")) > 0,
        "need fresh output and asynchronous seals",
    )
    result = measure(a)
    with a.out.open("x") as f:
        json.dump(result, f)
