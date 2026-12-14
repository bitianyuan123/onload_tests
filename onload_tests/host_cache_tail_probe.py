"""Check persistent history hits as decode replaces and seals immutable partial tail pages."""

import argparse
from collections import Counter
import json
from pathlib import Path
import sys

import numpy as np
import torch

from hisparse_onload import DrainError, PageTransfer, RowLayout, open_store
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.ops import _quarantined
from .fixture import fixture_store
from .two_host import verify_owner


def payload(row, width):
    return (np.arange(width, dtype=np.uint32) * 7 + row * 29).astype(np.uint8)


def probe(a):
    if min(a.page_rows, a.row_bytes, a.steps) <= 0 or a.cache_bytes < 0:
        raise ValueError("expected positive sizes and nonnegative cache capacity")
    if a.backend == "datasystem":
        if not a.config or not a.owner_id or not a.consumer_id or a.owner_id == a.consumer_id:
            raise ValueError("provide the deployment and two distinct worker identities")
        if not torch.cuda.is_available():
            raise ValueError("DataSystem field probe requires the selected CUDA device")
        cfg = json.loads(a.config.read_bytes())
        if cfg.get("host_cache"):
            raise ValueError("use the same base config and pass cache bytes to the probe")
        store = open_store({**cfg, "rh2d_mode": a.mode, "profile": True})
        if getattr(store, "rh2d_mode", "staged") != a.mode:
            raise ValueError("SDK selected the wrong read route")
    else:
        if a.mode != "staged" or a.config or a.owner_id or a.consumer_id:
            raise ValueError("CPU fixture supports the staged control only")
        store = fixture_store(max(65536, 8 * a.page_rows * a.row_bytes))
    gpu = a.backend == "datasystem"
    device = "cuda" if gpu else "cpu"
    cache = HostPageCache(a.cache_bytes, pin_memory=gpu) if a.cache_bytes else None
    scope = store.private_request()
    transfer = PageTransfer(scope.store, host_cache=cache, profile=True, admission_hits=1,
                            allow_required_hits=cache is not None and a.mode == "required")
    shape = RowLayout.linear(a.page_rows, a.row_bytes)
    slot = RowLayout.linear(1, a.row_bytes)
    scratch = torch.empty(a.row_bytes, dtype=torch.uint8, device=device)
    pages = {}
    counts = Counter()
    uncertain = False
    try:
        initial = np.stack([payload(i, a.row_bytes) for i in range(a.page_rows)])
        history = scope.put("history", initial)
        verify_owner(scope.store, [history], a)
        for step in range(a.steps):
            page, offset = divmod(step, a.page_rows)
            source = payload(a.page_rows + step, a.row_bytes)
            if a.updates == "append":
                previous = pages.get(page)
                pages[page] = transfer.write(f"tail-{page}-{offset}", torch.from_numpy(source).to(device), slot, shape,
                                             [(0, offset)], shape.page_bytes, base_ref=previous)
                if previous is not None:
                    transfer.discard_ref(previous, scope.discard)
                    counts["retired_versions"] += 1
                    if cache:
                        old = cache.try_acquire(scope.store, previous)
                        if old is not None:
                            old.release()
                            raise ValueError("retired tail version is still cacheable")
                verify_owner(scope.store, [pages[page]], a)
            elif page not in pages:
                full = np.stack([payload(a.page_rows * (1 + page) + i, a.row_bytes) for i in range(a.page_rows)])
                pages[page] = scope.put(f"tail-{page}", full)
                verify_owner(scope.store, [pages[page]], a)
            for kind, ref, row, expected in (("history", history, step % a.page_rows, initial[step % a.page_rows]),
                                              ("tail", pages[page], offset, source)):
                before = transfer.stats().get("host_cache_hit_pages", 0)
                transfer.gather(ref, scratch, shape, slot, [(row, 0)])
                if not torch.equal(scratch.cpu(), torch.from_numpy(expected)):
                    raise ValueError("unexpected decode row after tail replacement")
                counts[kind + "_ready_hits"] += transfer.stats().get("host_cache_hit_pages", 0) - before
                counts[kind + "_verified_reads"] += 1
        for page, ref in pages.items():
            rows = min(a.page_rows, a.steps - page * a.page_rows)
            slab = torch.empty(shape.page_bytes, dtype=torch.uint8, device=device)
            transfer.gather(ref, slab, shape, shape, [(row, row) for row in range(rows)])
            expected = np.stack([payload(a.page_rows * (page + 1) + row, a.row_bytes) for row in range(rows)])
            if not torch.equal(slab[:rows * a.row_bytes].cpu(), torch.from_numpy(expected.reshape(-1))):
                raise ValueError("tail COW lost previously appended rows")
            counts["final_verified_tail_rows"] += rows
    except DrainError:
        uncertain = True
        _quarantined.append((scope, cache, scratch))
        raise
    finally:
        if not uncertain:
            transfer.discard_host_cache()
            scope.close()
            if cache:
                cache.close()
    return dict(status="VERIFIED_TAIL_ROWS", backend=a.backend, mode=a.mode, updates=a.updates,
                steps=a.steps, sealed_tail_pages=a.steps // a.page_rows, cache_bytes=a.cache_bytes,
                counts=dict(counts), transfer=transfer.stats(), window_bytes_at_end=store.window_used)


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--backend", choices=("fixture", "datasystem"), default="fixture")
    p.add_argument("--mode", choices=("staged", "required"), default="staged")
    p.add_argument("--updates", choices=("append", "fixed"), default="append")
    p.add_argument("--cache-bytes", type=int, default=4096)
    p.add_argument("--config", type=Path)
    p.add_argument("--owner-id")
    p.add_argument("--consumer-id")
    p.add_argument("--steps", type=int, default=12)
    p.add_argument("--page-rows", type=int, default=4)
    p.add_argument("--row-bytes", type=int, default=64)
    return p


def main(argv=None):
    try:
        print(json.dumps(probe(parser().parse_args(argv))))
        return 0
    except (OSError, RuntimeError, ValueError, AssertionError) as e:
        print(json.dumps(dict(status="FAIL", reason=str(e))), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
