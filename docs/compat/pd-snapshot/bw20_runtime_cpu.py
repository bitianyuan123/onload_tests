"""Isolated CPU comparison of vLLM plan packing and private writeback.

Export the original module from the vLLM checkout before running:
git show 0cff5c44bc:vllm/v1/hisparse/plan_export.py > /tmp/bw20_old_plan.py
Use the same vLLM/DS Python path as the Runtime trial, without field feature overrides.
"""

import argparse
import importlib.util
import json
import os
import platform
import sys
from statistics import median
from time import perf_counter_ns

import numpy as np


def emit(arm, elapsed, **case):
    print(
        json.dumps(
            {
                "work": arm,
                "python": platform.python_version(),
                **case,
                "count": len(elapsed[0]),
                "before_p50_us": median(elapsed[0]) / 1000,
                "after_p50_us": median(elapsed[1]) / 1000,
            },
            allow_nan=False,
        ),
        flush=True,
    )


def plans(old, repeats):
    import torch
    from vllm.v1.hisparse.plan_export import HostPlanExporter, MissRows

    for b, k, m in (
        (4, 1024, 64),
        (64, 1024, 64),
        (64, 1024, 768),
        (256, 4096, 256),
        (256, 4096, 4096),
        (256, 4096, "skew"),
    ):
        slab = torch.empty((b, 2 * k + 1), dtype=torch.int32)
        row = MissRows.bind(slab)
        row.source.copy_(torch.arange(k * b).view(b, k))
        row.destination.copy_(row.source + 2)
        if m == "skew":
            row.counts.fill_(32)
            row.counts[0] = k
        else:
            row.counts.fill_(m)
            if m != k:
                row.counts[1::2] -= 1
        before, after = old.HostPlanExporter("packed"), HostPlanExporter("packed")
        oldrow = old.MissRows.bind(slab)

        def pack(arm, before=before, after=after, oldrow=oldrow, row=row):
            if arm:
                return after.decode(row, array_min=1, native_pairs=True)
            return before.decode(oldrow, array_min=1)

        if not np.array_equal(pack(0), pack(1)):
            raise RuntimeError("different source or destination order")
        samples = ([], [])
        for arm in (0, 1, 1, 0) * repeats:
            t = perf_counter_ns()
            result = pack(arm)
            samples[arm].append(perf_counter_ns() - t)
            del result
        emit("cpu_plan", samples, batch=b, topk=k, miss=m, rows=int(row.counts.sum()))


def tails():
    import torch
    from hisparse_onload import PageTransfer
    from hisparse_onload.testing import fixture_store
    from vllm.v1.hisparse.external_source import SourceLayer

    for b in (4, 64, 256):
        kv = torch.arange(b * 64 * 656, dtype=torch.int32).to(torch.uint8).view(b, 64, 656)
        samples = ([], [])
        for arm in (0, 1, 1, 0):
            os.environ.update(HISPARSE_PRIVATE_TAIL_BYTES=str(64 << 20), HISPARSE_TAIL_BATCH=str(arm))
            tx = PageTransfer(fixture_store(64 << 20), profile=True)
            layer = SourceLayer(tx, 64, 656, b + 1)
            try:
                for i in range(63):
                    runs = [(r * 64 + i, (r + 1) * 64 + i, 1) for r in range(b)]
                    t = perf_counter_ns()
                    layer.mirror(kv, runs)
                    d = perf_counter_ns() - t
                    if i:
                        samples[arm].append(d)
                for r in range(b):
                    dst = np.frombuffer(layer.pages[r + 1].ref.data, dtype=np.uint8)[: 63 * 656]
                    if not np.array_equal(kv[r, :63].view(-1).numpy(), dst):
                        raise RuntimeError("tail payload mismatch")
                if tx.stats().get("write_tail_batches", 0) != arm * 62:
                    raise RuntimeError("wrong tail route")
            finally:
                layer.close()
        emit("cpu_tail", samples, batch=b, row_bytes=656)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reference", help="trusted original plan_export.py module")
    parser.add_argument("--repeats", type=int, default=16)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("repeats must be positive")
    import torch

    torch.set_num_threads(1)
    spec = importlib.util.spec_from_file_location("reference_plan", args.reference)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    plans(module, args.repeats)
    tails()


if __name__ == "__main__":
    main()
