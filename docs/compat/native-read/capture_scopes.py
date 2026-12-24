"""Trace the SDK's sparse-read grouping without logging keys or process addresses."""

import csv
import os
import sys
from pathlib import Path
from unittest.mock import patch

from capture_cpu import driver, load, run


def observe(sdk, framework, mode, tail):
    adapter = driver.Vllm if framework == "vllm" else driver.Sglang
    gather = adapter.gather
    acquire = sdk.HiSparseStore._acquire_sparse_reads
    rows = []
    step = 0

    def trace_gather(instance, plan):
        nonlocal step
        step += 1
        return gather(instance, plan)

    def trace_acquire(store, items, *, scoped):
        items = list(items)
        scopes = {id(entry[0]) for entry in items} if scoped else {id(store)}
        refs = {entry[-2] for entry in items}
        rows.append(
            (
                framework,
                mode,
                tail,
                step,
                "acquire_scoped_sparse_reads" if scoped else "acquire_sparse_reads",
                len(scopes),
                len(items),
                len(refs),
            )
        )
        return acquire(store, items, scoped=scoped)

    with (
        patch.object(sdk.HiSparseStore, "_acquire_sparse_reads", trace_acquire),
        patch.object(adapter, "gather", trace_gather),
    ):
        run(sdk, framework, mode, tail)
    assert step == 8 and {row[3] for row in rows} == set(range(1, 9))
    return rows


if __name__ == "__main__":
    if any(k.startswith("HISPARSE_") and v for k, v in os.environ.items()):
        raise SystemExit("Run without HISPARSE_* overrides")
    sdk = load(
        "native_sdk",
        Path(os.environ["HS_NATIVE_SDK"]) / "python/yr/datasystem/hisparse.py",
    )
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        ("framework", "mode", "tail_budget", "step", "api", "scopes", "items", "refs")
    )
    with patch.dict(
        os.environ, HISPARSE_SCOPED_READS="1", HISPARSE_READ_POLICY="exact"
    ):
        for framework in ("vllm", "sglang"):
            for mode in ("worker", "client"):
                for tail in (0, 1 << 20):
                    writer.writerows(observe(sdk, framework, mode, tail))
