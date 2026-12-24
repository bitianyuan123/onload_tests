"""Count first-seen DS keys at the native endpoint. No hardware or RPC times are simulated.

Run on the P/D snapshot branches with CPU torch and the matching onload_tests,
vllm and sglang/python checkouts on PYTHONPATH. Set LAB and HS_NATIVE_SDK to
the hisparse-lab and DataSystem roots. Output is a CSV of per-step observations.
"""

import csv
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(os.environ["LAB"]) / "tests"))
from test_native_read_sdk import MockEndpoint, driver, load


def replay(sdk, framework, workload, tail, steps=128, batch=4):
    seen = set()
    history = set()
    rows = []
    events = []
    phase = "prefill"
    adapter = driver.Vllm if framework == "vllm" else driver.Sglang
    mirror, gather = adapter.mirror, adapter.gather

    class Endpoint(MockEndpoint):
        def native_read_intervals(self, mode, intervals, *, trusted):
            keys = {key for key, _, _ in intervals}
            new = keys - seen
            assert phase in ("mirror", "gather")
            events.append(
                (
                    phase,
                    len(keys),
                    len(new & history),
                    len(new - history),
                    sum(n for _, _, n in intervals),
                )
            )
            seen.update(keys)
            return super().native_read_intervals(mode, intervals, trusted=trusted)

    a, b = Endpoint(), Endpoint()
    a.objects = b.objects
    store = sdk.HiSparseStore(
        a,
        8 << 20,
        owner_client=b,
        profile=True,
        integrity_mode="standard",
        native_read_mode="client",
        native_read_trusted=True,
    )

    def write(instance, tensors, start):
        nonlocal phase
        phase = "mirror" if start else "prefill"
        mirror(instance, tensors, start)
        if not start:
            history.update(
                k
                for k, v in b.objects.items()
                if ".data3." in k and len(v) == driver.ROWS * driver.WIDTH
            )
            assert len(history) == batch * driver.HISTORY // driver.ROWS

    def read(instance, pairs):
        nonlocal phase
        phase = "gather"
        gather(instance, pairs)
        step = len(rows) + 1
        row = {
            "framework": framework,
            "workload": workload,
            "tail_bytes": tail,
            "requests": batch,
            "step": step,
            "history_objects": len(history),
            "calls": len(events),
            "cold_batches": sum(h + a > 0 for _, _, h, a, _ in events),
            "cold_history": sum(h for _, _, h, _, _ in events),
            "cold_new": sum(a for _, _, _, a, _ in events),
            "mirror_bytes": sum(n for op, _, _, _, n in events if op == "mirror"),
            "gather_bytes": sum(n for op, _, _, _, n in events if op == "gather"),
            "unique_ever": len(seen),
        }
        rows.append(row)
        events.clear()

    args = SimpleNamespace(
        framework=framework,
        device="cpu",
        mode="client",
        steps=steps,
        warmup=8,
        requests=batch,
        seed=4090,
        check="strict",
        writeback=workload,
    )
    result = {}
    with (
        patch.dict(
            os.environ,
            HISPARSE_SCOPED_READS="1",
            HISPARSE_MERGE_TAILS="0" if os.getenv("PD_BIND_SPLIT_TAIL") == "1" else "1",
            HISPARSE_READ_POLICY="exact",
            HISPARSE_PRIVATE_TAIL_BYTES=str(tail),
            HISPARSE_ASYNC_SEAL_DEPTH="0",
        ),
        patch.object(driver, "store_for", return_value=store),
        patch.object(adapter, "mirror", write),
        patch.object(adapter, "gather", read),
    ):
        driver.run(args, result)
    assert not store.window_used and not b.objects and len(rows) == steps
    for row, sample in zip(rows, result["samples"], strict=True):
        row.update(
            misses=sample["misses"],
            append_rows=sample["append_rows"],
            output_sha256=sample["sha256"],
        )
    return rows


if __name__ == "__main__":
    if any(k.startswith("HISPARSE_") and v for k, v in os.environ.items()):
        raise SystemExit("Clear existing HISPARSE_* overrides before replay")
    sdk = load(
        "native_sdk",
        Path(os.environ["HS_NATIVE_SDK"]) / "python/yr/datasystem/hisparse.py",
    )
    boundary = os.getenv("PD_BIND_BOUNDARY") == "1"
    steps = 260 if boundary else 128
    cases = (
        [("append", 1048576)]
        if boundary
        else [("frozen", 0), ("append", 0), ("append", 1048576)]
    )
    csvout = None
    checks = {}
    for framework in ("vllm", "sglang"):
        for workload, tail in cases:
            rows = replay(sdk, framework, workload, tail, steps)
            outputs = [row["output_sha256"] for row in rows]
            assert checks.setdefault(workload, outputs) == outputs
            if csvout is None:
                csvout = csv.DictWriter(sys.stdout, fieldnames=rows[0])
                csvout.writeheader()
            csvout.writerows(rows)
            print(
                framework,
                workload,
                tail,
                {
                    key: sum(row[key] for row in rows)
                    for key in (
                        "calls",
                        "cold_history",
                        "cold_new",
                        "cold_batches",
                        "mirror_bytes",
                        "gather_bytes",
                    )
                },
                "after warmup",
                sum(row["cold_batches"] for row in rows[8:]),
                file=sys.stderr,
            )
