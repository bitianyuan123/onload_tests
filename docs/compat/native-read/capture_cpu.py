"""Observe framework → SDK calls on CPU. The final storage endpoint is a test double."""

import csv
import os
import sys
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(os.environ["LAB"]) / "tests"))
from test_native_read_sdk import MockEndpoint, driver, load


def run(sdk, framework, mode, tail):
    seen, batch, out = set(), Counter(), []

    call_sizes = []

    class Endpoint(MockEndpoint):
        def native_read_intervals(self, mode, intervals, *, trusted):
            keys = {k for k, _, _ in intervals}
            call_sizes.append(str(sum(n for _, _, n in intervals)))
            if not seen:
                expected = [(25112, 584), (26864, 584), (31536, 1168)]
                assert (
                    sum(
                        [(pos, n) for k, pos, n in intervals if k == key] == expected
                        for key in keys
                    )
                    == 2
                )
            batch.update(
                calls=1,
                keys=len(keys),
                fresh=len(keys - seen),
                ranges=len(intervals),
                payload=sum(n for _, _, n in intervals),
            )
            seen.update(keys)
            return super().native_read_intervals(mode, intervals, trusted=trusted)

        def get_read_only_buffers(self, keys):
            batch["verify_bytes"] += sum(len(self.objects[k]) for k in keys)
            return super().get_read_only_buffers(keys)

        def set_immutable(self, key, value, **kwargs):
            batch["sets"] += 1
            return super().set_immutable(key, value, **kwargs)

    a, b = Endpoint(), Endpoint()
    a.objects = b.objects
    store = sdk.HiSparseStore(
        a,
        8 << 20,
        owner_client=b,
        profile=True,
        integrity_mode="standard",
        native_read_mode=mode,
        native_read_trusted=mode == "client",
    )
    adapter = driver.Vllm if framework == "vllm" else driver.Sglang
    gather = adapter.gather
    steps = list(driver.trace(8, True))
    assert steps[0].misses[:4] == [(427, 0), (430, 1), (438, 2), (439, 3)]
    result = {}

    def collect(instance, pairs):
        batch["base"] = batch["payload"]
        batch["base_calls"] = batch["calls"]
        gather(instance, pairs)
        step = steps[len(out)]
        out.append(
            dict(
                step=len(out) + 1,
                misses=2 * len(step.misses),
                append=2 * int(step.append is not None),
                sizes="+".join(call_sizes),
                **{
                    k: batch[k]
                    for k in (
                        "calls",
                        "keys",
                        "fresh",
                        "ranges",
                        "payload",
                        "base_calls",
                        "base",
                        "sets",
                        "verify_bytes",
                    )
                },
            )
        )
        batch.clear()
        call_sizes.clear()

    capture = driver.capture

    def counters(*args):
        if not out:
            batch.clear()
        return capture(*args)

    params = SimpleNamespace(
        framework=framework,
        device="cpu",
        mode=mode,
        steps=8,
        warmup=2,
        requests=2,
        seed=4090,
        check="strict",
        writeback="append",
    )
    with (
        patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES=str(tail)),
        patch.object(driver, "store_for", return_value=store),
        patch.object(adapter, "gather", collect),
        patch.object(driver, "capture", counters),
    ):
        driver.run(params, result)
    assert store.window_used == 0 and not b.objects
    for row, sample in zip(out, result["samples"], strict=True):
        assert row["misses"] == sample["misses"]
        row["sha256"] = sample["sha256"]
    return out


if __name__ == "__main__":
    if any(k.startswith("HISPARSE_") and v for k, v in os.environ.items()):
        raise SystemExit("Run in a clean environment without HISPARSE_* overrides")
    sdk = load(
        "native_sdk",
        Path(os.environ["HS_NATIVE_SDK"]) / "python/yr/datasystem/hisparse.py",
    )
    writer = None
    golden = None
    with patch.dict(
        os.environ, HISPARSE_SCOPED_READS="1", HISPARSE_READ_POLICY="exact"
    ):
        for framework in ("vllm", "sglang"):
            for mode in ("worker", "client"):
                for tail in (0, 1 << 20):
                    rows = run(sdk, framework, mode, tail)
                    if writer is None:
                        writer = csv.DictWriter(
                            sys.stdout,
                            ["framework", "mode", "tail_budget", *rows[0]],
                            lineterminator="\n",
                        )
                        writer.writeheader()
                        golden = [r["sha256"] for r in rows]
                    assert golden == [r["sha256"] for r in rows]
                    writer.writerows(
                        dict(framework=framework, mode=mode, tail_budget=tail, **r)
                        for r in rows
                    )
