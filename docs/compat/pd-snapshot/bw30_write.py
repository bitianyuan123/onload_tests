"""Compare vLLM mirror planning across 128 real SourceLayer writes into an SHM fixture."""

import argparse
import json
import os
import sys
from collections import Counter, defaultdict
from contextlib import ExitStack
from pathlib import Path
from statistics import median
from unittest.mock import patch

from bw26_seal_replay import ROWS, STEPS, WIDTH, SourceLayer
from bw27_shm import trial


def sample(client, batch, enabled, diagnostics=False, *, slab=False):
    phases = defaultdict(Counter)
    original = SourceLayer.mirror
    close = SourceLayer.close
    detail = {}
    step = 0

    def measured(source, *args, **kwargs):
        nonlocal step
        phase = {0: "open", 1: "post_open", ROWS - 1: "seal"}.get(
            step % ROWS, "ordinary"
        )
        step += 1
        counts = phases[phase]
        counts["calls"] += 1
        exporter = source.guard.exporter
        previous, exporter.counters = exporter.counters, counts
        try:
            return original(source, *args, **kwargs)
        finally:
            exporter.counters = previous

    def finish(source):
        try:
            detail["counters"] = {
                k: v
                for k, v in source.public.stats().items()
                if k.startswith(("seal_", "write_tail_"))
            }
            detail["timeline"] = source.guard.writes.seals.timeline_snapshot()
        finally:
            close(source)

    with (
        patch.dict(
            os.environ,
            BW28_MIRROR_CPU="1",
            HISPARSE_INDEX_BATCH_APPEND="1",
            HISPARSE_TAIL_SLAB_PAGES=str(batch if slab else 0),
            HISPARSE_SEAL_NOTIFY="0",
            HISPARSE_MIRROR_PLAN=str(int(enabled)),
            HISPARSE_SEAL_TIMING=str(int(diagnostics)),
            HISPARSE_READ_PROFILE="0",
        ),
        ExitStack() as stack,
    ):
        if diagnostics:
            stack.enter_context(patch.object(SourceLayer, "mirror", measured))
            stack.enter_context(patch.object(SourceLayer, "close", finish))
        result = trial(client, batch, True, False, diagnostics)
    if diagnostics:
        if step != STEPS or sum(p["mirror_single_rows"] for p in phases.values()) != (
            batch * STEPS if enabled else 0
        ):
            raise RuntimeError("mirror plan not exercised as requested")
        from bw27_evidence import timeline

        detail["timeline"] = timeline(detail["timeline"], 2 * batch, WIDTH)
        if detail["counters"].get("write_tail_slab_rows", 0) != (
            batch * STEPS if slab else 0
        ):
            raise RuntimeError("slab setting was not exercised")
        result["write_detail"] = detail
        result["phases"] = phases
    for kind in ("ordinary", "ordinary_cpu", "ordinary_process"):
        result[kind + "_ns_per_row"] = result[kind + "_ns"] / (
            batch * result["ordinary_count"]
        )
    result["write_with_wait_ns"] = result["mirror_ns"] + result["drain_ns"]
    result["enabled"] = enabled
    return result


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("binding", type=Path)
    cli.add_argument("--batch", type=int, choices=(4, 16, 64, 256), default=64)
    cli.add_argument("--rounds", type=int, choices=range(1, 9), default=3)
    cli.add_argument(
        "--slab",
        action="store_true",
        help="place the private pages of a batch into one allocation",
    )
    args = cli.parse_args()
    sys.path.insert(0, str(args.binding.resolve()))
    import rows_memory

    client = rows_memory.KVClient()
    client.ConfigureShm(4 << 20, 4 << 20, 2)
    for flag in (False, True):
        sample(client, args.batch, flag, slab=args.slab)
    samples = [
        sample(client, args.batch, flag ^ bool(i % 2), slab=args.slab)
        for i in range(args.rounds)
        for flag in (False, True, True, False)
    ]
    summary = {}
    for key in (
        "ordinary_ns_per_row",
        "ordinary_cpu_ns_per_row",
        "ordinary_process_ns_per_row",
        "mirror_ns",
        "mirror_cpu_ns",
        "mirror_process_ns",
        "drain_ns",
        "write_with_wait_ns",
    ):
        a, b = (
            [r[key] for r in samples if r["enabled"] == flag] for flag in (False, True)
        )
        ratios = [y / x for x, y in zip(a, b, strict=True)]
        summary[key] = dict(
            A=median(a),
            B=median(b),
            paired_B_A=median(ratios),
            wins=sum(r < 1 for r in ratios),
        )
    probes = [
        sample(client, args.batch, flag, True, slab=args.slab) for flag in (False, True)
    ]
    print(
        json.dumps(
            dict(
                batch=args.batch,
                steps=STEPS,
                slab=args.slab,
                rounds=args.rounds,
                samples=samples,
                summary=summary,
                probes=probes,
            )
        )
    )


if __name__ == "__main__":
    main()
