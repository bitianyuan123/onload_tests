"""Isolate maintenance of an optional derived index in a write-only SHM control.

Both arms keep SourceLayer.pages. Neither arm represents the cost of remote READ.
"""

import argparse
import json
import os
from pathlib import Path
from statistics import median
import sys

from bw26_seal_replay import ROWS, run
from bw27_index import IndexTiming
from hisparse_onload.row_batch import RowIndex
from yr.datasystem.hisparse import _RowIndex


def trial(client, batch, indexed, delayed, observe=False):
    timers = []

    def attach(source, tx):
        if source._row_index is not None:
            raise RuntimeError("unexpected automatic derived index")
        tx.scoped_reads = tx.merge_tails = True
        if indexed:
            domain = tx.store._reads.index_domain(client, direct=True)
            idx = RowIndex.__new__(RowIndex)
            idx.sdk = _RowIndex(tx.store, domain, ROWS)
            idx._lock, idx._layout, idx.tails = tx._lock, source.layout, {}
            source._row_index = idx
        if observe:
            timers.append(IndexTiming(source, "sdk"))
            return timers[-1]

    try:
        out = run(batch, False, delayed, attach=attach)
        out["index"] = indexed
        if timers:
            counts = out.pop("index_sample")
            fast = os.getenv("HISPARSE_INDEX_BATCH_APPEND") == "1"
            if (
                counts.get("meta_sdk_set_local_calls") != (4 if fast else 128) * batch
                or counts.get("meta_sdk_append_local_calls",0) != (124 if fast else 0)
                or counts.get("meta_sdk_set_calls") != 2 * batch
                or counts["meta_indexes_changed"]
                or any(v for k, v in counts.items() if k.endswith(("_failures", "_declines")))
            ):
                raise RuntimeError("incomplete local updates or confirmed replacements")
            out["diagnostic"] = counts
        return out
    finally:
        for t in timers:
            t.close()


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("binding", type=Path)
    cli.add_argument("--batch", type=int, choices=(4, 16, 64, 256), default=64)
    cli.add_argument("--rounds", type=int, choices=range(1, 9), default=2)
    args = cli.parse_args()
    if any(os.environ.get(k, "0") != "0" for k in ("HISPARSE_SEAL_TIMING", "HISPARSE_READ_PROFILE")):
        cli.error("keep stage instrumentation out of timed trials")
    sys.path.insert(0, str(args.binding.resolve()))
    import rows_memory

    client = rows_memory.KVClient()
    client.ConfigureShm(4 << 20, 4 << 20, 2)
    for i in (False, True):
        trial(client, args.batch, i, True)
    samples = []
    for j in range(args.rounds):
        for b in (False, True, True, False):
            samples.append(trial(client, args.batch, b ^ bool(j % 2), True))
    effects = {}
    for indexed in (False, True):
        arm = [s for s in samples if s["index"] == indexed]
        effects["indexed" if indexed else "pages_only"] = median(
            s["ordinary_ns"] / s["ordinary_count"] / args.batch for s in arm
        )
    check = trial(client, args.batch, True, True, True)
    print(
        json.dumps(
            dict(
                schema="bw27-shm-index",
                batch=args.batch,
                steps=128,
                samples=samples,
                median_ns_per_new_row=effects,
                diagnostic=check["diagnostic"],
            )
        )
    )


if __name__ == "__main__":
    main()
