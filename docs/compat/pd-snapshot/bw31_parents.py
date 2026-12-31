"""CPU measurement of history upload. No network, device or simulated latency."""

import argparse
import csv
import gc
import os
from pathlib import Path
import resource
import sys
from time import perf_counter_ns, process_time_ns
from unittest.mock import patch

from bw20_runtime_backend import history
from bw20_sources import extent_history
from bw30_life import Endpoint, flags, load
from probe_pd import require


def run(sdk, inputs, width, workers=0):
    with patch.dict(os.environ, flags("all"), DS_NATIVE_PD_EXTENTS=str(width), DS_NATIVE_PD_HASH_WORKERS=str(workers)):
        kv = Endpoint()
        p = sdk.HiSparseStore(kv, 64 << 20, integrity_mode="standard", extent_pages=64, profile=True)
        owner = p.private_request()
        require(owner.store.extent_batch == width, "inactive parent batch setting")
        gc.collect()
        faults = resource.getrusage(resource.RUSAGE_SELF).ru_minflt
        cpu, start = process_time_ns(), perf_counter_ns()
        refs = extent_history(owner, 0, len(inputs) * 4096, 656, lambda r, pos, n, w: inputs[pos // n])
        ns, used = perf_counter_ns() - start, process_time_ns() - cpu
        faults = resource.getrusage(resource.RUSAGE_SELF).ru_minflt - faults
        stats = p.profile_snapshot()
        require(not p.window_used and len(refs) == len(inputs) * 64, "missing slices or export leak")
        for i, ref in enumerate(refs):
            require(ref.offset == i % 64 * 64 * 656 and ref.digest is None, "unexpected HSP4 address")
        for i, payload in enumerate(inputs):
            require(kv.objects[refs[64 * i].parent.key] == payload.tobytes(), "byte mismatch")
        owner.close()
        require(not kv.objects and not kv.bound and not kv.groups, "unreleased P/D state")
        calls = [stats[f"write_{k}_set_calls"] for k in ("intent", "data", "receipt")]
        require(set(calls) == {(len(inputs) + max(width, 1) - 1) // max(width, 1)}, "calls not grouped")
        require(stats.get("pd_parallel_hash_parents", 0) == (len(inputs) if workers else 0), "inactive hashing")
        return dict(width=width, workers=workers, parents=len(inputs), calls=sum(calls), keys=3 * len(inputs),
                    bytes=stats["extent_bytes_written"], borrowed=stats.get("pd_extent_borrowed_bytes", 0),
                    peak=p._window.peak, ns=ns, cpu_ns=used, minflt=faults, sha_ns=stats["write_checksum_ns"])


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("ds", type=Path)
    cli.add_argument("--parents", type=int, choices=(4, 16, 32), default=16)
    cli.add_argument("--rounds", type=int, choices=range(1, 9), default=3)
    args = cli.parse_args()
    sdk = load(args.ds)
    inputs = [history(0, i * 4096, 4096) for i in range(args.parents)]
    writer = None
    for i in range(args.rounds + 1):
        arms = [(0, 0), (1, 0), (4, 0), (4, 2), (4, 4)]
        arms = arms[i % len(arms):] + arms[:i % len(arms)]
        order = arms + arms[::-1]
        for leg, (width, workers) in enumerate(order):
            row = dict(ds=args.ds.name, round=i, leg=leg, **run(sdk, inputs, width, workers))
            if not i:
                continue
            if writer is None:
                writer = csv.DictWriter(sys.stdout, fieldnames=list(row), lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)


if __name__ == "__main__":
    main()
