"""Validate the P/D switches with real SDK indexed reads and the existing SHM binding."""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import sys
from unittest.mock import patch

import bw21_shm
import test_adaptive_decode as transport
from bw30_life import flags
from hisparse_onload.testing import ConfirmedKVFixture
from probe_pd import require


def run(ds, module, arm, steps):
    events = Counter()

    class Confirmed(ConfirmedKVFixture):
        def set_immutable_batch_confirmed(self, entries, **options):
            reply = super().set_immutable_batch_confirmed(entries, **options)
            events["controls"] += sum(".pd-" in key for key, _ in entries)
            return reply

    class Producer(transport.LocalEndpoint, Confirmed):
        pass

    class Consumer(transport.Endpoint, Confirmed):
        pass

    shape = bw21_shm.Shape(4, 64, 16384, 128, 2027, "random")
    with (patch.dict(os.environ, flags(arm)), patch.object(transport, "LocalEndpoint", Producer),
          patch.object(transport, "Endpoint", Consumer)):
        result = bw21_shm.measure(ds, module, shape, steps, 4)
    require((events["controls"] > 0) == (arm == "all"), "PD control path not exercised")
    return dict(arm=arm, controls=events["controls"], steps=steps, trace=result["trace"],
                shape=result["shape"], index_bytes=result["index_bytes"], stages=result["stages"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ds", required=True, type=Path)
    parser.add_argument("--binding", required=True, type=Path)
    parser.add_argument("--steps", type=int, default=128)
    args = parser.parse_args()
    require(args.steps >= 1, "no replay")
    sys.path.insert(0, str(args.binding))
    import rows_memory

    rows = [run(args.ds, rows_memory, arm, args.steps) for arm in ("base", "all")]
    require(rows[0]["trace"] == rows[1]["trace"] and rows[0]["index_bytes"] == rows[1]["index_bytes"],
            "SHM replay paired different traces or native table sizes")
    print(json.dumps(rows))


if __name__ == "__main__":
    main()
