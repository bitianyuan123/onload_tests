"""Independent D-side system diagnostics on the native index plus SHM. No DS network claims."""
import argparse
from dataclasses import asdict
import json
import os
from pathlib import Path
import sys
import time

import bw20_linear as linear
import bw21_shm
import bw23_windows
from probe_pd import require


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ds", type=Path)
    parser.add_argument("binding", type=Path)
    parser.add_argument("--seconds", type=float, required=True)
    args = parser.parse_args()
    require(1 <= args.seconds <= 120, "diagnostic duration out of range")
    path = Path(os.environ["BW23_WINDOW_DIR"])
    sys.path.insert(0, str(args.binding.resolve()))
    import rows_memory

    for name in ("COMPACT_CHUNKS", "BATCH_SCOPE", "SHARED_SNAPSHOT", "DENSE_PLAN", "COMPACT_PLAN",
                 "PHYSICAL_INDEX", "LINEAR_PLAN", "FAST_ROWS"):
        os.environ["DS_NATIVE_READ_" + name] = "1"
    os.environ.update(DS_NATIVE_READ_ASYNC_THREADS="2", DS_NATIVE_READ_CONCURRENCY="2")
    shape = linear.Shape(16, 16384, 2027, 128, 512)
    geom = bw21_shm.Shape(shape.batch, 64, shape.context, shape.chunk, shape.seed, "linear")
    with bw21_shm.admitted(args.ds.resolve(), rows_memory, geom) as (store, index, _):
        trace = [linear.window(shape, i) for i in range(shape.windows)]

        def one(i, timeline=None):
            pairs, tags = trace[i % len(trace)]
            return linear.sample(store, index, shape, pairs, tags, None, 2, True, diag_io_only=timeline is not None,
                                 timeline=timeline)

        for i in range(15):
            one(i)
        spans = []
        start = bw23_windows.mark()
        deadline = time.monotonic() + args.seconds
        count = 0
        while time.monotonic() < deadline:
            one(count, spans)
            count += 1
        bw23_windows.mark(start)
        samples = [one(i) for i in range(shape.windows)]
        require(all(r["sdk"]["read_index_async_retired"] == 2 for r in samples), "missing SHM jobs")
        with (path/"phases.private").open("x") as f:
            json.dump(dict(pid=os.getpid(), shape=asdict(shape), io_only=1, turns=count,
                           clock="CLOCK_MONOTONIC", spans=spans), f)
        print(json.dumps(dict(schema="bw24-shm-profile", pid=os.getpid(), diag_io_only=1, shape=asdict(shape),
                              samples=samples, turns=count)))


if __name__ == "__main__":
    main()
