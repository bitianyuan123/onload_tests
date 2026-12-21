"""Pair Python and native row-directory operations. No DMA, SDK RPC or GPU work."""

import argparse
import json
from statistics import median
from time import thread_time_ns

from hisparse_onload import row_io
from hisparse_onload.row_directory import Page, RowDirectory
from hisparse_onload.row_policy import runs
from .staged_c4_probe import _C4


def _measure(pair, trials, loops):
    if pair[0]() != pair[1]():
        raise AssertionError("different row plans")
    raw = [[], []]
    for trial in range(trials):
        for i in ((1, 0) if trial % 2 else (0, 1)):
            run = pair[i]
            begin = thread_time_ns()
            for _ in range(loops):
                run()
            raw[i].append(round((thread_time_ns() - begin) / loops, 1))
    return dict(python_ns=median(raw[0]), native_ns=median(raw[1]), paired_thread_ns=list(zip(*raw)))


def measure(width, trials, loops):
    import _hisparse_rows as native

    pages = [Page(None, i, 0, _C4) for i in range((width + 3) // 4)]
    keys = [(pages[i // 4], i % 4) for i in range(width)]
    others = [(page, row + 4) for page, row in keys]
    slots = {key: i for i, key in enumerate(keys)}
    hits = {key: i for i, key in enumerate(keys) if i % 3}
    consumers = {key: [(0, i)] for i, key in enumerate(keys)}
    planes = row_io.plane_layout([576, 8], width, 584)

    def operations(engine):
        directory = RowDirectory(width, engine=engine)
        repeated = RowDirectory(width, engine=engine, admission_hits=3)

        def replace():
            directory.publish(directory.reserve(keys))
            current = directory.reserve(others)
            directory.publish(current)
            return current

        return {
            "interleaved": lambda: row_io.transfer_list(slots, 584, None, engine),
            "planar": lambda: row_io.transfer_list(slots, 584, planes, engine),
            "features": lambda: (native.features if engine else runs)(consumers, hits),
            "replace_twice": replace,
            # Both arms start from the same native partition, only admission differs.
            "partition_admit": lambda: repeated.observe_native(native, consumers),
        }

    python, cpp = operations(None), operations(native)
    results = {name: _measure((run, cpp[name]), trials, loops) for name, run in python.items()}
    return dict(rows=width, trials=trials, loops=loops, tasks=results, hardware_transfer=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, nargs="+", default=[1, 4, 8, 32, 128])
    parser.add_argument("--trials", type=int, default=6)
    parser.add_argument("--loops", type=int, default=500)
    args = parser.parse_args()
    if args.loops < 1 or args.trials < 1 or not all(0 < n <= 4096 for n in args.rows):
        parser.error("positive loops and trials, between 1 and 4096 rows required")
    for n in args.rows:
        print(json.dumps(measure(n, args.trials, args.loops), sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
