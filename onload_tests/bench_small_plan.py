"""Interleave the two address planners in a standalone, single-threaded process."""

import json
from statistics import median
from timeit import Timer

import numpy as np

from hisparse_onload import layout


def measure(rows, pairs, repeats=7, calls=1500):
    args = (rows, rows, pairs, 2 * rows.page_bytes, 2 * rows.page_bytes)
    timer = Timer(lambda: layout.compile_spans(*args))
    samples = [[], []]
    previous = layout._SMALL_PLAN
    try:
        layout._SMALL_PLAN = False
        reference = layout.compile_spans(*args)
        for enabled in (False, True):
            layout._SMALL_PLAN = enabled
            np.testing.assert_array_equal(layout.compile_spans(*args), reference)
            timer.timeit(200)
        for trial in range(repeats):
            for mode in (trial % 2, 1 - trial % 2):
                layout._SMALL_PLAN = bool(mode)
                samples[mode].append(round(timer.timeit(calls) * 1e9 / calls, 2))
    finally:
        layout._SMALL_PLAN = previous
    return dict(calls=calls, vector_ns=samples[0], small_enabled_ns=samples[1],
                median_speedup=median(samples[0]) / median(samples[1]))


def main():
    linear = layout.RowLayout.linear(64, 576, 37440)
    c4 = layout.RowLayout(64, 37440, (layout.Segment(0, 576, 576), layout.Segment(36864, 8, 8)))
    for label, rows in (("linear", linear), ("C4", c4)):
        for kind in ("list", "ndarray"):
            for count in (1, 2, 4, 16):
                pairs = [((17 * i + 63) % 128, i) for i in range(count)]
                if kind == "ndarray":
                    pairs = np.asarray(pairs, dtype=np.int64)
                print(json.dumps(dict(layout=label, kind=kind, count=count, **measure(rows, pairs))))


if __name__ == "__main__":
    main()
