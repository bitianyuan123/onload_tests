"""Measure Python overhead with no I/O and with an artificial fixed wait per call."""

import json
import platform

from compare_shared import compare
from test_shared_decode import fixture


def measure(rows, delay_us, reverse):
    variants = {"serial": ("serial", 1), "locked": ("threads", 1), "threads": ("threads", 2),
                "batch": ("batch", 2), "sharded": ("sharded", 2)}
    order = list(variants)
    if reverse:
        order.reverse()
    records = {name: fixture("worker", *variants[name], rows=rows, steps=128, delay_us=delay_us, warmup=8)
               for name in order}
    results = compare(records)
    return dict(rows=rows, delay_us=delay_us, order=order, digest=records["serial"]["digest"],
                samples={name: [[s["wall_ns"], s["cpu_ns"]] for s in records[name]["samples"]] for name in order},
                results=results)


if __name__ == "__main__":
    print(json.dumps(dict(machine=platform.machine(), source="Python SDK fixture, 2 requests, no DS Worker or URMA",
                          columns=["wall_ns", "process_cpu_ns"], warmup=8, steps=128,
                          runs=[measure(n, us, reverse) for n in (1, 16) for us in (0, 500)
                                for reverse in (False, True)])))
