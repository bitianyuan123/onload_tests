"""Time verification of a fixed synthetic receive window. No SDK call or transport."""
import hashlib
import statistics
from time import perf_counter_ns
from types import SimpleNamespace

from indexed_bandwidth import plans, verify_payload


def compare(rows, gap, percent):
    args = SimpleNamespace(rows=rows, pages=2048, requests=1, schedule="batches", submitters=1,
                           pattern="scatter", burst=1, plan_rows=8192, gap=gap, extra_pct=percent,
                           layout="interleaved", seed=2026)
    tasks = []
    for compact in (False, True):
        args.verify_compact = compact
        tasks.append(plans(args, 0, hashlib.sha256())[0][0])
    expected = tasks[1]
    for task in tasks:
        task.lease = SimpleNamespace(view=memoryview(bytes(expected.expected)),
                                     spans=expected.expected_spans.tobytes())
    samples = [[], []]
    for step in range(21):
        for variant in (step % 2, 1 - step % 2):
            start = perf_counter_ns()
            verify_payload(tasks[variant])
            samples[variant].append(perf_counter_ns() - start)
    return [statistics.median(values[4:]) for values in samples]


if __name__ == "__main__":
    print("rows,gap,generic_p50_ns,compact_p50_ns")
    for count, gap_bytes, extra_pct in ((256, 0, 0), (8192, 0, 0), (8192, 584, 50)):
        print(count, gap_bytes, *compare(count, gap_bytes, extra_pct), sep=",")
