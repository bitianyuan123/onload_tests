"""Time planning, span export and grant release with the checked-out CPU binding. No DMA."""
import argparse
import json
import os
from pathlib import Path
import statistics
import sys
from time import perf_counter_ns as ns
from types import SimpleNamespace


from indexed_bandwidth import inputs
from row_decode import DESTINATION, LAYOUTS


def one(client, pages, count, pattern, iterations):
    domain = client.NewRowDomain()
    scope = domain.scope()
    table = domain.table(64)
    layers = [{0: table}]
    layout = LAYOUTS["interleaved"]
    for parent in range(pages // 64):
        grant = scope.parent(str(parent), layout[1] * 64, layout[1])
        for slot in range(64):
            table.set(parent * 64 + slot, grant, slot * layout[1], (1 << 64) - 1)
    shape = SimpleNamespace(requests=1, rows=count, pages=pages, pattern=pattern, seed=2026)
    bank = [inputs(shape, step)[0] for step in range(8)]
    use_view = os.getenv("DS_NATIVE_READ_SPAN_VIEW") == "1"
    samples = []
    for i in range(iterations + 8):
        rows = bank[i % len(bank)]
        started = ns()
        batch = client.PlanIndexedRows(domain, rows, layers, layout, DESTINATION, [count * 584], count)
        if batch is None:
            raise ValueError("plan declined, use a shape within the per-extent interval limit")
        plan = batch.plan
        planned = ns()
        spans = memoryview(plan) if use_view else plan.spans
        exported = ns()
        batch.release()
        released = ns()
        if len(spans) != count * 48 or plan.size - plan.extra_bytes != count * 584:
            raise ValueError("bad span table or unique byte count")
        if i >= 8:
            samples.append(dict(total=released - started, plan=planned - started, export=exported - planned,
                                release=released - exported, intervals=plan.intervals, extra_bytes=plan.extra_bytes,
                                **plan.phase_ns))
        del batch, plan, spans
    table.clear()
    if not scope.close():
        raise RuntimeError("undrained plan")
    def quantile(k, q):
        return sorted(sample[k] for sample in samples)[(q * len(samples) - 1) // 100]
    return dict(pages=pages, rows=count, pattern=pattern, samples=iterations, clock="ns",
                transport="none", p50={k: statistics.median(s[k] for s in samples) for k in samples[0]},
                p95_total=quantile("total", 95), p99_total=quantile("total", 99))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binding-dir", type=Path, required=True)
    parser.add_argument("--cycles", type=int, default=129)
    args = parser.parse_args()
    if not 10 <= args.cycles <= 4096:
        parser.error("use 10..4096 cycles")
    sys.path.insert(0, str(args.binding_dir.resolve(strict=True)))
    import rows_memory
    if Path(rows_memory.__file__).resolve().parent != args.binding_dir.resolve():
        raise RuntimeError("wrong CPU binding")
    sdk = rows_memory.KVClient()
    settings = {k: os.environ.get("DS_NATIVE_READ_" + k, "0") for k in
                ("RADIX_SORT", "DENSE_PLAN", "SPAN_VIEW", "PLAN_TRACE", "COALESCE_GAP", "MAX_EXTRA_PCT")}
    for pages, count, pattern in ((128, 64, "scatter"), (128, 256, "scatter"), (2048, 744, "random"),
                                  (2048, 8192, "scatter"), (4096, 8192, "random")):
        print(json.dumps(dict(settings=settings, **one(sdk, pages, count, pattern, args.cycles)), sort_keys=True))
