"""CPU only. One end's validated WRITE planning on C4 layouts, excluding RPC, DMA and KV reads."""

import argparse
import json
from statistics import median
from time import perf_counter_ns
from types import SimpleNamespace

from hisparse_onload import owner_gather as gather
from hisparse_onload.multirail import RailLimits
from hisparse_onload.owner_aggregation import Aggregation


def measure(objects=32, cache_spans=0, patterns=1, rounds=9, iterations=120):
    if (objects not in (4, 32) or not 0 <= cache_spans <= 65536 or not 1 <= patterns <= 64
            or not 1 <= rounds <= 100 or not 1 <= iterations <= 10000):
        raise ValueError("invalid probe dimensions")
    rails = ("first", "second")
    provider = SimpleNamespace(rails=rails, limits=(RailLimits(8192, 4, 8, True),) * 2, max_wr_bytes=8192,
                               max_src_sge=4, owner_aggregation=Aggregation(mode="vector"))
    bound = objects * 584
    legacy = not hasattr(gather, "_GeometryPlans")
    if legacy and cache_spans:
        raise ValueError("the pre-cache baseline only supports --cache-spans 0")
    cache = None if legacy else gather._GeometryPlans(cache_spans)
    fixtures = []
    for shift in range(patterns):
        entries = []
        for i in range(objects):
            row = (i + shift) % 64
            spans = [[576 * row, 584 * i, 576], [36864 + 8 * row, 584 * i + 576, 8]]
            entries.append([str(i), 37440, "digest", spans, [rails[int(i >= objects // 2)]]])
        fixtures.append(entries)

    def build(entries):
        if legacy:
            return gather._plan(provider, entries, bound, 64), False
        return gather._prepare(provider, entries, bound, 64, cache)

    for entries in fixtures:
        (_, _, expected, batch), _ = build(entries)
        if (batch.packed or batch.nbytes != bound or len(batch.writes) != objects // 2
                or set(expected) != set(rails) or any(c != dict(posted_wrs=objects // 4, posted_bytes=bound // 2,
                                                               posted_sges=objects) for c in expected.values())):
            raise ValueError("unexpected aggregate counters")
        spans = []
        for wr in batch.writes:
            dst = wr.dst_offset
            for (i, src), size in wr.src_sges:
                spans.append((i, src, dst, size, rails[wr.rail]))
                dst += size
        if spans != [(i, src, dst, size, names[0]) for i, (_, _, _, rows, names) in enumerate(entries)
                     for src, dst, size in rows]:
            raise ValueError("unexpected source, destination or rail")
    samples = []
    hits = 0
    for turn in range(rounds):
        start = perf_counter_ns()
        for index in range(iterations):
            _, hit = build(fixtures[(turn * iterations + index) % patterns])
            hits += hit
        samples.append((perf_counter_ns() - start) / iterations / 1000)
    return dict(status="CPU_PLAN_ONLY", objects=objects, patterns=patterns, bytes=bound,
                cache_spans=cache_spans, legacy=legacy, hits=hits, attempts=rounds * iterations,
                round_mean_us=[round(x, 3) for x in samples], median_us=round(median(samples), 3))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name, value in (("objects", 32), ("patterns", 1), ("cache-spans", 0), ("rounds", 9), ("iterations", 120)):
        parser.add_argument("--" + name, type=int, default=value)
    print(json.dumps(measure(**vars(parser.parse_args())), sort_keys=True))
