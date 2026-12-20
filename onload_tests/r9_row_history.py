"""Reconstruct the R4 synthetic selection and compare equal-payload DRAM policies offline."""

from collections import Counter, OrderedDict
import json

from .replay_workload import ReplaySpec, run_replay


TRACE_ID = "0b01f34921588988582df8a43d252481e298654d1f724968e2bd6ec95c47299d"
SCHEDULE_ID = "e7bcf0c5f35d28878b09d1f6a79e4b0f55efa2cf18e3dd6b18135cccb63117aa"
SPEC = ReplaySpec(requests=32, steps=80, layers=4, context_rows=512, topk=8, hot_rows=16,
                  pattern="hotspot", hotspot_fraction=0.9, seed=86243)
BATCH_SIZE = 4
BATCHES_PER_WAVE = SPEC.steps * SPEC.layers
PAGE_ROWS = 16
ROW_BYTES = 256
HISTORY_ENTRIES = 4096


class Trace:
    decode_steps = SPEC.steps

    def __init__(self):
        self.batches: list[dict[tuple[int, int, int], list[int]]] = []
        self.hbm_hits = self.hbm_misses = self.decode_misses = 0

    def admit(self, rid):
        pass

    def release(self, rid):
        pass

    def layer(self, layer, selections):
        items = {}
        for choice in selections:
            self.hbm_hits += len(choice.rows) - len(choice.misses)
            self.hbm_misses += len(choice.misses)
            for row, _ in choice.misses:
                if row >= SPEC.context_rows:
                    self.decode_misses += 1
                    continue
                page, offset = divmod(row, PAGE_ROWS)
                items.setdefault((choice.request_id, layer, page), []).append(offset)
        self.batches.append(items)

    def summary(self):
        pages = Counter(page for batch in self.batches for page in batch)
        rows = Counter((*page, row) for batch in self.batches for page, offsets in batch.items() for row in offsets)
        return dict(case="synthetic_reconstruction", trace_id=TRACE_ID, batch_schedule_id=SCHEDULE_ID,
                    batch_layers=len(self.batches), hbm_hits=self.hbm_hits, hbm_misses=self.hbm_misses,
                    excluded_decode_misses=self.decode_misses, prefill_page_visits=sum(pages.values()),
                    prefill_rows=sum(rows.values()), distinct_pages=len(pages), distinct_rows=len(rows),
                    reused_pages=sum(n > 1 for n in pages.values()), reused_rows=sum(n > 1 for n in rows.values()))


def replay():
    """Ordered misses to immutable prefill pages, including warm-up. Never read a field log."""
    trace = Trace()
    result = run_replay(SPEC, trace, max_active=BATCH_SIZE, batch_size=BATCH_SIZE)
    if result["trace_id"] != TRACE_ID or result["batch_schedule_id"] != SCHEDULE_ID:
        raise ValueError("R4 workload fingerprint changed. Do not compare this reconstruction.")
    if (trace.hbm_hits, trace.hbm_misses, len(trace.batches)) != (30106, 51814, 2560):
        raise ValueError("R4 HBM residency or batch totals changed")
    return trace


def model(trace, granularity, kib, threshold):
    """LRU with one or two observations per unit. Each nonempty layer batch probes before insertion."""
    if granularity not in ("row", "page") or type(kib) is not int or type(threshold) is not int or threshold not in (1, 2):
        raise ValueError("invalid cache model")
    size = ROW_BYTES * (PAGE_ROWS if granularity == "page" else 1)
    cap = kib * 1024 // size
    if cap < 1:
        raise ValueError("payload budget cannot fit a cache unit")
    live, history = OrderedDict(), OrderedDict()
    hits = total = fills = full = batches = bypass = misses = 0
    for i, items in enumerate(trace.batches):
        if i % BATCHES_PER_WAVE == 0:
            live.clear()
            history.clear()
        if not items:
            continue
        if granularity == "page":
            demand = {page: len(offsets) for page, offsets in items.items()}
        else:
            demand = {(*page, row): 1 for page, offsets in items.items() for row in offsets}
        cold = []
        for key, n in demand.items():
            total += n
            if key in live:
                live.move_to_end(key)
                hits += n
            else:
                cold.append(key)
        batches += 1
        full += not cold
        misses += len(cold)
        for key in cold:
            count = history.pop(key, 0) + 1
            if count < threshold:
                bypass += demand[key] * ROW_BYTES
                history[key] = count
                if len(history) > HISTORY_ENTRIES:
                    history.popitem(last=False)
                continue
            if len(live) == cap:
                live.popitem(last=False)
            live[key] = True
            fills += 1
    return dict(case="lru_payload_model", unit=granularity, capacity_kib=kib, observations=threshold,
                hit_rows=hits, demand_rows=total, full_hit_batches=full, nonempty_batches=batches,
                fill_bytes=fills * size, cold_bytes=misses * size, exact_bypass_cold_bytes=fills * size + bypass,
                cold_demand_bytes=(total - hits) * ROW_BYTES, physical_transport_verified=False)


def main():
    trace = replay()
    print(json.dumps(trace.summary(), sort_keys=True))
    for unit in ("page", "row"):
        for kib in (64, 256, 1024):
            for threshold in (1, 2):
                print(json.dumps(model(trace, unit, kib, threshold), sort_keys=True))


if __name__ == "__main__":
    main()
