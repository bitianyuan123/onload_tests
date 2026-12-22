"""Feed CPU replay traces through the same device admission interface as a GPU producer."""
from dataclasses import dataclass, replace
import os
from time import perf_counter_ns

import torch

from hisparse_onload.miss_queue import MissQueue


@dataclass(slots=True)
class GroupedMisses:
    count: int
    pages: dict
    journal: list

    def __len__(self):
        return self.count


class ReplayMisses:
    def __init__(self, replay, width):
        self.queue = MissQueue(replay.device, slots=replay.gpu_targets.capacity, layers=replay.layers,
                               hot_rows=replay.hot_rows, width=width)
        self.source = torch.empty((self.queue.slots, width, 2), dtype=torch.int32,
                                  pin_memory=replay.device.type == "cuda")
        self.device = torch.empty_like(self.source, device=replay.device)
        self.counts = self.queue.counts
        self.split = None
        if os.getenv("HISPARSE_READ_PLANNER") == "native":
            from _hisparse_read_plan import split_misses
            self.split = split_misses

    def fill(self, replay, layer, selections, stream):
        start = perf_counter_ns()
        n, k = len(selections), len(selections[0].rows)
        if k > self.queue.width or any(len(s.rows) != k or len(s.slots) != k for s in selections):
            raise ValueError("miss queue needs a uniform top-k within capacity")
        if stream != self.queue.stream:
            raise RuntimeError("miss queue stream changed")
        growing = getattr(replay, "decode_steps", 0)
        bindings = [(replay.gpu_targets.slot(s.request_id), replay.context_rows + (s.step if growing else 0))
                    for s in selections]
        view = self.source.view(-1)[:2*n*k].view(n, k, 2)
        plan = self.device.view(-1)[:2*n*k].view(n, k, 2)
        trace = view.numpy()
        for i, s in enumerate(selections):
            trace[i, :, 0], trace[i, :, 1] = s.rows, s.slots
        self.counts["replay_pack_ns"] += perf_counter_ns()-start
        records = self.queue.produce(plan, layer, bindings, upload=view)
        success = False
        try:
            decode = perf_counter_ns()
            prepared = []
            for s, rows in zip(selections, records, strict=True):
                if len(rows) != len(s.misses) or replay.verify and tuple(map(tuple, rows.tolist())) != s.misses:
                    raise AssertionError("device residency differs from the independent replay oracle")
                if self.split and len(rows):
                    journal = replay.requests[s.request_id].journal
                    bound = replay.context_rows if journal is not None else 2**31-1
                    pairs = GroupedMisses(len(rows), *self.split(rows, replay.shape.page_rows, bound))
                    self.counts["native_groups"] += 1
                else:
                    pairs = rows.tolist()
                prepared.append(replace(s, misses=pairs))
            self.counts["consume_ns"] += perf_counter_ns()-decode
            pages = replay._fill_scoped(layer, prepared, stream)
            success = True
            return pages
        finally:
            self.queue.complete(success)
