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
        self.split = os.getenv("HISPARSE_READ_PLANNER") == "native"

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
        group = None
        if self.split:
            limits = [replay.context_rows if replay.requests[s.request_id].journal is not None else 2**31-1
                      for s in selections]
            group = replay.shape.page_rows, limits
        self.counts["replay_pack_ns"] += perf_counter_ns()-start
        records = self.queue.produce(plan, layer, bindings, upload=view, group=group)
        success = False
        try:
            decode = perf_counter_ns()
            prepared = []
            for i, (s, rows) in enumerate(zip(selections, records, strict=True)):
                pairs = GroupedMisses(*rows) if self.split else rows.tolist()
                if len(pairs) != len(s.misses):
                    raise AssertionError("wrong GPU miss count")
                if replay.verify:
                    raw = self.queue.host[i, 1:len(pairs)+1] if self.split else rows
                    if tuple(map(tuple, raw.tolist())) != s.misses:
                        raise AssertionError("device residency differs from the independent replay oracle")
                prepared.append(replace(s, misses=pairs))
            self.counts["consume_ns"] += perf_counter_ns()-decode
            pages = replay._fill_scoped(layer, prepared, stream)
            success = True
            return pages
        finally:
            self.queue.complete(success)
