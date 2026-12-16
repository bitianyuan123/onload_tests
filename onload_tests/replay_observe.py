"""Sparse, synchronous-boundary observations from a replay's actual dispatch thread."""

import gc
import resource
from time import perf_counter_ns, process_time_ns, thread_time_ns

import torch


class LayerObserver:
    def __init__(self, every, layers):
        if not 1 <= every <= 1_000_000:
            raise ValueError("HISPARSE_REPLAY_OBSERVE_EVERY must be in [0, 1000000]")
        self.every = every
        self.layers = layers
        self.events = None

    def selected(self, ordinal):
        group, offset = divmod(ordinal, self.every)
        return offset == group % self.every

    def begin(self, detail, ordinal, stream, defer):
        self.detail = detail
        detail.update(observe_ordinal=ordinal, observe_batch=ordinal // self.layers)
        self.use_events = stream is not None and not defer
        detail["observe_cuda_skipped"] = int(stream is not None and defer)
        if self.use_events and self.events is None:
            self.events = [torch.cuda.Event(enable_timing=True) for _ in range(3)]
        self.gc_start = None
        self.gc_count = self.gc_ns = 0
        self.usage = resource.getrusage(resource.RUSAGE_THREAD)
        self.cpu = thread_time_ns()
        self.process = process_time_ns()
        gc.callbacks.append(self._gc)

    def _gc(self, phase, _info):
        if phase == "start":
            self.gc_start = perf_counter_ns()
        elif self.gc_start is not None:
            self.gc_ns += perf_counter_ns() - self.gc_start
            self.gc_count += 1
            self.gc_start = None

    def mark(self, index, stream):
        if self.use_events:
            self.events[index].record(stream)

    def finish(self, complete):
        gc.callbacks.remove(self._gc)
        usage = resource.getrusage(resource.RUSAGE_THREAD)
        detail, self.detail = self.detail, None
        detail.update(observe_main_cpu_ns=thread_time_ns() - self.cpu,
                      observe_process_cpu_ns=process_time_ns() - self.process,
                      observe_voluntary_switches=usage.ru_nvcsw - self.usage.ru_nvcsw,
                      observe_involuntary_switches=usage.ru_nivcsw - self.usage.ru_nivcsw,
                      observe_gc_count=self.gc_count, observe_gc_ns=self.gc_ns)
        if complete and self.use_events:
            start, index, end = self.events
            detail.update(observe_cuda_index_ns=round(start.elapsed_time(index) * 1e6),
                          observe_cuda_compute_ns=round(index.elapsed_time(end) * 1e6),
                          observe_cuda_attention_ns=round(start.elapsed_time(end) * 1e6))
