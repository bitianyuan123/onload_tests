"""Optional caller-thread timings. A nested stage is included in its parent's elapsed time."""

from collections import Counter
from threading import Lock
from time import perf_counter_ns, thread_time_ns

from . import ops


class ReadStages:
    _LIMIT = 16384

    def __init__(self, *, timeline=False, prefix="read_stage_"):
        self._prefix = prefix
        self._lock = Lock()
        self._counts = Counter()
        self._records = [] if timeline else None
        self._pipelines = self._seen = 0

    def pipeline(self):
        if self._records is not None:
            with self._lock:
                self._pipelines += 1
                return self._pipelines
        return None

    def window(self, pipeline, rows, start):
        with self._lock:
            self._seen += 1
            if self._seen > self._LIMIT:
                return None
            item = dict(pipeline=pipeline, window=self._seen, rows=rows, issue_start_ns=start)
            self._records.append(item)
            return item

    def windows(self):
        if self._records is None:
            return None
        with self._lock:
            return dict(clock="perf_counter_ns", limit=self._LIMIT, seen=self._seen,
                        dropped=self._seen - len(self._records), records=[dict(r) for r in self._records])

    @staticmethod
    def start():
        return perf_counter_ns(), thread_time_ns()

    def finish(self, name, start):
        cpu = thread_time_ns() - start[1]
        wall = perf_counter_ns() - start[0]
        key = self._prefix + name
        with self._lock:
            self._counts[key + "_calls"] += 1
            self._counts[key + "_wall_ns"] += wall
            self._counts[key + "_cpu_ns"] += cpu

    def call(self, name, fn, *args, **kwargs):
        start = self.start()
        try:
            return fn(*args, **kwargs)
        finally:
            self.finish(name, start)

    def event(self, name, synchronize, window):
        start = self.start()
        if window is not None:
            window.setdefault("event_start_ns", start[0])
        try:
            synchronize()
            if window is not None:
                window["event_end_ns"] = perf_counter_ns()
                window["events"] = window.get("events", 0) + 1
        finally:
            self.finish(name + "_event", start)

    def wait(self, ticket, name="ticket", window=None):
        start = self.start()
        try:
            if type(ticket) is ops.Completion:
                ticket._wait(self, name, window)
            else:
                ticket.wait()
        finally:
            self.finish(name, start)

    def snapshot(self):
        with self._lock:
            return dict(self._counts)
