"""Diagnostic client tracing for the historical Lab harness."""

from collections import deque
from contextlib import ExitStack
from threading import Lock, get_native_id, local
from time import perf_counter_ns, thread_time_ns


class _NativeTimer:
    def __init__(self, client, frame):
        self._target = client
        self._frame = frame

    def __getattr__(self, name):
        method = getattr(self._target, name)
        if name not in ("ReadIntervals", "ReadPackedIntervals", "GetReadOnlyBuffers"):
            return method

        def call(*args, **kwargs):
            frame = getattr(self._frame, "active", None)
            if frame is None:
                return method(*args, **kwargs)
            cpu, start = thread_time_ns(), perf_counter_ns()
            try:
                return method(*args, **kwargs)
            finally:
                frame["binding_ns"] += perf_counter_ns() - start
                frame["binding_cpu_ns"] += thread_time_ns() - cpu
                frame["binding_calls"] += 1
                frame["binding"] = name
        return call


class ClientTrace:
    """Bounded, key-free diagnostic samples; attach to an otherwise idle lab reader."""

    def __init__(self, store, limit=16384):
        if type(limit) is not int or not 1 <= limit <= 1_000_000:
            raise ValueError("invalid trace capacity")
        self.reader = store._reader
        self.lock = Lock()
        self.samples = deque(maxlen=limit)
        self.dropped = 0
        self._frame = local()
        self._restore = None

    def snapshot(self):
        with self.lock:
            return [sample.copy() for sample in self.samples]

    def _measure(self, operation, target):
        def wrapped(*args, **kwargs):
            items = args[0] if args else kwargs.get("intervals" if operation == "interval" else "keys")
            detailed = isinstance(items, (list, tuple))
            sample = dict(kind=operation, tid=get_native_id(), ok=False, keys=None, ranges=None, bytes=None, native_calls=None,
                          binding=None, binding_calls=0, binding_ns=0, binding_cpu_ns=0)
            previous = getattr(self._frame, "active", None)
            self._frame.active = sample
            cpu, start = thread_time_ns(), perf_counter_ns()
            result = None
            try:
                result = target(*args, **kwargs)
                sample["ok"] = True
                return result
            finally:
                elapsed, used = perf_counter_ns() - start, thread_time_ns() - cpu
                self._frame.active = previous
                sample.update(start_ns=start, wall_ns=elapsed, thread_cpu_ns=used)
                if operation == "interval" and detailed and sample["ok"]:
                    sample.update(keys=len({k for k, _, _ in items}), ranges=len(items),
                                  bytes=sum(n for _, _, n in items))
                elif operation == "page" and detailed:
                    sample["keys"] = len(items)
                if sample["binding_calls"]:
                    sample["native_calls"] = sample["binding_calls"]
                else:
                    sample.update(binding_calls=None, binding_ns=None, binding_cpu_ns=None,
                                  native_calls=getattr(result, "native_calls", None))
                with self.lock:
                    self.dropped += int(len(self.samples) == self.samples.maxlen)
                    self.samples.append(sample)
        return wrapped

    def __enter__(self):
        reader = self.reader
        if self._restore is not None or getattr(reader, "_lab_trace_attached", False):
            raise RuntimeError("an SDK trace is already active on this reader")
        with ExitStack() as stack:
            def install(name, value):
                had = name in vars(reader)
                previous = vars(reader).get(name)
                setattr(reader, name, value)
                if had:
                    stack.callback(setattr, reader, name, previous)
                else:
                    stack.callback(delattr, reader, name)

            install("_lab_trace_attached", True)
            if hasattr(reader, "_client"):
                install("_client", _NativeTimer(reader._client, self._frame))
            for name, kind in (("read_intervals", "interval"), ("get_read_only_buffers", "page")):
                target = getattr(reader, name, None)
                if callable(target):
                    install(name, self._measure(kind, target))
            self._restore = stack.pop_all()
        return self

    def __exit__(self, *_):
        self._restore.close()
        self._restore = None
