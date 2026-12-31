"""One caller, one indexed read, one CUDA stream per group of mapped windows."""

from threading import Lock

from .ops import Completion


class _StreamGroup:
    def __init__(self, key, owner):
        self.key = key
        self.owner = owner
        self.lock = Lock()
        self.count = 0
        self.sealed = False
        self.error = self.tail = None

    def accepting(self):
        return not self.sealed and self.count < self.owner.width

    def attach(self, ticket):
        with self.lock:
            if not self.accepting():
                return False
            self.count += 1
            self.tail = ticket._event
            ticket._event = self
            return True

    def synchronize(self, profile=None, stage=None, window=None):
        with self.lock:
            if not self.sealed:
                self.sealed = True
                self.owner.attempts += 1
                try:
                    if profile is None:
                        self.tail.synchronize()
                    else:
                        profile.event(stage, self.tail.synchronize, window)
                except BaseException as error:
                    self.owner.failures += 1
                    self.error = error
                    raise
                self.tail = None
            if self.error is not None:
                raise self.error


class WindowFences:
    def __init__(self, width):
        self.width = width
        self.current = None
        self.attempts = self.events = self.failures = 0

    def attach(self, job, ticket, stream):
        if type(ticket) is not Completion or ticket._event is None or not hasattr(stream, "cuda_stream"):
            self.current = None
            return
        key = (stream.device, stream.cuda_stream)
        group = self.current
        if group is None or group.key != key or not group.attach(ticket):
            self.current = group = _StreamGroup(key, self)
            group.attach(ticket)
        job._stream_group = group
        self.events += 1

    def finish(self, tx):
        self.current = None
        if tx.profile:
            with tx._lock:
                tx._counts["read_row_gpu_groups"] += self.attempts
                tx._counts["read_row_gpu_events"] += self.events
                tx._counts["read_row_gpu_wait_failures"] += self.failures
                if not self.failures:
                    tx._counts["read_row_gpu_waits_saved"] += self.events - self.attempts
