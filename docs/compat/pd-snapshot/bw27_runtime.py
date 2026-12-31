"""BW27 diagnostics only. Hold frozen private pages until an explicit visibility barrier."""

from pathlib import Path
from time import monotonic_ns


class LocalUntilBarrier:
    def __init__(self, seals, pages, budget):
        if not seals.depth or seals.pending or not 0 < pages <= 1024 or budget <= 0:
            raise ValueError("expected an empty async writer and a bounded private cache")
        self.inner, self.depth = seals, seals.depth
        self.pages, self.budget = pages, budget
        self.groups = []
        self.queued = self.held = self.flushed = self.peak = 0

    def accepts(self, tail):
        return self.inner.accepts(tail)

    def submit_many(self, updates):
        updates = list(updates)
        if not updates or any(not tail.complete or not self.accepts(tail) for tail, _, _ in updates):
            raise ValueError("only complete private pages may be retained")
        size = sum(tail.size for tail, _, _ in updates)
        if self.queued + len(updates) > self.pages or self.held + size > self.budget:
            raise BufferError("private cache diagnostic budget exceeded")
        self.groups.append(updates)
        self.queued += len(updates)
        self.held += size
        self.peak = max(self.peak, self.held)

    def submit(self, *args):
        self.submit_many([args])

    def poll(self, *, drain=False, store=None):
        if drain or store is not None:
            while self.groups:
                group = self.groups.pop(0)
                self.inner.submit_many(group)
                self.held -= sum(tail.size for tail, _, _ in group)
                self.flushed += len(group)
        self.inner.poll(drain=drain, store=store)

    def drain_store(self, store):
        self.poll(store=store)

    def drain(self):
        self.poll(drain=True)

    def close(self):
        try:
            self.drain()
        finally:
            self.inner.close()

    @property
    def notify_stats(self):
        return self.inner.notify_stats

    def timeline_snapshot(self):
        return self.inner.timeline_snapshot()

    def verify(self):
        if self.groups or self.held or self.flushed != self.pages or self.inner.pending:
            raise ValueError("not all private pages reached the visibility barrier")
        return dict(pages=self.pages, peak_payload_bytes=self.peak, flushed=self.flushed)


def configure(case, source):
    if case.mode not in ("local", "remote") or case.batch < 4 or case.steps != 128 or case.context % 64:
        raise ValueError("local-until-barrier requires aligned DS requests, B>=4, 128 steps")
    writer = source.guard.writes
    expected = case.batch * 2
    budget = expected * 64 * case.row_bytes
    if source.public.tail_pool.capacity < budget:
        raise BufferError("tail pool cannot hold this diagnostic")
    writer.seals = LocalUntilBarrier(writer.seals, expected, budget)
    return writer.seals


def signal_step(folder, step):
    # The collector never holds the inference stream at a boundary.
    path = Path(folder) / "trigger"
    tmp = path.with_suffix(".tmp")
    tmp.write_text(f"{step} {monotonic_ns()}")
    tmp.replace(path)
