"""Test-only repeated READ of one immutable indexed snapshot. Never return a cached payload."""
from contextlib import contextmanager
from time import perf_counter_ns as now

from probe_pd import require
from row_decode import DESTINATION, LAYOUTS


def validate(args):
    require(args.mode in ("client", "worker") and args.transport == "read"
            and args.processes == args.burst == args.submitters == args.cycle_windows == 1
            and args.inline and args.schedule == "batches" and args.verify_compact
            and args.layout == "interleaved" and args.pattern == "scatter"
            and not (args.gap or args.extra_pct or args.plan_trace or args.adaptive
                     or getattr(args, "row_pairs", False) or getattr(args, "capture_at", 0))
            and args.requests * args.rows <= args.plan_rows, "one fixed compact trace required for prepared plans")
    require(args.mode != "client" or args.trusted_client, "direct READ requires explicit trust")


class Prepared:
    def __init__(self, store, backend, batch, rows, indexes):
        self.store, self.backend, self.batch = store, backend, batch
        self.rows, self.indexes = rows, indexes
        self.size = batch.plan.size
        self.busy = False

    def _done(self):
        self.busy = False

    def _load(self):
        status, buf = self.backend.ReadIndexedRows(self.store.native_read_mode, self.batch)
        require(not status.is_error() and buf is not None, "preplanned READ failed")
        view = memoryview(buf).cast("B").toreadonly()
        if len(view) != self.size:
            view.release()
            raise ValueError("incomplete preplanned READ")
        return buf, view

    def acquire_indexed_rows(self, rows, indexes, source, target, bounds, capacity):
        require(self.batch is not None and not self.busy and rows is self.rows and indexes is self.indexes
                and not rows.flags.writeable and capacity == len(rows) and bounds == [self.size]
                and source == LAYOUTS["interleaved"] and target == DESTINATION, "changed or busy prepared plan")
        session = self.store._reads
        require(session.reserve_plan(self.size), "plan reservation failed")
        self.busy = True
        lease = session.acquire_plan(self.size, self._load, self._done)
        try:
            plan = self.batch.plan
            lease.spans = memoryview(plan) if self.store._span_view else plan.spans
            lease.copied = plan.copied
            lease.indexed_count = self.batch.count
            lease.indexed_pages = self.batch.pages
            return lease
        except BaseException:
            lease.release()
            raise


@contextmanager
def prepared(store, indexes, cycle, args, clock):
    if not getattr(args, "prepared", False):
        yield store
        return
    validate(args)
    require(len(cycle) == len(cycle[0]) == len(cycle[0][0]) == 1 and store.supports_native_index()
            and store.native_read_mode == args.mode and (args.mode != "client" or store._native_read_trusted),
            "one prebound immutable table required")
    task = cycle[0][0][0]
    rows = task.rows
    require(task.pairs is None and task.expected_spans is not None and not store.window_used,
            "unexpected compact input or outstanding window")
    rows.setflags(write=False)
    backend = store._native_reader.native_row_backend()
    layers = [{slot: index._table for slot, index in layer.items()} for layer in indexes]
    start = now()
    batch = backend.PlanIndexedRows(store._reads.row_domain, rows, layers, LAYOUTS["interleaved"],
                                    DESTINATION, [584 * len(rows)], len(rows))
    require(batch is not None, "fixed plan declined")
    try:
        clock["one_time_plan_ns"] = now() - start
        require(not batch.tails and batch.count == len(rows) and batch.plan.size == len(rows) * 584
                and batch.plan.intervals == task.spec["intervals"] and batch.keys == task.spec["parent_keys"]
                and batch.pages == task.spec["unique_pages"], "unexpected partial or stale fixed plan")
        reader = Prepared(store, backend, batch, rows, indexes)
        try:
            yield reader
        finally:
            reader.batch = None
            require(not reader.busy and not store.window_used, "outstanding lease during fixed-plan cleanup")
    finally:
        batch.release()


def paired_replay(replay, store, args, sources, ports):
    validate(args)
    blocks = []
    try:
        for args.prepared in (True, False, False, True):
            block = replay(store, args, sources, ports)
            require(not blocks or block["trace_sha256"] == blocks[0]["trace_sha256"], "ABBA input drift")
            blocks.append(block)
    finally:
        args.prepared = False
    return dict(status="pass", experiment="prepared-abba", blocks=blocks)
