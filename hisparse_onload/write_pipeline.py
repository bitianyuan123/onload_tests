"""Bound independent private page writes and return only a complete set of receipts."""

from collections import deque
from concurrent.futures import ThreadPoolExecutor
import os
from threading import Lock
from time import perf_counter_ns

from .ops import DrainError
from .async_seal import DeferredSeals


class WritePipeline:
    def __init__(self, depth=None):
        if depth is None:
            value = os.getenv("HISPARSE_WRITE_PIPELINE", "0")
            if value not in ("0", "1", "2", "4"):
                raise ValueError("HISPARSE_WRITE_PIPELINE must be 0, 1, 2 or 4")
            depth = int(value)
        if type(depth) is not int or depth not in (0, 1, 2, 4):
            raise ValueError("write pipeline depth must be 0, 1, 2 or 4")
        self.depth = depth
        self.seals = DeferredSeals()
        self._group = Lock()
        self._pool = None

    def close(self):
        with self._group:
            if self._pool is not None:
                self._pool.shutdown(wait=True)
                self._pool = None

        self.seals.close()

    def write_layers(self, transfer, op_id, layers, layout, pairs, size, *, tail_valid=None, complete=False,
                     base_store=None, storage_layout=None):
        """Write independent (role, source, base_ref) entries for one private page."""
        def entries():
            for role, source, base in layers:
                options = dict(base_ref=base)
                if base_store is not None and base is not None:
                    options["base_store"] = base_store
                if complete and self.seals.accepts(base):
                    options.update(tail_valid=(1 << layout.page_rows) - 1, tail_exclusive=True, defer_seal=True)
                elif tail_valid is not None:
                    options.update(tail_valid=tail_valid, tail_exclusive=True)
                yield role, transfer, (op_id + role, source, layout, storage_layout or layout, pairs, size), options

        return self.write_entries(transfer, entries(), size)

    def write_entries(self, transfer, entries, size):
        """Each entry has a unique key, a writer sharing the window, positional arguments and options."""
        if not self.depth:
            return {key: writer.write(*args, **options) for key, writer, args, options in entries}
        with self._group:
            return self._write_group(transfer, entries, size)

    def _write_group(self, transfer, entries, size):
        store = transfer.store
        depth = min(self.depth, (store.window_bytes - store.window_used) // (2 * size))
        if depth == 1 and self.depth > 1:
            depth = 0
        if depth and self._pool is None:
            self._pool = ThreadPoolExecutor(self.depth, thread_name_prefix="kv-write")
        pending = deque()
        refs = {}
        pages = bypass = peak = waiting = 0

        def reap():
            nonlocal waiting
            role, future = pending[0]
            start = perf_counter_ns() if transfer.profile else 0
            try:
                refs[role] = future.result()
            finally:
                if future.done():
                    pending.popleft()
                if transfer.profile:
                    waiting += perf_counter_ns() - start

        try:
            for role, writer, args, options in entries:
                while pending and (len(pending) >= depth or store.window_bytes - store.window_used < 2 * size):
                    reap()
                if depth and store.window_bytes - store.window_used >= 2 * size:
                    try:
                        future = writer.write(*args, executor=self._pool, **options)
                    except BufferError:
                        # The foreground has no commit to retry. Drain outstanding pinned/window reservations.
                        if not pending:
                            raise
                        while pending:
                            reap()
                    else:
                        pending.append((role, future))
                        pages += 1
                        peak = max(peak, len(pending))
                        continue
                refs[role] = writer.write(*args, **options)
                bypass += 1
            while pending:
                reap()
            return refs
        except BaseException as failure:
            fatal = None
            while pending:
                try:
                    reap()
                except DrainError as error:
                    fatal = error
                except BaseException:
                    pass
            if fatal is not None:
                raise fatal from failure
            raise
        finally:
            if transfer.profile:
                with transfer._lock:
                    counts = transfer._counts
                    counts["write_pipeline_pages"] += pages
                    counts["write_pipeline_wait_ns"] += waiting
                    counts["write_pipeline_bypass_pages"] += bypass
                    counts["write_pipeline_peak"] = max(counts["write_pipeline_peak"], peak)
