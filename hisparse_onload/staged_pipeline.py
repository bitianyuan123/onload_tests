"""One confirmed miss batch ahead. CUDA stays on the caller thread."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from contextvars import copy_context
from itertools import chain
from threading import Lock
from time import perf_counter_ns

from .layout import compile_spans
from .ops import _bytes, DrainError
from .sparse_reads import acquire_staged


def _active_chunks(chunks, scoped):
    for chunk in chunks:
        active = []
        for entry in chunk:
            item = entry[2] if scoped else entry
            if len(item[4]):
                active.append(entry)
            else:
                compile_spans(item[2], item[3], item[4], item[0].size, 0)
        if active:
            yield active


def _batch(tx, chunk, scoped):
    if not scoped:
        return tx, chunk, None
    owner, request, _ = chunk[0]
    separate = any(t is not owner or r != request for t, r, _ in chunk)
    return (tx if separate else owner, [i for _, _, i in chunk],
            [t.store for t, _, _ in chunk] if separate else None)


def _read(tx, items, owners, bounds=None):
    begin = perf_counter_ns() if tx.profile else 0
    try:
        return acquire_staged(tx, items, (), owners, bounds=bounds)
    finally:
        if tx.profile:
            elapsed = perf_counter_ns() - begin
            with tx._lock:
                tx._counts["read_pipeline_service_ns"] += elapsed


def _discard(tx, leases):
    with ExitStack() as stack:
        for lease in leases:
            stack.callback(tx._release_read, lease)


class StagedPipeline:
    def __init__(self):
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="hisparse-fetch")
        self._active = Lock()

    def gather(self, tx, chunks, stream, *, scoped=False):
        chunks = _active_chunks(chunks, scoped)
        first = next(chunks, None)
        if first is None:
            return
        second = next(chunks, None)
        if second is None or not self._active.acquire(blocking=False):
            for chunk in chain((first,), (() if second is None else (second,)), chunks):
                if scoped:
                    tx._gather_scoped_chunk(chunk, stream)
                else:
                    tx._gather_selected(chunk, stream, ())
            return
        try:
            self._run(tx, chain((first, second), chunks), stream, scoped)
        finally:
            self._active.release()

    def _run(self, tx, chunks, stream, scoped):
        batch = _batch(tx, next(chunks), scoped)
        pending = None
        while batch is not None:
            owner, items, scopes = batch
            started = perf_counter_ns() if tx.profile else 0
            try:
                leases, mapped = pending.result() if pending is not None else _read(*batch)
            except BufferError as exc:
                if not getattr(exc, "window_reservation_failed", False):
                    raise
                if tx.profile:
                    with tx._lock:
                        tx._counts["read_pipeline_window_retries"] += 1
                owner._gather_selected(items, stream, (), scopes)
                for rest in chunks:
                    sender, targets, domains = _batch(tx, rest, scoped)
                    sender._gather_selected(targets, stream, (), domains)
                return
            acquired = perf_counter_ns() if tx.profile else 0
            try:
                if tx.profile:
                    with tx._lock:
                        if pending is not None:
                            tx._counts["read_pipeline_wait_ns"] += acquired - started
                        if scopes is not None:
                            tx._counts["read_scoped_batches"] += 1
                            tx._counts["read_scoped_pages"] += len(items)
                chunk = next(chunks, None)
                batch = None if chunk is None else _batch(tx, chunk, scoped)
                pending = None
                if batch is not None:
                    bounds = [len(_bytes(item[1], True)) for item in batch[1]]
                    pending = self._executor.submit(copy_context().run, _read, *batch, bounds)
            except BaseException:
                _discard(owner, leases)
                raise
            try:
                if pending is not None and tx.profile:
                    with tx._lock:
                        tx._counts["read_pipeline_submitted"] += 1
                owner._copy_leases(leases, mapped, stream, started, acquired, ())
            except BaseException:
                if pending is not None and not pending.cancel():
                    try:
                        unused, _ = pending.result()
                    except Exception as error:
                        if isinstance(error, DrainError) or getattr(error, "host_cache_drain_unknown", False):
                            raise
                    else:
                        _discard(batch[0], unused)
                raise
