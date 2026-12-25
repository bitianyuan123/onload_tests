"""Bounded P/D history admission. Only the caller publishes the completed table."""

import os
from collections import Counter
from threading import Event, Lock
from time import perf_counter_ns

from .ops import DrainError, _quarantined


def _root(scope):
    owner = getattr(scope, "_store", scope)
    return getattr(owner, "_parent", owner)


def scoped_groups(store, groups):
    root = _root(store)
    owners, partitions = {}, []
    for group in groups:
        refs = {}
        for scope, ref in group:
            if _root(scope) is not root:
                raise ValueError("READ scope belongs to another client session")
            if owners.setdefault(ref, scope) is not scope:
                raise ValueError("ambiguous READ scope")
            refs[ref] = None
        partitions.append(tuple(refs))
    return owners, partitions


def _limit(name, default, upper):
    value = int(os.getenv(name, str(default)))
    if not 1 <= value <= upper:
        raise ValueError(f"invalid {name}")
    return value


class _Releases:
    def __init__(self):
        self.stack = []
        self.lock = Lock()

    def __call__(self):
        with self.lock:
            while self.stack:
                self.stack[-1]()
                self.stack.pop()


def _bind_caches(tx, owners, refs, release):
    if tx.pull is not None and tx.row_cache is None and not tx.background:
        return
    groups = {}
    for ref in refs:
        groups.setdefault(owners[ref], []).append(ref)
    for scope, group in groups.items():
        selected = tuple(group)
        if tx.pull is None:
            if tx.worker_read and not getattr(scope, "worker_read_enabled", False):
                raise NotImplementedError("Worker READ cannot adopt a snapshot reader")
            drop = tx.for_store(scope).retain_read_cache(selected)
            if drop is not None:
                release.stack.append(drop)
        elif tx.row_cache is not None:
            release.stack.append(tx.row_cache.retain(scope, selected, None))
        if tx.background:
            release.stack.append(lambda s=scope, r=selected: tx.host_cache.drain_background(s, r))


class ReadAdmission:
    def __init__(self, tx, groups, *, pipeline):
        self.tx = tx
        self._lock = Lock()
        self._stop = Event()
        self._future = None
        self._finished = False
        self._held = 0
        self._rollback = []
        self._owners, self._groups = scoped_groups(tx.store, groups)
        self._refs = tuple(self._owners)
        pull = tx.pull
        if pull is None or not self._refs:
            return
        if not pull._scoped_admission:
            try:
                for group in self._groups:
                    self._rollback.append(pull.retain_scoped((self._owners[r], r) for r in group))
            except BaseException:
                self._cancel_setup()
                raise
            return
        self._batch = _limit("HISPARSE_PD_GRANT_KEYS", pull.control.batch_size, 1024)
        self._size = _limit("HISPARSE_PD_LAYER_KEYS", self._batch, 65536) if pipeline else 4 * self._batch
        count, uses = len(self._refs), sum(map(len, self._groups))
        started = perf_counter_ns()
        try:
            self._advance(preflight=self._size < len(self._refs))
            if self._held < len(self._refs):
                if pipeline:
                    self._future = pull.submit_admission(self._run)
                if self._future is None:
                    self._run()
                else:
                    pull._add(pd_pipeline_requests=1)
        except BaseException:
            self._cancel_setup()
            raise
        finally:
            pull._add(pd_start_ns=perf_counter_ns() - started, pd_unique_refs=count, pd_uses=uses)

    def _cancel_setup(self):
        try:
            self.close()
        except BaseException as exc:
            _quarantined.append(self)
            raise DrainError("READ setup rollback not confirmed") from exc

    def _advance(self, *, preflight=False):
        refs = self._refs[self._held : self._held + self._size]
        self.tx.pull.hold_admission(self._owners, refs, self._batch, preflight=preflight)
        self._held += len(refs)

    def _run(self):
        while self._held < len(self._refs) and not self._stop.is_set():
            self._advance()

    def _wait(self):
        if self._future is not None:
            start = perf_counter_ns()
            try:
                self._future.result()
            finally:
                self.tx.pull._add(pd_wait_ns=perf_counter_ns() - start)
                if self._future.done():
                    self._future = None

    def _clean(self):
        if self._held:
            self.tx.pull.drop_admission(self._refs[: self._held])
            self._held = 0
        while self._rollback:
            self._rollback[-1]()
            self._rollback.pop()
        self._finished = True
        self._owners = self._refs = self._groups = None

    def close(self):
        with self._lock:
            if self._finished:
                return
            self._stop.set()
            try:
                self._wait()
            finally:
                if self._future is None:
                    self._clean()

    def finish(self):
        with self._lock:
            if self._finished or self._stop.is_set():
                raise RuntimeError("READ admission already consumed")
            try:
                self._wait()
                if self._held:
                    extra = Counter()
                    if sum(map(len, self._groups)) > len(self._refs):
                        for group in self._groups:
                            extra.update(group)
                        extra.subtract(self._refs)
                    self._rollback = self.tx.pull.split_admission(self._groups, +extra)
                    self._held = 0
                releases = [_Releases() for _ in self._groups]
                for release, drop in zip(releases, self._rollback):
                    release.stack.append(drop)
                self._rollback = releases
                for release, refs in zip(releases, self._groups):
                    _bind_caches(self.tx, self._owners, refs, release)
                self._rollback = []
                self._clean()
                return releases
            except BaseException:
                self._stop.set()
                if self._future is None:
                    self._clean()
                raise


def retain_groups(tx, groups):
    ticket = ReadAdmission(tx, groups, pipeline=False)
    try:
        return ticket.finish()
    except BaseException:
        try:
            ticket.close()
        except BaseException as exc:
            _quarantined.append(ticket)
            raise DrainError("READ group rollback not confirmed") from exc
        raise
