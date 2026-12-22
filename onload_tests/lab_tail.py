"""One private C4 tail, one immutable write in flight, explicit final acknowledgement."""

import os
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from threading import get_native_id
from time import perf_counter_ns
from uuid import uuid4

from hisparse_onload.lab_retirement import VersionWriter
from hisparse_onload.private_tail import PrivateTail


class SnapshotWriter:
    def __init__(self, every, *, async_retire=None):
        if async_retire is None:
            setting = os.getenv("HISPARSE_LAB_ASYNC_RETIRE", "0")
            if setting not in ("0", "1"):
                raise ValueError("HISPARSE_LAB_ASYNC_RETIRE must be 0 or 1")
            async_retire = setting == "1"
        self.async_retire = async_retire
        self._scopes = {}
        self._retirement = None
        self.every = every
        self.owner = self.page = self.pending = None
        self.versions = []
        self.retire_ns = 0
        self.count = self.submitted = self.wait_ns = self.acked = self.ready = 0
        self.pool = ThreadPoolExecutor(1, thread_name_prefix="c4-snapshot")
        self.results = []
        self.writer_tid = None

    def _ack(self):
        if self.pending is None:
            return
        start = perf_counter_ns()
        future, self.pending = self.pending, None
        if future.done():
            self.ready += 1
        version, ref, elapsed = future.result()
        self.wait_ns += perf_counter_ns() - start
        if version != self.submitted or version <= self.acked:
            raise RuntimeError("stale private snapshot acknowledgement")
        self.acked = version
        self.results.append((ref, elapsed))
        self.versions.append(version)

    def _write(self, version, data, previous):
        self.writer_tid = get_native_id()
        start = perf_counter_ns()
        if self._retirement:
            ((scope, ref),) = self._retirement.publish([("tail", data)], txn_id=version)
            self._scopes[version] = scope
            return version, ref, perf_counter_ns() - start
        ref = self.owner.put("lab-tail-" + uuid4().hex, data)
        committed = perf_counter_ns()
        if previous is not None:
            self.owner.discard(previous)
            self.retire_ns += perf_counter_ns() - committed
        return version, ref, committed - start

    def _submit(self):
        self._ack()
        self.submitted = self.count
        previous = self.results[-1][0] if self.results else None
        self.pending = self.pool.submit(self._write, self.count, bytes(self.page.ref.data), previous)

    def append(self, page, count):
        if (not isinstance(page.ref, PrivateTail) or page.users != 1 or page.ref.complete
                or page.valid != (1 << count) - 1 or page.ref.mask != page.valid
                or count != self.count + 1 or (self.page is not None and self.page is not page)
                or page.transfer.store is not page.ref.transfer.store):
            raise ValueError("expected an exclusive contiguous private tail")
        if self.owner is None and self._retirement is None:
            store = page.transfer.store._parent
            if self.async_retire:
                self._retirement = VersionWriter(store, batch_size=1, verify_payload=False)
            else:
                self.owner = store.private_request()
        self.page, self.count = page, count
        if self.every and count % self.every == 0:
            self._submit()

    def check(self):
        if self.pending is not None and self.pending.done():
            self._ack()

    def finish(self, track):
        start = perf_counter_ns()
        if self.submitted != self.count:
            self._submit()
        self._ack()
        if self.acked != self.count:
            raise RuntimeError("uncommitted private tail")
        extra = {}
        if self._retirement:
            self._retirement.drain()
            stats = self._retirement.stats
            self.retire_ns = stats["retire_ns"]
            extra["async_retirement"] = stats
        duration = perf_counter_ns() - start
        for version, (ref, _) in zip(self.versions, self.results, strict=True):
            image = bytearray(ref.size)
            image[:version*576] = self.page.ref.data[:version*576]
            image[36864:36864+version*8] = self.page.ref.data[36864:36864+version*8]
            if ref.digest != sha256(image).hexdigest():
                raise RuntimeError("snapshot differs from the valid C4 prefix")
            track(self._scopes[version] if self._retirement else self.owner.store, ref)
        return dict(rows=self.count, writer_tid=self.writer_tid, commits=len(self.results), ready_at_reap=self.ready, drain_ns=duration,
                    retired=max(0, len(self.results)-1), retire_ns=self.retire_ns,
                    unhidden_wait_ns=self.wait_ns, service_ns=sum(t for _, t in self.results),
                    frozen_bytes=sum(ref.size for ref, _ in self.results), acknowledged=self.acked, **extra)

    def close(self):
        try:
            self._ack()
        finally:
            self.pool.shutdown(wait=True)
            if self._retirement:
                self._retirement.close()
                self._retirement = None
                self._scopes.clear()
            if self.owner:
                self.owner.close()
                self.owner = None
            self.page = None
