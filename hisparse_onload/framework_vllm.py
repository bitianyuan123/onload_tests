"""External vLLM secondary tier. The primary CPU tier owns and pins the chunks."""

from collections import deque
from concurrent.futures import ThreadPoolExecutor
import logging
import time

from vllm.v1.kv_offload.async_lookup import AsyncLookupManager
from vllm.v1.kv_offload.base import Locality, LookupResult, Medium
from vllm.v1.kv_offload.tiering.base import JobResult, SecondaryTierManager

from .framework_pages import HostPages

logger = logging.getLogger(__name__)


class _Lookup(AsyncLookupManager):
    def __init__(self, tier_type, pages, width):
        self.pages = pages
        self.width = width
        super().__init__(tier_type)

    def batch_lookup(self, keys, req_context):
        refs = self.pages.resolve([self.pages.address(key) for key in keys])
        return [ref is not None and ref.size == self.width for ref in refs]


class HiSparseTier(SecondaryTierManager):
    medium = Medium.CPU
    allows_deferred_primary = True

    def __init__(
        self, offloading_spec, parent_ctx, tier_type, *, store, compatibility_id,
        max_inflight=32, locality="REMOTE", backpressure_detector=None, access_mode="readwrite",
    ):
        super().__init__(offloading_spec, parent_ctx, tier_type, backpressure_detector, access_mode)
        self.locality = Locality(locality)
        view = parent_ctx.kv_view
        if (view.ndim != 2 or view.readonly or not view.c_contiguous or view.itemsize != 1
                or view.shape[1] != self.block_size_bytes or not all(view.shape)):
            raise ValueError("primary chunks require a writable contiguous 2D byte view")
        if type(max_inflight) is not int or max_inflight < 1:
            raise ValueError("max_inflight must be a positive integer")
        self._limit = max_inflight
        self._pending = deque()
        self._ready = []
        self.pages = HostPages(store, compatibility_id, ("vllm-secondary-v1", self.block_size_bytes))
        if self.pages.store.window_bytes < self.block_size_bytes:
            self.pages.close()
            raise ValueError("store window must fit one CPU chunk")
        self._lookup = _Lookup(tier_type, self.pages, self.block_size_bytes)
        self._io = ThreadPoolExecutor(max_workers=1, thread_name_prefix="hisparse_tier")

    def lookup(self, key, req_context):
        hit = self._lookup.lookup(key, req_context)
        if hit is None:
            return LookupResult.RETRY
        return LookupResult.HIT if hit else LookupResult.MISS

    def on_request_finished(self, req_context):
        self._lookup.cleanup(req_context.req_id)

    def on_schedule_end(self, context):
        self._lookup.flush()

    def _transfer(self, job_id, keys, ids, store):
        start = time.monotonic()
        width = self.block_size_bytes
        try:
            if (ids.ndim != 1 or ids.dtype.kind not in "iu" or len(ids) != len(keys)
                    or len(set(keys)) != len(keys)):
                raise ValueError("invalid chunk mapping")
            slots = ids.tolist()
            if (any(i < 0 or i >= self._primary_kv_view.shape[0] for i in slots)
                    or (not store and len(set(slots)) != len(slots))):
                raise ValueError("invalid primary slot")
            addresses = [self.pages.address(key) for key in keys]
            with self._primary_kv_view.cast("B") as view:
                def chunk(i):
                    offset = slots[i] * width
                    return view[offset:offset + width]

                def deliver(i, data):
                    if data.nbytes != width:
                        return False
                    chunk(i)[:] = data
                    return True

                results = self.pages.write(addresses, chunk) if store else self.pages.read(addresses, deliver)
            finished = time.monotonic()
            partial = None if store or all(results) else [key for key, ok in zip(keys, results) if ok]
            return JobResult(job_id, all(results), successful_keys=partial, transfer_time=finished - start,
                             transfer_bytes=sum(results) * width, finished_at=finished)
        except Exception as exc:
            logger.warning("HiSparse tier job %s failed (%s)", job_id, type(exc).__name__)
            return JobResult(job_id, False, finished_at=time.monotonic())

    def _submit(self, job, store):
        if not store and not job.materialize():
            self._ready.append(JobResult(job.job_id, True))
            return
        keys = tuple(job.keys)
        if len(self._pending) >= self._limit:
            if not store:
                self._lookup.mark_miss(keys)
            self._ready.append(JobResult(job.job_id, False))
            return
        future = self._io.submit(self._transfer, job.job_id, keys, job.chunk_ids, store)
        self._pending.append((future, keys, store))

    def submit_store(self, job_metadata):
        self._submit(job_metadata, True)

    def submit_load(self, job_metadata):
        self._submit(job_metadata, False)

    def get_finished_jobs(self):
        finished, self._ready = self._ready, []
        while self._pending and self._pending[0][0].done():
            future, keys, store = self._pending.popleft()
            result = future.result()
            if store and result.success:
                self._lookup.mark_present(keys)
            elif not store and not result.success:
                self._lookup.mark_miss(set(keys).difference(result.successful_keys or ()))
            finished.append(result)
        return finished

    def has_pending_work(self):
        return bool(self._pending or self._ready)

    def drain_jobs(self):
        for future, _, _ in self._pending:
            future.result()

    def shutdown(self):
        self._io.shutdown(wait=True)
        self._lookup.shutdown()
        self.pages.close()
