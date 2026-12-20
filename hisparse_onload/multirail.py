"""Schedule verified reads across allocation-scoped transport connections."""

import math
import os
from collections import Counter, defaultdict, deque
from dataclasses import dataclass
from inspect import getattr_static
from numbers import Integral
from threading import Condition, Lock
from time import monotonic, perf_counter_ns

from .ops import DrainedWriteError, DrainError, _quarantined
from .rail_plan import plan_writes
from .routing import affinity_rail, current_request


@dataclass(frozen=True)
class RailLimits:
    max_wr_bytes: int
    max_src_sge: int
    queue_depth: int
    independent_byte_writes: bool


@dataclass(frozen=True)
class Completion:
    wr_id: int
    rail: str
    completed_bytes: int
    status: int = 0


class PostRejected(RuntimeError):
    """The transport guarantees this WR was never enqueued."""


def _optional_method(obj, name):
    # RPC proxies may synthesize callable stubs for methods the server never advertised.
    if getattr_static(obj, name, None) is None:
        return None
    method = getattr(obj, name)
    return method if callable(method) else None


def _integer(value):
    return isinstance(value, Integral) and not isinstance(value, bool)


def _positive(value, name):
    if not _integer(value) or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return int(value)


class MultiRailProvider:
    def __init__(self, transport, rails, *, stripe_threshold_bytes, max_wr_bytes,
                 max_src_sge, queue_depth, completion_timeout_s=30.0, profile=False,
                 require_queue_depth=False, batch_control=True, time_control_calls=False, owner_fill=False,
                 grouped_post=False, device_gather_limit=0, integrity_mode=None, integrity_sample_bps=None,
                 read_policy=None, owner_aggregation=None, batch_routing="legacy", gather_plan_cache_spans=0):
        if integrity_mode is None:
            integrity_mode = os.getenv("HISPARSE_INTEGRITY_MODE", "strict")
        integrity_mode = {"0": "strict", "1": "standard", "2": "sample"}.get(integrity_mode, integrity_mode)
        if integrity_mode not in ("strict", "standard", "sample"):
            raise ValueError("invalid owner integrity mode")
        if integrity_sample_bps is None:
            integrity_sample_bps = int(os.getenv("HISPARSE_INTEGRITY_SAMPLE_BPS", "100"))
        if type(integrity_sample_bps) is not int or not 1 <= integrity_sample_bps <= 10000:
            raise ValueError("integrity_sample_bps must be in [1, 10000]")
        self.integrity_mode = integrity_mode
        self.integrity_sample_bps = integrity_sample_bps
        if isinstance(rails, str):
            raise ValueError("rails must be a sequence of distinct connection names")
        self.rails = tuple(rails)
        if (not self.rails or any(not isinstance(name, str) or not name for name in self.rails)
                or len(self.rails) != len(set(self.rails))):
            raise ValueError("rails must be distinct nonempty connection names")
        if type(batch_control) is not bool:
            raise ValueError("batch_control must be boolean")
        if type(grouped_post) is not bool or (grouped_post and not batch_control):
            raise ValueError("grouped_post requires boolean configuration and batch_control")
        self.grouped_post = grouped_post
        if type(owner_fill) is not bool:
            raise ValueError("owner_fill must be boolean")
        self.owner_fill = owner_fill
        self.batch_control = batch_control
        if type(time_control_calls) is not bool or (time_control_calls and not profile):
            raise ValueError("time_control_calls requires boolean configuration and profiling")
        self.time_control_calls = time_control_calls
        self.transport = transport
        self.threshold = _positive(stripe_threshold_bytes, "stripe_threshold_bytes")
        self.max_wr_bytes = _positive(max_wr_bytes, "max_wr_bytes")
        self.max_src_sge = _positive(max_src_sge, "max_src_sge")
        depth = _positive(queue_depth, "queue_depth")
        self.timeout = float(completion_timeout_s)
        if isinstance(completion_timeout_s, bool) or not math.isfinite(self.timeout) or self.timeout <= 0:
            raise ValueError("completion_timeout_s must be positive and finite")
        self.limits = tuple(transport.limits(rail) for rail in self.rails)
        for limit in self.limits:
            for field in ("max_wr_bytes", "max_src_sge", "queue_depth"):
                _positive(getattr(limit, field), field)
            if type(limit.independent_byte_writes) is not bool:
                raise ValueError("transport must report independent_byte_writes")
        self.queue_depth = depth
        self._credits = [min(depth, limit.queue_depth) for limit in self.limits]
        if type(require_queue_depth) is not bool:
            raise ValueError("require_queue_depth must be boolean")
        if require_queue_depth and min(self._credits) < depth:
            raise NotImplementedError("a rail cannot support the requested comparison queue depth")
        self._changed = Condition()
        self._idle = {}
        self._next = 0
        self._next_wr_id = 1
        self._profile = {rail: Counter() for rail in self.rails} if profile else {}
        if type(device_gather_limit) is not int or not 0 <= device_gather_limit <= 64:
            raise ValueError("device_gather_limit must be an integer in [0,64]")
        self.owner_aggregation = None
        if owner_aggregation is not None:
            from .owner_aggregation import Aggregation
            if not device_gather_limit or not isinstance(owner_aggregation, dict):
                raise ValueError("owner_aggregation requires batch device gather and a policy dictionary")
            self.owner_aggregation = Aggregation(**owner_aggregation)
        if batch_routing not in ("legacy", "contiguous") or (
                batch_routing == "contiguous" and self.owner_aggregation is None):
            raise ValueError("contiguous batch_routing requires owner_aggregation")
        self.batch_routing = batch_routing
        self.device_gather_limit = device_gather_limit
        if type(gather_plan_cache_spans) is not int or not 0 <= gather_plan_cache_spans <= 65536 or (
                gather_plan_cache_spans and not device_gather_limit):
            raise ValueError("gather_plan_cache_spans requires a bounded batch gather")
        self._batch_client = None
        if device_gather_limit:
            from .owner_gather import DeviceGatherClient

            self._batch_client = DeviceGatherClient(self, read_policy, gather_plan_cache_spans)

    @property
    def device_read_policy(self):
        return self._batch_client.policy.signature() if self._batch_client is not None else None

    def gather_verified_device_batch(self, items, destination, *, stream):
        if self._batch_client is None:
            raise NotImplementedError("owner device gather is disabled")
        return self._batch_client.gather(items, destination, stream)

    @property
    def supports_request_affinity(self):
        return len(self.rails) > 1 or (self._batch_client is not None and self._batch_client.handles is not None)

    def _allocate_ids(self, count):
        with self._changed:
            first = self._next_wr_id
            if first + count > 1 << 64:
                raise OverflowError("transport WR IDs exhausted")
            self._next_wr_id += count
            return first

    def register_host_cache(self, slab):
        from .host_cache_transport import RegisteredHostCache

        if not _optional_method(self.transport, "register_host_slab"):
            raise NotImplementedError("transport cannot register a persistent host cache")
        return RegisteredHostCache(self, slab)

    def acquire_verified_device_read(self, key, size, digest):
        return self._acquire_verified(key, size, digest, self)

    def _acquire_verified(self, key, size, digest, scheduler):
        size = _positive(size, "source size")
        affinity = current_request()
        start = perf_counter_ns() if self.time_control_calls else None
        source = self.transport.acquire_verified_source(key, size, digest)
        return _Lease(scheduler, source, size, affinity, perf_counter_ns() - start if start is not None else None)

    def _routes(self, size, affinity):
        if len(self.rails) == 1:
            return (0,)
        if size >= self.threshold and size > 1:
            return tuple(range(min(size, len(self.rails))))
        if affinity is not None:
            return (affinity_rail(affinity, len(self.rails)),)
        with self._changed:
            selected = self._next
            self._next = (selected + 1) % len(self.rails)
            return (selected,)

    def _reserve(self, queues, wait_for_credit, deadline):
        while True:
            with self._changed:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError("timed out waiting for a free transport credit")
                if any(queue and self._credits[rail] for rail, queue in queues.items()):
                    batch = []
                    for rail, queue in queues.items():
                        count = min(self._credits[rail], len(queue))
                        self._credits[rail] -= count
                        batch.extend(queue.popleft() for _ in range(count))
                    if not self.grouped_post and len(queues) > 1:
                        batch.sort(key=lambda item: item[0])
                    return batch
                if not wait_for_credit:
                    return []
                peer = next((group for group, rails in self._idle.items()
                             if any(queues.get(rail) for rail in rails)), None)
                if peer is None:
                    self._changed.wait(remaining)
                    continue
                del self._idle[peer]
            peer.reap_idle()

    def _set_idle(self, group, rails):
        with self._changed:
            if rails:
                self._idle[group] = rails
                self._changed.notify_all()
            else:
                self._idle.pop(group, None)

    def _retire(self, rails):
        with self._changed:
            for rail in rails:
                self._credits[rail] += 1
            self._changed.notify_all()

    def _record(self, counters):
        if self._profile:
            with self._changed:
                for rail, updates in counters.items():
                    self._profile[rail].update(updates)

    def stats(self):
        with self._changed:
            return {rail: dict(counts) for rail, counts in self._profile.items()}


class _Lease:
    def __init__(self, provider, source, size, affinity, acquire_ns):
        self._provider = provider
        self._source = source
        self._size = size
        self._affinity = affinity
        self._acquire_ns = acquire_ns
        self._timing_rail = None
        self._group = None
        self._done = None
        self._binding = None
        self._lock = Lock()

    def _prepare(self, destination, spans, stream):
        if self._source is None or self._binding is not None:
            raise ValueError("device lease is closed or already prepared")
        provider = self._provider
        routes = provider._routes(int(spans[:, 2].sum()), self._affinity)
        limits = [provider.limits[i] for i in routes]
        if len(routes) > 1 and any(not lim.independent_byte_writes for lim in limits):
            raise NotImplementedError("parallel connections require independent byte writes")
        requests = plan_writes(
            spans, source_bytes=self._size, destination_bytes=len(destination), rails=routes,
            max_wr_bytes=min(provider.max_wr_bytes, *(lim.max_wr_bytes for lim in limits)),
            max_src_sge=min(provider.max_src_sge, *(lim.max_src_sge for lim in limits)),
        )
        names = tuple(provider.rails[i] for i in routes)
        start = perf_counter_ns() if provider.time_control_calls else None
        group = self._source.prepare_group(destination, stream=stream, rails=names)
        self._binding = destination, spans, stream, requests
        self._group = group
        if start is not None:
            self._timing_rail = names[0]
            provider._record({names[0]: {"source_acquire_ns": self._acquire_ns,
                                         "export_and_bind_ns": perf_counter_ns() - start}})

    def prepare_plan(self, destination, spans, *, stream=None):
        with self._lock:
            self._prepare(destination, spans, stream)

    def submit_gather(self, destination, spans, *, stream=None):
        with self._lock:
            if self._binding is None:
                self._prepare(destination, spans, stream)
            bound_destination, bound_spans, bound_stream, requests = self._binding
            if (destination is not bound_destination or spans is not bound_spans
                    or stream is not bound_stream or self._done is not None):
                raise ValueError("device lease requires its original plan, destination and stream")
            self._done = _Gather(self, self._provider, self._group, requests)
            self._done.start()
            return self._done

    def release(self):
        with self._lock:
            if self._done is not None and not self._done.drained:
                raise BufferError("device writes still own this lease")
            start = perf_counter_ns() if self._timing_rail is not None else None
            if self._group is not None:
                self._group.release()
                self._group = None
                self._binding = None
            if self._source is not None:
                self._source.release()
                self._source = None
            if start is not None:
                self._provider._record({self._timing_rail: {"release_ns": perf_counter_ns() - start}})
                self._timing_rail = None


def _interleave_chains(batch, limit):
    """Rotate complete chains before assigning the acknowledged prefix to a post."""
    if not 1 <= limit <= 32:
        raise ValueError("invalid chain width")
    if len(batch) <= limit and sum(len(wr.src_sges) for _, wr in batch) <= 256:
        return batch
    lanes = defaultdict(deque)
    for item in batch:
        lanes[item[1].rail].append(item)
    if len(lanes) <= 1:
        return batch
    ready = deque(lanes.values())
    ordered = []
    while ready:
        queue = ready.popleft()
        sges = 0
        for _ in range(min(limit, len(queue))):
            count = len(queue[0][1].src_sges)
            if sges and sges + count > 256:
                break
            ordered.append(queue.popleft())
            sges += count
        if queue:
            ready.append(queue)
    return ordered


class _Gather:
    def __init__(self, lease, provider, group, requests, *, deadline=None, interleave_width=0):
        self._interleave_width = interleave_width
        self._lease = lease
        self._provider = provider
        self._group = group
        self._post_many = _optional_method(group, "post_batch") if provider.batch_control else None
        self._finish = _optional_method(group, "wait_final_completions") if provider.batch_control else None
        self._queues = {}
        for wr_id, request in enumerate(requests, start=provider._allocate_ids(len(requests))):
            self._queues.setdefault(request.rail, deque()).append((wr_id, request))
        self._pending = {}
        self._deadline = monotonic() + provider.timeout if deadline is None else deadline
        self._failure = None
        self._uncertain = None
        self._bytes = 0
        self._ever_posted = False
        self.drained = False
        self._wait_lock = Lock()

    def _remaining(self):
        remaining = self._deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("RH2D completion deadline expired")
        return remaining

    def _submit(self, *, wait_for_credit):
        if not any(self._queues.values()):
            return
        provider = self._provider
        try:
            batch = provider._reserve(self._queues, wait_for_credit, self._deadline)
        except TimeoutError as exc:
            self._failure = exc
            return
        if self._post_many is not None and len(batch) > 1:
            if self._interleave_width and len(self._queues) > 1:
                batch = _interleave_chains(batch, self._interleave_width)
            self._post_batch(batch, self._post_many)
            return
        counters = {}
        try:
            for index, (wr_id, request) in enumerate(batch):
                name = provider.rails[request.rail]
                self._pending[wr_id] = request
                try:
                    start = perf_counter_ns() if provider.time_control_calls else None
                    result = self._group.post(name, wr_id, request.src_sges, request.dst_offset)
                    if result is not None:
                        raise ValueError("post must return None on acceptance")
                    self._ever_posted = True
                except BaseException as exc:
                    unposted = [wr.rail for _, wr in batch[index + 1:]]
                    if isinstance(exc, PostRejected):
                        unposted.append(request.rail)
                        del self._pending[wr_id]
                        self._failure = exc
                    provider._retire(unposted)
                    if self._failure is not None:
                        break
                    raise
                if provider._profile:
                    counts = counters.setdefault(name, Counter())
                    if start is not None:
                        counts["post_ack_ns"] += perf_counter_ns() - start
                    counts.update(posted_wrs=1, posted_bytes=request.nbytes, posted_sges=len(request.src_sges))
        finally:
            provider._record(counters)

    def _post_batch(self, batch, post):
        provider = self._provider
        writes = [(provider.rails[wr.rail], wr_id, wr.src_sges, wr.dst_offset)
                  for wr_id, wr in batch]
        # A lost RPC reply leaves the entire reserved prefix potentially in flight.
        start = perf_counter_ns() if provider.time_control_calls else None
        accepted, rejection = post(writes)
        elapsed = perf_counter_ns() - start if start is not None else None
        if (not _integer(accepted) or not 0 <= accepted <= len(batch)
                or (accepted == len(batch) and rejection is not None)
                or (accepted < len(batch) and not isinstance(rejection, str))):
            raise ValueError("invalid owner post acknowledgement")
        counters = {}
        for wr_id, wr in batch[:accepted]:
            self._pending[wr_id] = wr
            if provider._profile:
                counts = counters.setdefault(provider.rails[wr.rail], Counter())
                counts.update(posted_wrs=1, posted_bytes=wr.nbytes, posted_sges=len(wr.src_sges))
        if accepted:
            self._ever_posted = True
        if accepted < len(batch):
            self._failure = PostRejected(rejection)
            provider._retire(wr.rail for _, wr in batch[accepted:])
        if provider._profile:
            first = counters.setdefault(writes[0][0], Counter())
            first["post_batch_calls"] += 1
            if elapsed is not None:
                first["post_ack_ns"] += elapsed
            provider._record(counters)

    def start(self):
        try:
            self._submit(wait_for_credit=False)
            self._provider._set_idle(self, {wr.rail for wr in self._pending.values()})
        except BaseException as exc:
            self._uncertain = exc
            _quarantined.append(self._lease)
            raise DrainError("cannot determine which transport writes were accepted") from exc

    def reap_idle(self):
        # A caller may wait for a later group before waiting on the one holding its credits.
        if not self._wait_lock.acquire(blocking=False):
            return
        try:
            if self._pending and self._uncertain is None:
                try:
                    self._reap()
                except BaseException as exc:
                    self._uncertain = exc
                    _quarantined.append(self._lease)
                else:
                    self._provider._set_idle(self, {wr.rail for wr in self._pending.values()})
        finally:
            self._wait_lock.release()

    def _reap(self):
        finish = None
        if self._failure is not None or not any(self._queues.values()):
            finish = self._finish
        wait = finish or self._group.wait_completions
        start = perf_counter_ns() if self._provider.time_control_calls else None
        batch = tuple(wait(timeout_s=self._remaining()))
        elapsed = perf_counter_ns() - start if start is not None else None
        if not batch:
            raise RuntimeError("transport returned an empty completion batch")
        retired = []
        counters = {}
        for cqe in batch:
            if not _integer(cqe.wr_id) or cqe.wr_id not in self._pending:
                raise ValueError("unexpected or duplicate WR completion")
            request = self._pending[cqe.wr_id]
            name = self._provider.rails[request.rail]
            if (cqe.rail != name or not _integer(cqe.status)
                    or not _integer(cqe.completed_bytes) or not 0 <= cqe.completed_bytes <= request.nbytes):
                raise ValueError("completion does not match its transport write")
            del self._pending[cqe.wr_id]
            retired.append(request.rail)
            failed = cqe.status != 0 or cqe.completed_bytes != request.nbytes
            if failed and self._failure is None:
                self._failure = OSError(
                    f"rail {name} WR {cqe.wr_id}: status {cqe.status}, "
                    f"completed {cqe.completed_bytes}/{request.nbytes} bytes"
                )
            self._bytes += int(cqe.completed_bytes)
            if self._provider._profile:
                counts = counters.setdefault(name, Counter())
                counts.update(completed_wrs=1, completed_bytes=int(cqe.completed_bytes), cq_errors=int(failed))
        for counts in counters.values():
            counts["cq_batches"] = 1
        if finish and counters:
            counters[batch[0].rail]["finish_cq_calls"] += 1
        if elapsed is not None:
            counters[batch[0].rail]["cq_wait_ns"] += elapsed
        self._provider._retire(retired)
        self._provider._record(counters)

    def wait_visible(self):
        with self._wait_lock:
            self._provider._set_idle(self, None)
            if self._uncertain is not None:
                raise DrainError("device write group is quarantined") from self._uncertain
            if not self.drained:
                try:
                    while self._pending or (not self._failure and any(self._queues.values())):
                        if self._pending:
                            self._reap()
                        if self._failure is None:
                            self._submit(wait_for_credit=not self._pending)
                    if self._ever_posted:
                        start = perf_counter_ns() if self._provider.time_control_calls else None
                        if self._group.wait_visible(timeout_s=self._remaining()) is not None:
                            raise ValueError("visibility fence did not confirm success")
                        if start is not None:
                            self._provider._record({self._lease._timing_rail: {"visibility_ns": perf_counter_ns() - start}})
                except BaseException as exc:
                    self._uncertain = exc
                    _quarantined.append(self._lease)
                    raise DrainError("transport did not confirm drain and device visibility") from exc
                self.drained = True
                self._lease = None
            if self._failure is not None:
                raise DrainedWriteError(str(self._failure)) from self._failure
            return self._bytes
