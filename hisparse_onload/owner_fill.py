"""One forward call per registered host fill, retaining the authenticated reverse slot claim."""

import re
from threading import Condition
from time import monotonic, perf_counter_ns
from uuid import uuid4

import numpy as np

from .host_cache_transport import _HostWrites
from .multirail import MultiRailProvider, _Gather
from .ops import DrainError, _quarantined
from .rail_plan import plan_writes
from .routing import current_request
from .urma_host_cache import GRANT


class OwnerFillService:
    """Install once per authenticated owner endpoint with dedicated completion queues."""

    def __init__(self, endpoint, rails, *, max_wr_bytes, queue_depth, timeout_s=30.0,
                 posted_length_on_zero=False):
        if type(posted_length_on_zero) is not bool:
            raise ValueError("posted_length_on_zero must be boolean")
        self._owner = endpoint
        self._posted_length = posted_length_on_zero
        self._scheduler = MultiRailProvider(
            endpoint, rails, stripe_threshold_bytes=1, max_wr_bytes=max_wr_bytes,
            max_src_sge=1, queue_depth=queue_depth, completion_timeout_s=timeout_s, profile=True,
            grouped_post=getattr(endpoint, "post_chain", 1) > 1)
        self._changed = Condition()
        self._busy = set()
        self._failed = False

    def _enter(self, rails, deadline):
        with self._changed:
            while not self._failed and self._busy.intersection(rails):
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError("owner queue reservation timed out")
                self._changed.wait(remaining)
            if self._failed:
                raise DrainError("owner session has an unresolved transfer")
            if monotonic() >= deadline:
                raise TimeoutError("owner deadline expired before submission")
            self._busy.update(rails)

    def _leave(self, rails, failed):
        with self._changed:
            self._failed |= failed
            if not failed:
                self._busy.difference_update(rails)
            self._changed.notify_all()

    def fill_host_slot(self, request):
        if (not isinstance(request, dict) or not isinstance(request.get("call"), str)
                or not isinstance(request.get("key"), str) or not request["key"]
                or not isinstance(request.get("digest"), str) or not request["digest"]
                or not re.fullmatch("[0-9a-f]{32}", request["call"])
                or any(type(request.get(k)) is not int for k in ("version", "queue_depth", "max_wr_bytes"))
                or not isinstance(request.get("rails"), (tuple, list))):
            raise ValueError("invalid owner fill protocol or call identifier")
        desc = request.get("grant")
        size, rails = request.get("size"), tuple(request["rails"])
        scheduler = self._scheduler
        if (request["version"] != 1 or type(size) is not int or not 0 < size < 1 << 63
                or not isinstance(desc, (list, tuple)) or len(desc) != 2 or desc[0] != GRANT
                or not isinstance(desc[1], str) or not desc[1]
                or not rails or any(not isinstance(r, str) for r in rails) or len(set(rails)) != len(rails) or len(rails) > size
                or not set(rails).issubset(scheduler.rails)):
            raise ValueError("invalid authenticated host fill")
        routes = tuple(scheduler.rails.index(rail) for rail in rails)
        limits = [scheduler.limits[i] for i in routes]
        if len(routes) > 1 and not all(lim.independent_byte_writes for lim in limits):
            raise ValueError("parallel connections require independent byte writes")
        if (request["max_wr_bytes"] != scheduler.max_wr_bytes
                or request["queue_depth"] != scheduler.queue_depth):
            raise ValueError("owner and client WR budgets differ")
        started = perf_counter_ns()
        deadline = monotonic() + scheduler.timeout
        with self._changed:
            if self._failed:
                raise DrainError("owner session has an unresolved transfer")
        source = self._owner.acquire_verified_source(request["key"], size, request["digest"])
        acquired = perf_counter_ns()
        group = None
        entered = False
        try:
            requests = plan_writes(np.array([[0, 0, size]], dtype=np.int64),
                                   source_bytes=size, destination_bytes=size, rails=routes,
                                   max_wr_bytes=min(scheduler.max_wr_bytes, *(lim.max_wr_bytes for lim in limits)),
                                   max_src_sge=1)
            group = source.bind(desc, rails=rails)
            group.posted_length_on_zero = self._posted_length
            bound = perf_counter_ns()
            self._enter(rails, deadline)
            entered = True
            ready = perf_counter_ns()
            counters = _HostWrites(scheduler)
            done = _Gather(source, counters, group, requests, deadline=deadline)
            done.start()
            count = done.wait_visible()
            if monotonic() >= deadline:
                raise TimeoutError("owner transport fence exceeded its deadline")
            finished = perf_counter_ns()
        except DrainError:
            if group is not None and not entered:
                self._release(source, group, ())
                raise
            self._leave(rails, True)
            _quarantined.append((self, source, group))
            raise
        except BaseException:
            self._release(source, group, rails if entered else ())
            raise
        self._release(source, group, rails)
        result = counters.stats()
        return dict(version=1, call=request["call"], size=count,
                    rails=[result[f"rail_{i}"] for i in routes], zeros=group.zero_length_cqes,
                    segments_ns=[acquired - started, bound - acquired, ready - bound,
                                 finished - ready, perf_counter_ns() - finished])

    def _release(self, source, group, rails):
        try:
            if group is not None:
                group.release()
            source.release()
        except BaseException as exc:
            self._leave(rails, True)
            _quarantined.append((self, source, group))
            raise DrainError("owner registration or source release failed") from exc
        self._leave(rails, False)


def _validate_response(result, request):
    size, rails = request["size"], request["rails"]
    if (not isinstance(result, dict) or type(result.get("version")) is not int or result["version"] != 1
            or result.get("call") != request["call"] or type(result.get("size")) is not int or result["size"] != size
            or not isinstance(result.get("rails"), list) or len(result["rails"]) != len(rails)
            or type(result.get("zeros")) is not int
            or not isinstance(result.get("segments_ns"), list) or len(result["segments_ns"]) != 5
            or any(type(n) is not int or n < 0 for n in result["segments_ns"])):
        raise ValueError("owner fill returned a mismatched receipt")
    total_wrs = 0
    base, extra = divmod(size, len(rails))
    for i, counts in enumerate(result["rails"]):
        if (not isinstance(counts, dict)
                or not {"posted_bytes", "completed_bytes", "posted_wrs", "completed_wrs", "cq_errors"} <= counts.keys()
                or any(type(n) is not int or n < 0 for n in counts.values())
                or counts["posted_bytes"] != base + (i < extra)
                or counts["posted_bytes"] != counts["completed_bytes"]
                or not counts["posted_wrs"] or counts["posted_wrs"] != counts["completed_wrs"]
                or counts["cq_errors"]):
            raise ValueError("owner did not confirm all host-slot WRs")
        total_wrs += counts["posted_wrs"]
    if not 0 <= result["zeros"] <= total_wrs:
        raise ValueError("invalid owner completion length evidence")


def fill_from_owner(call, slot, key, digest):
    cache = slot.registration
    scheduler = cache.provider
    rails = [scheduler.rails[i] for i in scheduler._routes(slot.size, current_request())]
    target = slot.export(rails)
    try:
        request = dict(version=1, call=uuid4().hex, key=key, size=slot.size, digest=digest,
                       grant=target.descriptor, rails=rails, max_wr_bytes=scheduler.max_wr_bytes,
                       queue_depth=scheduler.queue_depth)
        start = perf_counter_ns()
        deadline = start + scheduler.timeout * 1e9
        result = call(request)
        elapsed = perf_counter_ns() - start
        _validate_response(result, request)
        remaining = (deadline - perf_counter_ns()) / 1e9
        if (remaining <= 0 or target.wait_visible(timeout_s=remaining) is not None
                or perf_counter_ns() >= deadline):
            raise TimeoutError("owner fill did not confirm host visibility within deadline")
        if target.release() is not None:
            raise DrainError("host slot revocation was not acknowledged")
    except BaseException as exc:
        _quarantined.append((cache, target))
        raise DrainError("unconfirmed owner fill or visibility, do not retry") from exc
    cache._writes._record(dict(zip(rails, result["rails"])))
    with cache._lock:
        cache._owner_calls += 1
        cache._owner_elapsed += elapsed
        cache._zero_cqes += result["zeros"]
        for name, duration in zip(cache._owner_times, result["segments_ns"]):
            cache._owner_times[name] += duration
    return slot.size
