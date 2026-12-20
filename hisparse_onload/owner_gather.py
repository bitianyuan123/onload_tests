"""One authenticated owner call for a disjoint set of reads into one live device view."""

from collections import Counter, OrderedDict
from hashlib import blake2s
from inspect import getattr_static
from threading import Lock
from time import monotonic, perf_counter_ns
from uuid import uuid4

from .host_cache import HostPageCache
from .host_cache_transport import _HostWrites
from .multirail import MultiRailProvider, _Gather, _optional_method
from .ops import DrainError, _quarantined
from .owner_aggregation import Aggregation, aggregate
from .owner_handles import OwnerHandleTable
from .owner_leases import OwnerLeaseCache
from .rail_plan import WriteRequest, _contiguous_groups, _work_requests, plan_writes
from .registered_transport import (
    BindRejected, BindUnsupported, _MAX_SPANS, _OWNER_BYTES, _OWNER_SPARSE, _confirm_release, _integrity,
)
from .routing import current_request
from .sparse_reads import ReadPolicy, choose_ranges, cold_union


_MAX_WRITES = 65536
_AGGREGATE = ("owner_post_calls", "owner_chain_calls", "owner_pack_bytes",
              "owner_original_wrs", "owner_vector_wrs", "owner_assemble_ns")
_STAGES = ("owner_check_ns", "owner_claim_ns", "owner_acquire_ns", "owner_bind_ns",
           "owner_transfer_ns", "owner_release_ns")
_COUNTS = ("posted_bytes", "completed_bytes", "posted_wrs", "completed_wrs", "posted_sges",
           "cq_batches", "cq_errors", "post_batch_calls")
_REUSE = ("owner_coalesced_groups", "owner_lease_batches", "owner_lease_full_hit_batches",
          "owner_lease_hits", "owner_lease_hit_bytes")
_READ = ("owner_read_groups", "owner_cached_pages", "owner_cached_bytes", "owner_copy_bytes",
         "owner_resolve_ns", "owner_resolve_keys", "owner_local_metadata_hits", "owner_resolve_calls",
         "owner_native_calls", "owner_native_keys", "owner_materialized_bytes",
         "owner_native_ns", "owner_checksum_ns", "owner_unmeasured_groups", *_OWNER_SPARSE)


def _binding_tag(handles, entries):
    tag = blake2s(digest_size=16)
    for number, (key, size, digest, *_) in zip(handles, entries, strict=True):
        tag.update(number.to_bytes(8, "little"))
        tag.update(size.to_bytes(8, "little"))
        for field in (key.encode(), digest.encode()):
            tag.update(len(field).to_bytes(8, "little"))
            tag.update(field)
    return tag.hexdigest()


def _contract(provider, read_policy, *, handles=False):
    integrity = _integrity(provider)
    if provider.owner_aggregation is not None:
        return dict(version=4, compact=handles, integrity=integrity, read_policy=read_policy,
                    aggregation=provider.owner_aggregation.signature())
    if handles:
        return {"version": 3, "integrity": integrity, "read_policy": read_policy}
    if integrity == ["strict"] and read_policy[0] != "exact":
        return {"version": 1}
    return {"version": 2, "integrity": integrity, "read_policy": read_policy}


def _matches(message, contract):
    if contract.get("version") == 1 and message.get("integrity", ["strict"]) != ["strict"]:
        return False
    for key, value in contract.items():
        incoming = message.get(key)
        if type(value) is not type(incoming) or value != incoming:
            return False
        if isinstance(value, list) and any(type(a) is not type(b) for a, b in zip(incoming, value)):
            return False
    return True


class _GeometryPlans:
    """Session-local cache. Keys contain only offsets, bounds, routing and device limits."""

    def __init__(self, spans):
        if type(spans) is not int or not 0 <= spans <= _MAX_WRITES:
            raise ValueError("gather_plan_cache_spans must be an integer in [0,65536]")
        self.capacity = spans
        self.used = 0
        self._lock = Lock()
        self._items = OrderedDict()

    def get(self, key):
        with self._lock:
            pair = self._items.get(key)
            if pair is not None:
                self._items.move_to_end(key)
                return pair[0]

    def put(self, key, value, cost):
        if cost > self.capacity:
            return
        with self._lock:
            if key in self._items:
                return
            while self.used + cost > self.capacity or len(self._items) >= 128:
                self.used -= self._items.popitem(last=False)[1][1]
            self._items[key] = value, cost
            self.used += cost


def _entry_writes(spans, size, bound, routes, cap, sges):
    if len(routes) == 1:
        if len(spans) == 1 and spans[0][2] <= cap:
            src, dst, n = spans[0]
            return (WriteRequest(routes[0], dst, ((src, n),), n),)
        # Validated rows in canonical order need no NumPy conversion or re-sort.
        for (a, b, n), (x, y, _) in zip(spans, spans[1:]):
            if b + n > y or (b + n == y and a + n == x):
                break
        else:
            return tuple(_work_requests(routes[0], spans, cap, sges))
    return plan_writes(spans, source_bytes=size, destination_bytes=bound, rails=routes,
                       max_wr_bytes=cap, max_src_sge=sges)


def _plan(provider, entries, bound, limit):
    return _prepare(provider, entries, bound, limit, None)[0]


def _prepare(provider, entries, bound, limit, cache):
    if (type(bound) is not int or not 0 < bound < 1 << 63 or not isinstance(entries, list)
            or not 0 < len(entries) <= limit):
        raise ValueError("invalid destination or batch length")
    shapes, regions = [], []
    for key, size, digest, spans, names in entries:
        if (not isinstance(key, str) or not key or not isinstance(digest, str) or not digest
                or type(size) is not int or not 0 < size < 1 << 63
                or not isinstance(names, (tuple, list)) or not names or len(names) > len(provider.rails)
                or len(set(names)) != len(names) or not set(names).issubset(provider.rails)
                or not isinstance(spans, (tuple, list)) or not 0 < len(spans) <= _MAX_SPANS - len(regions)):
            raise ValueError("malformed device gather entry")
        routes = tuple(provider.rails.index(name) for name in names)
        limits = [provider.limits[i] for i in routes]
        independent = all(lim.independent_byte_writes for lim in limits)
        if len(routes) > 1 and not independent:
            raise ValueError("parallel connections require independent byte writes")
        cap = int(min(provider.max_wr_bytes, *(lim.max_wr_bytes for lim in limits)))
        sges = int(min(provider.max_src_sge, *(lim.max_src_sge for lim in limits)))
        if not 0 < cap < 1 << 63 or not 0 < sges < 1 << 63:
            raise ValueError("invalid gather device limits")
        rows = []
        total = 0
        for src, dst, length in spans:
            if (type(src) is not int or type(dst) is not int or type(length) is not int or
                    src < 0 or dst < 0 or length < 1 or src + length > size or dst + length > bound
                    or length > cap * _MAX_WRITES):
                raise ValueError("device gather range out of bounds")
            regions.append((dst, length))
            rows.append((src, dst, length))
            total += length
        shapes.append((size, tuple(rows), routes, cap, sges, independent, total))
    key = None
    if cache is not None and len(regions) <= cache.capacity:
        key = (bound, provider.rails, provider.owner_aggregation, tuple(shapes))
        cached = cache.get(key)
        if cached is not None:
            return cached, True
    regions.sort()
    if any(a + n > b for (a, n), (b, _) in zip(regions, regions[1:])):
        raise ValueError("overlapping destination in device gather")
    plans, expected = [], {}
    total_wrs = 0
    for size, spans, routes, cap, sges, _, total in shapes:
        if not len(routes) <= total <= cap * (_MAX_WRITES - total_wrs):
            raise ValueError("owner WR budget exceeded")
        writes = _entry_writes(spans, size, bound, routes, cap, sges)
        total_wrs += len(writes)
        if total_wrs > _MAX_WRITES:
            raise ValueError("owner WR budget exceeded")
        names = tuple(provider.rails[i] for i in routes)
        if provider.owner_aggregation is None:
            for wr in writes:
                name = provider.rails[wr.rail]
                if name not in expected:
                    expected[name] = Counter()
                counts = expected[name]
                counts["posted_bytes"] += wr.nbytes
                counts["posted_wrs"] += 1
                counts["posted_sges"] += len(wr.src_sges)
        plans.append((names, writes))
    batch = None
    if provider.owner_aggregation is not None:
        batch = aggregate(provider, plans)
        expected = batch.expected(provider.rails)
        if len(expected) > 1 and any(not provider.limits[provider.rails.index(name)].independent_byte_writes
                                     for name in expected):
            raise ValueError("parallel connections require independent byte writes")
    result = tuple(plans), tuple(regions), expected, batch
    if key is not None:
        cost = max(len(regions), sum(len(wr.src_sges) for _, writes in plans for wr in writes))
        cache.put(key, result, cost)
    return result, False


def _compact_writes(writes, mapping):
    # Preserve the authenticated WR boundaries, rail choices and SGE counts.
    return tuple(WriteRequest(wr.rail, wr.dst_offset,
                              tuple((mapping.offset(src, n), n) for src, n in wr.src_sges),
                              wr.nbytes) for wr in writes)


def _write_groups(sources, plans, exact):
    if not exact or len(sources) < 2:
        for source, (names, writes) in zip(sources, plans, strict=True):
            yield (source,), names, writes
        return
    # Only identical per-scope exact unions on the same rails may share a binding.
    batches = {}
    for source, (names, writes) in zip(sources, plans, strict=True):
        key = (source.shared_plan or source, names)
        peers, _, merged = batches.setdefault(key, ([], names, []))
        peers.append(source)
        merged.extend(writes)
    yield from batches.values()


class OwnerGatherService:
    """B owns the CQ through drain. Use one service per authenticated, exclusive queue set."""

    def __init__(self, endpoint, rails, *, claim, max_wr_bytes, max_src_sge, queue_depth,
                 max_source_bytes, timeout_s=30.0, batch_limit=64, source_cache_bytes=0, admission_hits=2,
                 read_policy=None, integrity_mode=None, integrity_sample_bps=None,
                 source_lease_bytes=0, source_lease_entries=512, source_lease_reserve_bytes=0,
                 coalesce_scopes=True, owner_aggregation=None, interleave_chains=False,
                 gather_plan_cache_spans=0):
        if (type(max_source_bytes) is not int or max_source_bytes < 1 or not callable(claim)
                or type(batch_limit) is not int or not 1 <= batch_limit <= 64):
            raise ValueError("invalid owner gather limits or grant verifier")
        self._plans = _GeometryPlans(gather_plan_cache_spans)
        self._endpoint = endpoint
        self._claim = claim
        self._limit = batch_limit
        self._budget = max_source_bytes
        self._policy = ReadPolicy.from_env() if read_policy is None else read_policy
        if not isinstance(self._policy, ReadPolicy):
            raise TypeError("expected owner ReadPolicy")
        self._scheduler = MultiRailProvider(endpoint, rails, stripe_threshold_bytes=1, max_wr_bytes=max_wr_bytes,
                                            max_src_sge=max_src_sge, queue_depth=queue_depth, profile=True,
                                            completion_timeout_s=timeout_s, grouped_post=endpoint.post_chain > 1,
                                            integrity_mode=integrity_mode, integrity_sample_bps=integrity_sample_bps)
        self._metadata = getattr(endpoint, "_metadata", None)
        if type(interleave_chains) is not bool:
            raise TypeError("interleave_chains must be boolean")
        self._interleave_width = endpoint.post_chain if interleave_chains else 0
        self._routed = _optional_method(endpoint, "_bind_routed_vector") is not None
        self._scratch = None
        if owner_aggregation is not None:
            if self._metadata is None or not isinstance(owner_aggregation, dict):
                raise ValueError("aggregation requires authorized owner metadata and a policy dictionary")
            policy = Aggregation(**owner_aggregation)
            if policy.mode != "pack" and not self._routed and not callable(endpoint._bind_vector):
                raise NotImplementedError("vector aggregation requires multi-source registration")
            self._scheduler.owner_aggregation = policy
            self._scratch = bytearray(policy.pack_bytes)
        self._contract = _contract(self._scheduler, self._policy.signature())
        self._handles = _contract(self._scheduler, self._policy.signature(), handles=True)
        self._lock = Lock()
        self._failed = False
        if type(source_cache_bytes) is not int or source_cache_bytes < 0 or type(admission_hits) is not int or admission_hits < 1:
            raise ValueError("invalid owner cache capacity or threshold")
        if (type(coalesce_scopes) is not bool or type(source_lease_bytes) is not int or source_lease_bytes < 0
                or (not source_lease_bytes and (source_lease_reserve_bytes or source_lease_entries != 512))
                or (source_lease_bytes and (source_cache_bytes or self._policy.mode not in ("page", "exact")))):
            raise ValueError("invalid owner lease configuration")
        self._coalesce = coalesce_scopes
        self._leases = (OwnerLeaseCache(getattr(endpoint, "_metadata", None), source_lease_bytes,
                                        entries=source_lease_entries, reserve_bytes=source_lease_reserve_bytes,
                                        admission_hits=admission_hits) if source_lease_bytes else None)
        self._cache = (HostPageCache(source_cache_bytes, pin_memory=False)
                       if source_cache_bytes and self._policy.mode != "exact" else None)
        self._admission_hits = admission_hits
        self._closed = False

    def describe(self, token, refs):
        """Issue handle bindings through the trusted admission path only."""
        if self._metadata is None or self._failed or self._closed:
            raise PermissionError("owner metadata unavailable")
        refs = tuple(refs)
        numbers = self._metadata.describe(token, refs)
        return tuple((number, ref.key, ref.size, ref.digest) for number, ref in zip(numbers, refs, strict=True))

    def prime_read_leases(self, token, refs):
        """Reserve a bounded hot set on B without making it visible to a new grant."""
        with self._lock:
            if self._leases is None or self._closed or self._failed:
                raise PermissionError("owner lease cache unavailable")
            return self._endpoint.prime_read_leases(self._leases, token, refs, max_source_bytes=self._budget,
                                                    coalesce_scopes=self._coalesce)

    def lease_stats(self):
        return self._leases.stats() if self._leases is not None else {}

    def trim_read_leases(self, target_bytes=0):
        return self._leases.trim(target_bytes) if self._leases is not None else 0

    def close(self):
        with self._lock:
            if self._failed:
                raise DrainError("owner mappings still quarantined")
            self._closed = True
            if self._leases is not None:
                self._leases.close()
            if self._cache is not None:
                self._cache.close()

    def gather_device_batch(self, request):
        started = perf_counter_ns()
        deadline = monotonic() + self._scheduler.timeout
        compact = isinstance(request, dict) and (request.get("version") == 3 or
                                                 (request.get("version") == 4 and request.get("compact") is True))
        if not isinstance(request, dict) or not _matches(request, self._handles if compact else self._contract):
            raise ValueError("incompatible owner protocol, integrity or read policy")
        if (not isinstance(request.get("call"), str) or len(request["call"]) != 32
                or not isinstance(request.get("grant"), str) or not request["grant"]):
            raise ValueError("invalid authenticated device grant")
        entries, bound = request["entries"], request["destination_bytes"]
        handles = None
        if compact:
            if self._metadata is None or not isinstance(entries, list) or not 1 <= len(entries) <= self._limit:
                raise PermissionError("compact requests require local owner metadata and bounded entries")
            if any(not isinstance(e, (tuple, list)) or len(e) != 3 for e in entries):
                raise ValueError("invalid compact gather entry")
            handles = [e[0] for e in entries]
            resolved = self._metadata.expand(handles)
            if request.get("binding_tag") != _binding_tag(handles, resolved):
                raise PermissionError("compact object binding mismatch")
            entries = [(*identity, spans, rails) for identity, (_, spans, rails) in zip(resolved, entries, strict=True)]
        planning = perf_counter_ns()
        (plans, regions, expected, batch), hit = _prepare(self._scheduler, entries, bound, self._limit, self._plans)
        planning = perf_counter_ns() - planning
        identities = [(key, size, digest) for key, size, digest, _, _ in entries]
        if self._policy.mode != "exact" and sum(size for _, size, _ in identities) > self._budget:
            raise BufferError("owner source window exceeded")
        queued = perf_counter_ns()
        if not self._lock.acquire(timeout=max(0, deadline - monotonic())):
            raise TimeoutError("owner queue busy")
        try:
            if self._failed or self._closed or monotonic() >= deadline:
                raise DrainError("owner session unavailable")
            waiting = perf_counter_ns() - queued
            result = self._execute(request, entries, identities, plans, regions, tuple(expected),
                                   started, deadline, handles, batch)
            result["planning"] = [planning, waiting, int(hit)]
            return result
        finally:
            self._lock.release()

    def _execute(self, request, entries, identities, plans, regions, rails, started, deadline, handles, batch):
        checked = perf_counter_ns()
        grant = group = None
        sources = []
        counts = _HostWrites(self._scheduler)
        bind_ns = transfer_ns = release_ns = zeros = 0
        binding_started = False
        try:
            grant = self._claim(request["grant"], call_id=request["call"], rails=rails,
                                destination_bytes=request["destination_bytes"], regions=regions)
            claimed = perf_counter_ns()
            source_ranges = [tuple((src, length) for src, _, length in spans)
                             for _, _, _, spans, _ in entries]
            opts = {} if handles is None else dict(owner_handles=handles)
            if self._leases is not None:
                opts["lease_cache"] = self._leases
            if not self._coalesce:
                opts["coalesce_scopes"] = False
            sources, reads = self._endpoint.acquire_verified_sources(
                identities, cache=self._cache, admission_hits=self._admission_hits,
                source_ranges=source_ranges, read_policy=self._policy, max_source_bytes=self._budget,
                owner_grant=grant, integrity=_integrity(self._scheduler), **opts)
            payload = None
            extra = {}
            if batch is not None:
                for source in sources:
                    source.check_permit()
                assembling = perf_counter_ns()
                payload, writes = batch.materialize(sources, self._scratch,
                                                    routed_rails=self._scheduler.rails if self._routed else None)
                groups = [(sources, rails, writes)]
                extra = dict(aggregation=self._scheduler.owner_aggregation.signature(), compact=handles is not None,
                             owner_assemble_ns=perf_counter_ns() - assembling,
                             owner_pack_bytes=batch.nbytes if batch.packed else 0,
                             owner_original_wrs=batch.original_wrs, owner_vector_wrs=batch.vector_wrs)
            else:
                if any(source.mapping is not None for source in sources):
                    plans = [(names, _compact_writes(writes, src.mapping) if src.mapping is not None else writes)
                             for src, (names, writes) in zip(sources, plans, strict=True)]
                groups = _write_groups(sources, plans, self._policy.mode == "exact")
            acquired = perf_counter_ns()
            for peers, names, writes in groups:
                if monotonic() >= deadline:
                    raise TimeoutError("owner deadline expired")
                before = perf_counter_ns()
                binding_started = True
                source = peers[0]
                try:
                    for peer in peers[1:]:
                        peer.check_permit()
                    group = source.bind(grant.descriptor, rails=names, payload=payload)
                except (BindRejected, BindUnsupported):
                    binding_started = False
                    raise
                bound = perf_counter_ns()
                done = _Gather(source, counts, group, writes, deadline=deadline,
                               interleave_width=self._interleave_width)
                done.start()
                if done.wait_visible() != sum(wr.nbytes for wr in writes):
                    raise DrainError("short owner device write")
                finished = perf_counter_ns()
                zeros += group.zero_length_cqes
                if batch is not None:
                    extra.update(owner_post_calls=group.post_calls, owner_chain_calls=group.chain_calls)
                group.release()
                group = None
                for peer in peers:
                    peer.release()
                bind_ns += bound - before
                transfer_ns += finished - bound
                release_ns += perf_counter_ns() - finished
            before = perf_counter_ns()
            _confirm_release(grant.release)
            release_ns += perf_counter_ns() - before
        except BaseException:
            if grant is not None and not binding_started:
                try:
                    for source in sources:
                        source.release()
                    _confirm_release(grant.release)
                except BaseException:
                    self._failed = True
                    _quarantined.append((self, grant, group, sources))
                    raise
                raise
            # Never detach a mapping or release an object after an ambiguous partial batch.
            self._failed = True
            _quarantined.append((self, grant, group, sources))
            raise
        report = counts.stats()
        packed = reads.pop("owner_sparse_contiguous_bytes", 0)
        accounting = {key: reads.pop(key) for key in _OWNER_BYTES}
        reuse = {key: reads.pop(key, 0) for key in _REUSE}
        return dict(version=request["version"], call=request["call"], packed_bytes=packed, **extra,
                    **({"handles": handles} if handles is not None else {}),
                    integrity=_integrity(self._scheduler), read_policy=self._policy.signature(),
                    objects=len(sources), reads=reads, zeros=zeros, accounting=accounting, reuse=reuse,
                    rails={name: report[f"rail_{self._scheduler.rails.index(name)}"] for name in rails},
                    segments_ns=[checked - started, claimed - checked, acquired - claimed,
                                 bind_ns, transfer_ns, release_ns])


def _receipt(result, request, expected, handles=None, batch=None):
    n = len(request["entries"])
    logical = sum(e[1] for e in request["entries"])
    if (not isinstance(result, dict) or type(result.get("version")) is not int or result["version"] != request["version"]
            or result.get("call") != request["call"] or type(result.get("objects")) is not int
            or result["objects"] != n or not isinstance(result.get("reads"), dict)
            or set(result["reads"]) != set(_READ)
            or any(type(v) is not int or v < 0 for v in result["reads"].values())
            or type(result.get("zeros")) is not int or not 0 <= result["zeros"] <= sum(
                counts["posted_wrs"] for counts in expected.values())
            or not isinstance(result.get("segments_ns"), list) or len(result["segments_ns"]) != len(_STAGES)
            or any(type(v) is not int or v < 0 for v in result["segments_ns"])
            or not isinstance(result.get("rails"), dict) or result["rails"].keys() != expected.keys()):
        raise DrainError("invalid owner gather receipt")
    if "planning" in result:
        timing = result["planning"]
        if (not isinstance(timing, list) or len(timing) != 3 or any(type(v) is not int or v < 0 for v in timing)
                or timing[2] > 1 or timing[0] + timing[1] > result["segments_ns"][0]):
            raise DrainError("invalid owner planning accounting")
    reads = result["reads"]
    if request["version"] == 3 or request.get("compact") is True:
        returned = result.get("handles")
        if (not handles or not isinstance(returned, list) or returned != handles or
                any(type(i) is not int for i in returned) or reads["owner_local_metadata_hits"] != n):
            raise DrainError("invalid owner handle receipt")
    cold = n - reads["owner_cached_pages"]
    if "reuse" in result:
        reuse = result["reuse"]
        if (not isinstance(reuse, dict) or reuse.keys() != set(_REUSE)
                or any(type(v) is not int or v < 0 for v in reuse.values())
                or reuse["owner_coalesced_groups"] > cold - reads["owner_read_groups"]
                or reuse["owner_lease_batches"] not in (0, 1)
                or reuse["owner_lease_full_hit_batches"] != int(cold == 0) * reuse["owner_lease_batches"]
                or reuse["owner_lease_hits"] != reads["owner_cached_pages"] * reuse["owner_lease_batches"]
                or not reuse["owner_lease_hits"] <= reuse["owner_lease_hit_bytes"] <= reads["owner_cached_bytes"]
                or bool(reuse["owner_lease_hits"]) != bool(reuse["owner_lease_hit_bytes"])
                or (reuse["owner_lease_batches"] and (reads["owner_local_metadata_hits"] != n
                                                      or reads["owner_copy_bytes"]))):
            raise DrainError("invalid owner lease accounting")
    sparse = reads["owner_sparse_pages"]
    ranges = reads["owner_sparse_ranges"]
    compact = reads["owner_sparse_bytes"]
    saved = reads["owner_sparse_saved_bytes"]
    policy = reads["owner_sparse_policy_pages"]
    capable = reads["owner_sparse_capable_pages"]
    fallback = reads["owner_sparse_fallback_pages"]
    contract = {"version": request["version"]}
    if request["version"] in (2, 3, 4):
        contract.update(read_policy=request["read_policy"], integrity=request["integrity"])
    if request["version"] == 4:
        contract.update(aggregation=request["aggregation"], compact=request["compact"])
        if batch is None or any(type(result.get(k)) is not int or result[k] < 0 for k in _AGGREGATE):
            raise DrainError("missing aggregated WRITE accounting")
        posts, chains = result["owner_post_calls"], result["owner_chain_calls"]
        if (result["owner_pack_bytes"] != (batch.nbytes if batch.packed else 0)
                or result["owner_assemble_ns"] > result["segments_ns"][2]
                or result["owner_original_wrs"] != batch.original_wrs
                or result["owner_vector_wrs"] != batch.vector_wrs
                or reads["owner_local_metadata_hits"] != n
                or not 1 <= posts <= len(batch.writes) or chains > posts
                or not posts + chains <= len(batch.writes) <= posts + 31 * chains):
            raise DrainError("inconsistent aggregated WRITE receipt")
    if not _matches(result, contract):
        raise DrainError("owner integrity or read policy mismatch")
    accounting = result.get("accounting")
    if accounting is not None or request["version"] in (2, 3, 4):
        if (not isinstance(accounting, dict) or accounting.keys() != set(_OWNER_BYTES)
                or any(type(v) is not int or v < 0 for v in accounting.values())
                or not (int(cold > 0) <= accounting["owner_raw_cold_bytes"] <= accounting["owner_planned_bytes"]
                        <= logical - reads["owner_cached_bytes"])
                or accounting["owner_raw_cold_bytes"] > sum(c["posted_bytes"] for c in expected.values())
                or accounting["owner_verified_bytes"] + accounting["owner_exact_bytes"] > reads["owner_materialized_bytes"]
                or accounting["owner_unmeasured_integrity_groups"] > reads["owner_read_groups"]
                or accounting["owner_sparse_split_bytes"] > reads["owner_sparse_pack_bytes"]
                or accounting["owner_sparse_split_plans"] > sparse
                or bool(accounting["owner_sparse_split_plans"]) != bool(accounting["owner_sparse_split_bytes"])
                or accounting["owner_sampled_pages"] > cold
                or (accounting["owner_sampled_pages"] and result.get("integrity", ["strict"])[0] != "sample")
                or (accounting["owner_exact_bytes"] and result.get("integrity", ["strict"])[0] == "strict")):
            raise DrainError("invalid owner byte accounting")
        if request["version"] in (2, 3, 4) and (accounting["owner_unmeasured_integrity_groups"] or
                accounting["owner_verified_bytes"] + accounting["owner_exact_bytes"] != reads["owner_materialized_bytes"]):
            raise DrainError("invalid owner byte accounting")
    exact = request["version"] in (2, 3, 4) and request["read_policy"][0] == "exact"
    if exact and (policy != cold or reads["owner_materialized_bytes"] > accounting["owner_planned_bytes"]):
        raise DrainError("owner exact read exceeded the requested coverage")
    if (not int(cold > 0) <= reads["owner_read_groups"] <= cold
            or reads["owner_resolve_keys"] != n or reads["owner_resolve_calls"] not in (0, n)
            or reads["owner_resolve_calls"] + reads["owner_local_metadata_hits"] != n
            or reads["owner_resolve_ns"] > result["segments_ns"][2]
            or reads["owner_unmeasured_groups"] > reads["owner_read_groups"]
            or policy not in (0, cold) or reads["owner_sparse_auto_pages"] not in (0, policy)
            or not sparse <= capable <= policy or not policy - capable <= fallback <= policy - sparse
            or not sparse <= ranges <= _MAX_SPANS * (n if exact else 1) or (not sparse and ranges)
            or saved < sparse or compact < ranges or (not sparse and (saved or compact))
            or type(result.get("packed_bytes", 0)) is not int or result.get("packed_bytes", 0) < 0
            or reads["owner_sparse_pack_bytes"] + result.get("packed_bytes", 0) > compact
            or not reads["owner_native_calls"] <= reads["owner_native_keys"] <= cold - sparse + ranges
            or reads["owner_materialized_bytes"] + reads["owner_cached_bytes"] + saved > logical
            or reads["owner_copy_bytes"] + reads["owner_cached_bytes"] + saved + compact > logical
            or (cold == 0) != (reads["owner_cached_bytes"] == logical)):
        raise DrainError("invalid owner source accounting")
    for name, counts in result["rails"].items():
        if (not isinstance(counts, dict) or not counts.keys() <= set(_COUNTS)
                or any(type(v) is not int or v < 0 for v in counts.values())
                or any(counts.get(k) != v for k, v in expected[name].items())
                or counts.get("completed_bytes") != counts["posted_bytes"]
                or counts.get("completed_wrs") != counts["posted_wrs"] or counts.get("cq_errors") != 0
                or not 1 <= counts.get("cq_batches", 0) <= counts["posted_wrs"]):
            raise DrainError("unconfirmed owner gather completions")


def _route_entries(provider, items, request_id):
    entries, small = [], []
    localized = provider.batch_routing == "contiguous" and len(provider.rails) > 1
    for key, size, digest, spans in items:
        nbytes = sum(row[2] for row in spans)
        if localized and (nbytes < provider.threshold or nbytes == 1):
            small.append((min(row[1] for row in spans), len(entries), nbytes))
            names = ()
        else:
            names = tuple(provider.rails[i] for i in provider._routes(nbytes, request_id))
        entries.append((key, size, digest, spans, names))
    if small:
        home = provider._routes(1, request_id)[0]
        count = 1
        if len(small) > 1 and sum(item[2] for item in small) >= provider.threshold:
            count = min(len(small), len(provider.rails))
            small.sort()
        for lane, (start, end, _) in enumerate(_contiguous_groups((item[2] for item in small), count)):
            name = provider.rails[(home + lane) % len(provider.rails)]
            for _, i, _ in small[start:end]:
                entries[i] = (*entries[i][:4], (name,))
    return entries


class DeviceGatherClient:
    def __init__(self, provider, read_policy=None, gather_plan_cache_spans=0):
        self._plans = _GeometryPlans(gather_plan_cache_spans)
        self._provider = provider
        self.policy = ReadPolicy.from_env() if read_policy is None else read_policy
        if not isinstance(self.policy, ReadPolicy):
            raise TypeError("expected device ReadPolicy")
        self._expected_policy = self.policy.signature()
        handles = getattr_static(provider.transport, "owner_handles", None)
        self.handles = getattr(provider.transport, "owner_handles") if handles is not None else None
        if self.handles is not None and not isinstance(self.handles, OwnerHandleTable):
            raise TypeError("expected an explicit consumer owner handle table")
        self._contract = _contract(provider, self._expected_policy, handles=self.handles is not None)
        self._export = _optional_method(provider.transport, "export_device_batch")
        self._call = _optional_method(provider.transport, "gather_device_batch")
        if self._export is None or self._call is None:
            raise NotImplementedError("device_gather_limit requires an authenticated batch exporter and owner RPC")
        self._lock = Lock()
        self._failed = False

    def gather(self, items, destination, stream):
        provider = self._provider
        request_id = current_request()
        snapshot = self.handles.snapshot(request_id) if self.handles is not None else None
        planning = perf_counter_ns() if provider.time_control_calls else 0
        entries = _route_entries(provider, items, request_id)
        (_, regions, expected, batch), hit = _prepare(provider, entries, len(destination),
                                                     provider.device_gather_limit, self._plans)
        if provider.time_control_calls:
            planning = perf_counter_ns() - planning
        handles = None
        call_id = uuid4().hex
        queued = perf_counter_ns() if provider._profile else 0
        with self._lock:
            if self._failed:
                raise DrainError("device gather session quarantined")
            acquired = perf_counter_ns() if provider._profile else 0
            if snapshot is not None:
                handles = self.handles.lookup(request_id, entries, snapshot=snapshot)
                binding_tag = _binding_tag(handles, entries)
            target = None
            try:
                start = perf_counter_ns()
                deadline = monotonic() + provider.timeout
                target = self._export(destination, stream=stream, call_id=call_id, rails=tuple(expected), regions=regions)
                request = dict(self._contract, call=call_id, grant=target.descriptor,
                               destination_bytes=len(destination), entries=entries)
                if not isinstance(target.descriptor, str) or not target.descriptor or monotonic() >= deadline:
                    raise DrainError("invalid or expired export")
                exported = perf_counter_ns()
                message = request.copy()
                for key in ("integrity", "read_policy", "aggregation"):
                    if key in request:
                        message[key] = request[key].copy()
                if handles is not None:
                    wire = [(number, entry[3], entry[4]) for number, entry in zip(handles, entries, strict=True)]
                    message.update(entries=wire, binding_tag=binding_tag)
                result = self._call(message)
                replied = perf_counter_ns()
                _receipt(result, request, expected, handles, batch)
                remaining = deadline - monotonic()
                if remaining <= 0 or target.wait_visible(timeout_s=remaining) is not None or monotonic() >= deadline:
                    raise DrainError("missing consumer visibility")
                visible = perf_counter_ns()
                _confirm_release(target.release)
            except BaseException as exc:
                self._failed = True
                _quarantined.append((self, target, destination, stream, entries))
                raise DrainError("device batch outcome uncertain, do not replay") from exc
        if provider._profile:
            counters = result["rails"]
            first = next(iter(expected))
            counters[first].update(device_gather_calls=1, device_gather_objects=len(entries),
                                   device_plan_batches=1, device_plan_cache_hits=int(hit),
                                   owner_policy_mismatches=int(result.get("read_policy") != self._expected_policy),
                                   owner_sparse_contiguous_bytes=result.get("packed_bytes", 0),
                                   **result["reads"], owner_zero_length_cqes=result["zeros"],
                                   owner_logical_bytes=sum(e[1] for e in entries))
            if handles is not None:
                counters[first].update(owner_handle_lookup_ns=start - acquired,
                                       owner_handle_queue_ns=acquired - queued, owner_handle_batches=1, owner_handle_objects=len(handles),
                                       owner_handle_bytes=8 * len(handles),
                                       owner_identity_bytes=sum(len(e[0].encode()) + len(e[2].encode()) + 8
                                                                for e in entries))
            if batch is not None:
                counters[first].update({key: result[key] for key in _AGGREGATE})
                counters[first].update(owner_aggregated_batches=1, owner_packed_batches=int(batch.packed))
            if "reuse" in result:
                counters[first].update(result["reuse"])
            if result.get("accounting") is not None:
                counters[first].update(result["accounting"])
            else:
                counters[first]["owner_unmeasured_integrity_groups"] = result["reads"]["owner_read_groups"]
            if "planning" in result:
                planned, waited, owner_hit = result["planning"]
                counters[first].update(owner_plan_batches=1, owner_plan_cache_hits=owner_hit)
                if provider.time_control_calls:
                    counters[first].update(owner_plan_ns=planned, owner_queue_ns=waited)
            if provider.time_control_calls:
                counters[first].update(device_plan_ns=planning, device_queue_ns=acquired - queued)
                counters[first].update(zip(_STAGES, result["segments_ns"]))
                counters[first].update(device_export_ns=exported - start, device_rpc_ns=replied - exported,
                                       visibility_ns=visible - replied, release_ns=perf_counter_ns() - visible)
            provider._record(counters)
        return sum(length for _, length in regions)


def gather_plans(transfer, items, stream):
    """Preserve ordered writes. Flush before changing the view, exceeding budget or aliasing."""
    from .direct_pipeline import _overlaps
    from .layout import compile_spans

    pending = []
    ranges = []
    budget = transfer.store.window_bytes
    used = charged = spans_count = 0
    tensor = None
    exact = transfer.read_policy.mode == "exact"
    coverage = {} if exact else None

    def flush():
        start = perf_counter_ns() if transfer.profile else 0
        try:
            visible = transfer.store.gather_device_batch(pending, destination, stream=consumer)
        except BaseException as exc:
            if getattr(exc, "device_gather_drain_unknown", False) is True:
                raise DrainError("owner device gather was not confirmed") from exc
            raise
        if type(visible) is not int or visible != sum(hi - lo for lo, hi in ranges):
            _quarantined.append((transfer, destination, consumer, tuple(pending)))
            raise DrainError("short device gather receipt")
        if transfer.profile:
            transfer._record("read", start, used, visible, "rh2d", {
                "read_rh2d_spans": spans_count, "read_rh2d_selected_bytes": visible,
                "read_owner_batches": 1, "read_owner_batch_pages": len(pending),
                "read_owner_batch_ns": perf_counter_ns() - start,
            }, pages=len(pending))

    for item in items:
        ref, target, src_layout, dst_layout, pairs = item
        if not len(pairs):
            compile_spans(src_layout, dst_layout, pairs, ref.size, 0)
            continue
        _, view, spans, current_stream = transfer._plan_rh2d(*item, stream)
        if len(spans) > _MAX_SPANS:
            raise ValueError("too many spans in one owner gather object")
        parts = spans.tolist()
        current = sorted((dst, dst + size) for _, dst, size in parts)
        charge = ref.size
        if exact:
            if transfer.store.is_sampled(ref):
                selected = ((0, ref.size),)
            elif ref.chunk_bytes:
                selected = choose_ranges(transfer.store, ref, ((s, n) for s, _, n in parts),
                                         transfer.read_policy, granularity=ref.chunk_bytes)
            else:
                selected = cold_union((s, n) for s, _, n in parts)
            size = sum(n for _, n in selected)
            previous = coverage.get(ref.key)
            if previous is None:
                union, charge = selected, size
            else:
                union = cold_union(previous + selected)
                charge = sum(n for _, n in union) - sum(n for _, n in previous)
        if pending and (target is not tensor or current_stream != consumer
                        or len(pending) >= transfer.device_gather_limit or charged + charge > budget
                        or spans_count + len(spans) > _MAX_SPANS or _overlaps(ranges, current)):
            flush()
            pending.clear()
            ranges.clear()
            used = charged = spans_count = 0
            if exact:
                coverage.clear()
                union, charge = selected, size
        if charge > budget:
            raise BufferError("device gather source exceeds the window")
        if exact:
            coverage[ref.key] = union
        if not pending:
            tensor, destination, consumer = target, view, current_stream
        ranges = sorted(ranges + current)
        pending.append((ref, spans))
        used += ref.size
        charged += charge
        spans_count += len(spans)
    if pending:
        flush()
