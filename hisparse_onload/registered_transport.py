"""Bind a DataSystem owner service to allocation-scoped, registered WRITE queues."""

from contextlib import ExitStack
from itertools import islice
from threading import Lock
from time import monotonic, perf_counter_ns

from .host_cache_transport import HostSlot
from .multirail import Completion, PostRejected, _optional_method
from .owner_metadata import OwnerMetadata
from .ops import DrainError, _quarantined


_MAX_SPANS = 4096
_registered_groups = set()
_registered_lock = Lock()
_OWNER_SPARSE = ("owner_sparse_policy_pages", "owner_sparse_auto_pages", "owner_sparse_capable_pages",
                 "owner_sparse_pages", "owner_sparse_ranges", "owner_sparse_bytes", "owner_sparse_saved_bytes",
                 "owner_sparse_fallback_pages", "owner_sparse_pack_bytes")

_OWNER_BYTES = ("owner_raw_cold_bytes", "owner_planned_bytes", "owner_verified_bytes",
                "owner_exact_bytes", "owner_unmeasured_integrity_groups", "owner_sparse_split_plans",
                "owner_sparse_split_bytes", "owner_sampled_pages")


def _integrity(provider):
    mode = getattr(provider, "integrity_mode", "strict")
    return [mode, provider.integrity_sample_bps] if mode == "sample" else [mode]


def _cold_ranges(group, ranges):
    from .sparse_reads import cold_union

    by_key = {}
    for index, ref in group:
        by_key.setdefault(ref.key, []).extend(ranges[index] if ranges is not None else ((0, ref.size),))
    total = 0
    for key, parts in by_key.items():
        by_key[key] = tuple(parts) if len(parts) == 1 else cold_union(parts)
        total += sum(n for _, n in by_key[key])
    return by_key, total


def _plan_bytes(store, group, requests):
    if requests is None:
        return sum({ref.key: ref.size for _, ref in group}.values()), 0
    charge = _optional_method(store, "sparse_read_scratch")
    packed = getattr(store, "packed_intervals", False) is True
    total = scratch = 0
    for _, spans in dict.fromkeys((ref.key, spans) for ref, spans in requests):
        size = sum(n for _, n in spans)
        total += size
        if len(spans) > 1:
            scratch += charge(spans) if charge else (0 if packed else size)
    return total, scratch


def _excess_hits(resolved, groups, ranges, policy, pinned, budget, sources):
    from .sparse_reads import choose_ranges

    limit = min(store.window_bytes for store, _ in resolved)
    if budget is not None:
        limit = min(limit, budget)
    if pinned + 2 * sum(ref.size for _, group in groups for _, ref in group) <= limit:
        return ()

    def charge(store, ref, indices):
        spans = choose_ranges(store, ref, [s for i in indices for s in ranges[i]], policy)
        return sum(_plan_bytes(store, (), [(ref, spans)]))

    by_object = {}
    for i, (store, ref) in enumerate(resolved):
        hot, cold = by_object.setdefault((id(store), ref.key), ([], []))
        (hot if sources[i] is not None else cold).append(i)
    excess = pinned - limit
    candidates = []
    for hot, cold in by_object.values():
        store, ref = resolved[(cold or hot)[0]]
        cost = charge(store, ref, cold) if cold else 0
        excess += cost
        if hot:
            views = {sources[i].shared_plan for i in hot}
            candidates.append((cost + sum(pin.size for pin in views), hot, cold))
    if excess <= 0:
        return ()

    # Only replace a retained superset when a fresh exact union would save space.
    savings = []
    for cost, hot, cold in candidates:
        store, ref = resolved[hot[0]]
        try:
            saved = cost - charge(store, ref, hot + cold)
        except NotImplementedError:
            continue
        if saved > 0:
            savings.append((saved, hot))
    victims = []
    for saved, hot in sorted(savings, reverse=True):
        victims.extend(hot)
        excess -= saved
        if excess <= 0:
            return victims
    # Per-object scratch is conservative. Let the normal cold planner validate the grouped budget.
    return [i for i, source in enumerate(sources) if source is not None]


def _merge_sessions(groups):
    merged = []
    for store, group in groups:
        for first, batch in merged:
            compatible = _optional_method(first, "shares_read_session")
            if (compatible and compatible(store) is True
                    and _optional_method(first, "acquire_scoped_sparse_reads")):
                batch.extend(group)
                break
        else:
            merged.append((store, group))
    return merged


def _confirm_release(release):
    if release() is not None:
        raise DrainError("release was not confirmed")


class BindRejected(PermissionError):
    """Owner acknowledged refusal and holds no registration for this attempt."""


class BindUnsupported(NotImplementedError):
    """Owner confirmed this capability is unavailable before creating a group."""


class DataSystemPoolEndpoint:
    """Instantiate on B for one authenticated client session and its allowed rails."""

    def __init__(self, limits, *, resolve_object, bind_registered_group, post_chain=1, posted_length_on_zero=False,
                 bind_registered_vector=None, bind_registered_routed_vector=None):
        if type(post_chain) is not int or not 1 <= post_chain <= 32:
            raise ValueError("post_chain must be in [1, 32]")
        if type(posted_length_on_zero) is not bool:
            raise ValueError("posted_length_on_zero must be boolean")
        self.post_chain = post_chain
        self.posted_length_on_zero = posted_length_on_zero
        self._limits = dict(limits)
        self._resolve = resolve_object
        self._metadata = resolve_object if isinstance(resolve_object, OwnerMetadata) else None
        self._bind = bind_registered_group
        self._bind_vector = bind_registered_vector
        self._bind_routed_vector = bind_registered_routed_vector

    def limits(self, rail):
        return self._limits[rail]

    def acquire_verified_source(self, key, size, digest):
        if self._metadata is not None:
            raise PermissionError("owner metadata requires a batch with authenticated scopes")
        store, ref = self._resolve(key)
        if (ref.key, ref.size, ref.digest) != (key, size, digest):
            raise ValueError("requested source differs from the authorized object version")
        # The owner SDK pins the local immutable buffer and verifies the bytes under its window budget.
        return _PinnedSource(self, store.acquire_read(ref))

    def prime_read_leases(self, lease_cache, token, refs, *, max_source_bytes, coalesce_scopes=True):
        """Warm a trusted local scope before demand. A single token always represents one reader."""
        from .owner_leases import OwnerLeaseCache

        if self._metadata is None or not isinstance(lease_cache, OwnerLeaseCache):
            raise PermissionError("priming requires an authenticated owner lease cache")
        if type(coalesce_scopes) is not bool or type(max_source_bytes) is not int or max_source_bytes <= 0:
            raise ValueError("invalid owner priming limits")
        generation = lease_cache.begin(self._metadata)
        refs = tuple(islice(refs, 65))
        if not 1 <= len(refs) <= 64:
            raise ValueError("prime between one and 64 owner references")
        identities = [(ref.key, ref.size, ref.digest) for ref in refs]
        resolved, permits = self._metadata.acquire((token,), identities)
        with ExitStack() as cleanup:
            for permit in permits:
                cleanup.callback(permit.release)
            if any(ref != authorized for ref, (_, authorized) in zip(refs, resolved, strict=True)):
                raise PermissionError("owner prime reference mismatch")
            return lease_cache.prime(permits, generation, max_source_bytes)

    def acquire_verified_sources(self, identities, *, cache=None, admission_hits=2,
                                 source_ranges=None, read_policy=None, max_source_bytes=None, owner_grant=None,
                                 integrity=None, lease_cache=None, coalesce_scopes=True, owner_handles=None):
        """Resolve all grants before accessing bytes. Cache hits still require an active scope."""
        if type(coalesce_scopes) is not bool:
            raise ValueError("invalid scope aggregation flag")
        if lease_cache is not None:
            if cache is not None or (read_policy and read_policy.mode not in ("page", "exact")):
                raise ValueError("owner leases require page or exact reads without a copy cache")
            generation = lease_cache.begin(self._metadata)
        groups, admissions = {}, set()
        hits = hit_bytes = fills = 0
        stats = dict(owner_native_calls=0, owner_native_keys=0, owner_materialized_bytes=0,
                     owner_native_ns=0, owner_checksum_ns=0, owner_unmeasured_groups=0)
        stats.update(dict.fromkeys(_OWNER_SPARSE + _OWNER_BYTES, 0))
        exact = read_policy is not None and read_policy.mode == "exact"
        with ExitStack() as cleanup:
            started = perf_counter_ns()
            permits = []
            if owner_handles is not None and self._metadata is None:
                raise PermissionError("owner handles require authenticated metadata")
            if self._metadata is not None:
                tokens = getattr(owner_grant, "owner_scopes", ())
                if owner_handles is None:
                    resolved, permits = self._metadata.acquire(tokens, identities)
                else:
                    resolved, permits = self._metadata.acquire(tokens, identities, handles=owner_handles)
                for permit in permits:
                    cleanup.callback(permit.release)
            else:
                resolved = []
                for key, size, digest in identities:
                    store, ref = self._resolve(key)
                    if (ref.key, ref.size, ref.digest) != (key, size, digest):
                        raise ValueError("requested source differs from the authorized object version")
                    resolved.append((store, ref))
            stats.update(owner_resolve_ns=perf_counter_ns() - started, owner_resolve_keys=len(resolved),
                         owner_local_metadata_hits=len(permits), owner_resolve_calls=len(resolved) - len(permits))
            if integrity is not None and any(_integrity(store) != integrity for store, _ in resolved):
                raise ValueError("owner SDK integrity policy differs from the authenticated request")
            sources = [None] * len(resolved)
            hot_pins = set()
            hit_physical = 0
            for index, (store, ref) in enumerate(resolved):
                if lease_cache is not None:
                    spans = source_ranges[index] if exact else ((0, ref.size),)
                    loan = lease_cache.find(permits[index].identity, spans)
                    if loan is not None:
                        cleanup.callback(loan.release)
                        source = _PinnedSource(self, loan, loan.pin.mapping)
                        source.shared_plan = loan.pin
                        sources[index] = source
                        hits += 1
                        hit_bytes += ref.size
                        hit_physical += len(loan.view)
                        hot_pins.add(loan.pin)
                        continue
                if cache is not None and ref.size <= cache.capacity_bytes:
                    guard = None if permits else store.acquire_cached_read_guard(ref)
                    try:
                        cached, admit = cache.observe(store, ref, admission_hits)
                    except BaseException:
                        if guard is not None:
                            guard.release()
                        raise
                    if cached is not None:
                        read = _CachedSource(cached, guard) if guard is not None else cached
                        cleanup.callback(read.release)
                        sources[index] = _PinnedSource(self, read)
                        hits += 1
                        hit_bytes += ref.size
                        continue
                    if guard is not None:
                        guard.release()
                    if admit and not exact:
                        admissions.add(index)
                groups.setdefault(id(store), (store, []))[1].append((index, ref))
            pinned = sum(pin.size for pin in hot_pins)
            if pinned and exact:
                victims = _excess_hits(resolved, groups.values(), source_ranges, read_policy,
                                       pinned, max_source_bytes, sources)
                for i in victims:
                    store, ref = resolved[i]
                    pin = sources[i].shared_plan
                    if pin in hot_pins:
                        hot_pins.remove(pin)
                        pinned -= pin.size
                    hits -= 1
                    hit_bytes -= ref.size
                    hit_physical -= pin.size
                    sources[i].release()
                    sources[i] = None
                    groups.setdefault(id(store), (store, []))[1].append((i, ref))
            domains = list(groups.values())
            if coalesce_scopes and len(domains) > 1 and (not read_policy or read_policy.mode in ("page", "exact")):
                domains = _merge_sessions(domains)
            if max_source_bytes is not None and pinned > max_source_bytes:
                raise BufferError("owner hot view exceeds source budget")
            cold_bytes = sum(ref.size for _, ref in resolved) - hit_bytes
            extra_budget = max_source_bytes - cold_bytes if max_source_bytes is not None else 0
            extra_spans = 0
            if source_ranges and read_policy is not None and read_policy.share_ranges:
                extra_spans = max(0, _MAX_SPANS - sum(map(len, source_ranges))) // max(len(groups), 1)
            for store, group in domains:
                scoped = any(resolved[i][0] is not store for i, _ in group)
                union, raw = _cold_ranges(group, source_ranges)
                stats["owner_raw_cold_bytes"] += raw
                if getattr(store, "integrity_mode", "strict") == "sample":
                    stats["owner_sampled_pages"] += sum(store.is_sampled(ref) for ref in {r.key: r for _, r in group}.values())
                requests = None
                if read_policy is not None and read_policy.mode != "page":
                    available = getattr(store, "window_bytes", cold_bytes) - getattr(store, "window_used", 0)
                    slack = min(extra_budget, available - cold_bytes)
                    requests = _owner_requests(store, group, source_ranges, read_policy, admissions, slack,
                                               stats, extra_spans, union, resolved)
                planned, scratch = _plan_bytes(store, group, requests)
                stats["owner_planned_bytes"] += planned
                if max_source_bytes is not None and pinned + stats["owner_planned_bytes"] + scratch > max_source_bytes:
                    raise BufferError("owner source window exceeded")
                if lease_cache is not None:
                    lease_cache.make_space(store, planned + scratch)
                if scoped:
                    leases, counts = store.acquire_scoped_sparse_reads(
                        (resolved[index][0], ref, requests[pos][1] if requests else ((0, ref.size),))
                        for pos, (index, ref) in enumerate(group))
                elif requests is not None:
                    leases, counts = store.acquire_sparse_reads(requests)
                elif measured := _optional_method(store, "acquire_reads_with_stats"):
                    leases, counts = measured([ref for _, ref in group])
                else:
                    leases = store.acquire_reads([ref for _, ref in group])
                    counts = None
                    stats["owner_unmeasured_groups"] += 1
                for lease in leases:
                    cleanup.callback(lease.release)
                if counts is None or not {"verified_bytes", "exact_bytes"} <= counts.keys():
                    stats["owner_unmeasured_integrity_groups"] += 1
                else:
                    if counts["exact_bytes"] and integrity and integrity[0] == "strict":
                        raise ValueError("unverified owner bytes under strict integrity")
                    stats["owner_verified_bytes"] += counts["verified_bytes"]
                    stats["owner_exact_bytes"] += counts["exact_bytes"]
                if counts is not None:
                    for key in ("native_calls", "native_keys", "materialized_bytes", "native_ns", "checksum_ns"):
                        stats["owner_" + key] += counts[key]
                    if requests is not None:
                        stats["owner_sparse_pack_bytes"] += counts["sparse_copy_bytes"]
                        stats["owner_sparse_split_plans"] += counts.get("sparse_split_plans", 0)
                        stats["owner_sparse_split_bytes"] += counts.get("sparse_split_bytes", 0)
                        stats["owner_sparse_contiguous_bytes"] = (stats.get("owner_sparse_contiguous_bytes", 0)
                                                                  + counts.get("sparse_contiguous_bytes", 0))
                for pos, ((index, ref), lease) in enumerate(zip(group, leases, strict=True)):
                    cold_bytes -= ref.size
                    mapping = None
                    if requests is not None:
                        mapping = _verified_mapping(lease, ref, requests[pos][1], source_ranges[index], stats, exact)
                    if index in admissions and mapping is None and cache.admit(store, ref, lease.view):
                        fills += ref.size
                    source = _PinnedSource(self, lease, mapping)
                    if exact and len(group) > 1:
                        source.shared_plan = (id(resolved[index][0]), ref)
                    sources[index] = source
            if ((exact or integrity and integrity != ["strict"]) and
                    (stats["owner_unmeasured_integrity_groups"] or
                     stats["owner_verified_bytes"] + stats["owner_exact_bytes"] != stats["owner_materialized_bytes"])):
                raise ValueError("missing owner integrity accounting")
            if permits:
                started = perf_counter_ns()
                for source, permit in zip(sources, permits, strict=True):
                    permit.check()
                    source._permit = permit
                stats["owner_resolve_ns"] += perf_counter_ns() - started
            if lease_cache is not None:
                offered = set()
                for source, permit in zip(sources, permits):
                    entry = permit.identity
                    if entry not in offered and source.shared_plan not in hot_pins:
                        source._read = lease_cache.offer(entry, source._read, source.mapping, generation)
                        offered.add(entry)
                lease_cache.record(len(resolved), hits, hit_physical)
                stats.update(owner_lease_batches=1, owner_lease_full_hit_batches=int(hits == len(resolved)),
                             owner_lease_hits=hits, owner_lease_hit_bytes=hit_physical)
            stats["owner_coalesced_groups"] = len(groups) - len(domains)
            cleanup.pop_all()
        return sources, dict(stats, owner_read_groups=len(domains), owner_cached_pages=hits,
                             owner_cached_bytes=hit_bytes, owner_copy_bytes=fills)


def _owner_requests(store, group, ranges, policy, admissions, slack, stats, extra_spans, union, resolved):
    from .sparse_reads import choose_ranges, share_ranges

    stats["owner_sparse_policy_pages"] += len(group)
    if policy.mode == "auto":
        stats["owner_sparse_auto_pages"] += len(group)
    exact = policy.mode == "exact"
    granularity = _optional_method(store, "sparse_read_granularity")
    if granularity is None or _optional_method(store, "acquire_sparse_reads") is None:
        if exact:
            raise NotImplementedError("owner SDK cannot perform exact reads")
        stats["owner_sparse_fallback_pages"] += len(group)
        return None
    requests = []
    partial = False
    shared = {}
    for index, ref in group:
        full = ((0, ref.size),)
        scope = resolved[index][0]
        block = scope.sparse_read_granularity(ref)
        if not block:
            sample = _optional_method(store, "is_sampled") if exact else None
            if exact and (sample is None or not sample(ref)):
                raise NotImplementedError("exact reads require compatible owner objects and range support")
            stats["owner_sparse_fallback_pages"] += 1
            requests.append((ref, full))
            continue
        stats["owner_sparse_capable_pages"] += 1
        if exact:
            selected = shared.get(ref.key)
            if selected is None:
                selected = union[ref.key] if block == 1 else choose_ranges(
                    scope, ref, union[ref.key], policy, granularity=block)
                shared[ref.key] = selected
        else:
            selected = choose_ranges(store, ref, ranges[index], policy, admit=index in admissions, granularity=block)
        if not exact and len(selected) > 1 and getattr(store, "packed_intervals", False) is not True:
            extra = max(0, 2 * sum(n for _, n in selected) - ref.size)
            if extra > max(slack, 0):
                stats["owner_sparse_fallback_pages"] += 1
                selected = full
            else:
                slack -= extra
        partial |= selected != full
        requests.append((ref, selected))
    if partial and policy.share_ranges and not exact:
        share_ranges(store, requests, policy, max_spans=extra_spans + sum(len(ranges[i]) for i, _ in group))
    return requests if partial else None


def _verified_mapping(lease, ref, planned, requested, stats, exact):
    from .sparse_reads import RangeMap

    size = len(lease.view)
    actual = tuple(lease.ranges)
    mapping = RangeMap(actual, size, ref.size)
    if size == ref.size:
        if exact and actual != planned:
            raise ValueError("unexpected whole-page fallback on an exact owner read")
        stats["owner_sparse_fallback_pages"] += int(planned != ((0, ref.size),))
        return None
    if actual != planned:
        raise ValueError("owner lease does not match planned byte ranges")
    for start, length in requested:
        mapping.offset(start, length)
    stats["owner_sparse_pages"] += 1
    stats["owner_sparse_ranges"] += len(actual)
    stats["owner_sparse_bytes"] += size
    stats["owner_sparse_saved_bytes"] += ref.size - size
    return mapping


class _CachedSource:
    def __init__(self, cached, guard):
        self.view = cached.view
        self._cached = cached
        self._guard = guard

    def release(self):
        self._cached.release()
        self._guard.release()


class _PinnedSource:
    def __init__(self, endpoint, read, mapping=None):
        self._endpoint = endpoint
        self._read = read
        self.mapping = mapping
        self.shared_plan = None
        self._permit = None
        self._lock = Lock()
        self._group = None
        self._uncertain = False

    def check_permit(self):
        if self._permit is not None:
            try:
                self._permit.check()
            except Exception as exc:
                raise BindRejected("owner grant invalid before binding") from exc

    @property
    def view(self):
        return self._read.view

    def bind(self, export, *, rails, payload=None):
        if not rails or len(set(rails)) != len(rails) or set(rails) - self._endpoint._limits.keys():
            raise BindRejected("connections outside this owner session")
        with self._lock:
            if self._read is None or self._group is not None or self._uncertain:
                raise DrainError("source lease is closed or already bound")
            self.check_permit()
            try:
                if isinstance(payload, dict):
                    if not callable(self._endpoint._bind_routed_vector):
                        raise BindUnsupported("routed multi-source registration unavailable")
                    backend = self._endpoint._bind_routed_vector(payload, export, rails=rails)
                elif isinstance(payload, tuple):
                    if not callable(self._endpoint._bind_vector):
                        raise BindUnsupported("multi-source registration unavailable")
                    backend = self._endpoint._bind_vector(payload, export, rails=rails)
                else:
                    view = self._read.view if payload is None else payload
                    backend = self._endpoint._bind(view, export, rails=rails)
            except NotImplementedError as exc:
                raise BindUnsupported(str(exc)) from exc
            except (PermissionError, ValueError, TypeError, PostRejected) as exc:
                raise BindRejected(str(exc)) from exc
            except BaseException as exc:
                self._uncertain = True
                _quarantined.append(self)
                raise DrainError("pool registration outcome is unresolved") from exc
            self._group = _PoolGroup(self, backend)
            with _registered_lock:
                _registered_groups.add(self._group)
            return self._group

    def release(self):
        with self._lock:
            if self._group is not None or self._uncertain:
                raise BufferError("pool source still has a registered write group")
            if self._read is not None:
                try:
                    _confirm_release(self._read.release)
                    if self._permit is not None:
                        self._permit.release()
                        self._permit = None
                except BaseException:
                    self._uncertain = True
                    _quarantined.append(self)
                    raise
                self._read = None


class _PoolGroup:
    def __init__(self, source, backend):
        self._source = source
        self._backend = backend
        self._pending = {}
        self.posted_length_on_zero = source._endpoint.posted_length_on_zero
        self.zero_length_cqes = 0
        self.post_calls = 0
        self.chain_calls = 0
        self._drained = True
        self._uncertain = False

    def post(self, rail, wr_id, src_sges, dst_offset):
        with self._source._lock:
            self._post(rail, wr_id, src_sges, dst_offset)

    def post_batch(self, writes):
        with self._source._lock:
            if self._source._endpoint.post_chain > 1:
                return self._post_chains(writes)
            for i, (rail, wr_id, src_sges, dst_offset) in enumerate(writes):
                try:
                    self._post(rail, wr_id, src_sges, dst_offset)
                except PostRejected as exc:
                    return i, str(exc)
            return len(writes), None

    def _post_chains(self, writes):
        start = 0
        limit = self._source._endpoint.post_chain
        while start < len(writes):
            if self._backend is None or self._uncertain:
                return start, "invalid pool write group"
            end = start
            ranges = 0
            pending = {}
            while end < min(start + limit, len(writes)):
                rail, wr_id, sges, _ = writes[end]
                if rail != writes[start][0] or ranges + len(sges) > 256:
                    break
                if not 0 < len(sges) <= 255 or wr_id in self._pending or wr_id in pending:
                    return start, "invalid SGE count or duplicate WR ID"
                posted = sum(n for _, n in sges) if self.posted_length_on_zero else None
                pending[wr_id] = rail, posted
                ranges += len(sges)
                end += 1
            if end == start:
                return start, "too many source SGEs"
            try:
                if end == start + 1:
                    self._post(*writes[start])
                    start = end
                    continue
                accepted, rejection = self._backend.post_chain(writes[start:end])
                self.post_calls += 1
                self.chain_calls += 1
                if (type(accepted) is not int or not 0 <= accepted <= end - start
                        or (accepted == end - start and rejection is not None)
                        or (accepted < end - start and not isinstance(rejection, str))):
                    raise DrainError("pool chain acceptance was not confirmed")
            except PostRejected as exc:
                return start, str(exc)
            except BaseException:
                self._uncertain = True
                raise
            if accepted:
                self._drained = False
                if rejection is None:
                    self._pending.update(pending)
                else:
                    for _, wr_id, _, _ in writes[start:start + accepted]:
                        self._pending[wr_id] = pending[wr_id]
                start += accepted
            if rejection is not None:
                return start, rejection
        return start, None

    def _post(self, rail, wr_id, src_sges, dst_offset):
        if self._backend is None or self._uncertain or wr_id in self._pending:
            raise PostRejected("invalid pool write group or WR ID")
        posted = sum(n for _, n in src_sges) if self.posted_length_on_zero else None
        try:
            if self._backend.post(rail, wr_id, src_sges, dst_offset) is not None:
                raise DrainError("pool WR acceptance was not confirmed")
        except PostRejected:
            raise
        except BaseException:
            self._uncertain = True
            raise
        self.post_calls += 1
        self._pending[wr_id] = rail, posted
        self._drained = False

    def wait_completions(self, *, timeout_s):
        with self._source._lock:
            return self._reap(timeout_s)

    def finish_completions(self, *, timeout_s):
        deadline = monotonic() + timeout_s
        with self._source._lock:
            batch = self._reap(timeout_s)
            if not self._pending:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise TimeoutError("owner drain deadline expired")
                self._fence(remaining)
            return batch, self._drained

    def _reap(self, timeout_s):
        if not self._pending or self._uncertain:
            raise DrainError("pool write group has no known completions to reap")
        try:
            batch = []
            for event in self._backend.wait_completions(timeout_s=timeout_s):
                rail, posted = self._pending.pop(event.wr_id)
                if rail != event.rail:
                    raise ValueError("unexpected rail in pool completion")
                if (self.posted_length_on_zero and type(event.status) is int and event.status == 0
                        and type(event.completed_bytes) is int and event.completed_bytes == 0):
                    event = Completion(event.wr_id, rail, posted)
                    self.zero_length_cqes += 1
                batch.append(event)
            return tuple(batch)
        except BaseException:
            self._uncertain = True
            raise

    def wait_visible(self, *, timeout_s):
        with self._source._lock:
            self._fence(timeout_s)

    def _fence(self, timeout_s):
        if self._pending or self._uncertain:
            raise DrainError("pool WRs have not drained")
        if self._backend.wait_visible(timeout_s=timeout_s) is not None:
            raise DrainError("pool transport fence did not confirm delivery")
        self._drained = True

    def release(self):
        with self._source._lock:
            if self._backend is None:
                return
            if self._uncertain or not self._drained:
                raise BufferError("cannot release the pool registration before drain")
            try:
                _confirm_release(self._backend.release)
            except BaseException:
                self._uncertain = True
                raise
            self._backend = None
            self._source._group = None
            with _registered_lock:
                _registered_groups.discard(self)


class RegisteredRailTransport:
    """Instantiate on A with an authenticated owner proxy and a local allocation exporter."""

    def __init__(self, owner_endpoint, export_destination, *, owner_handles=None):
        self._owner = owner_endpoint
        self.owner_handles = owner_handles
        self.fill_host_slot = _optional_method(owner_endpoint, "fill_host_slot")
        self.gather_device_batch = _optional_method(owner_endpoint, "gather_device_batch")
        self.export_device_batch = _optional_method(export_destination, "export_device_batch")
        self._export = export_destination

    def limits(self, rail):
        return self._owner.limits(rail)

    def register_host_slab(self, slab, *, rails):
        register = _optional_method(self._export, "register_host_slab")
        if register is None:
            raise NotImplementedError("destination exporter lacks persistent URMA host registration")
        return register(slab, rails=rails)

    def _export_bound(self, dst, *, stream, rails):
        if isinstance(dst, HostSlot):
            if dst.registration.provider.transport is not self or stream is not None:
                raise PermissionError("host slot outside this transport session")
            return dst.export(rails)
        return self._export(dst, stream=stream, rails=rails)

    def acquire_verified_source(self, key, size, digest):
        return _SourceProxy(self._owner.acquire_verified_source(key, size, digest), self._export_bound)


class _SourceProxy:
    def __init__(self, source, export):
        self._source = source
        self._export = export
        self._uncertain = False

    def prepare_group(self, destination, *, stream, rails):
        if self._uncertain:
            raise DrainError("owner binding outcome is unresolved")
        if self._source is None:
            raise ValueError("owner source has been released")
        target = self._export(destination, stream=stream, rails=rails)
        remote = None
        try:
            descriptor = getattr(target, "descriptor", None)
            if descriptor is None or not all(callable(getattr(target, method, None))
                                             for method in ("wait_visible", "release")):
                raise TypeError("export_destination must return a descriptor, wait_visible and release")
            try:
                remote = self._source.bind(descriptor, rails=rails)
                if remote is None:
                    raise DrainError("owner did not acknowledge the registered group")
            except (BindRejected, BindUnsupported):
                raise
            except BaseException as exc:
                self._uncertain = True
                _quarantined.append((self, target, destination, stream))
                raise DrainError("owner binding outcome is unresolved") from exc
            return _RegisteredGroup(remote, target, destination, stream)
        except BaseException:
            if self._uncertain:
                raise
            if remote is not None:
                try:
                    _confirm_release(remote.release)
                except BaseException:
                    self._uncertain = True
                    _quarantined.append((remote, target, destination, stream, self))
                    raise DrainError("bound group cleanup could not be confirmed")
            try:
                _confirm_release(target.release)
            except BaseException:
                _quarantined.append((target, destination, stream))
                raise DrainError("destination export release was not confirmed")
            raise

    def release(self):
        if self._uncertain:
            raise BufferError("cannot release a source with an unresolved binding")
        if self._source is not None:
            try:
                _confirm_release(self._source.release)
            except BaseException:
                self._uncertain = True
                _quarantined.append(self)
                raise
            self._source = None


class _RegisteredGroup:
    def __init__(self, remote, target, destination=None, stream=None):
        self._remote = remote
        self._target = target
        self._owner_drained = False
        self._release_failed = False
        self._allocation = destination, stream
        self._post_many = _optional_method(remote, "post_batch")
        self.post_batch = self._post_batch if callable(self._post_many) else None
        self._finish = _optional_method(remote, "finish_completions")
        self.wait_final_completions = self._finish_completions if callable(self._finish) else None

    def _finish_completions(self, *, timeout_s):
        batch, drained = self._finish(timeout_s=timeout_s)
        if type(drained) is not bool:
            raise DrainError("invalid owner drain acknowledgement")
        self._owner_drained = drained
        return batch

    def _post_batch(self, writes):
        self._require_registered()
        self._owner_drained = False
        return self._post_many(writes)

    def post(self, rail, wr_id, src_sges, dst_offset):
        self._require_registered()
        self._owner_drained = False
        return self._remote.post(rail, wr_id, src_sges, dst_offset)

    def _require_registered(self):
        if self._remote is None or self._release_failed:
            raise PostRejected("registered group is unavailable")

    def wait_completions(self, *, timeout_s):
        return self._remote.wait_completions(timeout_s=timeout_s)

    def wait_visible(self, *, timeout_s):
        deadline = monotonic() + timeout_s
        if not self._owner_drained and self._remote.wait_visible(timeout_s=timeout_s) is not None:
            raise RuntimeError("owner transport drain was not confirmed")
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("deadline expired before consumer visibility")
        return self._target.wait_visible(timeout_s=remaining)

    def release(self):
        if self._release_failed:
            raise DrainError("registered group release is unresolved")
        try:
            if self._remote is not None:
                _confirm_release(self._remote.release)
                self._remote = None
            if self._target is not None:
                _confirm_release(self._target.release)
                self._target = None
        except BaseException:
            self._release_failed = True
            _quarantined.append(self)
            raise
        self._allocation = None
