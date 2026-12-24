"""Choose verified byte ranges without changing logical page or row identities."""

from bisect import bisect_right
from collections import Counter, OrderedDict
from contextlib import ExitStack
from dataclasses import dataclass
import os
from threading import Lock
from time import perf_counter_ns

from .layout import CompactSource, compile_spans
from .ops import _bytes


@dataclass(frozen=True)
class ReadPolicy:
    mode: str = "page"
    max_ranges: int = 8
    max_percent: int = 65
    range_cost_bytes: int = 0
    merge_gap_bytes: int = 0
    fixed_cost_bytes: int = 0
    sge_cost_bytes: int = 0
    share_ranges: bool = False

    def __post_init__(self):
        if type(self.share_ranges) is not bool:
            raise TypeError("share_ranges must be boolean")
        if self.mode not in ("page", "sparse", "auto", "exact"):
            raise ValueError("invalid read policy")
        for value, lo, hi in ((self.max_ranges, 1, 4096), (self.max_percent, 1, 100),
                              (self.range_cost_bytes, 0, 1 << 40), (self.merge_gap_bytes, 0, 1 << 40),
                              (self.fixed_cost_bytes, 0, 1 << 40), (self.sge_cost_bytes, 0, 1 << 40)):
            if type(value) is not int or not lo <= value <= hi:
                raise ValueError("invalid read policy limit")

    def signature(self):
        if self.mode == "page":
            return ["page"]
        fields = [self.mode, self.max_ranges, self.max_percent, self.range_cost_bytes, self.merge_gap_bytes,
                  self.fixed_cost_bytes]
        if self.sge_cost_bytes or self.share_ranges:
            fields.append(self.sge_cost_bytes)
        if self.share_ranges:
            fields.append(1)
        return fields

    @classmethod
    def from_env(cls):
        mode = os.getenv("HISPARSE_READ_POLICY", "page")
        share = os.getenv("HISPARSE_SHARE_RANGES", "0")
        if share not in ("0", "1"):
            raise ValueError("HISPARSE_SHARE_RANGES must be 0 or 1")
        return cls({"0": "page", "1": "sparse", "2": "auto", "3": "exact"}.get(mode, mode),
                   int(os.getenv("HISPARSE_READ_MAX_RANGES", "8")),
                   int(os.getenv("HISPARSE_READ_MAX_PERCENT", "65")),
                   int(os.getenv("HISPARSE_READ_RANGE_COST_BYTES", "0")),
                   int(os.getenv("HISPARSE_READ_MERGE_GAP_BYTES", "0")),
                   int(os.getenv("HISPARSE_READ_FIXED_COST_BYTES", "0")),
                   int(os.getenv("HISPARSE_READ_SGE_COST_BYTES", "0")), share == "1")


def _bounded(offset, length, size):
    if (type(offset) is not int or type(length) is not int or offset < 0 or length <= 0
            or offset + length > size):
        raise ValueError("invalid page byte range")


def choose_ranges(store, ref, ranges, policy, *, admit=False, granularity=None):
    full = ((0, ref.size),)
    exact = policy.mode == "exact"
    if policy.mode == "page" or (admit and not exact):
        return full
    if granularity is None:
        capability = getattr(store, "sparse_read_granularity", None)
        granularity = capability(ref) if callable(capability) else 0
    if type(granularity) is not int or granularity < 0:
        raise ValueError("invalid verified block granularity")
    if not granularity or (granularity >= ref.size and granularity != 1):
        if exact and not getattr(store, "is_sampled", lambda _: False)(ref):
            raise NotImplementedError("exact reads need range support and a compatible object")
        return full
    segments = []
    packed = getattr(store, "packed_intervals", False) is True
    marginal = policy.sge_cost_bytes if packed else policy.range_cost_bytes
    gap = 0 if exact else policy.merge_gap_bytes
    if policy.mode == "auto":
        gap = max(gap, marginal)
    for start, length in sorted(ranges):
        _bounded(start, length, ref.size)
        if granularity == 1:
            lo, hi = start, start + length
        else:
            lo = start // granularity * granularity
            hi = min(ref.size, ((start + length - 1) // granularity + 1) * granularity)
        if segments and lo <= segments[-1][1] + gap:
            segments[-1][1] = max(segments[-1][1], hi)
        else:
            segments.append([lo, hi])
    if not segments:
        raise ValueError("empty page read")
    if exact:
        return tuple((lo, hi - lo) for lo, hi in segments)
    if len(segments) > policy.max_ranges:
        # Keep the largest gaps. This minimizes bytes at a fixed number of same-key reads.
        cuts = sorted(range(1, len(segments)), key=lambda i: segments[i-1][1] - segments[i][0])
        starts = [0, *sorted(cuts[:policy.max_ranges-1]), len(segments)]
        segments = [(segments[a][0], segments[b-1][1]) for a, b in zip(starts, starts[1:])]
    total = sum(hi - lo for lo, hi in segments)
    parts = tuple((lo, hi - lo) for lo, hi in segments)
    measure = getattr(store, "sparse_read_scratch", None)
    scratch = measure(parts) if callable(measure) else (total if len(parts) > 1 and not packed else 0)
    if policy.mode == "auto":
        cost = total + policy.fixed_cost_bytes + (len(segments) - 1) * marginal
        if cost * 100 > ref.size * policy.max_percent or total + scratch > ref.size:
            return full
    if scratch and total + scratch > getattr(store, "window_bytes", ref.size):
        return full
    return parts


def share_ranges(store, requests, policy, *, max_spans=None):
    """Join identical immutable sources in one scope without bridging any unrequested gap."""
    if len(requests) < 2 or not policy.share_ranges or getattr(store, "packed_intervals", False) is not True:
        return
    by_ref = {}
    for pos, (ref, ranges) in enumerate(requests):
        by_ref.setdefault(ref, []).append(pos)
    remaining = None if max_spans is None else max_spans - sum(len(parts) for _, parts in requests)
    for ref, indexes in by_ref.items():
        if len(indexes) < 2:
            continue
        base = requests[indexes[0]][1]
        if all(requests[i][1] == base for i in indexes):
            continue
        parts = sorted(part for i in indexes for part in requests[i][1])
        merged = []
        for offset, length in parts:
            end = offset + length
            if merged and offset <= merged[-1][1]:
                merged[-1][1] = max(merged[-1][1], end)
            else:
                merged.append([offset, end])
        if len(merged) > min(policy.max_ranges, 256):
            continue
        selected = tuple((a, b-a) for a, b in merged)
        size = sum(n for _, n in selected)
        if size >= ref.size or size > min(store.window_bytes, 64 << 20):
            continue
        cost = size + policy.fixed_cost_bytes + (len(selected) - 1) * policy.sge_cost_bytes
        if policy.mode == "auto" and cost * 100 > policy.max_percent * ref.size:
            continue
        if remaining is not None:
            extra = len(selected) * len(indexes) - len(parts)
            if extra > remaining:
                continue
            remaining -= extra
        for i in indexes:
            requests[i] = ref, selected


class RangeHistory:
    """Bound extra whole reads used to seed worker replicas. No addresses or payloads."""

    def __init__(self, threshold, budget, capacity):
        if not 1 <= threshold <= 1 << 30 or not 0 < budget < 1 << 63 or not 1 <= capacity <= 1 << 20:
            raise ValueError("invalid staged range promotion budget")
        self.threshold, self.remaining, self.capacity = threshold, budget, capacity
        self.recent = OrderedDict()
        self.lock = Lock()

    @classmethod
    def from_env(cls, policy, mode, cache):
        threshold = int(os.getenv("HISPARSE_READ_PROMOTE_RANGES", "0"))
        budget = int(os.getenv("HISPARSE_READ_PROMOTE_BUDGET_BYTES", "0"))
        if not (threshold or budget):
            return None
        if mode != "staged" or policy.mode != "auto" or cache is not None:
            raise ValueError("worker promotion needs staged auto without a host cache")
        return cls(threshold, budget, int(os.getenv("HISPARSE_READ_TRACK_PAGES", "4096")))

    def promote(self, key, size):
        with self.lock:
            if self.recent.get(key, 0) < self.threshold or size > self.remaining:
                return False
            # Charge before dispatch even on failure. Never assume the replica remains resident.
            self.remaining -= size
            self.recent[key] = -1
            return True

    def completed(self, key, intervals):
        with self.lock:
            previous = self.recent.pop(key, 0)
            self.recent[key] = -1 if previous < 0 or not intervals else previous + intervals
            if len(self.recent) > self.capacity:
                self.recent.popitem(last=False)


class RangeMap:
    """Map original offsets to a compact concatenation of verified ranges."""

    __slots__ = ("starts", "ends", "biases", "logical_size", "packed_size")

    def __init__(self, ranges, packed_size, logical_size):
        self.starts, self.ends, self.biases = [], [], []
        self.logical_size, self.packed_size = logical_size, packed_size
        compact = 0
        for start, length in ranges:
            _bounded(start, length, logical_size)
            if self.ends and start < self.ends[-1]:
                raise ValueError("overlapping or unordered source ranges")
            if self.ends and start == self.ends[-1]:
                self.ends[-1] += length
            else:
                self.starts.append(start)
                self.ends.append(start + length)
                self.biases.append(compact - start)
            compact += length
        if not compact or compact != packed_size:
            raise ValueError("compact lease size mismatch")

    def offset(self, source_offset, size):
        _bounded(source_offset, size, self.logical_size)
        i = bisect_right(self.starts, source_offset) - 1
        if i < 0 or source_offset + size > self.ends[i]:
            raise ValueError("requested bytes missing from compact lease")
        return source_offset + self.biases[i]


def cold_union(coords):
    merged = []
    for start, length in sorted(coords):
        end = start + length
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], end)
        else:
            merged.append([start, end])
    return tuple((lo, hi - lo) for lo, hi in merged)


def _fetch(store, requests, partial, scopes):
    if partial:
        if scopes is None:
            return store.acquire_sparse_reads(requests)
        return store.acquire_scoped_sparse_reads((scope, ref, ranges)
                                                 for scope, (ref, ranges) in zip(scopes, requests, strict=True))
    if scopes is not None:
        return store.acquire_scoped_reads((scope, r[0]) for scope, r in zip(scopes, requests, strict=True)), {}
    if len(requests) == 1:
        return [store.acquire_read(requests[0][0])], {}
    return store.acquire_reads([ref for ref, _ in requests]), {}


def _cached_fetch(transfer, requests, partial, scopes):
    def load(indices):
        selected = [requests[i] for i in indices]
        owners = None if scopes is None else [scopes[i] for i in indices]
        return _fetch(transfer.store, selected, partial, owners)

    owners = scopes if scopes is not None else [transfer.store] * len(requests)
    return transfer.staged_cache.acquire(requests, owners, load, transfer._release_read)


def acquire_staged(transfer, items, admissions, scopes=None):
    store, policy = transfer.store, transfer.read_policy
    if policy.mode == "page":
        requests = [(ref, ((0, ref.size),)) for ref, *_ in items]
        leases, _, _ = _cached_fetch(transfer, requests, False, scopes)
        return leases, items
    started = perf_counter_ns() if transfer.profile else 0
    capability = getattr(store, "sparse_read_granularity", None)
    acquire = getattr(store, "acquire_sparse_reads", None)
    requests, span_lists, compiled = [], [], []
    history = transfer.range_history
    counts = Counter()
    partial = False
    exact = policy.mode == "exact"
    sources = {} if exact or transfer.profile else None
    last_target = object()
    for ref, dst, src, target, pairs in items:
        if dst is not last_target:
            bound = len(_bytes(dst, True))
            last_target = dst
        spans = compile_spans(src, target, pairs, ref.size, bound)
        compiled.append((bound, spans))
        coords = [(s, n) for s, _, n in spans.tolist()]
        span_lists.append(coords)
        if sources is not None:
            sources.setdefault(ref, []).extend(coords)
    plans = {}
    for index, (item, coords) in enumerate(zip(items, span_lists, strict=True)):
        owner = store if scopes is None else scopes[index]
        ref = item[0]
        admit = ref in admissions
        if exact and ref in plans:
            ranges, granularity = plans[ref]
        else:
            if scopes is not None:
                capability = owner.sparse_read_granularity
            granularity = capability(ref) if callable(capability) and callable(acquire) else 0
            ranges = choose_ranges(owner, ref, sources[ref] if exact else coords, policy,
                                   admit=admit, granularity=granularity)
            if exact:
                plans[ref] = ranges, granularity
        if history is not None and ranges != ((0, ref.size),) and history.promote(ref.key, ref.size):
            ranges = ((0, ref.size),)
            if transfer.profile:
                counts["read_sparse_promoted_pages"] += 1
                counts["read_sparse_promoted_bytes"] += ref.size
        requests.append((ref, ranges))
        partial |= ranges != ((0, ref.size),)
        if transfer.profile:
            counts["read_sparse_policy_pages"] += 1
            counts["read_sparse_auto_pages"] += int(policy.mode == "auto")
            counts["read_sparse_capable_pages"] += int(bool(granularity))
            counts["read_sparse_fallback_pages"] += int(not granularity)
            if not granularity and getattr(owner, "is_sampled", lambda _: False)(ref):
                counts["read_sparse_sampled_pages"] += 1
            counts["read_sparse_admit_pages"] += int(admit)
            counts["read_sparse_logical_bytes"] += ref.size
    if partial and policy.share_ranges and not exact:
        share_ranges(store, requests, policy)
    if transfer.profile:
        planned = perf_counter_ns()
        counts["read_sparse_plan_ns"] += planned - started
    reuse = getattr(transfer.staged_cache, "acquire_intervals", None)
    if reuse is not None:
        def fetch(indices, parts):
            owners = None if scopes is None else [scopes[i] for i in indices]
            return _fetch(store, parts, True, owners)

        owners = scopes if scopes is not None else [store] * len(requests)
        leases, stats, cold = reuse(requests, owners, fetch, transfer._release_read)
    elif transfer.staged_cache is not None:
        leases, stats, missing = _cached_fetch(transfer, requests, partial, scopes)
    else:
        leases, stats = _fetch(store, requests, partial, scopes)
        missing = None
    try:
        if transfer.profile:
            fetched = perf_counter_ns()
            counts["read_sparse_fetch_ns"] += fetched - planned
            if reuse is not None:
                actual_cold = sum(n for _, parts in dict.fromkeys(cold) for _, n in parts)
                counts["read_sparse_raw_cold_bytes"] += actual_cold
                counts["read_sparse_planned_bytes"] += actual_cold
            else:
                if missing is None:
                    cold = requests
                else:
                    cold, sources = [], {}
                    for i in missing:
                        cold.append(requests[i])
                        sources.setdefault(requests[i][0], []).extend(span_lists[i])
                counts["read_sparse_raw_cold_bytes"] += sum(
                    n for parts in sources.values() for _, n in cold_union(parts))
                unique = (v[0] for v in plans.values()) if exact and missing is None else (
                    parts for _, parts in dict.fromkeys(cold))
                counts["read_sparse_planned_bytes"] += sum(n for parts in unique for _, n in parts)
        mapped, validated = [], {}
        for item, (_, requested), (bound, spans), lease in zip(items, requests, compiled, leases, strict=True):
            ref, dst, src, target, pairs = item
            full = ((0, ref.size),)
            actual = tuple(lease.ranges) if partial else full
            length = len(lease.view)
            if reuse is not None and requested != full and transfer.profile:
                selected = sum(n for _, n in requested)
                counts["read_sparse_pages"] += 1
                counts["read_sparse_ranges"] += len(requested)
                counts["read_sparse_bytes"] += selected
                counts["read_sparse_saved_bytes"] += ref.size - selected
            if actual == full:
                if length != ref.size:
                    raise ValueError("short whole-page read")
                if requested != full and reuse is None:
                    if exact:
                        raise ValueError("unexpected whole-page fallback on exact read")
                    counts["read_sparse_fallback_pages"] += 1
            else:
                prior = validated.get(ref) if exact else None
                if prior is not None and actual is prior[0] and length == prior[1].packed_size:
                    mapping = prior[1]
                else:
                    if (actual != requested and reuse is None) or ref in admissions:
                        raise ValueError("unexpected sparse coverage")
                    if reuse is not None and lease.page is not None:
                        mapping = lease.page.mapping
                        if (actual is not lease.page.ranges or length != mapping.packed_size
                                or ref.size != mapping.logical_size):
                            raise ValueError("stale range mapping")
                    else:
                        mapping = RangeMap(actual, length, ref.size)
                    if exact:
                        validated[ref] = (actual, mapping)
                src = CompactSource(src, mapping)
                src._bind(target, pairs, bound, spans)
                if transfer.profile and reuse is None:
                    counts["read_sparse_pages"] += 1
                    counts["read_sparse_ranges"] += len(actual)
                    counts["read_sparse_bytes"] += length
                    counts["read_sparse_saved_bytes"] += ref.size - length
            if history is not None:
                history.completed(ref.key, 0 if actual == full else len(actual))
            mapped.append((ref, dst, src, target, pairs))
        if transfer.profile:
            counts["read_sparse_unpack_ns"] += perf_counter_ns() - fetched
            counts["read_sparse_pack_bytes"] += stats.get("sparse_copy_bytes", 0)
            with transfer._lock:
                transfer._counts.update(counts)
    except BaseException:
        with ExitStack() as cleanup:
            for lease in leases:
                cleanup.callback(transfer._release_read, lease)
        raise
    return leases, mapped
