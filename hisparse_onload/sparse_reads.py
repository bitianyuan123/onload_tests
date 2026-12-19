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

    def __post_init__(self):
        if self.mode not in ("page", "sparse", "auto"):
            raise ValueError("invalid read policy")
        for value, lo, hi in ((self.max_ranges, 1, 4096), (self.max_percent, 1, 100),
                              (self.range_cost_bytes, 0, 1 << 40), (self.merge_gap_bytes, 0, 1 << 40),
                              (self.fixed_cost_bytes, 0, 1 << 40), (self.sge_cost_bytes, 0, 1 << 40)):
            if type(value) is not int or not lo <= value <= hi:
                raise ValueError("invalid read policy limit")

    def signature(self):
        if self.mode == "page":
            return ["page"]
        return [self.mode, self.max_ranges, self.max_percent, self.range_cost_bytes, self.merge_gap_bytes,
                self.fixed_cost_bytes] + ([self.sge_cost_bytes] if self.sge_cost_bytes else [])

    @classmethod
    def from_env(cls):
        mode = os.getenv("HISPARSE_READ_POLICY", "page")
        return cls({"0": "page", "1": "sparse", "2": "auto"}.get(mode, mode),
                   int(os.getenv("HISPARSE_READ_MAX_RANGES", "8")),
                   int(os.getenv("HISPARSE_READ_MAX_PERCENT", "65")),
                   int(os.getenv("HISPARSE_READ_RANGE_COST_BYTES", "0")),
                   int(os.getenv("HISPARSE_READ_MERGE_GAP_BYTES", "0")),
                   int(os.getenv("HISPARSE_READ_FIXED_COST_BYTES", "0")),
                   int(os.getenv("HISPARSE_READ_SGE_COST_BYTES", "0")))


def _bounded(offset, length, size):
    if (type(offset) is not int or type(length) is not int or offset < 0 or length <= 0
            or offset + length > size):
        raise ValueError("invalid page byte range")


def choose_ranges(store, ref, ranges, policy, *, admit=False, granularity=None):
    full = ((0, ref.size),)
    if policy.mode == "page" or admit:
        return full
    if granularity is None:
        capability = getattr(store, "sparse_read_granularity", None)
        granularity = capability(ref) if callable(capability) else 0
    if type(granularity) is not int or granularity < 0:
        raise ValueError("invalid verified block granularity")
    if not granularity or granularity >= ref.size:
        return full
    segments = []
    packed = getattr(store, "packed_intervals", False) is True
    marginal = policy.sge_cost_bytes if packed else policy.range_cost_bytes
    gap = policy.merge_gap_bytes
    if policy.mode == "auto":
        gap = max(gap, marginal)
    for start, length in sorted(ranges):
        _bounded(start, length, ref.size)
        lo = start // granularity * granularity
        hi = min(ref.size, ((start + length - 1) // granularity + 1) * granularity)
        if segments and lo <= segments[-1][1] + gap:
            segments[-1][1] = max(segments[-1][1], hi)
        else:
            segments.append([lo, hi])
    if not segments:
        raise ValueError("empty page read")
    if len(segments) > policy.max_ranges:
        # Keep the largest gaps. This minimizes bytes at a fixed number of same-key reads.
        cuts = sorted(range(1, len(segments)), key=lambda i: segments[i-1][1] - segments[i][0])
        starts = [0, *sorted(cuts[:policy.max_ranges-1]), len(segments)]
        segments = [(segments[a][0], segments[b-1][1]) for a, b in zip(starts, starts[1:])]
    total = sum(hi - lo for lo, hi in segments)
    scratch = len(segments) > 1 and not packed
    if policy.mode == "auto":
        cost = total + policy.fixed_cost_bytes + (len(segments) - 1) * marginal
        if cost * 100 > ref.size * policy.max_percent or (scratch and 2 * total > ref.size):
            return full
    if scratch and 2 * total > getattr(store, "window_bytes", ref.size):
        return full
    return tuple((lo, hi - lo) for lo, hi in segments)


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


def acquire_staged(transfer, items, admissions):
    store, policy = transfer.store, transfer.read_policy
    started = perf_counter_ns() if transfer.profile else 0
    capability = getattr(store, "sparse_read_granularity", None)
    acquire = getattr(store, "acquire_sparse_reads", None)
    requests, span_lists = [], []
    history = transfer.range_history
    counts = Counter()
    partial = False
    for ref, dst, src, target, pairs in items:
        spans = compile_spans(src, target, pairs, ref.size, len(_bytes(dst, True)))
        coords = [(s, n) for s, _, n in spans.tolist()]
        granularity = capability(ref) if callable(capability) and callable(acquire) else 0
        admit = ref in admissions
        ranges = choose_ranges(store, ref, coords, policy, admit=admit, granularity=granularity)
        if history is not None and ranges != ((0, ref.size),) and history.promote(ref.key, ref.size):
            ranges = ((0, ref.size),)
            if transfer.profile:
                counts["read_sparse_promoted_pages"] += 1
                counts["read_sparse_promoted_bytes"] += ref.size
        requests.append((ref, ranges))
        span_lists.append(coords)
        partial |= ranges != ((0, ref.size),)
        if transfer.profile:
            counts["read_sparse_policy_pages"] += 1
            counts["read_sparse_auto_pages"] += int(policy.mode == "auto")
            counts["read_sparse_capable_pages"] += int(bool(granularity))
            counts["read_sparse_fallback_pages"] += int(not granularity)
            counts["read_sparse_admit_pages"] += int(admit)
            counts["read_sparse_logical_bytes"] += ref.size
    if transfer.profile:
        counts["read_sparse_plan_ns"] += perf_counter_ns() - started
    if partial:
        leases, stats = acquire(requests)
    else:
        if len(requests) == 1:
            leases = [store.acquire_read(requests[0][0])]
        else:
            leases = store.acquire_reads([ref for ref, _ in requests])
        stats = {}
    with ExitStack() as cleanup:
        for lease in leases:
            cleanup.callback(transfer._release_read, lease)
        mapped = []
        for item, (_, requested), coords, lease in zip(items, requests, span_lists, leases, strict=True):
            ref, dst, src, target, pairs = item
            full = ((0, ref.size),)
            actual = tuple(lease.ranges) if partial else full
            length = len(lease.view)
            if actual == full:
                if length != ref.size:
                    raise ValueError("short whole-page read")
                if requested != full:
                    counts["read_sparse_fallback_pages"] += 1
            else:
                if actual != requested or ref in admissions:
                    raise ValueError("unexpected sparse coverage")
                mapping = RangeMap(actual, length, ref.size)
                for offset, size in coords:
                    mapping.offset(offset, size)
                src = CompactSource(src, mapping)
                if transfer.profile:
                    counts["read_sparse_pages"] += 1
                    counts["read_sparse_ranges"] += len(actual)
                    counts["read_sparse_bytes"] += length
                    counts["read_sparse_saved_bytes"] += ref.size - length
            if history is not None:
                history.completed(ref.key, 0 if actual == full else len(actual))
            mapped.append((ref, dst, src, target, pairs))
        if transfer.profile:
            counts["read_sparse_pack_bytes"] += stats.get("sparse_copy_bytes", 0)
            with transfer._lock:
                transfer._counts.update(counts)
        cleanup.pop_all()
    return leases, mapped
