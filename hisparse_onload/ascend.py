"""Eager, layer-local HiSparse Source pages. Device submission belongs to the Ascend plugin."""

from collections import Counter, defaultdict
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from threading import Lock
from time import perf_counter_ns

import numpy as np
import torch

from .bridge import PageTransfer
from .layout import RowLayout
from .portable import PageSchema
from .prefix_snapshot import retain_resolved
from .session import _retain_layers, negotiate
from .sparse_reads import ReadPolicy


def _plan(source, destination, counts, mask, state, capacity, block, attention_stride):
    rows, topk = source.shape
    if destination.shape != source.shape or (counts is None) == (mask is None):
        raise ValueError("expected either compact counts or a mask")
    control = counts if counts is not None else mask
    if control.shape != ((rows,) if counts is not None else source.shape) or (
        state is not None and state.shape != (rows,)
    ):
        raise ValueError("invalid HiSparse gather controls")
    fields = [source, destination, control]
    if state is not None:
        fields.append(state)
    if (
        source.dtype != torch.int32
        or destination.dtype != torch.int32
        or (counts is not None and counts.dtype != torch.int32)
    ):
        raise ValueError("expected int32 HiSparse row IDs and counts")
    # One host wait for the entire batch. Inactive entries can contain stale row IDs.
    packed = torch.cat([field.reshape(-1).to(torch.int32) for field in fields]).cpu().numpy()
    src, dst, flags, *tail = np.split(packed, np.cumsum([f.numel() for f in fields[:-1]]))
    src, dst = src.reshape(rows, topk), dst.reshape(rows, topk)
    if counts is not None:
        if (flags < 0).any() or (flags > topk).any():
            raise ValueError("compact count exceeds row width")
        active = np.arange(topk) < flags[:, None]
    else:
        active = flags.reshape(rows, topk) != 0
    if tail:
        active &= tail[0][:, None] >= 0
    if (src[active] < 0).any() or (dst[active] < 0).any() or (dst[active] >= capacity).any():
        raise ValueError("invalid active HiSparse row")
    pairs = {}
    for a, b in zip(src[active].tolist(), dst[active].tolist()):
        if pairs.setdefault(b, a) != a:
            raise ValueError("distinct sources for one hot row")
    attention = None
    if attention_stride is not None:
        valid = dst >= 0
        if tail:
            valid &= tail[0][:, None] >= 0
        if (
            attention_stride < block
            or (capacity // block - 1) * attention_stride + block > 2**31
            or (dst[valid] >= capacity).any()
        ):
            raise ValueError("invalid attention row geometry")
        attention = np.full(dst.shape, -1, dtype=np.int32)
        attention[valid] = (dst[valid] // block) * attention_stride + dst[valid] % block
    return list(pairs.items()), attention


@contextmanager
def admit_ascend_layers(sources, prefixes, *, local_blocks=()):
    """Install verified Host block identities on all participating layers before forward."""
    sources = tuple(sources)
    if not sources or any(s.transfer.store is not sources[0].transfer.store for s in sources):
        raise ValueError("one store session is required for all layers")
    prefixes, local = dict(prefixes), set(local_blocks)
    if (
        0 in prefixes
        or local.intersection(prefixes)
        or any(type(i) is not int or not 0 <= i < 2**31 for i in local | prefixes.keys())
    ):
        raise ValueError("invalid or ambiguous Host block ID")
    started = perf_counter_ns() if any(s._profile for s in sources) else 0
    with ExitStack() as held:
        keys, retained = _retain_layers(held, sources[0].transfer.store, [s.schema for s in sources],
                                        prefixes.values(), grouped=True, require_all=True)
        for source in sources:
            pages = {i: (None, None) for i in local}
            group = keys[source.schema.layer]
            manifests = source.schema.bind_manifests(source._packed, (retained[key] for key in group))
            for block, key, (refs, _) in zip(prefixes, group, manifests, strict=True):
                pages[block] = key, refs[source.role]
            held.enter_context(source._install(pages, started))
        yield sources


class AscendPageSource:
    """Bind complete external pages to resolver Host block IDs for an explicit admission lifetime."""

    def __init__(self, store, schema: PageSchema, *, staging_rows=128, read_policy=None, profile=False):
        if len(schema.shards) != 1 or type(staging_rows) is not int or not 0 < staging_rows < 2**31:
            raise ValueError("expected a single packed layer and a positive int32 staging capacity")
        (shard,) = schema.shards
        self.dtype = {
            "ascend-c8-int8-le-v1": torch.int8,
            "ascend-c8-e4m3fn-le-v1": torch.float8_e4m3fn,
            "bfloat16-le": torch.bfloat16,
            "float16-le": torch.float16,
            "u8": torch.uint8,
        }.get(shard.encoding)
        if self.dtype is None:
            raise ValueError("unsupported packed Ascend encoding")
        self.row_bytes = sum(s.length for s in shard.layout.segments)
        self.page_rows = shard.layout.page_rows
        self.staging_rows = staging_rows
        self.schema = schema
        self.role = shard.role
        self._packed = replace(
            schema, shards=(replace(shard, layout=RowLayout.linear(self.page_rows, self.row_bytes)),)
        )
        self._bound = schema.read_layouts(self._packed, self.role, shard.layout.page_bytes)
        self.transfer = PageTransfer(store, read_policy=read_policy or ReadPolicy("auto"), profile=profile)
        if self.transfer.rh2d_mode != "staged":
            raise ValueError("Ascend mapped staging requires a staged store")
        self.capabilities = negotiate(self.transfer, "npu")
        self._lock = Lock()
        self._bindings = {}
        self._failed = False
        self._stats = Counter()
        self._profile = profile

    def validate_host(self, rows):
        if (
            rows.device.type != "cpu"
            or rows.dtype != self.dtype
            or rows.ndim != 2
            or not rows.is_contiguous()
            or rows.shape[1] * rows.element_size() != self.row_bytes
        ):
            raise ValueError("expected a dense Host tensor matching the layer encoding")

    def validate_runtime(self, expected_schema, host):
        self.schema.read_layouts(expected_schema, self.role, self._bound[0].page_bytes)
        self.validate_host(host)

    def publish(self, prefix, rows, *, valid_rows):
        """The caller holds the completed, immutable Host mirror until this operation returns."""
        self.validate_host(rows)
        if type(valid_rows) is not int or valid_rows != self.page_rows or rows.shape[0] != valid_rows:
            raise ValueError("only full completed pages can be published")
        key = self.schema.page_key(prefix)
        stored, packed = self._bound
        with self.transfer.store.prefix_candidate(key, roles={self.role}) as candidate:
            ref = self.transfer.write(
                candidate.shard_id(self.role),
                rows.view(torch.uint8),
                packed,
                stored,
                [(i, i) for i in range(valid_rows)],
                stored.page_bytes,
            )
            candidate.publish({self.role: ref}, required_roles={self.role})
            if not candidate.matches:
                raise ValueError("prefix already denotes different KV bytes")
        return key

    def restore(self, prefixes, rows):
        """Populate a private CPU layer. The caller publishes only after all roles succeed."""
        self.validate_host(rows)
        if isinstance(prefixes, (str, bytes)):
            raise TypeError("expected one cumulative prefix per page")
        keys = [self.schema.page_key(prefix) for prefix in prefixes]
        if not keys or len(keys) * self.page_rows != len(rows):
            raise ValueError("restore requires a whole number of complete pages")
        snapshot = self.transfer.store.resolve_snapshot(keys)
        with ExitStack() as held:
            items = []
            retained = retain_resolved(held, snapshot, keys)
            for key, page in zip(keys, rows.split(self.page_rows), strict=True):
                refs = retained[key]
                bound = self.schema.bind_manifest(self._packed, refs)
                items.append(
                    (
                        refs[self.role],
                        page.view(torch.uint8),
                        *bound[self.role],
                        [(i, i) for i in range(self.page_rows)],
                    )
                )
            self.transfer.gather_batch(items)

    @contextmanager
    def admit(self, prefixes, *, local_blocks=()):
        """Install all bindings atomically. Unlisted blocks are never read from the old mirror."""
        with admit_ascend_layers([self], prefixes, local_blocks=local_blocks):
            yield self

    @contextmanager
    def _install(self, pages, started):
        token = object()
        with self._lock:
            if self._profile:
                self._stats["admission_ns"] += perf_counter_ns() - started
            if self._failed:
                raise RuntimeError("failed gather requires worker reset")
            for block, (key, _) in pages.items():
                active = self._bindings.get(block)
                if active and next(iter(active.values()))[0] != key:
                    raise ValueError("an active Host block cannot be rebound")
            for block, entry in pages.items():
                self._bindings.setdefault(block, {})[token] = entry
        try:
            yield self
        finally:
            with self._lock:
                for block in pages:
                    active = self._bindings[block]
                    del active[token]
                    if not active:
                        del self._bindings[block]

    def stats(self):
        with self._lock:
            return dict(
                self._stats,
                active_blocks=len(self._bindings),
                failed=self._failed,
                staging_bytes=self.staging_rows * self.row_bytes,
            )

    def gather(
        self, host, hot, source, destination, counts, mask, state, attention, attention_block, *, staging, submit
    ):
        """A synchronous submit must drain the mapped staging slice before reuse."""
        with self._lock:
            if self._failed:
                raise RuntimeError("failed gather requires worker reset")
            try:
                self.validate_host(host)
                if (
                    hot.ndim != 3
                    or hot.dtype != self.dtype
                    or hot.shape[2] * hot.element_size() != self.row_bytes
                    or staging.shape != (self.staging_rows, self.row_bytes)
                    or staging.dtype != torch.uint8
                    or not staging.is_contiguous()
                    or staging.device.type != "cpu"
                ):
                    raise ValueError("incompatible device or staging layout")
                started = perf_counter_ns() if self._profile else 0
                pairs, indices = _plan(
                    source,
                    destination,
                    counts,
                    mask,
                    state,
                    hot.shape[0] * hot.shape[1],
                    hot.shape[1],
                    attention_block if attention is not None else None,
                )
                for _, row in pairs:
                    if row >= len(host) or row // self.page_rows not in self._bindings:
                        raise ValueError("unbound or out-of-range Host row")
                if self._profile:
                    self._stats["plan_and_d2h_ns"] += perf_counter_ns() - started
                for start in range(0, len(pairs), self.staging_rows):
                    part = pairs[start : start + self.staging_rows]
                    started = perf_counter_ns() if self._profile else 0
                    self._load(host, staging, part)
                    if self._profile:
                        loaded = perf_counter_ns()
                        self._stats["fill_ns"] += loaded - started
                    submit(staging, hot, [slot for slot, _ in part])
                    if self._profile:
                        self._stats["submit_and_drain_ns"] += perf_counter_ns() - loaded
                    self._stats["staging_batches"] += 1
                if indices is not None:
                    attention.copy_(torch.from_numpy(indices))
                self._stats["gathers"] += 1
                self._stats["miss_rows"] += len(pairs)
            except BaseException:
                self._failed = True
                if attention is not None:
                    attention.fill_(-1)
                raise

    def _load(self, host, staging, pairs):
        groups = defaultdict(list)
        local_rows, local_targets = [], []
        for target, (_, row) in enumerate(pairs):
            block, offset = divmod(row, self.page_rows)
            _, ref = next(iter(self._bindings[block].values()))
            if ref is None:
                local_rows.append(row)
                local_targets.append(target)
            else:
                groups[ref].append((offset, target))
        if local_rows:
            staging.index_copy_(
                0,
                torch.tensor(local_targets, device="cpu"),
                host.view(torch.uint8).index_select(0, torch.tensor(local_rows, device="cpu")),
            )
        if groups:
            self.transfer.gather_batch([(ref, staging, *self._bound, selected) for ref, selected in groups.items()])
        self._stats["local_rows"] += len(local_rows)
        self._stats["store_rows"] += len(pairs) - len(local_rows)
