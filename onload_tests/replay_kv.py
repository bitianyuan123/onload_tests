"""Materialized KV pages and a batched sparse attention consumer for request replay."""

import os
import sys
from array import array
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from dataclasses import dataclass, field
from itertools import islice
from threading import Lock, local
from time import monotonic_ns, perf_counter_ns, process_time_ns, thread_time_ns

import numpy as np
import torch

from hisparse_onload import DrainError, PageTransfer, RowLayout, Segment, ShardLayout, gather_rows
from hisparse_onload.layout import compile_spans, merge_adjacent_spans
from hisparse_onload.ops import _quarantined
from hisparse_onload.private_tail import PrivateTail
from hisparse_onload.retirement import PrivateRetirement
from .replay_lifecycle import ReplayLifecycle
from .replay_workload import _quantiles
from .residency_counters import GATHER, OWNER_PHASE, STAGED_PHASE


DTYPES = {"float32": torch.float32, "float16": torch.float16, "bfloat16": torch.bfloat16}
LAYOUTS = ("linear", "padded", "plane-major", "head-major", "split-kv")
_PULL_PHASE = ("pull_selected_bytes", "pull_unique_bytes", "pull_demand_prepare_calls", "read_pull_staged_pages",
               "read_pull_staged_selected_bytes", "pull_joined_calls", "pull_joined_scopes", "pull_calls",
               "row_hit_bytes", "row_selected_bytes", "row_unique_hit_bytes", "row_partial_batches",
               "read_row_staged_pages", "pull_joined_tiles", "row_join_groups",
               *("pull_" + lane + "_" + name for lane in ("gpu", "staged")
                 for name in ("bytes", "wrs", "completions", "batches", "sges", "posts")))


@dataclass(frozen=True)
class KVShape:
    page_rows: int
    heads: int
    head_dim: int
    dtype: str = "float32"
    layout: str = "linear"

    def __post_init__(self):
        if min(self.page_rows, self.heads, self.head_dim) <= 0:
            raise ValueError("page rows, heads and head dimension must be positive")
        if self.dtype not in DTYPES or self.layout not in LAYOUTS:
            raise ValueError("unsupported KV dtype or layout")

    @property
    def plane_bytes(self):
        return self.heads * self.head_dim * (4 if self.dtype == "float32" else 2)

    @property
    def row_bytes(self):
        return 2 * self.plane_bytes

    @property
    def stride(self):
        return self.row_bytes + 64 if self.layout == "padded" else self.row_bytes

    @property
    def page_bytes(self):
        return self.stride * self.page_rows

    @property
    def max_object_bytes(self):
        return self.page_bytes // 2 if self.layout == "split-kv" else self.page_bytes

    def request_bytes(self, context_rows, layers):
        return ((context_rows + self.page_rows - 1) // self.page_rows) * self.page_bytes * layers

    def layouts(self, hot_rows):
        n, b = self.page_rows, self.plane_bytes
        if self.layout == "split-kv":
            return [
                (RowLayout.linear(n, b), RowLayout(hot_rows, hot_rows * 2 * b, (Segment(i * b, 2 * b, b),)))
                for i in range(2)
            ]
        if self.layout == "head-major":
            head = b // self.heads
            segments = range(2 * self.heads)
            src = RowLayout(n, self.page_bytes, tuple(Segment(i * n * head, head, head) for i in segments))
            dst = RowLayout(hot_rows, hot_rows * 2 * b, tuple(Segment(i * head, 2 * b, head) for i in segments))
            return [(src, dst)]
        if self.layout == "plane-major":
            src = RowLayout(n, self.page_bytes, (Segment(0, b, b), Segment(n * b, b, b)))
            dst = RowLayout(hot_rows, hot_rows * 2 * b, (Segment(0, 2 * b, b), Segment(b, 2 * b, b)))
            return [(src, dst)]
        src = RowLayout(n, self.page_bytes, (Segment(0, self.stride, 2 * b),))
        return [(src, RowLayout.linear(hot_rows, 2 * b))]

    def shard_layouts(self):
        split = self.layout == "split-kv"
        shape = (self.heads, self.head_dim)
        roles = ("K", "V") if split else ("KV",)
        encoding = self.dtype + ("-le" if sys.byteorder == "little" else "-be")
        return [ShardLayout(role, encoding, shape if split else (2, *shape), source).to_dict()
                for role, (source, _) in zip(roles, self.layouts(1), strict=True)]

    def values(self, request_id, layer, rows):
        # A stateless integer hash gives exactly representable values in all three dtypes.
        width = 2 * self.heads * self.head_dim
        row = np.asarray(rows, dtype=np.uint32)[:, None]
        salt = (request_id * 0x9E3779B1 + layer * 0x85EBCA6B) & 0xFFFFFFFF
        x = (row * np.uint32(0x27D4EB2D) + np.uint32(salt)) ^ np.arange(width, dtype=np.uint32)
        x ^= x >> 16
        x *= np.uint32(0x85EBCA6B)
        x ^= x >> 13
        x *= np.uint32(0xC2B2AE35)
        x ^= x >> 16
        v = ((x & 255).astype(np.float32) - 128) / 128
        return torch.from_numpy(v).to(DTYPES[self.dtype]).reshape(-1, 2, self.heads, self.head_dim)

    def objects(self, rid, layer, page):
        first = page * self.page_rows
        values = self.values(rid, layer, range(first, first + self.page_rows))
        if self.layout == "split-kv":
            return [values[:, i].contiguous().view(torch.uint8).reshape(-1) for i in range(2)]
        if self.layout == "plane-major":
            values = values.transpose(0, 1).contiguous()
        elif self.layout == "head-major":
            values = values.permute(1, 2, 0, 3).contiguous()
        raw = values.view(torch.uint8).reshape(self.page_rows, -1)
        if self.layout == "padded":
            padded = torch.full((self.page_rows, self.stride), 0xA5, dtype=torch.uint8)
            padded[:, :self.row_bytes].copy_(raw)
            raw = padded
        return [raw.reshape(-1)]


@dataclass
class _Request:
    scope: object
    hot: torch.Tensor
    pages: dict = field(default_factory=dict)
    sampled: dict = field(default_factory=dict)
    journal: object = None
    mapped: object = None
    quarantined: bool = False
    packed: torch.Tensor | None = None
    packed_device: torch.Tensor | None = None
    indices: torch.Tensor | None = None
    indices_device: torch.Tensor | None = None


def _attention(kv, query):
    k, v = kv.float().unbind(dim=2)  # [batch, top-k, head, dimension]
    scores = (k * query).sum(dim=-1) / k.shape[-1] ** 0.5
    return (scores.softmax(dim=1).unsqueeze(-1) * v).sum(dim=1)


def _validate_direct_destination(device, owner_id):
    if device.type != "cuda" or not owner_id:
        raise ValueError("required RH2D needs a CUDA destination and verified worker IDs")


def _join_request_limit(joined):
    value = os.getenv("HISPARSE_PULL_JOIN_REQUESTS", "0")
    if not value.isascii() or not value.isdecimal() or len(value) > 10 or int(value) > 0x7fffffff:
        raise ValueError("HISPARSE_PULL_JOIN_REQUESTS must be an integer in [0, 2147483647]")
    limit = int(value)
    if limit and not joined:
        raise ValueError("HISPARSE_PULL_JOIN_REQUESTS requires HISPARSE_PULL_JOIN=1")
    return limit


class ReplayKV:
    def __init__(self, shape, *, context_rows, layers, hot_rows, device="cpu", store=None,
                 owner_id=None, consumer_id=None, verify=True, local_pinned=False, local_copy="packed", io_workers=1,
                 cache_bytes=0, admission_hits=2, hint="none", warmup_steps=0, sample_placement=False,
                 group_lookahead=True, configured_fill=None, measure_cpu=False, reuse_window_bytes=0,
                 gpu_target_factory=None, prepare_bar1=False, gpu_target_slots=0):
        if min(context_rows, layers, hot_rows) <= 0:
            raise ValueError("context, layers and hot slots must be positive")
        if io_workers < 1:
            raise ValueError("I/O worker count must be positive")
        self.device = torch.device(device)
        if local_pinned and (store is not None or self.device.type != "cuda"):
            raise ValueError("pinned local KV requires local backing and a CUDA destination")
        local_owner = getattr(self, "local_owner", False)
        if (bool(owner_id) != bool(consumer_id) or (local_owner and not owner_id)
                or (owner_id and (store is None or (owner_id == consumer_id) != local_owner))):
            raise ValueError("placement checks require worker IDs matching the declared topology")
        if store is not None and shape.max_object_bytes > store.window_bytes:
            raise ValueError("an individual KV object exceeds the SDK window")
        self.direct = getattr(store, "rh2d_mode", "staged") == "required"
        if self.direct:
            _validate_direct_destination(self.device, owner_id)
        self.shape, self.context_rows, self.layers, self.hot_rows = shape, context_rows, layers, hot_rows
        self._history_pages = (context_rows + shape.page_rows - 1) // shape.page_rows
        self.initial_pages = (context_rows + shape.page_rows - 1) // shape.page_rows
        self.max_rows = context_rows + getattr(self, "decode_steps", 0)
        if local_copy not in ("packed", "spans"):
            raise ValueError("local_copy must be packed or spans")
        self.local_pinned, self.local_copy, self.verify = local_pinned, local_copy, verify
        self.store, self.owner_id, self.consumer_id = store, owner_id, consumer_id
        self.bound_history = store is not None and os.getenv("HISPARSE_HISTORY_BOUND") == "1"
        self.publish_workers, self.publish_layers, self.close_batch_size = 0, 1, 1
        if store is not None:
            supports_batch = callable(getattr(store, "put_batch", None))
            self.publish_workers = int(os.getenv("HISPARSE_PUBLISH_WORKERS", "1" if supports_batch else "0"))
            self.publish_layers = int(os.getenv("HISPARSE_PUBLISH_LAYERS", "1"))
            if not 1 <= self.publish_layers <= 32 or (self.publish_layers > 1 and not self.publish_workers):
                raise ValueError("HISPARSE_PUBLISH_LAYERS requires put_batch and a layer count in [1, 32]")
            self.close_batch_size = int(os.getenv("HISPARSE_CLOSE_BATCH_SIZE", "256"))
            if self.publish_workers < 0 or not 1 <= self.close_batch_size <= 500:
                raise ValueError("publish_workers must be nonnegative and close_batch_size must be in [1, 500]")
            if self.publish_workers and not supports_batch:
                raise RuntimeError("HISPARSE_PUBLISH_WORKERS requires an SDK with put_batch")
        self.lifecycle = None
        self.retirement = PrivateRetirement.from_env() if store is not None else None
        if store is not None:
            write_bytes = int(os.getenv("HISPARSE_ASYNC_WRITE_BYTES", "0"))
            close_depth = int(os.getenv("HISPARSE_ASYNC_CLOSE_DEPTH", "0"))
            if write_bytes and not self.publish_workers:
                raise ValueError("asynchronous publication requires put_batch")
            if write_bytes or close_depth:
                self.lifecycle = ReplayLifecycle(store, shape, context_rows, layers, write_bytes, close_depth)
        self._placement_lock = Lock()
        self.requests = {}
        self.counts = Counter()
        self.onload_samples = {"with_misses": array("Q"), "all_hits": array("Q")}
        self.layouts = shape.layouts(hot_rows)
        self.cache = None
        self.cache_quarantined = False
        self.hint, self.warmup_steps, self.sample_placement = hint, warmup_steps, sample_placement
        self.phase_counts = defaultdict(Counter)
        self._pull_snapshot = None
        self.phase_latencies = defaultdict(lambda: array("Q"))
        self.measure_cpu = measure_cpu
        if configured_fill is not None:
            self.transfer = PageTransfer(store, profile=True)
            self.cache = self.transfer.host_cache
            if (self.cache is None or self.cache.stats().get("fill_path") != configured_fill
                    or self.cache.capacity_bytes != cache_bytes or not self.cache.pin_memory):
                raise ValueError("DataSystem session did not enable the requested pinned cache fill")
        elif cache_bytes:
            from hisparse_onload.host_cache import HostPageCache
            if store is None:
                raise ValueError("bounded host cache requires pool backing")
            self.cache = HostPageCache(cache_bytes, pin_memory=self.device.type == "cuda",
                                       reuse_window_bytes=reuse_window_bytes)
            self.transfer = PageTransfer(store, profile=True, host_cache=self.cache, admission_hits=admission_hits,
                                         allow_required_hits=self.direct, group_lookahead=group_lookahead)
        else:
            self.transfer = PageTransfer(store, profile=True) if store is not None else None
        self.gpu_targets = None
        if gpu_target_slots or gpu_target_factory is not None or prepare_bar1:
            from .replay_targets import GpuTargetPool
            if self.transfer is None or self.device.type != "cuda":
                raise ValueError("fixed GPU targets require a CUDA store replay")
            if self.device.index is not None and self.device.index != torch.cuda.current_device():
                raise ValueError("fixed GPU targets require the current CUDA device")
            self.gpu_targets = GpuTargetPool(
                self.transfer, slots=gpu_target_slots, shape=(layers, hot_rows, 2, shape.heads, shape.head_dim),
                dtype=DTYPES[shape.dtype], factory=gpu_target_factory, prepare_bar1=prepare_bar1)
        self.sdk_start = store.profile_snapshot() if store is not None else {}
        self.cpu_query = torch.linspace(-0.5, 0.5, shape.head_dim)
        self.query = self.cpu_query.to(self.device)
        mode = os.getenv("HISPARSE_REPLAY_BATCH_INDEX", "0")
        if mode not in ("0", "1"):
            raise ValueError("HISPARSE_REPLAY_BATCH_INDEX must be 0 or 1")
        self.batch_index = mode == "1"
        self._index_buffers = None
        self.fence_layers = int(os.getenv("HISPARSE_REPLAY_FENCE_LAYERS", "1"))
        if self.fence_layers not in (1, 2, 4, 8):
            raise ValueError("HISPARSE_REPLAY_FENCE_LAYERS must be 1, 2, 4 or 8")
        self.counts["attention_fence_layers"] = self.fence_layers
        self._inflight_attention = None
        self._index_slots = [None] * min(layers, self.fence_layers)
        self.observer = None
        stride = int(os.getenv("HISPARSE_REPLAY_OBSERVE_EVERY", "0"))
        if stride:
            from .replay_observe import LayerObserver
            self.observer = LayerObserver(stride, self.layers)
        self.peak_count = 0
        self.io_workers = io_workers
        self._reuse_ready = os.getenv("HISPARSE_REUSE_EVENTS") == "1"
        self._worker_ready = None
        self._completed_reads = (os.getenv("HISPARSE_REPLAY_COMPLETED_READS") == "1"
                                 and type(self.transfer) is PageTransfer and self.transfer.rh2d_mode == "staged")
        self.pool = ThreadPoolExecutor(io_workers) if io_workers > 1 else None
        self.publish_pool = (ThreadPoolExecutor(self.publish_workers, thread_name_prefix="kv-publish")
                             if self.publish_workers > 1 else None)
        self.threads = local()
        self.join_gpu_read = os.getenv("HISPARSE_PULL_JOIN", "0") == "1"
        self.join_request_limit = _join_request_limit(self.join_gpu_read)
        self.counts["pull_join_request_limit"] = self.join_request_limit
        if self.join_gpu_read and (self.transfer is None or not self.transfer.pull_foreground or self.pool is not None
                                   or self.gpu_targets is None or self.cache is not None):
            raise ValueError("joined READ needs one submitting thread, a shared target and no page cache")
        self.misses = self.mapped_pool = None
        width = int(os.getenv("HISPARSE_MISS_QUEUE_WIDTH", "0"))
        if width:
            if not self.join_gpu_read:
                raise ValueError("miss queue needs joined READ and fixed request slots")
            from .replay_misses import ReplayMisses
            self.misses = ReplayMisses(self, width)
        budget = int(os.getenv("HISPARSE_MAPPED_HISTORY_BYTES", "0"))
        if budget:
            from hisparse_onload.mapped_history import MappedHistoryPool
            if (not local_owner or context_rows < shape.page_rows or self.pool or self.cache or self.transfer.row_cache or self.transfer.pull
                    or self.transfer.staged_cache or self.transfer.staged_pipeline or self.hint != "none"
                    or self.lifecycle and self.lifecycle.writer):
                raise ValueError("mapped history requires a dedicated local session and synchronous admission")
            self.mapped_pool = MappedHistoryPool(layouts=self.layouts, device=self.device, budget_bytes=budget)

    def _check_placement(self, state, refs, initial):
        if not self.owner_id:
            return
        start = perf_counter_ns()
        refs = iter(refs)
        while group := list(islice(refs, 64)):
            locations = state.scope.store.locations(group)
            if len(locations) != len(group):
                raise AssertionError("incomplete worker placement response")
            for ref, (size, workers) in zip(group, locations):
                if self.owner_id == self.consumer_id and set(workers) != {self.owner_id}:
                    raise AssertionError("local DataSystem history must be held exclusively by A")
                if ref.size != size or self.owner_id not in workers:
                    raise AssertionError("KV shard missing from intended owner")
                if initial:
                    self.counts["owner_checked_pages"] += 1
                    if set(workers) != {self.owner_id}:
                        raise AssertionError("new cold KV shard has replicas outside its owner")
                    self.counts["owner_only_pages_at_admission"] += 1
                else:
                    self.counts["post_read_checked_pages"] += 1
                    self.counts["consumer_replica_pages_after_read"] += self.consumer_id in workers
                    if self.direct and self.cache is None and self.consumer_id in workers:
                        raise AssertionError("required RH2D created a consumer-side object replica")
        self.counts["placement_ns"] += perf_counter_ns() - start

    def _history_objects(self, request_id, layer, page):
        return self.shape.objects(request_id, layer, page)

    def _publish_history_batch(self, state, request_id, pages_per_layer, first, page_count):
        def items():
            for ordinal in range(first, first + page_count):
                layer, page = divmod(ordinal, pages_per_layer)
                start = perf_counter_ns()
                objects = self._history_objects(request_id, layer, page)
                self.counts["build_payload_ns"] += perf_counter_ns() - start
                for i, raw in enumerate(objects):
                    self.counts["created_object_bytes"] += raw.numel()
                    self.counts["created_objects"] += 1
                    yield f"{layer}/{page}/{i}", raw.numpy()

        before_build = self.counts["build_payload_ns"]
        start = perf_counter_ns()
        if self.bound_history:
            from hisparse_onload.bound_history import publish
            refs, identities = publish(state.scope.store, items(), self.publish_pool)
        elif self.publish_pool is None:
            refs = state.scope.put_batch(items())
        else:
            refs = state.scope.put_batch(items(), executor=self.publish_pool)
        parts = len(self.layouts)
        if len(refs) != page_count * parts:
            raise RuntimeError("incomplete private KV batch")
        for index, ref in enumerate(refs):
            offset, i = divmod(index, parts)
            layer, page = divmod(first + offset, pages_per_layer)
            expected = identities[index] if self.bound_history else f"{layer}/{page}/{i}"
            if ref.op_id != expected:
                raise RuntimeError("private KV batch returned an unexpected operation")
            state.pages[layer, page, i] = ref
        build = self.counts["build_payload_ns"] - before_build
        self.counts["publish_ns"] += perf_counter_ns() - start - build

    def admit(self, request_id):
        if request_id in self.requests:
            raise ValueError("request is already resident")
        scope = self.store.private_request() if self.store is not None else None
        if scope is not None and not hasattr(scope, "max_close_batch_size"):
            self.close_batch_size = 1
        state = _Request(scope, None)
        try:
            if self.gpu_targets is None:
                state.hot = torch.empty((self.layers, self.hot_rows, 2, self.shape.heads, self.shape.head_dim),
                                        dtype=DTYPES[self.shape.dtype], device=self.device)
            else:
                state.hot = self.gpu_targets.acquire(request_id)
                if self.misses:
                    self.misses.queue.reset_slot(self.gpu_targets.slot(request_id))
            if self.local_pinned and self.local_copy == "packed":
                state.packed = torch.empty((self.hot_rows, self.shape.row_bytes), dtype=torch.uint8, pin_memory=True)
                state.packed_device = torch.empty_like(state.packed, device=self.device)
                state.indices = torch.empty(self.hot_rows, dtype=torch.int64, pin_memory=True)
                state.indices_device = torch.empty_like(state.indices, device=self.device)
            if self.lifecycle and self.lifecycle.writer is not None:
                self.lifecycle.publish(request_id, self._write_history, state)
            else:
                self._write_history(state, request_id)
                if self.mapped_pool is not None:
                    complete = self.context_rows // self.shape.page_rows
                    pages = {key: ref for key, ref in state.pages.items() if key[1] < complete}
                    state.mapped = self.mapped_pool.bind(scope.store, pages)
        except BaseException as admission_error:
            if isinstance(admission_error, DrainError):
                if self.gpu_targets is not None:
                    self.gpu_targets.quarantine()
                _quarantined.append(state)
                raise
            if self.gpu_targets is not None and state.hot is not None:
                self.gpu_targets.release(request_id)
            if scope is not None:
                self._close_scope(request_id, state, admission_error)
            raise
        self.requests[request_id] = state
        self.peak_count = max(self.peak_count, len(self.requests))

    def _write_history(self, state, request_id):
        n = (self.context_rows + self.shape.page_rows - 1) // self.shape.page_rows
        if self.publish_workers or self.bound_history:
            limit = self.publish_layers * n
            if self.publish_layers > 1 or self.bound_history:
                limit = min(limit, 256 // len(self.layouts), max(1, self.store.window_bytes // self.shape.page_bytes))
            if self.lifecycle and self.lifecycle.writer is not None:
                limit = min(limit, self.lifecycle.write_bytes // self.shape.page_bytes)
            for layer in range(0, self.layers, self.publish_layers):
                end = min(layer + self.publish_layers, self.layers) * n
                for first in range(layer * n, end, limit):
                    self._publish_history_batch(state, request_id, n, first, min(limit, end - first))
        else:
            self._publish_unbatched(state, request_id, n)
        with self._placement_lock:
            self._check_placement(state, state.pages.values(), True)
        if state.scope is not None and (self.transfer.pull is not None
                                        or getattr(self.store, "worker_preauthorize", False) is True):
            self.transfer.for_store(state.scope.store).prepare_reads(state.pages.values(), origin="history")

    def _publish_unbatched(self, state, request_id, n):
        for layer in range(self.layers):
            for page in range(n):
                start = perf_counter_ns()
                objects = self._history_objects(request_id, layer, page)
                self.counts["build_payload_ns"] += perf_counter_ns() - start
                start = perf_counter_ns()
                for i, raw in enumerate(objects):
                    key = (layer, page, i)
                    if state.scope is not None:
                        state.pages[key] = state.scope.put(f"{layer}/{page}/{i}", raw.numpy())
                    else:
                        state.pages[key] = raw.pin_memory() if self.local_pinned else raw
                    self.counts["created_object_bytes"] += raw.numel()
                    self.counts["created_objects"] += 1
                self.counts["publish_ns"] += perf_counter_ns() - start
                del objects, raw

    def _pack_local(self, state, layer, pages):
        count = 0
        for page, pairs in pages.items():
            rows, slots = torch.as_tensor(pairs, dtype=torch.int64).unbind(1)
            end = count + len(rows)
            state.indices[count:end].copy_(slots)
            for i, (src_layout, dst_layout) in enumerate(self.layouts):
                raw = state.pages[layer, page, i]
                for src, dst in zip(src_layout.segments, dst_layout.segments):
                    plane = raw.as_strided((self.shape.page_rows, src.length), (src.stride, 1),
                                           raw.storage_offset() + src.offset)
                    packed = state.packed[count:end, dst.offset:dst.offset + dst.length]
                    torch.index_select(plane, 0, rows, out=packed)
            count = end
        return count

    def _fill(self, state, layer, selection, stream, scoped=None):
        if not selection.misses:
            return 0
        pages = defaultdict(list)
        dest = state.hot[layer] if self.gpu_targets is None else self.gpu_targets.target(selection.request_id, layer)
        items = []
        journal = state.journal
        if self.misses is not None and self.misses.split:
            pages = selection.misses.pages
            remaining = selection.misses.journal
        else:
            remaining = selection.misses
        for row, slot in remaining:
            if journal is not None and row >= self.context_rows:
                selected = journal.items(row - self.context_rows, layer, dest, slot)
                items.extend(selected)
                if self.owner_id and len(state.sampled) < 16 and not self.appending:
                    state.sampled.update((item[0].key, item[0]) for item in selected)
            else:
                page, offset = divmod(row, self.shape.page_rows)
                pages[page].append((offset, slot))
        increments = len(items) // len(self.layouts)
        if increments:
            self.counts["append_read_rows" if self.appending else "sealed_read_rows"] += increments
        if state.packed is not None:
            count = self._pack_local(state, layer, pages)
            packed = state.packed_device[:count]
            slots = state.indices_device[:count]
            packed.copy_(state.packed[:count], non_blocking=True)
            slots.copy_(state.indices[:count], non_blocking=True)
            dest.view(torch.uint8).reshape(self.hot_rows, -1).index_copy_(0, slots, packed)
            return len(pages)
        mapped = getattr(state, "mapped", None)
        if mapped is not None:
            hot = {p: rows for p, rows in pages.items() if mapped.contains(layer, p)}
            if hot:
                start = perf_counter_ns()
                mapped.gather(layer, hot, dest, stream)
                selected = sum(map(len, hot.values())) * self.shape.row_bytes
                self.transfer._record("read", start, len(hot)*self.shape.page_bytes, selected,
                                      "mapped_history", {"read_mapped_history_selected_bytes": selected},
                                      pages=len(hot)*len(self.layouts))
        for page, pairs in pages.items():
            if mapped is not None and page in hot:
                for i in range(len(self.layouts)):
                    source = state.pages[layer, page, i]
                    if len(state.sampled) < 16:
                        state.sampled[source.key] = source
                continue
            for i, (src_layout, dst_layout) in enumerate(self.layouts):
                source = state.pages[layer, page, i]
                if state.scope is not None:
                    if isinstance(source, PrivateTail):
                        source.gather_batch([(source, dest, src_layout, dst_layout, pairs)], stream=stream)
                        continue
                    if i == 0 and self.transfer.pull_foreground and page >= self._history_pages:
                        self.counts["sealed_read_rows"] += len(pairs)
                    items.append((source, dest, src_layout, dst_layout, pairs))
                    if self.owner_id and len(state.sampled) < 16:
                        state.sampled[source.key] = source
                elif self.local_pinned:
                    raw = dest.view(torch.uint8).reshape(-1)
                    spans = compile_spans(src_layout, dst_layout, pairs, len(source), raw.numel())
                    for start, target, size in merge_adjacent_spans(spans):
                        raw[target:target + size].copy_(source[start:start + size], non_blocking=True)
                else:
                    gather_rows(source, dest, src_layout, dst_layout, pairs, stream=stream).wait()
        if items:
            transfer = getattr(state, "writer", None) or self.transfer.for_store(state.scope.store)
            request_id = str(selection.request_id)
            if scoped is None:
                transfer.gather_batch(items, stream=stream, request_id=request_id)
            else:
                scoped.extend((transfer, request_id, item) for item in items)
        return len(pages) + increments

    def _submit_joined(self, reads, requests, stream):
        service = getattr(self.transfer, "row_cache", None) or self.transfer.pull
        service.gather_scoped(self.transfer, reads, self.gpu_targets.slab, stream)
        self.counts["pull_join_groups"] += 1
        self.counts["pull_join_requests"] += requests
        self.counts["pull_join_peak_requests"] = max(self.counts["pull_join_peak_requests"], requests)

    def _fill_joined(self, layer, selections, stream):
        limit = self.join_request_limit
        if limit and len(selections) > limit:
            slots = {self.gpu_targets.slot(s.request_id) for s in selections}
            if len(slots) != len(selections):
                raise ValueError("joined GPU READ subgroups must have disjoint request slots")
        pages = requests = 0
        reads = []
        for selection in selections:
            if not selection.misses:
                continue
            before = len(reads)
            pages += self._fill(self.requests[selection.request_id], layer, selection, stream, reads)
            if len(reads) == before:
                continue
            requests += 1
            if requests == limit:
                self._submit_joined(reads, requests, stream)
                reads, requests = [], 0
        if reads:
            self._submit_joined(reads, requests, stream)
        return pages

    def _fill_scoped(self, layer, selections, stream):
        from hisparse_onload.batch_groups import gather_scoped

        try:
            if self.join_gpu_read:
                return self._fill_joined(layer, selections, stream)
            reads = []
            pages = sum(self._fill(self.requests[s.request_id], layer, s, stream, reads) for s in selections)
            gather_scoped(reads, stream=stream)
            return pages
        except DrainError:
            for selection in selections:
                self.requests[selection.request_id].quarantined = True
            raise
        except BaseException:
            if stream is not None:
                self._sync(stream, selections)
            raise

    def _read_selection(self, layer, selection, stream):
        state = self.requests[selection.request_id]
        try:
            return self._fill(state, layer, selection, stream)
        except DrainError:
            state.quarantined = True
            raise
        except BaseException:
            if stream is not None:
                self._sync(stream, (selection,))
            raise

    def _sync(self, stream, selections):
        try:
            stream.synchronize()
        except BaseException as exc:
            for s in selections:
                self.requests[s.request_id].quarantined = True
            raise DrainError("replay stream completion is unknown") from exc

    def _fill_on_worker(self, layer, selections, ready, queued):
        if queued is not None:
            entered, cpu = perf_counter_ns(), thread_time_ns()
        if not hasattr(self.threads, "stream"):
            self.threads.stream = torch.cuda.Stream(device=self.device) if self.device.type == "cuda" else None
        stream = self.threads.stream
        with torch.inference_mode(), torch.cuda.stream(stream) if stream is not None else nullcontext():
            if ready is not None:
                stream.wait_event(ready)
            if self.transfer is not None and self.transfer.scoped_reads:
                count = self._fill_scoped(layer, selections, stream)
            else:
                count = self._read_selection(layer, selections[0], stream)
            if stream is not None and not (count and self._completed_reads):
                self._sync(stream, selections)
        if queued is None:
            return count, None
        return count, (entered - queued, perf_counter_ns() - entered, thread_time_ns() - cpu)

    def _fill_parallel(self, layer, selections, stream, observation):
        width = 1
        if self.transfer is not None and self.transfer.scoped_reads:
            width = max(2, (len(selections) + self.io_workers - 1) // self.io_workers)
        ready = None
        jobs, pages, failure = [], 0, None
        try:
            for i in range(0, len(selections), width):
                group = selections[i:i + width]
                if not any(s.misses for s in group):
                    self.counts["read_worker_avoided_jobs"] += 1
                    continue
                if stream is not None and ready is None:
                    if self._reuse_ready and self._worker_ready is not None:
                        ready = self._worker_ready
                        ready.record(stream)
                        self.counts["read_worker_reused_events"] += 1
                    else:
                        ready = stream.record_event()
                        if self._reuse_ready:
                            self._worker_ready = ready
                queued = perf_counter_ns() if observation else None
                jobs.append(self.pool.submit(self._fill_on_worker, layer, group, ready, queued))
        except BaseException as error:
            failure = error
        if observation:
            wait_start = perf_counter_ns()
            queue = wall = cpu = 0
        for job in jobs:
            while True:
                try:
                    count, elapsed = job.result()
                except BaseException as error:
                    if failure is None or isinstance(error, DrainError):
                        failure = error
                    if job.done():
                        break
                    continue
                pages += count
                if stream is not None:
                    key = "read_worker_saved_drains" if count and self._completed_reads else "read_worker_drains"
                    self.counts[key] += 1
                if observation:
                    queue += elapsed[0]
                    wall += elapsed[1]
                    cpu += elapsed[2]
                break
        if failure is not None:
            self._worker_ready = None
            raise failure
        if observation:
            observation.detail.update(observe_read_queue_ns=queue, observe_read_wall_ns=wall, observe_read_cpu_ns=cpu,
                                      observe_read_wait_ns=perf_counter_ns() - wait_start, observe_read_workers=len(jobs))
        return pages

    def layer(self, layer_id, selections):
        self.layer_with_diagnostics(layer_id, selections, None)

    def _phase_counters(self):
        if self.transfer is None:
            return {}
        counters = self.transfer.stats()
        if self.transfer.device_gather_limit:
            for rail in self.store.device_read_stats().values():
                for key in OWNER_PHASE:
                    if key in rail:
                        counters[key] = counters.get(key, 0) + rail[key]
        return counters

    def _transfer_counters(self):
        if self.transfer is None:
            return Counter({k: v for k, v in self.counts.items() if k.startswith("native_pinned_")})
        counters = Counter(self.transfer.stats())
        if self.misses:
            counters.update({"miss_queue_" + k: v for k, v in self.misses.counts.items()})
        if self.mapped_pool:
            counters.update({k: v for k, v in self.mapped_pool.stats().items() if type(v) is int})
        stats = getattr(self.store, "device_read_stats", None)
        rails = stats() if self.direct and callable(stats) else None
        if isinstance(rails, dict):
            for rail in rails.values():
                if isinstance(rail, dict):
                    counters.update({key: value for key, value in rail.items() if key in (*GATHER,
                        "source_acquire_ns", "export_and_bind_ns", "post_ack_ns", "cq_wait_ns",
                        "visibility_ns", "release_ns", "posted_wrs", "posted_sges", "cq_batches")})
        counters.update({"sdk_" + k: v for k, v in self.store.profile_snapshot().items()
                         if k.endswith("_ns") and type(v) is int})
        if self.cache is not None and self.cache.fill_path == "dualreg":
            reg = self.cache.stats()["registration"]
            counters.update({k: v for k, v in reg.items() if k.startswith("owner_") and type(v) is int})
        return counters

    def _next_layer_hints(self, layer, selections):
        if self.hint != "next-layer" or layer + 1 >= self.layers:
            return
        for selection in selections:
            state = self.requests[selection.request_id]
            pages = dict.fromkeys(row // self.shape.page_rows for row in selection.rows)
            refs = [state.pages[layer + 1, page, i] for page in pages for i in range(len(self.layouts))]
            self.transfer.for_store(state.scope.store).prefetch(r for r in refs if not isinstance(r, PrivateTail))

    def _pack_indices(self, plan, selections):
        if self.gpu_targets is not None:
            return self.gpu_targets.pack_indices(plan[0], selections)
        for i, selection in enumerate(selections):
            plan[0, i] = selection.slots

    def _select_indexed(self, layer, selections, indices, out):
        if self.gpu_targets is not None:
            self.gpu_targets.select(layer, indices, out)
            return 1
        for selection, rows, dst in zip(selections, indices[0], out, strict=True):
            torch.index_select(self.requests[selection.request_id].hot[layer], 0, rows, out=dst)
        return len(selections)

    def _select_batch(self, layer, selections):
        start = perf_counter_ns() if self.measure_cpu else 0
        batch, width = len(selections), len(selections[0].rows)
        if not width or any(len(s.rows) != width or len(s.slots) != width for s in selections):
            raise ValueError("batch attention needs one row and slot per top-k entry")
        shape = self.shape
        planes = getattr(self, "_index_planes", 1)
        count = batch * width
        slot = layer % len(self._index_slots) if self.device.type == "cuda" and not self.verify else 0
        self._index_buffers = self._index_slots[slot]
        if self._index_buffers is None or count > self._index_buffers[-1].size(0):
            host = torch.empty(count * planes, dtype=torch.long, device="cpu", pin_memory=self.device.type == "cuda")
            device = torch.empty_like(host, device=self.device) if self.device.type == "cuda" else host
            out = torch.empty((count, 2, shape.heads, shape.head_dim), dtype=DTYPES[shape.dtype], device=self.device)
            self._index_buffers = host, host.numpy(), device, out
            self._index_slots[slot] = self._index_buffers
            self.counts["batch_index_scratch_bytes"] = sum(s[0].nbytes for s in self._index_slots if s is not None)
            self.counts["batch_index_device_scratch_bytes"] = sum(
                s[2].nbytes + s[3].nbytes for s in self._index_slots if s is not None and self.device.type == "cuda")
        host, plan, device, out = self._index_buffers
        size = count * planes
        self._pack_indices(plan[:size].reshape(planes, batch, width), selections)
        packed = perf_counter_ns() if self.measure_cpu else 0
        indices = device[:size]
        if self.device.type == "cuda":
            indices.copy_(host[:size], non_blocking=True)
            self.counts["batch_index_h2d_calls"] += 1
            self.counts["batch_index_h2d_bytes"] += indices.nbytes
        selected = out[:count].view(batch, width, 2, shape.heads, shape.head_dim)
        calls = self._select_indexed(layer, selections, indices.view(planes, batch, width), selected)
        self.counts["batch_index_batches"] += 1
        self.counts["batch_index_gather_calls"] += calls
        if self.measure_cpu:
            self.counts.update(batch_index_pack_ns=packed - start, batch_index_submit_ns=perf_counter_ns() - packed)
        return selected

    def _sample_replicas(self, layer, selections, phase):
        for selection in selections:
            state = self.requests[selection.request_id]
            pages = dict.fromkeys(row // self.shape.page_rows for row, _ in selection.misses
                                  if state.journal is None or row < self.context_rows)
            refs = [state.pages[layer, page, i] for page in pages for i in range(len(self.layouts))]
            if state.journal is not None:
                refs.extend(item[0] for row, slot in selection.misses if row >= self.context_rows
                            for item in state.journal.items(row-self.context_rows, layer, None, slot))
            refs = [ref for ref in refs if not isinstance(ref, PrivateTail)]
            if not refs:
                continue
            locations = state.scope.store.locations(refs)
            if len(locations) != len(refs):
                raise ValueError("missing pre-demand placement information")
            for ref, (size, workers) in zip(refs, locations):
                if self.owner_id == self.consumer_id and set(workers) != {self.owner_id}:
                    raise AssertionError("local DataSystem history must be held exclusively by A")
                if ref.size != size or self.owner_id not in workers:
                    raise ValueError("owner or size changed before demand")
                self.phase_counts[phase]["sampled_demand_objects"] += 1
                self.phase_counts[phase]["already_on_a_objects"] += int(self.consumer_id in workers)

    def _drain_attention(self, stream, selections):
        self._inflight_attention = None
        try:
            self._sync(stream, selections)
        except DrainError:
            for index, buffers in enumerate(self._index_slots):
                if buffers is not None:
                    _quarantined.append(buffers)
                    self._index_slots[index] = None
            self._index_buffers = None
            raise
        self.counts["attention_fences"] += 1

    def _flush_pending(self):
        if self._inflight_attention is not None:
            stream, selections, _ = self._inflight_attention
            self._drain_attention(stream, selections)

    @torch.inference_mode()
    def layer_with_diagnostics(self, layer_id, selections, detail):
        stream = torch.cuda.current_stream(self.device) if self.device.type == "cuda" else None
        if self._inflight_attention is not None:
            prev_stream, previous, layer = self._inflight_attention
            if (stream != prev_stream or layer + 1 != layer_id or len(selections) != len(previous)
                    or any(p.request_id != s.request_id or p.step != s.step for p, s in zip(previous, selections))):
                self._flush_pending()
        defer = (stream is not None and not self.verify and layer_id + 1 < self.layers
                 and (layer_id + 1) % self.fence_layers != 0)
        observer = self.observer
        if observer is None or detail is None or not observer.selected(self.counts["attention_batches"]):
            return self._run_layer(layer_id, selections, detail, stream, defer, None)
        observer.begin(detail, self.counts["attention_batches"], stream, defer)
        complete = False
        try:
            self._run_layer(layer_id, selections, detail, stream, defer, observer)
            complete = True
            self.counts["observe_samples"] += 1
        finally:
            observer.finish(complete)

    def _run_layer(self, layer_id, selections, detail, stream, defer, observation):
        recorder = getattr(self, "record_layer", None)
        device_history = getattr(self, "device_history", False)
        layer_start = perf_counter_ns() if recorder else 0
        before = None
        if detail is not None:
            detail["phase"] = "onload"
            if self.transfer is not None or self.local_pinned:
                before = self._transfer_counters()
        phase = diagnostic_after = None
        if self.warmup_steps or self.sample_placement:
            early = [s.step < self.warmup_steps for s in selections]
            phase = "initial" if all(early) else "later" if not any(early) else "mixed_steps"
            pull = self.transfer is not None and self.transfer.pull_foreground
            phase_before = (before if before is not None else self._pull_snapshot) if pull else None
            if phase_before is None:
                phase_before = self._phase_counters()
            if self.sample_placement:
                self._sample_replicas(layer_id, selections, phase)
        if self.measure_cpu:
            cpu_start, main_start = process_time_ns(), thread_time_ns()
        if detail is not None and not device_history:
            detail["onload_start_ns"] = monotonic_ns()
        start = perf_counter_ns()
        self._next_layer_hints(layer_id, selections)
        batch_fill = getattr(self, "_fill_batch", None)
        if getattr(self, "misses", None) is not None:
            try:
                pages = self.misses.fill(self, layer_id, selections, stream)
            except DrainError:
                for s in selections:
                    self.requests[s.request_id].quarantined = True
                raise
        elif device_history or (self.pool is None and not any(s.misses for s in selections)):
            pages = 0
        elif batch_fill is not None:
            pages = batch_fill(layer_id, selections, stream)
        elif self.join_gpu_read or (self.pool is None and self.transfer is not None
                                    and self.transfer.scoped_reads and len(selections) > 1):
            pages = self._fill_scoped(layer_id, selections, stream)
        elif self.pool is None:
            try:
                pages = sum(self._read_selection(layer_id, s, stream) for s in selections)
            finally:
                if stream is not None and self.local_pinned:
                    self._sync(stream, selections)
        else:
            pages = self._fill_parallel(layer_id, selections, stream, observation)
        self.counts["issued_shards"] += pages * len(self.layouts)
        self.counts["referenced_shard_bytes"] += pages * self.shape.page_bytes
        topk = unique = misses = 0
        for s in selections:
            topk += len(s.rows)
            unique += len(set(s.rows))
            if not device_history:
                misses += len(s.misses)
        self.counts["topk_rows"] += topk
        self.counts["unique_selected_rows"] += unique
        self.counts["miss_rows"] += misses
        onload_ns = 0 if device_history else perf_counter_ns() - start
        if detail is not None and not device_history:
            detail["onload_end_ns"] = monotonic_ns()
        if phase:
            tally = self.phase_counts[phase]
            if self.measure_cpu:
                process_ns, main_ns = process_time_ns() - cpu_start, thread_time_ns() - main_start
                tally["process_onload_cpu_ns"] += process_ns
                tally["main_thread_onload_cpu_ns"] += main_ns
                if detail is not None:
                    detail.update(process_onload_cpu_ns=process_ns, main_thread_onload_cpu_ns=main_ns)
            tally["batch_layers"] += 1
            tally["request_layers"] += len(selections)
            tally["selected_rows"] += unique
            tally["hbm_miss_rows"] += misses
            tally["selected_bytes"] += misses * self.shape.row_bytes
            tally["shard_demands"] += pages * len(self.layouts)
            if pull and before is not None:
                diagnostic_after = after = self._transfer_counters()
            elif pull and not pages:
                after = phase_before
            else:
                after = self._phase_counters()
            if pull:
                self._pull_snapshot = after
            for key in ("read_selected_bytes", "host_cache_hit_pages", "host_cache_hit_selected_bytes", "read_host_cache_pages",
                        "read_host_cache_selected_bytes", "read_rh2d_pages", "read_rh2d_selected_bytes",
                        "read_tail_pages", "read_tail_selected_bytes", "read_sparse_pages",
                        "read_sparse_bytes", "read_sparse_saved_bytes"):
                tally[key] += after.get(key, 0) - phase_before.get(key, 0)
            keys = _PULL_PHASE if pull else OWNER_PHASE if self.direct else STAGED_PHASE
            for key in keys:
                if key in after:
                    tally[key] += after[key] - phase_before.get(key, 0)
            if misses:
                self.phase_latencies[phase].append(onload_ns)
        self.counts["onload_ns"] += onload_ns
        self.onload_samples["with_misses" if pages else "all_hits"].append(onload_ns)
        if detail is not None:
            detail.update(phase="attention", onload_ns=onload_ns, issued_shards=pages * len(self.layouts),
                          selected_onload_bytes=misses * self.shape.row_bytes)
            if before is not None:
                if diagnostic_after is None:
                    diagnostic_after = self._transfer_counters()
                detail["transfer_deltas"] = dict(diagnostic_after - before)
        start = perf_counter_ns()
        measure = self.measure_cpu or detail is not None
        completed = False
        try:
            if observation:
                observation.mark(0, stream)
            if self.batch_index:
                selected = self._select_batch(layer_id, selections)
            else:
                selected = torch.stack([
                    self.select_rows(layer_id, s) if device_history else
                    self.requests[s.request_id].hot[layer_id].index_select(0, torch.tensor(s.slots, dtype=torch.long, device=self.device))
                    for s in selections
                ])
            if observation:
                observation.mark(1, stream)
            indexed = perf_counter_ns() if measure else 0
            result = _attention(selected, self.query)
            if observation:
                observation.mark(2, stream)
            submitted = perf_counter_ns() if measure else 0
            completed = True
        finally:
            if defer and completed:
                self._inflight_attention = stream, selections, layer_id
                self.counts["attention_deferred_layers"] += 1
            elif stream is not None:
                self._drain_attention(stream, selections)
        finished = perf_counter_ns()
        attention_ns = finished - start
        if recorder:
            recorder(selections, onload_ns, attention_ns, perf_counter_ns() - layer_start)
        self.counts["attention_ns"] += attention_ns
        self.counts["attention_batches"] += 1
        if measure:
            times = dict(attention_index_ns=indexed - start, attention_compute_submit_ns=submitted - indexed,
                         attention_wait_ns=finished - submitted if stream is not None and not defer else 0)
            self.counts.update(times)
            if detail is not None:
                detail.update(times, attention_deferred=int(defer))
        if detail is not None:
            detail.update(phase="verification", attention_ns=attention_ns, verification_ns=None if self.verify else 0)
        if self.verify:
            start = perf_counter_ns()
            reference = torch.stack([self.shape.values(s.request_id, layer_id, s.rows) for s in selections])
            if not torch.equal(selected.cpu().view(torch.uint8), reference.view(torch.uint8)):
                raise AssertionError("hot KV differs from independently generated source rows")
            torch.testing.assert_close(result.cpu(), _attention(reference, self.cpu_query), atol=2e-5, rtol=2e-5)
            self.counts["verified_attention_outputs"] += len(selections)
            verification_ns = perf_counter_ns() - start
            self.counts["verification_ns"] += verification_ns
            if detail is not None:
                detail["verification_ns"] = verification_ns

    def _retire_ref(self, state, old):
        if self.retirement is None:
            return state.writer.discard_ref(old, state.scope.discard)
        state.writer.discard_ref(old, lambda ref: self.retirement.discard(state.scope, ref))

    def release(self, request_id):
        self._flush_pending()
        state = self.requests[request_id]
        if self.gpu_targets is None:
            return self._release_request(request_id, state)
        try:
            self._release_request(request_id, state)
        except BaseException:
            self.gpu_targets.quarantine()
            raise
        if state.quarantined:
            self.gpu_targets.quarantine()
        else:
            self.gpu_targets.release(request_id)

    def _release_request(self, request_id, state):
        if self.lifecycle and request_id in self.lifecycle.pending:
            try:
                self.lifecycle.history_ready(request_id, cleanup=True)
            except BaseException as error:
                if request_id in self.lifecycle.pending or isinstance(error, DrainError):
                    _quarantined.append((self.lifecycle, state))
                    del self.requests[request_id]
                else:
                    self._close_scope(request_id, state, error)
                raise
        if state.quarantined:
            self.cache_quarantined = self.cache is not None
            _quarantined.append((state, self.cache) if self.cache is not None else state)
            del self.requests[request_id]
            return
        if state.scope is None:
            del self.requests[request_id]
            return
        if state.mapped is not None:
            try:
                state.mapped.close()
            except BaseException:
                state.quarantined = True
                _quarantined.append(state)
                del self.requests[request_id]
                raise
        if (self.cache is not None or self.transfer.staged_cache is not None or self.transfer.pull is not None
                or self.transfer.row_cache is not None):
            start = perf_counter_ns() if self.retirement else 0
            try:
                self.transfer.for_store(state.scope.store).discard_host_cache()
            except BaseException:
                self.cache_quarantined = True
                _quarantined.append((state, self.cache))
                del self.requests[request_id]
                raise
            finally:
                if self.retirement:
                    self.counts["retire_cache_drain_ns"] += perf_counter_ns() - start
        close_async = (self.lifecycle and self.lifecycle.reaper is not None
                       and not (state.journal and state.journal.pending_ops))
        if not (self.retirement and close_async):
            try:
                self._verify_retirement_placement(state)
            except BaseException as probe_error:
                self._close_scope(request_id, state, probe_error)
                raise
        if close_async:
            if self.retirement:
                # Every committed shard in this replay has the same physical size, including split K/V.
                state.retire_objects = len(state.pages) - len(getattr(state, "unsealed", ()))
                state.retire_bytes = state.retire_objects * self.shape.max_object_bytes
                journal = getattr(state, "journal", None)
                if journal is not None:
                    state.retire_bytes += journal.payload_bytes
                    state.retire_objects += journal.object_count
            state.decode_values = state.journal = state.hot = None
            state.packed = state.packed_device = state.indices = state.indices_device = None
            state.pages.clear()
            if not self.retirement:
                state.sampled.clear()
            try:
                self.lifecycle.retire(state, self._verify_then_dispose if self.retirement else self._dispose)
            except BaseException as error:
                self._close_scope(request_id, state, error)
                raise
            del self.requests[request_id]
        else:
            self._close_scope(request_id, state)

    def _verify_retirement_placement(self, state):
        start = perf_counter_ns() if self.retirement else 0
        try:
            with self._placement_lock:
                self._check_placement(state, state.sampled.values(), False)
        finally:
            if self.retirement:
                self.counts["retire_placement_ns"] += perf_counter_ns() - start

    def _verify_then_dispose(self, state):
        if state.sampled:
            try:
                self._verify_retirement_placement(state)
            except DrainError:
                raise
            except Exception as exc:
                state.retire_probe_error = exc
            finally:
                state.sampled.clear()
        self._dispose(state)

    def _dispose(self, state):
        if self.close_batch_size == 1:
            state.scope.close()
        else:
            state.scope.close(batch_size=self.close_batch_size)

    def _close_scope(self, request_id, state, original_error=None):
        start = perf_counter_ns()
        try:
            if self.retirement:
                self.retirement.drain(state.scope)
            self._dispose(state)
        except BaseException as cleanup_error:
            _quarantined.append(state)
            if original_error is not None:
                raise original_error from cleanup_error
            raise
        finally:
            self.counts["release_pool_ns"] += perf_counter_ns() - start
            if self.requests.get(request_id) is state:
                del self.requests[request_id]

    def close(self):
        if self.pool is not None:
            self.pool.shutdown(wait=True)
        failed = None
        try:
            self._flush_pending()
        except DrainError as error:
            failed = error
        self._index_buffers = None
        self._index_slots[:] = [None] * len(self._index_slots)
        for rid in tuple(self.requests):
            try:
                self.release(rid)
            except BaseException as exc:
                if failed is None:
                    failed = exc
        try:
            try:
                if self.lifecycle is not None:
                    self.lifecycle.close()
            finally:
                if self.retirement:
                    self.retirement.close()
        finally:
            if self.publish_pool is not None:
                self.publish_pool.shutdown(wait=True)
            if self.gpu_targets is not None:
                self.gpu_targets.close()
            elif (self.transfer is not None and not self.cache_quarantined
                  and (self.transfer.pull is not None or self.transfer.row_cache is not None
                       or getattr(self.store, "worker_read_enabled", False) is True)):
                self.transfer.close_reads()
            elif self.cache is not None and not self.cache_quarantined:
                self.cache.close()
            if int(os.getenv("HISPARSE_PACK_REUSE_BYTES", "0")) or os.getenv("HISPARSE_REUSE_EVENTS") == "1":
                from hisparse_onload import ops
                clear = getattr(ops, "clear_pack_cache", None)
                if clear is not None:
                    clear()
        if failed is not None:
            raise failed

    def stats(self):
        c = self.counts
        per_request = self.shape.request_bytes(self.context_rows, self.layers)
        selected_bytes = c["miss_rows"] * self.shape.row_bytes
        stats = dict(c)
        if self.misses is not None:
            stats["miss_queue"] = dict(self.misses.counts, device=self.device.type, width=self.misses.queue.width)
        if self.mapped_pool is not None:
            stats.update(self.mapped_pool.stats())
        if self.retirement:
            stats["retirement"] = dict(self.retirement.stats(), cache_drain_ns=c["retire_cache_drain_ns"],
                                       placement_ns=c["retire_placement_ns"])
        if self.lifecycle:
            stats["lifecycle"] = self.lifecycle.stats()
            stats["release_pool_ns"] = c["release_pool_ns"] + self.lifecycle.counts["retire_worker_ns"]
        for key in ("owner_checked_pages", "owner_only_pages_at_admission", "consumer_replica_pages_after_read",
                    "post_read_checked_pages"):
            stats[key] = c[key] if self.owner_id else None
        transfer = self.transfer.stats() if self.transfer is not None else {}
        sdk = {}
        if self.store is not None:
            sdk = {k: n - self.sdk_start.get(k, 0) for k, n in self.store.profile_snapshot().items()}
        row_cache = getattr(self.transfer, "row_cache", None)
        if self.direct and self.cache is None and row_cache is None and c["issued_shards"] and (
            sdk.get("commits", 0) == 0 or sdk.get("materializations", 0)
            or transfer.get("read_rh2d_pages", 0) + transfer.get("read_tail_pages", 0) != c["issued_shards"]
            or transfer.get("read_selected_bytes", 0) != selected_bytes
        ):
            raise AssertionError("required RH2D needs profiled zero materializations and exact direct pages/bytes")
        if (self.cache is not None or row_cache is not None) and self.direct:
            hits = transfer.get("read_host_cache_pages", 0)
            if (hits + transfer.get("read_rh2d_pages", 0) + transfer.get("read_tail_pages", 0) != c["issued_shards"]
                    or transfer.get("read_selected_bytes", 0) != selected_bytes
                    or transfer.get("read_rh2d_fallback_pages", 0)):
                raise AssertionError("cache hits and direct cold reads do not account for delivered work")
        phases = {name: {**counts, "miss_batch_samples": len(self.phase_latencies[name]),
                         "miss_batch_onload_ns": _quantiles(self.phase_latencies[name])}
                  for name, counts in self.phase_counts.items()}
        scratch = (self.shape.row_bytes + 8) * self.hot_rows * self.peak_count if (
            self.local_pinned and self.local_copy == "packed"
        ) else 0
        if self.gpu_targets is not None:
            stats["gpu_target"] = self.gpu_targets.report.copy()
        return {
            **stats, "row_cache": row_cache.stats() if row_cache is not None else None,
            "host_cache": self.cache.stats() if self.cache is not None else None, "cache_phases": phases,
            "publish_workers": self.publish_workers, "publish_layers": self.publish_layers, "close_batch_size": self.close_batch_size,
            "local_copy": self.local_copy if self.local_pinned else None,
            "batch_layer_onload_ns": {kind: {"samples": len(samples), "quantiles": _quantiles(samples)}
                                      for kind, samples in self.onload_samples.items()},
            "peak_pinned_pack_scratch_bytes": scratch, "peak_device_pack_scratch_bytes": scratch,
            "miss_rows": c["miss_rows"], "issued_shards": c["issued_shards"],
            "hot_hit_unique_rows": c["unique_selected_rows"] - c["miss_rows"],
            "duplicate_selections": c["topk_rows"] - c["unique_selected_rows"],
            "selected_onload_bytes": selected_bytes, "attention_input_bytes": c["topk_rows"] * self.shape.row_bytes,
            "context_kv_bytes_per_request": per_request, "max_live_requests": self.peak_count,
            "peak_local_source_bytes": per_request * self.peak_count if self.store is None else 0,
            "peak_pool_source_bytes": per_request * self.peak_count if self.store is not None else 0,
            "live_local_source_bytes": per_request * len(self.requests) if self.store is None else 0,
            "peak_hot_slot_bytes": (self.gpu_targets.size if self.gpu_targets is not None else
                                    self.peak_count * self.hot_rows * self.layers * self.shape.row_bytes),
            "hot_shape_per_request": [self.layers, self.hot_rows, 2, self.shape.heads, self.shape.head_dim],
            "source_segments_by_object": [[[s.offset, s.stride, s.length] for s in src.segments] for src, _ in self.layouts],
            "page_bytes": self.shape.page_bytes, "max_object_bytes": self.shape.max_object_bytes,
            "local_backing": ("pinned" if self.local_pinned else "pageable") if self.store is None else None,
            "transfer": transfer, "sdk": sdk, "placement_unit": "object_shards",
            "verification_ns": c["verification_ns"], "placement_ns": c["placement_ns"],
            "sdk_peak_window_bytes": self.store.peak_window_bytes if self.store is not None else None,
            "sdk_current_window_bytes": self.store.window_used if self.store is not None else None,
        }
