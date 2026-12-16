"""Full-device history and vLLM's pinned-source kernel under the common replay schedule."""
from array import array
from collections import defaultdict
import os
from time import perf_counter_ns

import numpy as np
import torch

from hisparse_onload.ops import DrainError, _quarantined

from .replay_kv import DTYPES, ReplayKV, _Request
from .replay_workload import _quantiles


class TimedReplay(ReplayKV):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.times = defaultdict(lambda: array("Q"))
        self.shadow_misses = 0

    def record_layer(self, selections, onload_ns, attention_ns, layer_ns):
        if all(s.step >= self.warmup_steps for s in selections):
            self.times["onload_ns"].append(onload_ns)
            self.times["attention_ns"].append(attention_ns)
            self.times["layer_ns"].append(layer_ns)
            self.shadow_misses += sum(len(s.misses) for s in selections)

    def stats(self):
        result = super().stats()
        result["residency_timings"] = dict(samples=len(self.times["layer_ns"]),
                                          shadow_miss_rows=self.shadow_misses,
                                          **{name: _quantiles(values) for name, values in self.times.items()})
        return result


class DeviceHistory(TimedReplay):
    """Retain the actual source layout on-device. There is no hot-slot copy."""
    device_history = True

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._index_planes = 1 if self.shape.layout in ("linear", "padded") else 2
        self._upload_budget = int(os.getenv("HISPARSE_REPLAY_HBM_UPLOAD_BYTES", "0"))
        if self._upload_budget and self._upload_budget < self.shape.page_bytes:
            raise ValueError("HISPARSE_REPLAY_HBM_UPLOAD_BYTES must be zero or fit one complete page")
        self._upload = None

    def _upload_chunk(self, target, source):
        if self.device.type == "cuda":
            stream = torch.cuda.current_stream(self.device)
            try:
                target.copy_(source, non_blocking=True)
            finally:
                try:
                    stream.synchronize()
                except BaseException as error:
                    _quarantined.append((target, source))
                    self._upload = None
                    raise DrainError("HBM upload completion is unknown") from error
        else:
            target.copy_(source)
        self.counts["hbm_upload_calls"] += 1
        self.counts["hbm_upload_bytes"] += source.nbytes

    @torch.inference_mode()
    def admit(self, request_id):
        if self.store is not None or request_id in self.requests:
            raise ValueError("full-device history needs one independent allocation per request")
        shape = self.shape
        pages = (self.max_rows + shape.page_rows - 1) // shape.page_rows
        history = torch.empty((self.layers, pages, len(self.layouts), shape.max_object_bytes),
                              dtype=torch.uint8, device=self.device)
        if self._upload_budget and self._upload is None:
            count = min(self.layers * pages, self._upload_budget // shape.page_bytes)
            self._upload = torch.empty((count, *history.shape[2:]), dtype=torch.uint8, device="cpu",
                                       pin_memory=self.device.type == "cuda")
            self.counts["hbm_upload_scratch_bytes"] = self._upload.nbytes
        flat = history.flatten(0, 1)
        first = 0
        for layer in range(self.layers):
            for page in range(self.initial_pages):
                start = perf_counter_ns()
                raw = self._history_objects(request_id, layer, page)
                self.counts["build_payload_ns"] += perf_counter_ns() - start
                start = perf_counter_ns()
                pos = layer * pages + page
                if pages > self.initial_pages and page == 0:
                    first = pos
                if self._upload is None:
                    for i, data in enumerate(raw):
                        flat[pos, i].copy_(data)
                    self.counts["hbm_upload_calls"] += len(raw)
                    self.counts["hbm_upload_bytes"] += shape.page_bytes
                else:
                    for i, data in enumerate(raw):
                        self._upload[pos - first, i].copy_(data)
                    if (pos + 1 == len(flat) or pos + 1 - first == len(self._upload)
                            or (pages > self.initial_pages and page + 1 == self.initial_pages)):
                        self._upload_chunk(flat[first:pos + 1], self._upload[:pos + 1 - first])
                        first = pos + 1
                self.counts["publish_ns"] += perf_counter_ns() - start
        if self.device.type == "cuda" and self._upload is None:
            torch.cuda.current_stream(self.device).synchronize()
        self.requests[request_id] = _Request(None, history)
        self.peak_count = max(self.peak_count, len(self.requests))

    def close(self):
        self._upload = None
        super().close()

    def _history_view(self, layer, selection):
        s = self.shape
        buf = self.requests[selection.request_id].hot[layer].view(DTYPES[s.dtype])
        n, h, d = s.page_rows, s.heads, s.head_dim
        if s.layout == "head-major":
            return buf.view(-1, 2, h, n, d).permute(0, 3, 1, 2, 4)
        if s.layout in ("plane-major", "split-kv"):
            return buf.view(-1, 2, n, h, d).transpose(1, 2)
        return buf.view(buf.size(0), n, -1)[:, :, :2*h*d].view(-1, n, 2, h, d)

    def select_rows(self, layer, selection):
        view = self._history_view(layer, selection)
        n = self.shape.page_rows
        rows = torch.tensor(selection.rows, dtype=torch.long, device=self.device)
        return view[rows // n, rows % n]

    def _pack_indices(self, plan, selections):
        for i, selection in enumerate(selections):
            plan[0, i] = selection.rows
        if self._index_planes == 2:
            np.divmod(plan[0], self.shape.page_rows, out=(plan[0], plan[1]))

    def _select_indexed(self, layer, selections, indices, out):
        for i, selection in enumerate(selections):
            view = self._history_view(layer, selection)
            if self._index_planes == 1:
                torch.index_select(view.view(-1, *view.shape[2:]), 0, indices[0, i], out=out[i])
            else:
                torch.ops.aten.index.Tensor_out(view, [indices[0, i], indices[1, i]], out=out[i])
        return len(selections)

    def stats(self):
        result = super().stats()
        result.update(local_backing="hbm" if self.device.type == "cuda" else "cpu-reference",
                      peak_device_history_bytes=result["peak_local_source_bytes"] if self.device.type == "cuda" else 0,
                      peak_hot_slot_bytes=0, peak_local_source_bytes=0, hot_shape_per_request=None)
        return result


class NativePinnedHistory(TimedReplay):
    """vLLM's registered host pool and one compact-gather launch per batch layer with misses."""

    def __init__(self, *args, max_active, **kwargs):
        super().__init__(*args, **kwargs)
        shape = self.shape
        self.pages = (self.max_rows + shape.page_rows - 1) // shape.page_rows
        self.padded_rows = self.pages * shape.page_rows
        if (self.store is not None or shape.layout != "linear" or shape.row_bytes % 16
                or max_active < 1 or max_active * self.padded_rows >= 2**31 or self.hot_rows > self.context_rows):
            raise ValueError("vLLM native pinned gather requires aligned linear rows and int32 physical indices")
        self._load_native()
        self.capacity = max_active
        self.free_slots = list(reversed(range(max_active)))
        self.slots = {}
        self.registered = None
        self.unsafe = False
        self.closed = False

    def _load_native(self):
        if not self.local_pinned or self.device.type != "cuda":
            raise ValueError("vLLM native pinned gather requires CUDA and pinned host memory")
        try:
            try:
                import vllm._C  # noqa: F401
            except ModuleNotFoundError as error:
                if error.name != "vllm._C":
                    raise
                import vllm._C_stable_libtorch  # noqa: F401
            from vllm.v1.hisparse import runtime

            backend = runtime.get_hisparse_backend()
            backend.check_available()
            self.check_memory = runtime.check_hisparse_host_memory
            self.allocate = runtime.allocate_pinned_host_pool
            self.unpin = backend.unpin_tensor
            self.gather_compact = torch.ops._C_cache_ops.hisparse_gather_compact
        except (ImportError, AttributeError, OSError, RuntimeError) as exc:
            raise RuntimeError("vLLM native pinned arm needs its HiSparse runtime and compiled CUDA kernels") from exc

    def _allocate_pool(self):
        start = perf_counter_ns()
        shape = self.shape
        size = self.capacity * self.layers * self.padded_rows * shape.row_bytes
        self.check_memory(size)
        self.hot = torch.empty((self.layers, self.capacity, self.hot_rows, 2, shape.heads, shape.head_dim),
                               dtype=DTYPES[shape.dtype], device=self.device)
        self.hot_bytes = self.hot.view(torch.uint8).view(self.layers, self.capacity, self.hot_rows, shape.row_bytes)
        self.plan = torch.zeros(self.capacity * (2 * self.hot_rows + 1), dtype=torch.int32,
                                device="cpu", pin_memory=self.device.type == "cuda")
        self.plan_array = self.plan.numpy()
        self.plan_device = torch.empty_like(self.plan, device=self.device)
        backing, self.registered = self.allocate(size)
        self.host = backing.view(torch.uint8).view(self.layers, self.capacity * self.padded_rows, shape.row_bytes)
        self.counts.update(native_pinned_pool_bytes=size, native_pinned_registered_bytes=self.registered.nbytes,
                           native_pinned_backing_bytes=self.registered.untyped_storage().nbytes(),
                           native_pinned_plan_scratch_bytes=self.plan.nbytes,
                           native_pinned_allocate_ns=perf_counter_ns() - start)

    @torch.inference_mode()
    def admit(self, request_id):
        if self.closed or self.unsafe or request_id in self.slots or not self.free_slots:
            raise ValueError("vLLM pinned pool unavailable, duplicate request or no free slot")
        if self.registered is None:
            self._allocate_pool()
        slot = self.free_slots[-1]
        source = self.host.view(self.layers, self.capacity, self.pages, -1)[:, slot]
        for layer in range(self.layers):
            for page in range(self.initial_pages):
                start = perf_counter_ns()
                raw, = self._history_objects(request_id, layer, page)
                self.counts["build_payload_ns"] += perf_counter_ns() - start
                start = perf_counter_ns()
                source[layer, page].copy_(raw)
                self.counts["publish_ns"] += perf_counter_ns() - start
        self.requests[request_id] = _Request(None, self.hot[:, slot])
        self.slots[request_id] = self.free_slots.pop()
        self.peak_count = max(self.peak_count, len(self.requests))

    def _fill_batch(self, layer, selections, stream):
        start = perf_counter_ns() if self.measure_cpu else 0
        width = max(len(s.misses) for s in selections)
        if not width:
            return 0
        batch = len(selections)
        size = batch * (2 * width + 1)
        plan = self.plan_array[:size]
        rows, slots = plan[batch:].reshape(2, batch, width)
        pages = 0
        for i, s in enumerate(selections):
            count = len(s.misses)
            plan[i] = count
            if count:
                slot = self.slots[s.request_id]
                src, dst = zip(*s.misses)
                available = min(self.context_rows + s.step, self.max_rows)
                if min(src) < 0 or max(src) >= available or min(dst) < 0 or max(dst) >= self.hot_rows:
                    raise IndexError("native gather indices exceed the request slot")
                rows[i, :count] = src
                slots[i, :count] = dst
                if slot:
                    rows[i, :count] += slot * self.padded_rows
                    slots[i, :count] += slot * self.hot_rows
                pages += len({row // self.shape.page_rows for row in src})
        planned = perf_counter_ns() if self.measure_cpu else 0
        try:
            device = self.plan_device[:size]
            device.copy_(self.plan[:size], non_blocking=True)
            indices = device[batch:].view(2, batch, width)
            self.gather_compact(self.host[layer], self.hot_bytes[layer], indices[0], indices[1], device[:batch])
            issued = perf_counter_ns() if self.measure_cpu else 0
            self.counts["native_pinned_kernel_calls"] += 1
            self.counts["native_pinned_plan_bytes"] += device.nbytes
        finally:
            if stream is not None:
                self._sync(stream, selections)
        if self.measure_cpu:
            self.counts.update(native_pinned_plan_ns=planned - start, native_pinned_submit_ns=issued - planned,
                               native_pinned_drain_ns=perf_counter_ns() - issued)
        return pages

    def _pack_indices(self, plan, selections):
        for i, selection in enumerate(selections):
            if min(selection.slots) < 0 or max(selection.slots) >= self.hot_rows:
                raise IndexError("attention indices exceed the request slot")
            plan[0, i] = selection.slots
            plan[0, i] += self.slots[selection.request_id] * self.hot_rows

    def _select_indexed(self, layer, selections, indices, out):
        torch.index_select(self.hot[layer].flatten(0, 1), 0, indices.reshape(-1), out=out.flatten(0, 1))
        return 1

    def release(self, request_id):
        self._flush_pending()
        state = self.requests[request_id]
        slot = self.slots.pop(request_id)
        if state.quarantined:
            self.unsafe = True
        else:
            self.free_slots.append(slot)
        super().release(request_id)

    def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            super().close()
        finally:
            if self.registered is None:
                self.hot = self.hot_bytes = self.plan = self.plan_device = self.plan_array = None
            else:
                start = perf_counter_ns()
                try:
                    if not self.unsafe:
                        if self.device.type == "cuda":
                            torch.cuda.synchronize(self.device)
                        self.unpin(self.registered)
                        self.counts["native_pinned_unregisters"] += 1
                except BaseException:
                    self.unsafe = True
                    raise
                finally:
                    if self.unsafe:
                        _quarantined.append((self.registered, self.hot, self.plan, self.plan_device))
                    self.registered = self.host = self.hot = self.hot_bytes = None
                    self.plan = self.plan_device = self.plan_array = None
                    self.counts["native_pinned_unpin_ns"] += perf_counter_ns() - start

    def stats(self):
        stats = super().stats()
        stats.update(local_copy="vllm", native_pinned_kernel="hisparse_gather_compact",
                     native_pinned_allocator="allocate_pinned_host_pool", native_pinned_pool_slots=self.capacity,
                     native_pinned_kernel_calls=self.counts["native_pinned_kernel_calls"],
                     native_pinned_plan_bytes=self.counts["native_pinned_plan_bytes"],
                     native_pinned_unregisters=self.counts["native_pinned_unregisters"])
        return stats


class LocalStoreHistory(TimedReplay):
    local_owner = True
