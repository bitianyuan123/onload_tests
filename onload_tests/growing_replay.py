"""Incremental decode. Step t can select [0, prompt + t) and appends exactly one row per layer."""
import hashlib
import os
from array import array
from collections import Counter
from time import perf_counter_ns

import torch

from hisparse_onload import DrainError, write_blocks
from hisparse_onload.append_log import AppendWriter
from hisparse_onload.private_tail import PrivateTail
from hisparse_onload.write_pipeline import WritePipeline
from hisparse_onload.step_delta import DeltaOptions, StepWriter
from .replay_lifecycle import ReplayLifecycle
from .replay_workload import _quantiles
from .residency_counters import WRITE
from .resident_kv import DeviceHistory, LocalStoreHistory, NativePinnedHistory, TimedReplay


class Incremental:
    def __init__(self, *args, decode_steps, **kwargs):
        self.decode_steps = decode_steps
        super().__init__(*args, **kwargs)
        self.writes = WritePipeline()
        self.delta = None
        options = DeltaOptions.from_env() if self.store is not None else None
        self.appending = bool(os.getenv("HISPARSE_APPEND_MODE"))
        if self.appending and options is None:
            raise ValueError("append mode requires explicit full-layer deltas")
        if options is not None:
            if self.writes.seals.depth or self.writes.depth or self.transfer.tail_pool or self.hint != "none":
                raise ValueError("step deltas require a dedicated step writer, no tails or speculative hints")
            args = dict(layers=self.layers, parts=len(self.layouts), row_bytes=self.shape.row_bytes,
                        hot_rows=self.hot_rows, device=self.device, verify=self.verify)
            self.delta = (AppendWriter(self.transfer, options, steps=self.decode_steps, **args) if self.appending
                          else StepWriter(self.transfer, options, **args))
            if self.lifecycle is None:
                self.lifecycle = ReplayLifecycle(self.store, self.shape, self.context_rows, self.layers, 0, 0)
        self.fence_seals = os.getenv("HISPARSE_REPLAY_SEAL_FENCE") == "1"
        self.write_times = array("Q")
        self.write_groups = {"boundary": array("Q"), "partial": array("Q")}
        self.history_sdk = Counter()
        self.final_bytes = self.shape.request_bytes(self.max_rows, self.layers)
        if self.lifecycle:
            self.lifecycle.request_bytes = self.final_bytes
            self.lifecycle.pages = (self.max_rows + self.shape.page_rows - 1) // self.shape.page_rows
        if self.direct and self.context_rows % self.shape.page_rows:
            raise ValueError("required incremental replay needs a page-aligned prompt to avoid a staged CoW read")

    def _write_history(self, state, request_id):
        snapshot = getattr(getattr(state.scope, "store", None), "scope_write_snapshot", None)
        if snapshot is None and self.store and not (self.lifecycle and self.lifecycle.writer or self.writes.seals.depth):
            snapshot = self.store.profile_snapshot
        if snapshot:
            before = snapshot()
        super()._write_history(state, request_id)
        if snapshot:
            after = snapshot()
            for name in ("write_metadata_ns", "write_owner_ns", "write_checksum_ns", *WRITE):
                if name in after:
                    self.history_sdk[name] += after[name] - before.get(name, 0)

    def _history_objects(self, rid, layer, page):
        return self._expected_page(rid, layer, page, self.context_rows - page * self.shape.page_rows)

    def _expected_page(self, rid, layer, page, valid):
        objects = self.shape.objects(rid, layer, page)
        if self.shape.layout == "padded" and page >= self.initial_pages:
            objects[0].view(self.shape.page_rows, -1)[:, self.shape.row_bytes:].zero_()
        if valid < self.shape.page_rows:
            for raw, (layout, _) in zip(objects, self.layouts, strict=True):
                for seg in layout.segments:
                    raw.as_strided((layout.page_rows, seg.length), (seg.stride, 1), seg.offset)[valid:].zero_()
        return objects

    @torch.inference_mode()
    def admit(self, request_id):
        start = perf_counter_ns()
        values = torch.stack([self.shape.values(request_id, layer, range(self.context_rows, self.max_rows))
                              for layer in range(self.layers)]).to(self.device)
        self.counts["decode_source_prepare_ns"] += perf_counter_ns() - start
        super().admit(request_id)
        state = self.requests[request_id]
        state.decode_values = values
        state.unsealed = Counter()
        if state.scope:
            state.writer = self.transfer.for_store(state.scope.store)
            if self.delta is not None:
                try:
                    if self.appending and (not self.join_gpu_read or self.transfer.row_cache is not None):
                        raise ValueError("append requires joined targets without row caching")
                    state.journal = self.delta.journal(state.writer)
                except BaseException:
                    super().release(request_id)
                    raise

    def _local_append(self, layer, selections):
        shape = self.shape
        stream = torch.cuda.current_stream(self.device) if self.device.type == "cuda" else None
        try:
            for selection in selections:
                rid, step = selection.request_id, selection.step
                pos = self.context_rows + step
                page, offset = divmod(pos, shape.page_rows)
                state = self.requests[rid]
                src = state.decode_values[layer, step]
                if isinstance(self, DeviceHistory):
                    self._history_view(layer, selection)[page, offset].copy_(src)
                elif isinstance(self, NativePinnedHistory):
                    target = self.host[layer, self.slots[rid] * self.padded_rows + pos]
                    target.copy_(src.view(torch.uint8).reshape(-1), non_blocking=True)
                else:
                    for i, (layout, linear) in enumerate(self.layouts):
                        key = layer, page, i
                        if key not in state.pages:
                            state.pages[key] = torch.zeros(layout.page_bytes, dtype=torch.uint8,
                                                           pin_memory=self.local_pinned)
                        write_blocks(src, state.pages[key], linear, layout, [(0, offset)], stream=stream).wait()
        finally:
            if stream is not None:
                self._sync(stream, selections)

    def _delta_append(self, layer, selections, detail):
        start = perf_counter_ns()
        rows = []
        for s in selections:
            state = self.requests[s.request_id]
            rows.append((state.journal, s.step, state.decode_values[layer, s.step]))
        objects = self.delta.append(layer, rows, detail=detail)
        size = len(rows) * self.shape.row_bytes
        if objects:
            self.counts["decode_commits"] += objects
            self.counts["decode_committed_bytes"] += self.layers * size
            if self.verify:
                for journal, step, _ in rows:
                    if journal.committed != step + 1:
                        raise AssertionError("unconfirmed delta watermark")
        if self.transfer.profile:
            self.transfer._record("write", start, size, size, "append" if self.appending else "delta", {}, pages=objects)

    def _pool_append(self, layer, selections):
        changes = []

        def entries():
            for selection in selections:
                rid, step = selection.request_id, selection.step
                state = self.requests[rid]
                page, row = divmod(self.context_rows + step, self.shape.page_rows)
                final = row + 1 == self.shape.page_rows
                options = {} if final or not self.transfer.tail_pool else dict(
                    tail_valid=(2 << row) - 1, tail_exclusive=True)
                for i, (layout, linear) in enumerate(self.layouts):
                    key = layer, page, i
                    old = state.pages.get(key)
                    if bool(row) != (old is not None):
                        raise RuntimeError("decode page continuity lost")
                    if self.direct and old is not None and not isinstance(old, PrivateTail):
                        raise RuntimeError("required cannot read a committed base through staged CoW")
                    args = (f"d/{layer}/{step}/{i}", state.decode_values[layer, step], linear, layout,
                            [(0, row)], layout.page_bytes)
                    if final:
                        options = (dict(tail_valid=(2 << row) - 1, tail_exclusive=True, defer_seal=True)
                                   if self.writes.seals.accepts(old) else {})
                    changes.append((state, key, old, final, args[0]))
                    yield len(changes) - 1, state.writer, args, dict(base_ref=old, **options)

        start = perf_counter_ns()
        refs = self.writes.write_entries(self.transfer, entries(), self.shape.max_object_bytes)
        end = perf_counter_ns()
        self.counts["decode_write_receipts_ns"] += end - start
        for k, (state, key, old, final, op_id) in enumerate(changes):
            ref = refs[k]
            if isinstance(ref, PrivateTail):
                self.counts["decode_tail_updates"] += int(not final)
                state.unsealed[key] += self.shape.row_bytes // len(self.layouts)
            else:
                state.unsealed.pop(key, None)
                if self.direct and not final:
                    raise BufferError("required needs space for every incomplete decode page")
                self.counts["decode_commits"] += 1
                self.counts["decode_committed_bytes"] += ref.size
            state.pages[key] = ref
            if final and isinstance(ref, PrivateTail):
                def install(receipt, state=state, key=key, ref=ref):
                    if state.pages[key] is not ref:
                        raise RuntimeError("decode changed before seal")
                    if self.verify and receipt.digest != hashlib.sha256(ref.data).hexdigest():
                        raise AssertionError("asynchronous seal digest mismatch")
                    state.pages[key] = receipt
                    state.unsealed.pop(key, None)
                    self.counts["decode_commits"] += 1
                    self.counts["decode_committed_bytes"] += receipt.size

                step_key = None
                if self.writes.seals.trace_limit:
                    selection = selections[k // len(self.layouts)]
                    step_key = (selection.request_id, selection.step, layer, key[2])
                self.writes.seals.submit(ref, op_id, install, step_key=step_key)
            if old is not None and not isinstance(old, PrivateTail):
                state.sampled.pop(old.key, None)
                self._retire_ref(state, old)
                self.counts["decode_superseded_objects"] += 1
        self.counts["decode_replace_discard_ns"] += perf_counter_ns() - end
        if self.fence_seals and any(final for _, _, _, final, _ in changes):
            start = perf_counter_ns()
            self.writes.seals.drain()
            self.counts["seal_fence_ns"] += perf_counter_ns() - start

    def _verify_appends(self, layer, selections):
        shape = self.shape
        for selection in selections:
            rid, step = selection.request_id, selection.step
            page, offset = divmod(self.context_rows + step, shape.page_rows)
            valid = offset + 1
            if valid < shape.page_rows and step + 1 < self.decode_steps:
                continue
            state = self.requests[rid]
            first = page * shape.page_rows
            if isinstance(self, (DeviceHistory, NativePinnedHistory)):
                if isinstance(self, DeviceHistory):
                    actual = self._history_view(layer, selection)[page, :valid].cpu()
                else:
                    start = self.slots[rid] * self.padded_rows + first
                    actual = self.host[layer, start:start + valid]
                expected = shape.values(rid, layer, range(first, first + valid))
                if not torch.equal(actual.view(torch.uint8).reshape(-1), expected.view(torch.uint8).reshape(-1)):
                    raise AssertionError("decode resident page mismatch")
            else:
                for i, raw in enumerate(self._expected_page(rid, layer, page, valid)):
                    ref = state.pages[layer, page, i]
                    if isinstance(ref, PrivateTail):
                        match = ref.mask == (1 << valid) - 1 and ref.data == raw.numpy().tobytes()
                    elif self.store is not None:
                        match = ref.size == raw.numel() and ref.digest == hashlib.sha256(raw.numpy()).hexdigest()
                    else:
                        match = torch.equal(ref, raw)
                    if not match:
                        raise AssertionError("decode page or commit digest mismatch")
            self.counts["verified_decode_rows"] += valid - max(0, self.context_rows - first)

    @torch.inference_mode()
    def layer_with_diagnostics(self, layer_id, selections, detail):
        poll_ns = 0
        if self.writes.seals.depth:
            if detail is not None:
                detail["phase"] = "writeback"
                prior = self._transfer_counters() if self.store else Counter()
            poll_start = perf_counter_ns()
            self.writes.seals.poll()
            poll_ns = perf_counter_ns() - poll_start
            self.counts["seal_poll_ns"] += poll_ns
            if detail is not None:
                detail["seal_poll_ns"] = poll_ns
                if self.store:
                    polled = self._transfer_counters() - prior
        super().layer_with_diagnostics(layer_id, selections, detail)
        if detail is not None:
            detail["phase"] = "writeback"
            before = self._transfer_counters() if self.store else Counter()
        start = perf_counter_ns()
        try:
            if self.delta is not None:
                previous = self.delta.counts.copy() if detail is not None else None
                self._delta_append(layer_id, selections, detail)
                if detail is not None:
                    detail["append_delta" if self.appending else "step_delta"] = dict(self.delta.counts - previous)
                    detail["delta_interval_ns"] = [start, perf_counter_ns()]
            elif self.store is None:
                self._local_append(layer_id, selections)
            else:
                self._pool_append(layer_id, selections)
        except DrainError:
            for selection in selections:
                self.requests[selection.request_id].quarantined = True
            raise
        elapsed = perf_counter_ns() - start + poll_ns
        self.counts.update(decode_writeback_ns=elapsed, decode_written_rows=len(selections),
                           decode_written_bytes=len(selections) * self.shape.row_bytes)
        if self.verify:
            check = perf_counter_ns()
            if self.delta is not None:
                if layer_id + 1 == self.layers:
                    for selection in selections:
                        rid, step = selection.request_id, selection.step
                        rows = (memoryview(self.shape.values(rid, layer, [self.context_rows + step])
                                           .view(torch.uint8).numpy()).cast("B") for layer in range(self.layers))
                        self.requests[rid].journal.verify(step, rows)
                    self.counts["verified_decode_rows"] += len(selections) * self.layers
            else:
                self._verify_appends(layer_id, selections)
            cost = perf_counter_ns() - check
            self.counts["verification_ns"] += cost
            if detail is not None:
                detail["verification_ns"] += cost
        boundary = any((self.context_rows + s.step + 1) % self.shape.page_rows == 0 for s in selections)
        if all(s.step >= self.warmup_steps for s in selections):
            self.times["layer_ns"][-1] += elapsed
            self.write_times.append(elapsed)
            self.write_groups["boundary" if boundary else "partial"].append(elapsed)
        if detail is not None:
            detail["writeback_ns"] = elapsed
            if self.store:
                deltas = Counter(detail.get("transfer_deltas", {}))
                if self.writes.seals.depth:
                    deltas.update(polled)
                deltas.update(self._transfer_counters() - before)
                detail["transfer_deltas"] = dict(deltas)

    def release(self, request_id):
        state = self.requests[request_id]
        try:
            if self.delta is not None:
                self.delta.cancel()
                if self.appending and state.journal is not None:
                    state.journal.retire()
            if self.writes.seals.depth and state.scope:
                start = perf_counter_ns()
                self.writes.seals.drain(transfer=state.writer)
                self.counts["seal_release_ns"] += perf_counter_ns() - start
        except DrainError:
            state.quarantined = True
            raise
        finally:
            if state.journal is not None and state.journal.quarantined:
                state.quarantined = True
            super().release(request_id)
        self.counts["decode_unsealed_bytes"] += sum(state.unsealed.values())
        self.counts["decode_unsealed_shards"] += len(state.unsealed)

    def close(self):
        try:
            if self.delta is not None:
                self.delta.close()
            self.writes.close()
        finally:
            super().close()

    def stats(self):
        data = super().stats()
        if self.appending:
            data["append"] = self.delta.stats()
        elif self.delta is not None:
            data["step_delta"] = dict(self.delta.counts, layers=self.delta.width, depth=self.delta.options.depth,
                                      workers=self.delta.options.workers, nx_workers=self.delta.options.nx_workers, bound=self.delta.options.bound,
                                      prepare_step=self.delta.options.prepare_step)
        data["residency_timings"]["writeback_ns"] = _quantiles(self.write_times)
        for name, values in self.write_groups.items():
            data["residency_timings"][f"writeback_{name}_samples"] = len(values)
            if values:
                data["residency_timings"][f"writeback_{name}_ns"] = _quantiles(values)
        data["decode_source_peak_bytes"] = self.peak_count * self.decode_steps * self.layers * self.shape.row_bytes
        data["final_kv_bytes_per_request"] = self.final_bytes
        if self.store is not None:
            if self.writes.seals.trace_limit:
                data["seal_group_trace"] = self.writes.seals.trace
            for key in ("write_metadata_ns", "write_owner_ns", "write_checksum_ns", *WRITE):
                if key not in data["sdk"]:
                    continue
                history = self.history_sdk[key]
                if history > data["sdk"][key]:
                    raise RuntimeError("scope write measurements exceed total")
                data["history_" + key] = history
                data["decode_" + key] = data["sdk"][key] - history
            if data["transfer"].get("tail_used_bytes"):
                raise RuntimeError("private tails not retired")
            data["peak_pool_source_bytes"] = self.final_bytes * self.peak_count
        elif isinstance(self, DeviceHistory):
            data["peak_device_history_bytes"] = self.final_bytes * self.peak_count if self.device.type == "cuda" else 0
        else:
            data["peak_local_source_bytes"] = self.final_bytes * self.peak_count
        return data


class GrowingHistory(Incremental, TimedReplay):
    pass


class GrowingDevice(Incremental, DeviceHistory):
    pass


class GrowingPinned(Incremental, NativePinnedHistory):
    pass


class GrowingLocalStore(Incremental, LocalStoreHistory):
    pass


def growing_backend(base):
    return {DeviceHistory: GrowingDevice, NativePinnedHistory: GrowingPinned,
            LocalStoreHistory: GrowingLocalStore}.get(base, GrowingHistory)
