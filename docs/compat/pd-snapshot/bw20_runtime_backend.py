"""One real vLLM sparse MLA index group. The workload supplies logical top-k only."""

from contextlib import contextmanager
from dataclasses import dataclass
import os
from time import perf_counter_ns, process_time_ns, thread_time_ns

import numpy as np


def history(request, start, count, row_bytes=656):
    """An invertible 32-bit row tag per request/position, mixed with every word."""
    if not (
        0 <= request < 512
        and 0 <= start <= start + count <= 1 << 22
        and row_bytes > 0
        and row_bytes % 16 == 0
    ):
        raise ValueError("invalid runtime KV coordinates")
    tags = np.arange(start, start + count, dtype=np.uint32) | np.uint32(request << 22)
    pattern = np.arange(row_bytes // 4, dtype=np.uint32) * np.uint32(2654435761)
    return ((tags[:, None] * 1664525 + 1013904223) ^ pattern).view(np.uint8)


def _shape(mode, batch, context, topk, hot_rows, steps, row_bytes, page_rows, verify_rows):
    if (
        mode not in ("hbm", "pinned", "local", "remote", "mixed")
        or not 0 < batch <= 512
        or not 0 < steps
        or page_rows != 64
        or not 0 < topk <= hot_rows <= min(32768, context)
        or context % page_rows
        or hot_rows % page_rows
        or row_bytes <= 0
        or row_bytes % 16
        or context + steps > 1 << 22
        or not 0 <= verify_rows <= topk
    ):
        raise ValueError("invalid aligned vLLM row, batch, history, step or top-k shape")
    stride = (context + steps + page_rows - 1) // page_rows
    if (1 + batch * stride) * page_rows >= 1 << 31:
        raise ValueError("vLLM row index exceeds int32")
    return stride


def _indices(topk, batch, width, newest):
    raw = np.asarray(topk)
    if (
        raw.shape != (batch, width)
        or raw.dtype.kind not in "iu"
        or raw.min() < 0
        or raw.max() > newest
        or not np.diff(np.sort(raw, axis=1), axis=1).all()
    ):
        raise ValueError("expected unique, visible logical top-k positions per request")
    return np.ascontiguousarray(raw, dtype=np.int32)


@dataclass(slots=True)
class _DecodeBatch:
    num_reqs: int
    num_actual_tokens: int
    num_decode_tokens: int
    req_id_per_token: object
    query_start_loc: object
    block_size: int
    max_query_len: int = 1


@contextmanager
def capacity_host_pool(size, allocator, info, checkpoint=None):
    if not size:
        yield None
        return
    import torch

    if checkpoint:
        checkpoint("before_allocate")
    begin = perf_counter_ns()
    if allocator == "vllm":
        from vllm.v1.hisparse.runtime import allocate_pinned_host_pool, release_pinned_state

        view, registered = allocate_pinned_host_pool(size)
    elif allocator == "torch":
        view = torch.empty(size, dtype=torch.uint8, device="cpu", pin_memory=True)
        registered = None
    else:
        raise ValueError("unknown pinned allocator")
    try:
        info["allocation"] = {
            "allocator": allocator,
            "bytes": view.nbytes,
            "registered_bytes": registered.nbytes if registered is not None else None,
            "allocate_ns": perf_counter_ns() - begin,
        }
        if checkpoint:
            checkpoint("after_allocate")
        yield view.view(torch.uint8), registered
    finally:
        if registered is not None:
            pinned = [registered]
            begin = perf_counter_ns()
            release_pinned_state(pinned)
            info["allocation"]["release_ns"] = perf_counter_ns() - begin
            if pinned:
                raise RuntimeError("registered host pool not released")


class _StageCPU:
    def __init__(self, cpu, process):
        self.cpu, self.process, self.values = cpu, process, {}

    def account(self, stage):
        cpu, process = thread_time_ns(), process_time_ns()
        self.values[stage + "_thread_cpu_ns"] = cpu - self.cpu
        self.values[stage + "_process_cpu_ns"] = process - self.process
        self.cpu, self.process = cpu, process


class Runtime:
    """Inject an admitted SourceLayer or use the unmodified pinned/HBM path."""

    def __init__(
        self,
        *,
        mode,
        batch,
        context,
        topk,
        hot_rows,
        steps,
        row_bytes=656,
        page_rows=64,
        device="cuda:0",
        source=None,
        rank_start=0,
        host_pool=None,
        verify_rows=0,
    ):
        stride = _shape(mode, batch, context, topk, hot_rows, steps, row_bytes, page_rows, verify_rows)
        if not 0 <= rank_start <= 512 - batch:
            raise ValueError("request tag overflow")
        self.rank_start = rank_start
        self.step_trace = [] if os.getenv("BW23_WINDOW_DIR") else None
        num_pages = 1 + batch * stride
        if (source is None) != (mode in ("pinned", "hbm")):
            raise ValueError("DS placement requires exactly one admitted HiSparse source")
        if source is not None and (
            source.page_rows != page_rows or source.row_bytes != row_bytes or source.num_pages != num_pages
        ):
            raise ValueError("source and runtime page tables differ")

        import torch

        if not torch.cuda.is_available() or torch.device(device).type != "cuda":
            raise RuntimeError("BW20 Runtime requires CUDA and vLLM cache ops")
        torch.cuda.set_device(device)
        from vllm import _custom_ops  # noqa: F401
        from vllm.v1.attention.backends.mla.index_group import HiSparseMLAIndexGroup
        from vllm.v1.hisparse.runtime import (
            HiSparseCacheHandle,
            HiSparseRuntime,
            ResolvedHiSparseConfig,
        )

        self.index_clock = None
        self.detail = os.getenv("HISPARSE_BW23_PROFILE") == "1"
        self.diagnostic = int(os.getenv("HISPARSE_BW23_DIAGNOSTIC", "0"))
        self.mode, self.source = mode, source
        self.mirror_runs = None
        if source is not None and os.getenv("HISPARSE_MIRROR_PLAN") == "1":
            from vllm.v1.hisparse.mirror_plan import MirrorRuns
            self.mirror_runs = MirrorRuns
        self.batch, self.context, self.topk, self.page_rows = batch, context, topk, page_rows
        self.steps, self.step_index, self.verify_rows = steps, 0, verify_rows
        self.device, self.row_bytes, self.closed = device, row_bytes, False
        self.runtime = rt = HiSparseRuntime(
            ResolvedHiSparseConfig(top_k=topk, device_buffer_size=hot_rows, max_union_rows=topk),
            max_num_reqs=batch,
            row_width=row_bytes,
            kv_dtype=torch.uint8,
            device=device,
            max_swap_rows=batch,
        )
        self.handle = cache = HiSparseCacheHandle(rt)
        self.hot_blocks = hot_blocks = hot_rows // page_rows
        hbm = mode == "hbm"
        blocks = num_pages if hbm else 1 + batch * (hot_blocks + 1)
        slab = torch.empty(blocks * page_rows * row_bytes, dtype=torch.uint8, device=device)
        self.cache = slab.view(-1, row_bytes)
        rt.external_source = source
        host_pages = 1 if hbm else num_pages
        registered = None
        if host_pool is not None:
            if mode != "pinned":
                raise ValueError("a supplied host pool is only valid for pinned mode")
            backing, registered = host_pool
            host = backing.view(host_pages, page_rows, row_bytes)
        elif source is None:
            host = torch.empty(
                (host_pages, page_rows, row_bytes), dtype=torch.uint8, device="cpu", pin_memory=True
            )
        else:
            host = torch.empty((host_pages, page_rows, row_bytes), dtype=torch.uint8, device="meta")
        rt.bind_host_cache(host, registered_host_pool=registered)
        self.host = rt.host_cache
        self.host_base = (1 + np.arange(batch, dtype=np.int64) * stride) * page_rows
        table = torch.arange(1, num_pages, dtype=torch.int32, device=device).view(batch, stride)
        cache.host_block_table = table if not hbm else torch.zeros_like(table)
        self.device_table = table if hbm else torch.zeros_like(table)
        hot_table = (
            table[:, :hot_blocks].contiguous()
            if hbm
            else torch.arange(1, batch * hot_blocks + 1, dtype=torch.int32, device=device).view(
                batch, hot_blocks
            )
        )
        rt.bind_hot_cache(
            slab,
            block_table=hot_table,
            byte_offset=0,
            block_stride=page_rows * row_bytes,
            num_blocks=num_pages if hbm else 1 + batch * hot_blocks,
            block_size=page_rows,
        )
        self.tail_blocks = torch.arange(1 + batch * hot_blocks, blocks, device=device, dtype=torch.int32)
        self.tail_base = (
            np.arange(1 + batch * hot_blocks, blocks, dtype=np.int64) * page_rows
            if not hbm
            else self.host_base
        )
        self.slots = torch.empty(batch, dtype=torch.int64, device=device)
        self.slot_base = torch.from_numpy(self.tail_base).to(device)
        cache.bind_cache(
            slab,
            byte_offset=0,
            block_stride=page_rows * row_bytes,
            num_blocks=blocks,
            block_size=page_rows,
            block_table=self.device_table,
            slot_mapping=self.slots,
        )
        cache.all_context_pages_on_device = hbm
        rt.request_state_indices = torch.arange(batch, dtype=torch.int32, device=device)
        self.metadata = _DecodeBatch(
            batch,
            batch,
            batch,
            rt.request_state_indices,
            torch.arange(batch + 1, dtype=torch.int32, device=device),
            page_rows,
        )
        shared = rt.index_group.shared_topk
        self.logical = torch.empty((batch, topk), dtype=torch.int32, device=device)
        self.group = HiSparseMLAIndexGroup(
            logical_topk_indices=self.logical,
            physical_topk_indices=shared.physical_topk_indices,
            valid_topk_counts=shared.valid_topk_counts,
            side_stream=rt.index_group.copy_stream,
            logical_topk_ready=torch.Event(),
            physical_topk_ready=torch.Event(),
            has_indexer=False,
            num_layers=1,
            caches=[cache],
            hisparse_group=rt.index_group,
        )
        if source is None:
            target = self.cache if hbm else self.host
            for req, start in enumerate(self.host_base.tolist()):
                for pos in range(0, context, 8192):
                    n = min(8192, context - pos)
                    target[start + pos : start + pos + n].copy_(
                        torch.from_numpy(history(req + rank_start, pos, n, row_bytes))
                    )
        self.new_rows = torch.from_numpy(
            np.stack([history(req + rank_start, context, steps, row_bytes) for req in range(batch)], axis=1)
        ).to(device)
        self.columns = torch.arange(row_bytes // 4, dtype=torch.int32, device=device) * -1640531535
        if mode == "pinned":
            self.src = torch.empty(batch, dtype=torch.int64, device="cpu")
            self.dst = torch.empty_like(self.src)
            self.sizes = torch.full_like(self.src, row_bytes)
        self.events = [torch.cuda.Event(enable_timing=True) for _ in range(4)]
        for event in self.events:
            event.record()
        torch.cuda.synchronize(device)

    def _prepare(self, step):
        import torch

        logical = self.context + step
        page, offset = divmod(logical, self.page_rows)
        if self.mode != "hbm" and not offset:
            if step:
                self.device_table[:, page - 1].zero_()
            self.device_table[:, page].copy_(self.tail_blocks)
        self.group.prepare_for_batch(0, self.metadata)
        torch.add(self.slot_base, logical if self.mode == "hbm" else offset, out=self.slots)
        target, slots, n = self.handle.write_target(self.batch, self.batch)
        target.view(-1, self.row_bytes).index_copy_(0, slots, self.new_rows[step, :n])
        self.handle.finish_kv_update()

    def _mirror(self, step, stream):
        if self.mode == "hbm":
            return
        src = self.tail_base + step % self.page_rows
        dst = self.host_base + self.context + step
        if self.mode == "pinned":
            self.src.numpy()[:] = self.cache.data_ptr() + src * self.row_bytes
            self.dst.numpy()[:] = self.host.data_ptr() + dst * self.row_bytes
            self.runtime.backend.swap_blocks_batch(self.src, self.dst, self.sizes)
        else:
            rows = ((int(a), int(b), 1) for a, b in zip(src, dst, strict=True))
            runs = self.mirror_runs(rows) if self.mirror_runs is not None else rows
            self.source.mirror(self.handle.view.cache, runs, stream)

    def _verify(self, step, physical):
        import torch

        if self.verify_rows:
            # Rotate positions so the sampled oracle is not a fixed prefix.
            cols = (
                torch.arange(self.verify_rows, device=self.device) * self.topk // self.verify_rows + step
            ) % self.topk
            indices = physical.index_select(1, cols)
            logical = self.logical.index_select(1, cols)
        else:
            indices, logical = physical, self.logical
        actual = self.group.physical_kv_cache(0).view(-1, self.row_bytes)
        if not bool(((physical > 0) & (physical < len(actual))).all()):
            raise ValueError("invalid GPU attention slot")
        tags = (((self.metadata.req_id_per_token[:, None] + self.rank_start) << 22) | logical).view(-1)
        ok = torch.ones((), dtype=torch.bool, device=self.device)
        for rows, ids in zip(indices.flatten().split(16384), tags.split(16384), strict=True):
            data = actual.index_select(0, rows).view(torch.int32)
            expected = (ids * 1664525 + 1013904223)[:, None] ^ self.columns
            ok &= (data == expected).all()
        ok &= (actual.index_select(0, self.slots) == self.new_rows[step]).all()
        if not bool(ok):
            raise ValueError("attention KV byte mismatch")
        if self.mode == "pinned" and self.diagnostic != 2:
            idx = torch.from_numpy(self.host_base + self.context + step)
            if not torch.equal(self.host.index_select(0, idx), self.new_rows[step].cpu()):
                raise ValueError("pinned mirror byte mismatch")
        return tags.numel()

    def _profile(self):
        if self.source is None:
            return {}
        plan = self.source.guard.exporter.counters or {}
        values = {key: plan.get(key, 0) for key in ("plan_ns", "plan_wait_ns")}
        if self.index_clock is not None:
            values.update(self.index_clock.snapshot())
        if self.detail:
            values.update({k: v for k, v in plan.items() if k.startswith(("mirror_", "native_miss_"))})
        route = getattr(self.source, "counters", {})
        for name in ("route_ns", "native_route_batches", "local_submit_ns", "read_pack_allocate_ns",
                     "read_pack_reuse_hits", "read_pack_reuse_misses", "read_pack_cpu_ns"):
            values[name] = route.get(name, 0)
        if self.detail:
            values.update({k: v for k, v in route.items() if k.startswith(("local_", "shm_", "cache_", "remote_"))})
        local = getattr(self.source, "local", None)
        other = local if local is not None and self.source.public is not local.public else None
        for layer in (self.source, other):
            if layer is not None:
                counters = layer.public.stats()
                if self.detail:
                    for k, v in counters.items():
                        if k != "write_tail_batch_rows" and k.startswith(("seal_", "write_tail_", "write_stage_", "read_ds_map_run_", "read_row_prefetch_",
                                "read_stage_", "read_row_small_", "read_row_single_", "read_row_early_", "read_row_gpu_", "read_ds_map_direct_",
                                "read_ds_map_fallback_", "read_row_decline_")):
                            values[k] = values.get(k, 0) + v
                    store = layer.public.store
                    scope = "far_" if store.native_read_mode != "off" else "here_"
                    for k, v in store.profile_snapshot().items():
                        if k.startswith(("write_", "seal_native_", "read_index_")):
                            values[scope + k] = v
                    for k, v in store.native_read_stats().items():
                        if k.endswith("_ns") or k in ("bytes", "wrs", "posts", "completed", "binds",
                                                      "physical_index_identity_hits", "physical_index_keys"):
                            values["transport_" + k] = v
                for key in (
                    "acquire_ns",
                    "read_row_gather_ns",
                    "read_row_release_ns",
                    "read_row_layers", "read_row_mapped_layers",
                    "read_ds_map_prepare_ns", "read_ds_map_submit_ns", "read_ds_map_register_ns",
                    "read_ds_map_hits", "read_ds_map_evictions", "read_ds_map_bytes",
                    "read_ds_map_linear_batches", "read_ds_map_linear_blocks", "read_ds_map_split_rows",
                    "read_pack_allocate_ns", "read_pack_cpu_ns", "read_pack_reuse_hits", "read_pack_reuse_misses",
                    "read_row_window_wait_release_ns", "read_row_window_drain_ns", "read_row_stripe_ns",
                    "read_row_pipeline_batches",
                    "write_tail_batch_rows",
                    "write_tail_batches",
                ):
                    values[key] = values.get(key, 0) + counters.get(key, 0)
        return values

    def step(self, topk):
        import torch

        step = self.step_index
        if self.closed or step >= self.steps:
            raise RuntimeError("decode run exhausted")
        self.logical.copy_(torch.from_numpy(_indices(topk, self.batch, self.topk, self.context + step)))
        stream = torch.cuda.current_stream(self.device)
        stream.synchronize()
        e0, e1, e2, e3 = self.events
        before = self._profile()
        cpu, process = thread_time_ns(), process_time_ns()
        if self.detail:
            costs = _StageCPU(cpu, process)
        start = perf_counter_ns()
        e0.record(stream)
        self._prepare(step)
        e1.record(stream)
        prepared = perf_counter_ns()
        if self.detail:
            costs.account("prepare")
        physical = self.group.convert_logical_to_physical_topk(
            0,
            self.logical,
            self.metadata,
            block_stride_rows=self.page_rows,
            return_valid_counts=False,
        )
        e2.record(stream)
        fence = 0
        if self.diagnostic == 1:
            started = perf_counter_ns()
            e2.synchronize()
            fence = perf_counter_ns() - started
        staged = perf_counter_ns()
        if self.detail:
            costs.account("onload")
        if self.diagnostic != 2:
            self._mirror(step, stream)
        e3.record(stream)
        submitted = perf_counter_ns()
        if self.detail:
            costs.account("write")
        e3.synchronize()
        done = perf_counter_ns()
        if self.detail:
            costs.account("finish")
            cpu, process = costs.cpu - cpu, costs.process - process
        else:
            cpu, process = thread_time_ns() - cpu, process_time_ns() - process
        if self.detail:
            costs.values["step_start_mono"] = start
        if self.step_trace is not None:
            self.step_trace.append(dict(pid=os.getpid(), step=step, start_ns=start, end_ns=done))
        after = self._profile()
        verified = self._verify(step, physical)
        shared = self.runtime.index_group.shared_topk
        if shared.external_host is not None:
            counts = shared.external_host.view(-1)[-self.batch :]
        else:
            counts = shared.swap_counts.cpu()
        misses = counts.tolist()
        if any(n < 0 or n > self.topk or (n and self.mode == "hbm") for n in misses):
            raise ValueError("invalid resolver miss count")
        self.step_index += 1
        return {
            **{key: value - before.get(key, 0) for key, value in after.items()},
            **(costs.values if self.detail else {}),
            "pre_mirror_wait_ns": fence,
            "step": step,
            "wall_ns": done - start,
            "cpu_ns": cpu,
            "process_cpu_ns": process,
            "prepare_ns": prepared - start,
            "onload_ns": staged - prepared,
            "write_ns": submitted - staged,
            "finish_ns": done - submitted,
            "gpu_prepare_ns": round(e0.elapsed_time(e1) * 1e6),
            "gpu_onload_ns": round(e1.elapsed_time(e2) * 1e6),
            "gpu_write_ns": round(e2.elapsed_time(e3) * 1e6),
            "gpu_span_ns": round(e0.elapsed_time(e3) * 1e6),
            "misses": sum(misses),
            "misses_by_request": misses,
            "verified_rows": verified,
            "verify_ns": perf_counter_ns() - done,
        }

    def close(self):
        import torch

        if self.closed:
            return 0
        start = perf_counter_ns()
        torch.cuda.synchronize(self.device)
        fenced = perf_counter_ns()
        if self.source is not None:
            self.source.guard.check()
            self.source.guard.poll_seals(drain=True)
        sealed = perf_counter_ns()
        if self.source is not None and hasattr(self.source, "drain_resident"):
            self.source.drain_resident()
        released = perf_counter_ns()
        self.handle.unbind_cache()
        self.closed = True
        end = perf_counter_ns()
        if self.step_trace is not None:
            self.drain_trace = dict(pid=os.getpid(), spans=[start, fenced, sealed, released, end])
        self.drain_stages = dict(gpu_ns=fenced-start, seal_ns=sealed-fenced, resident_ns=released-sealed,
                                 unbind_ns=end-released)
        return end - start
