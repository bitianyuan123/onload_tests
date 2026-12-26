"""Gather immutable source ranges into one reusable READ slab, then scatter each tile."""

import ctypes
import os
from collections import Counter
from functools import lru_cache
from time import perf_counter_ns

import numpy as np

from . import ops
from .extents import ExtentLayout
from .layout import RowLayout
from .sparse_reads import RangeMap


@lru_cache(maxsize=128)
def _layout(layout):
    return layout.page_rows, layout.page_bytes, tuple((s.offset, s.stride, s.length) for s in layout.segments)


def _prepare(planner, items, target, capacity, location):
    device, base, size = location(target)
    entries, refs, pages, slices = [], {}, [], {}
    for item in items:
        ref, dst, source, dest, pairs = item
        if type(source) not in (RowLayout, ExtentLayout) or type(dest) is not RowLayout:
            return None
        if type(pairs) is np.ndarray:
            if pairs.ndim != 2 or pairs.shape[1] != 2 or pairs.dtype.kind not in "iu":
                return None
            pairs = pairs.tolist()
        if type(pairs) not in (list, tuple):
            return None
        if id(dst) not in slices:
            kind, start, length = location(dst)
            if kind != device or start < base or start + length > base + size:
                raise ValueError("READ destination outside the target slab")
            slices[id(dst)] = start - base, length
        if pairs:
            offset, length = slices[id(dst)]
            entries.append((refs.setdefault(ref, len(refs)), ref.size, length, offset,
                            _layout(source), _layout(dest), pairs))
            pages.append(item)
        else:
            return None
    try:
        result = planner(entries, tuple(refs), size, capacity)
    except NotImplementedError:
        return None
    if result is None:
        return None
    requests, raw, selected, unique = result
    return pages, refs, selected, unique, (target, requests, np.frombuffer(raw, np.int64).reshape(-1, 3))


def _tiles(rows, capacity):
    """Split (owner, remote/final offset, packed offset, bytes) at packed slab boundaries."""
    offset, i, active = 0, 0, []
    while active or i < len(rows):
        end = offset + capacity
        while i < len(rows) and rows[i][2] < end:
            active.append(rows[i])
            i += 1
        block, carry = [], []
        for owner, pos, packed, size in active:
            n = min(size, end - packed)
            block.append((owner, pos, packed - offset, n))
            if n != size:
                carry.append((owner, pos + n, end, size - n))
        yield block
        offset, active = end, carry


def _pack(segments, union, capacity):
    base, mapped, requests = 0, {}, []
    for ref, ranges in union.items():
        size = sum(n for _, n in ranges)
        mapped[ref] = base, RangeMap(ranges, size, ref.size)
        for start, n in ranges:
            requests.append((ref, start, base, n))
            base += n
    copies = []
    for ref, dst, *_, spans in segments:
        origin, mapping = mapped[ref]
        copies.extend((id(dst), to, origin + mapping.offset(start, n), n) for start, to, n in spans)
    if base <= capacity:
        return ((requests, copies),)
    copies.sort(key=lambda item: item[2])
    return zip(_tiles(requests, capacity), _tiles(copies, capacity), strict=True)


def _targets(destinations, slab, stream):
    targets = {id(dst): dst for dst in destinations}
    targets = {key: ops._bytes(dst, True) for key, dst in targets.items()}
    devices = {dst.device if ops._tensor(dst) else None for dst in targets.values()}
    if len(devices) != 1:
        raise ValueError("mixed READ destinations")
    device = devices.pop()
    if device is None:
        if any(np.shares_memory(dst, ops._bytes(slab, True)) for dst in targets.values()):
            raise ValueError("READ target aliases the receive slab")
    else:
        if not ops._tensor(slab) or not slab.is_pinned() or slab.is_cuda:
            raise ValueError("GPU staging needs a pinned CPU slab")
        if stream is not None and device != stream.device:
            raise ValueError("stream belongs to a different device")
    return targets, device


class StagedScatter:
    """The foreground lane owns the receive slab and descriptor workspace until completion."""

    def __init__(self):
        self.workspace = self.planner = self._cached_alias = None
        if os.getenv("HISPARSE_READ_PLANNER") == "native":
            import _hisparse_read_plan
            self.planner = getattr(_hisparse_read_plan, "joined_plan", None)

    def prepare(self, items, target, capacity, location):
        if self.planner and target is not None and items:
            return _prepare(self.planner, items, target, capacity, location)
        return None

    def run(self, lane, slab, segments, union, stream, packed=None):
        started = perf_counter_ns()
        if packed is None:
            targets, device = _targets((entry[1] for entry in segments), slab, stream)
            tiles = _pack(segments, union, len(slab))
        else:
            target, requests, moves = packed
            targets, device = _targets((target,), slab, stream)
            tiles = ((requests, {id(target): moves}),)
        counts = Counter(joined_plan_ns=perf_counter_ns() - started, joined_native_plans=int(packed is not None))
        for requests, copies in tiles:
            expected = sum(row[3] for row in requests)
            if sum(lane.read(requests, slab)) != expected:
                raise ops.DrainError("short joined staging READ")
            before = perf_counter_ns()
            if packed is not None:
                grouped = copies
            else:
                grouped = {}
                for key, to, start, n in copies:
                    grouped.setdefault(key, []).append((start, to, n))
            if device is None:
                src = ops._bytes(slab, True)
                for key, rows in grouped.items():
                    ops._host_copy(src, targets[key], np.asarray(rows, dtype=np.int64))
                counts["joined_cpu_scatters"] += len(grouped)
            else:
                self._scatter(slab, targets, grouped, device, stream, counts)
            counts["joined_copy_ns"] += perf_counter_ns() - before
            counts["joined_tiles"] += 1
            counts["joined_staged_bytes"] += expected
        return counts

    def _buffers(self, device, size):
        import torch

        pair = self.workspace
        if pair is None or pair[1].device != device or len(pair[0]) < size:
            capacity = max(128, 1 << (size - 1).bit_length())
            host = torch.empty((capacity, 3), dtype=torch.int64, pin_memory=True)
            pair = host, torch.empty_like(host, device=device)
            self.workspace = pair if capacity <= 65536 else None
        return pair[0][:size], pair[1][:size]

    def _alias(self, slab, device, resolve, counts):
        key = slab.data_ptr(), device
        old = self._cached_alias
        if old is not None and old[0] is slab and old[1] == key:
            return old[2]
        alias = ctypes.c_void_p()
        if resolve(ctypes.c_void_p(key[0]), ctypes.byref(alias)) or not alias.value:
            raise RuntimeError("joined receive slab has no CUDA mapping")
        self._cached_alias = slab, key, alias
        counts["joined_aliases"] += 1
        return alias

    def _scatter(self, slab, targets, grouped, device, stream, counts):
        done = self._submit(slab, targets, grouped, device, stream, counts)
        start = perf_counter_ns()
        done.wait()
        counts["joined_wait_ns"] += perf_counter_ns() - start

    def submit_rows(self, copies, stream, counts):
        """Native row plans already include bounds and disjointness checks."""
        slab = copies[0][0]
        device = copies[0][1].device
        if (device.type != "cuda" or not slab.is_pinned() or slab.is_cuda or not slab.is_contiguous()
                or stream is not None and stream.device != device
                or any(src is not slab or dst.device != device for src, dst, _ in copies)):
            raise ValueError("invalid pinned row scatter")
        targets = {i: dst for i, (_, dst, _) in enumerate(copies)}
        grouped = {i: spans for i, (_, _, spans) in enumerate(copies)}
        size = sum(int(spans[:, 2].sum()) for spans in grouped.values())
        stats = Counter()
        done = self._submit(slab, targets, grouped, device, stream, stats, strict=True)
        done.copied_bytes = size
        counts.update({"row_scatter_" + k.removeprefix("joined_"): v for k, v in stats.items()})
        return done

    def _submit(self, slab, targets, grouped, device, stream, counts, strict=False):
        import torch

        if stream is None:
            stream = torch.cuda.current_stream(device)
        lib = ops._native()
        scatter = getattr(lib, "hisparse_scatter_pinned", None)
        resolve = getattr(lib, "hisparse_pinned_alias", None)
        if scatter is None or resolve is None:
            if strict:
                raise RuntimeError("rebuild the shared CUDA library for batched row scatter")
            prepared = [(slab, targets[k], rows.tolist() if isinstance(rows, np.ndarray) else rows)
                        for k, rows in grouped.items()]
            size = sum(n for rows in grouped.values() for _, _, n in rows)
            done = ops._submit_cached(prepared, stream, size)
            counts["joined_cuda_fallbacks"] += 1
        else:
            with torch.cuda.device(device), torch.cuda.stream(stream):
                if torch.cuda.is_current_stream_capturing():
                    raise RuntimeError("joined staged READ requires eager CUDA execution")
                source = self._alias(slab, device, resolve, counts)
                size = sum(map(len, grouped.values()))
                host, plan = self._buffers(device, size)
                data = host.numpy()
                index = 0
                for key, rows in grouped.items():
                    block = data[index:index + len(rows)]
                    block[:] = rows
                    block[:, 1] += targets[key].data_ptr()
                    index += len(rows)
                event, release = ops._completion_event(stream)
                keep = slab, targets, host, plan, stream
                try:
                    plan.copy_(host, non_blocking=True)
                    status = scatter(source, ctypes.c_void_p(plan.data_ptr()),
                                     ctypes.c_size_t(size), ctypes.c_void_p(stream.cuda_stream))
                    if status:
                        raise RuntimeError(f"joined CUDA scatter failed ({status})")
                    event.record(stream)
                except BaseException:
                    try:
                        stream.synchronize()
                    except BaseException as exc:
                        ops._quarantined.append(keep)
                        raise ops.DrainError("joined scatter drain unconfirmed") from exc
                    if release:
                        release()
                    raise
                done = ops.Completion(event, keep, release=release, path="joined_staged")
                counts["joined_cuda_kernels"] += 1
                counts["joined_descriptor_bytes"] += host.nbytes
        return done
