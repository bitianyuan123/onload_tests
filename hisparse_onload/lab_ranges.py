"""Compact C4 reads for the Lab replay. One consumer owns a session and its CUDA scratch."""

from collections import defaultdict
from dataclasses import dataclass
from operator import index
from time import perf_counter_ns

from . import ops
from .layout import RowLayout, Segment


C4 = RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8)))
_MAX_ROWS = 513


@dataclass(slots=True)
class C4Plan:
    refs: list
    ranges: list
    scatter: list
    payload: int
    selected: int
    useful: int


def plan_c4(groups, destination_bytes, policy, *, overread_bps=500):
    """Deduplicate source rows and preserve fan-out. Span addresses use byte offsets."""
    if policy not in ("exact", "scale-span", "adaptive") or not 0 <= overread_bps <= 10000:
        raise ValueError("invalid C4 range policy")
    by_ref, slots = {}, {}
    for ref, pairs in groups:
        if ref.size != C4.page_bytes:
            raise ValueError("wrong C4 object size")
        by_row = by_ref.setdefault(ref, defaultdict(list))
        for r, slot in pairs:
            r, slot = index(r), index(slot)
            if not (0 <= r < 64 and 0 <= slot < _MAX_ROWS):
                raise ValueError("C4 row or slot out of range")
            if slot in slots:
                if slots[slot] != (ref, r):
                    raise ValueError("conflicting C4 destination")
                continue
            slots[slot] = (ref, r)
            base, i = divmod(slot, 64)
            start = base * C4.page_bytes
            if start + 36864 + 8 * (i + 1) > destination_bytes:
                raise ValueError("C4 destination exceeds buffer")
            by_row[r].append((start + 576 * i, start + 36864 + 8 * i))
    if not slots or not all(by_ref.values()):
        raise ValueError("empty C4 request")

    ordered = [sorted(targets) for targets in by_ref.values()]
    useful = sum(map(len, ordered)) * 584
    bridges = {}
    if policy == "adaptive":
        allowance = useful * overread_bps // 10000
        gaps = sorted(((b-a-1)*8, page, b) for page, rows in enumerate(ordered)
                      for a, b in zip(rows, rows[1:]) if b > a+1)
        for gap, page, row in gaps:
            if gap > allowance:
                break
            bridges[page, row] = gap
            allowance -= gap

    ranges, scatter = [], []
    cursor = 0

    def add(src, length):
        nonlocal cursor
        if ranges and ranges[-1][0] == page and ranges[-1][1] + ranges[-1][3] == src:
            _, start, out, size = ranges[-1]
            ranges[-1] = (page, start, out, size + length)
        else:
            ranges.append((page, src, cursor, length))
        cursor += length

    for page, targets in enumerate(by_ref.values()):
        rows = ordered[page]
        for r in rows:
            for value, _ in targets[r]:
                scatter.append((cursor, value, 576))
            add(r * 576, 576)
        base = cursor
        for r in rows:
            if policy == "adaptive":
                gap = bridges.get((page, r))
                if gap:
                    add(36864 + r * 8 - gap, gap)
            offset = base + (r - rows[0]) * 8 if policy == "scale-span" else cursor
            for _, scale in targets[r]:
                scatter.append((offset, scale, 8))
            if policy != "scale-span":
                add(36864 + r * 8, 8)
        if policy == "scale-span":
            add(36864 + rows[0] * 8, (rows[-1] - rows[0] + 1) * 8)
    return C4Plan(list(by_ref), ranges, scatter, cursor, len(slots) * 584, useful)


class C4Consumer:
    def __init__(self, device, mapped):
        import torch

        name = "hisparse_copy_pinned" if mapped else "hisparse_copy_device"
        self.kernel = getattr(ops._native(), name, None)
        if self.kernel is None:
            raise NotImplementedError(f"missing {name} in HISPARSE_OPS_LIBRARY")
        self.mapped = mapped
        self.device = device
        self.plan = torch.empty((_MAX_ROWS * 2, 3), dtype=torch.int64, pin_memory=True)
        self.host = self.plan.numpy()
        if not mapped:
            self.device_plan = torch.empty_like(self.plan, device=device)
            self.payload = torch.empty(_MAX_ROWS * (576 + 512), dtype=torch.uint8, device=device)
        self.done = torch.cuda.Event(blocking=True)

    def copy(self, source, dst, plan, stream):
        import torch

        if not (source.device.type == "cpu" and source.dtype == torch.uint8 and source.ndim == 1
                and source.numel() == plan.payload and source.is_contiguous() and source.is_pinned()
                and dst.device == self.device):
            raise ValueError("invalid URMA staging view or GPU destination")
        stream = stream if stream is not None else torch.cuda.current_stream(dst.device)
        if stream.device != dst.device:
            raise ValueError("wrong CUDA stream device")
        size = len(plan.scatter)
        start = perf_counter_ns()
        self.host[:size] = plan.scatter
        prepared = perf_counter_ns()
        with torch.cuda.device(dst.device), torch.cuda.stream(stream):
            if torch.cuda.is_current_stream_capturing():
                raise RuntimeError("Lab URMA replay requires eager CUDA")
            try:
                if self.mapped:
                    data, descriptors = source, self.plan
                else:
                    data, descriptors = self.payload[:plan.payload], self.device_plan[:size]
                    data.copy_(source, non_blocking=True)
                    descriptors.copy_(self.plan[:size], non_blocking=True)
                status = self.kernel(data.data_ptr(), dst.data_ptr(), descriptors.data_ptr(), size, stream.cuda_stream)
                if status:
                    raise RuntimeError(f"CUDA C4 scatter failed ({status})")
                self.done.record(stream)
                posted = perf_counter_ns()
                self.done.synchronize()
            except BaseException:
                try:
                    stream.synchronize()
                except BaseException as exc:
                    ops._quarantined.append((self, source, dst, stream))
                    raise ops.DrainError("C4 scatter completion is unknown") from exc
                raise
        counters = dict(gather_submit_ns=posted - prepared, gather_drain_release_ns=perf_counter_ns() - posted,
                        read_direct_descriptors_ns=prepared - start, read_direct_descriptor_bytes=24 * size,
                        read_direct_h2d_bytes=0 if self.mapped else plan.payload + size * 24,
                        read_direct_h2d_calls=0 if self.mapped else 2)
        if self.mapped:
            counters.update(read_lab_mapped_payload_bytes=plan.selected, read_lab_mapped_launches=1)
        return counters


class DirectGather:
    def __init__(self, store, session, consumer, policy, overread_bps=500):
        self.store = store
        self.session = session
        self.consumer = consumer
        self.policy, self.overread_bps = policy, overread_bps
        self.bindings = {}

    def prepare(self, pages):
        additions = []
        for page in pages:
            scope, ref = page.transfer.store, page.ref
            if (getattr(scope, "_parent", None) is not self.store or ref.size != C4.page_bytes
                    or ref.durable or page.users < 1 or page.owner is None):
                raise ValueError("expected a live private Lab C4 page")
            if ref in self.bindings:
                if self.bindings[ref][0] is not scope:
                    raise ValueError("ambiguous private page scope")
                continue
            self.bindings[ref] = scope, scope.acquire_cached_read_guard(ref)
            additions.append((scope._source_scope, ref))
        if additions:
            self.session.prepare(additions)

    def retire(self, page):
        if page.users == 1:
            self.session.retire(page.ref)
            _, guard = self.bindings.pop(page.ref)
            guard.release()

    def close(self):
        try:
            self.session.close()
        except BaseException as exc:
            ops._quarantined.append(self)
            raise ops.DrainError("owner release has not been confirmed") from exc
        for _, guard in self.bindings.values():
            guard.release()
        self.bindings.clear()

    def gather(self, reads, *, stream):
        import torch

        started = perf_counter_ns()
        dst = reads[0][2][1]
        if dst.ndim != 1 or not dst.is_contiguous() or dst.dtype != torch.uint8:
            raise ValueError("expected a contiguous C4 byte view")
        groups = []
        for transfer, request, (ref, destination, src, target, pairs) in reads:
            if (request is not None or dst is not destination or src != C4 or target != C4
                    or ref not in self.bindings or self.bindings[ref][0] is not transfer.store):
                raise ValueError("invalid or retired Lab C4 binding")
            groups.append((ref, pairs))
        plan = plan_c4(groups, dst.numel(), self.policy, overread_bps=self.overread_bps)
        planned = perf_counter_ns()
        source = self.session.transfer(plan.refs, plan.ranges)
        visible = perf_counter_ns()
        try:
            counters = self.consumer.copy(source, dst, plan, stream)
        except ops.DrainError:
            ops._quarantined.append((self, source, dst))
            raise
        except BaseException:
            self.session.release_buffer()
            raise
        self.session.release_buffer()
        counters.update(read_direct_plan_ns=planned - started, read_direct_visible_ns=visible - planned,
                        read_direct_ranges=len(plan.ranges), read_direct_planned_bytes=plan.payload,
                        read_direct_useful_bytes=plan.useful, read_direct_extra_bytes=plan.payload - plan.useful,
                        read_submits=1, read_waits=1)
        reads[0][0]._record("read", started, len(plan.refs) * C4.page_bytes, plan.selected, "direct",
                            counters, pages=len(plan.refs))
