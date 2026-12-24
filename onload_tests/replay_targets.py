"""Request slots in a single CUDA allocation kept alive through READ deregistration."""

from contextlib import ExitStack
from math import prod
from time import perf_counter_ns

import torch

from hisparse_onload.ops import DrainError, _quarantined

from .portable_onload_probe import _destination, aligned_gpu_storage


_BAR1 = ("pull_bar1_registrations", "pull_bar1_windows", "pull_bar1_registered_bytes")


class GpuTargetPool:
    def __init__(self, transfer, *, slots, shape, dtype, factory, prepare_bar1):
        if type(slots) is not int or slots <= 0 or type(prepare_bar1) is not bool:
            raise ValueError("expected a positive GPU target capacity and a boolean pre-registration policy")
        if prepare_bar1 and not (transfer.pull_foreground and transfer.rh2d_mode == "required"):
            raise ValueError("only A-initiated GPU READ supports BAR1 pre-registration")
        self.transfer = transfer
        self.shape, self.dtype, self.factory = shape, dtype, factory
        self.layer_bytes = prod(shape[1:]) * dtype.itemsize
        self.capacity = slots
        self.size = self.layer_bytes * shape[0] * slots
        self._prepare = prepare_bar1
        self._lease = ExitStack()
        self._slots = {}
        self._free = list(reversed(range(slots)))
        self.slab = self._hot = self._layer_rows = self._slot_layers = None
        self.closed = self.unsafe = False
        self.report = dict(slots=slots, bytes=self.size, holder=factory is not None, pre_registered=prepare_bar1,
                           allocation_ns=0, prepare_ns=0, release_ns=0, drain_ns=0, holder_release_ns=0,
                           acquisitions=0, peak_slots=0, reuses=0,
                           admission={}, active={}, after_close={})

    def _counters(self):
        values = self.transfer.stats()
        return {k: values[k] for k in _BAR1 if k in values}

    def _open(self):
        started = perf_counter_ns()
        deferred = self._prepare and getattr(self.transfer.pull.bind, "needs_admission", False) is True
        if deferred and self.factory is None:
            self._window = aligned_gpu_storage(self.size)
            self.slab = self._window[:self.size]
        else:
            self.slab, *_ = _destination("cuda", self.size, factory=self.factory, lease=self._lease)
            self._window = self.slab
        self._hot = self.slab.view(self.dtype).view(self.capacity, *self.shape)
        self._slot_layers = tuple(slot.unbind(0) for slot in self._hot.unbind(0))
        rows = self._hot.flatten(0, 2)
        self._layer_rows = tuple(rows[layer * self.shape[1]:] for layer in range(self.shape[0]))
        self.report["allocation_ns"] = perf_counter_ns() - started
        if deferred:
            self.deferred_prepare = True
            return
        self.prepare_after_admission()

    def prepare_after_admission(self):
        if self._prepare:
            started = perf_counter_ns()
            self.transfer.pull.bind.prepare_gpu(self._window, stream=torch.cuda.current_stream(self.slab.device))
            self.report["prepare_ns"] = perf_counter_ns() - started
        counters = self.report["admission"] = self._counters()
        if self._prepare and (any(type(counters.get(k)) is not int or counters[k] <= 0 for k in _BAR1)
                              or counters["pull_bar1_registered_bytes"] < self.size):
            raise ValueError("missing BAR1 admission evidence")
        self.deferred_prepare = False

    def acquire(self, request_id):
        if self.closed or self.unsafe or request_id in self._slots or not self._free:
            raise BufferError("invalid or exhausted GPU target pool")
        if self.slab is None:
            try:
                self._open()
            except DrainError:
                self.quarantine()
                raise
            except BaseException:
                self.close()
                raise
        slot = self._slots[request_id] = self._free.pop()
        self.report["peak_slots"] = max(self.report["peak_slots"], len(self._slots))
        self.report["acquisitions"] += 1
        self.report["reuses"] = self.report["acquisitions"] - self.report["peak_slots"]
        return self._hot[slot]

    def slot(self, request_id):
        return self._slots[request_id]

    def target(self, request_id, layer):
        return self._slot_layers[self._slots[request_id]][layer]

    def pack_indices(self, plan, selections):
        layers, hot_rows = self.shape[:2]
        for row, selection in zip(plan, selections, strict=True):
            if min(selection.slots) < 0 or max(selection.slots) >= hot_rows:
                raise IndexError("attention indices exceed the request slot")
            row[:] = selection.slots
            slot = self._slots[selection.request_id]
            if slot:
                row += slot * layers * hot_rows

    def select(self, layer, indices, out):
        torch.index_select(self._layer_rows[layer], 0, indices.reshape(-1), out=out.flatten(0, 1))

    def release(self, request_id):
        self._free.append(self._slots.pop(request_id))

    def quarantine(self):
        if not self.unsafe:
            self.unsafe = True
            _quarantined.append(self)

    def close(self):
        if self.closed:
            return
        if self.unsafe or self._slots:
            self.quarantine()
            raise DrainError("GPU targets in use or quarantined")
        try:
            active = self.report["active"] = self._counters()
            started = perf_counter_ns()
            self.transfer.close_reads()
            self.report["drain_ns"] = perf_counter_ns() - started
            closed = self.report["after_close"] = self._counters()
            if (active or self.report["admission"]) and any(
                    type(closed.get(k)) is not int or closed[k] != 0 for k in _BAR1[1:]):
                raise DrainError("local BAR1 registration release unconfirmed")
            started = perf_counter_ns()
            self._slot_layers = self._layer_rows = self._hot = None
            self._lease.close()
            self.slab = self._window = None
            self.report["holder_release_ns"] = perf_counter_ns() - started
            self.report["release_ns"] = self.report["drain_ns"] + self.report["holder_release_ns"]
            self.closed = True
        except BaseException as exc:
            self.quarantine()
            raise DrainError("GPU target teardown unconfirmed") from exc
        if self._prepare and self.report["acquisitions"] and active != self.report["admission"]:
            raise ValueError("BAR1 registration changed during decode")
