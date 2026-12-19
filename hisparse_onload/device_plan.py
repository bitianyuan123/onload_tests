"""Fixed-address gather for an already resident window, independent of transport."""

from dataclasses import dataclass

import torch

BAD_COUNT, BAD_SOURCE, UNBOUND, BAD_DESTINATION, CONFLICT = 1, 2, 4, 8, 16
_INDEX_TYPES = (torch.int32, torch.int64)


def _region(tensor):
    start = tensor.data_ptr()
    span = 1 + sum((n - 1) * stride for n, stride in zip(tensor.shape, tensor.stride()))
    return start, start + span * tensor.element_size()


def _disjoint(target, readers):
    start, end = _region(target)
    for reader in readers:
        other, stop = _region(reader)
        if start < stop and other < end:
            raise ValueError("overlapping plan input and output")


@dataclass(frozen=True)
class _Rows:
    raw: torch.Tensor
    count: int
    width: int
    per_block: int
    block_stride: int
    row_stride: int

    @classmethod
    def bind(cls, tensor):
        if (
            tensor.ndim not in (2, 3)
            or not tensor.numel()
            or tensor.stride(-1) != 1
            or tensor.stride(-2) < tensor.size(-1)
            or tensor.is_quantized
            or tensor.is_conj()
            or tensor.is_neg()
        ):
            raise ValueError("expected nonoverlapping 2D rows or 3D blocked rows")
        data = tensor.detach().view(torch.uint8)
        rows, width = data.shape[-2:]
        stride = data.stride(-2)
        blocks = data.size(0) if data.ndim == 3 else 1
        block_stride = data.stride(0) if data.ndim == 3 else rows * stride
        if block_stride < (rows - 1) * stride + width:
            raise ValueError("overlapping physical blocks")
        size = (blocks - 1) * block_stride + (rows - 1) * stride + width
        return cls(data.as_strided((size,), (1,)), blocks * rows, width, rows, block_stride, stride)

    def row(self, pos):
        block, slot = divmod(pos, self.per_block)
        start = block * self.block_stride + slot * self.row_stride
        return self.raw[start : start + self.width]


class DeviceRowPlan:
    """Bind one stream's fixed buffers before capture. Only contents may change.

    Keep this object and the backing leases alive through every replay and drain.
    Producers must order plan, mapping and source updates before run. No writer
    may concurrently touch these buffers. An error stays latched until reset.
    """

    def __init__(
        self,
        source,
        destination,
        source_rows,
        destination_rows,
        counts,
        *,
        row_map=None,
        map_block_rows=1,
        logical_base=0,
    ):
        tensors = [source, destination, source_rows, destination_rows, counts]
        if row_map is not None:
            tensors.append(row_map)
        if not all(isinstance(t, torch.Tensor) and t.layout == torch.strided for t in tensors):
            raise TypeError("expected strided tensors")
        self.device = source.device
        if self.device.type not in ("cpu", "cuda") or any(t.device != self.device for t in tensors):
            raise ValueError("all plan tensors must share one CPU or CUDA device")
        if self.device.type == "cuda":
            self._outside_capture()
            from . import _device_plan_kernels

            self._kernels = _device_plan_kernels
        if source.dtype != destination.dtype:
            raise ValueError("source and destination encoding must match")
        self._src, self._dst = _Rows.bind(source), _Rows.bind(destination)
        if self._src.width != self._dst.width or self._src.width > 65536:
            raise ValueError("expected equal row widths of at most 65536 bytes")
        if any(t.dtype not in _INDEX_TYPES or t.is_neg() for t in tensors[2:]):
            raise TypeError("plan indices and counts must be int32 or int64")
        if (
            source_rows.ndim != 2
            or not 0 < source_rows.numel() < 2**31
            or destination_rows.shape != source_rows.shape
            or counts.shape != source_rows.shape[:1]
            or not all(t.is_contiguous() for t in tensors[2:])
        ):
            raise ValueError("expected contiguous [B,K], [B,K], [B] plan buffers")
        if type(logical_base) is not int or logical_base < 0:
            raise ValueError("logical_base must be a nonnegative integer")
        if type(map_block_rows) is not int or map_block_rows < 1:
            raise ValueError("map_block_rows must be a positive integer")
        if row_map is None:
            if map_block_rows != 1:
                raise ValueError("map_block_rows requires row_map")
            logical_rows = self._src.count
        else:
            if row_map.ndim != 1 or not row_map.numel() or self._src.count % map_block_rows:
                raise ValueError("expected a 1D map to complete physical blocks")
            logical_rows = row_map.numel() * map_block_rows
        if logical_base + logical_rows >= 2**63:
            raise ValueError("logical source interval exceeds signed int64")
        _disjoint(destination, [source, *tensors[2:]])
        self._base = logical_base
        self._end = logical_base + logical_rows
        self._unit = map_block_rows
        self._map = None if row_map is None else row_map.detach()
        self._sources = source_rows.detach()
        self._targets = destination_rows.detach()
        self._counts = counts.detach()
        self._owners = torch.empty(self._dst.count, dtype=torch.int32, device=self.device)
        self.status = torch.zeros((), dtype=torch.int32, device=self.device)

    @property
    def workspace_bytes(self):
        return 4 * (1 + self._owners.numel())

    def _outside_capture(self):
        if self.device.type == "cuda":
            with torch.cuda.device(self.device):
                if torch.cuda.is_current_stream_capturing():
                    raise RuntimeError("plan setup and host checks must be outside capture")

    def run(self):
        """Queue an all-or-nothing gather. Return a borrowed device error bitmask."""
        if self.device.type == "cpu":
            self._reference()
        else:
            with torch.cuda.device(self.device):
                self._kernels.gather(self)
        return self.status

    def _reference(self):
        selected = {}
        errors = int(self.status)
        for i, count in enumerate(self._counts):
            count = int(count)
            if not 0 <= count <= self._sources.shape[1]:
                errors |= BAD_COUNT
                continue
            for j in range(count):
                raw = int(self._sources[i, j])
                dst = int(self._targets[i, j])
                dst_ok = 0 <= dst < self._dst.count
                if not dst_ok:
                    errors |= BAD_DESTINATION
                if not self._base <= raw < self._end:
                    errors |= BAD_SOURCE
                    continue
                pos = raw - self._base
                if self._map is not None:
                    block, row = divmod(pos, self._unit)
                    physical = int(self._map[block])
                    if not 0 <= physical < self._src.count // self._unit:
                        errors |= UNBOUND
                        continue
                    pos = physical * self._unit + row
                if dst_ok and selected.setdefault(dst, (raw, pos))[0] != raw:
                    errors |= CONFLICT
        if errors:
            self.status.fill_(errors)
            return
        for dst, (_, src) in selected.items():
            self._dst.row(dst).copy_(self._src.row(src))

    def mask_attention_(self, indices):
        """Invalidate -1-aware consumer indices on failure, without reading the GPU."""
        if (
            not isinstance(indices, torch.Tensor)
            or indices.layout != torch.strided
            or indices.device != self.device
            or indices.dtype not in _INDEX_TYPES
            or not indices.is_contiguous()
            or indices.is_neg()
        ):
            raise ValueError("expected contiguous signed device indices")
        if not indices.numel():
            return indices
        protected = [
            self._src.raw,
            self._dst.raw,
            self._sources,
            self._targets,
            self._counts,
            self._owners,
            self.status,
        ]
        if self._map is not None:
            protected.append(self._map)
        _disjoint(indices, protected)
        if self.device.type == "cuda":
            with torch.cuda.device(self.device):
                self._kernels.mask(self.status, indices)
        elif int(self.status):
            indices.fill_(-1)
        return indices

    def check(self):
        """Explicit host-side completion check after the consumer stream is ordered."""
        self._outside_capture()
        code = int(self.status)
        if code:
            raise RuntimeError(f"device row plan failed (status={code})")

    def reset(self):
        """Clear a failed plan only after discarding and draining its consumers."""
        self._outside_capture()
        self.status.zero_()
