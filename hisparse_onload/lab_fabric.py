"""Dedicated, synchronous Lab data plane. One SQ/JFC and one issuer per session."""

import ctypes as C
from dataclasses import dataclass
from mmap import PAGESIZE
import secrets
from time import perf_counter_ns

import numpy as np

from .ops import DrainError, _quarantined
from .urma_host_cache import _Segment, _WIRE


NATIVE_COUNTERS = ("wr_count", "sge_count", "post_calls", "poll_calls", "empty_polls", "cqe_count",
                   "completion_batches", "bytes", "peak_inflight", "zero_length_cqes", "post_ns", "poll_ns")
COUNTERS = NATIVE_COUNTERS + ("marshal_ns", "native_ns", "write_unpack_ns")
LIMITS = dict(depth=(64, 4096), chain=(16, 32), cq_batch=(16, 64), max_sge=(6, 13),
              timeout_ms=(5000, 120000))
LOCAL, READ, WRITE = 0, 1, 2


def options(config):
    values = {name: config.get(name, default) for name, (default, _) in LIMITS.items()}
    for name, value in values.items():
        if type(value) is not int or not 1 <= value <= LIMITS[name][1]:
            raise ValueError(f"invalid URMA option {name}")
    if values["chain"] > values["depth"]:
        raise ValueError("chain exceeds queue depth")
    return values


class _Slice(C.Structure):
    _fields_ = [("segment", C.c_void_p), ("offset", C.c_uint64), ("size", C.c_uint64)]


class _Range(C.Structure):
    _fields_ = [("src", C.c_uint64), ("dst", C.c_uint64), ("length", C.c_uint64),
                ("source_index", C.c_uint32), ("reserved", C.c_uint32)]


def _load(path):
    lib = C.CDLL(path)
    ptr, u32, u64 = C.c_void_p, C.c_uint32, C.c_uint64
    lib.hso_lab_open.argtypes = [C.c_char_p, u32, u32, u32, C.POINTER(ptr), ptr]
    lib.hso_lab_connect_tp.argtypes = [ptr, ptr, u32]
    lib.hso_lab_lane.argtypes = [ptr]
    lib.hso_lab_lane.restype = ptr
    lib.hso_lab_close.argtypes = [ptr]
    lib.hso_lab_register.argtypes = [ptr, u64, u64, u32, u32, C.POINTER(_Segment), C.POINTER(ptr)]
    lib.hso_lab_import.argtypes = [ptr, C.POINTER(_Segment), u32, C.POINTER(ptr)]
    lib.hso_lab_release_segment.argtypes = [ptr, C.c_int]
    lib.hso_lab_transfer.argtypes = [ptr, u32, C.POINTER(_Slice), u32, C.POINTER(_Slice), C.POINTER(_Range),
                                     u32, u32, u32, u32, u32, u32, C.POINTER(u64)]
    compact_args = list(lib.hso_lab_transfer.argtypes)
    compact_args[5] = ptr
    lib.hso_lab_transfer_compact.argtypes = compact_args
    if hasattr(lib, "hso_lab_transfer_compact_timed"):
        lib.hso_lab_transfer_compact_timed.argtypes = [*compact_args, C.POINTER(u64)]
    lib.hso_urma_coherent_cpu_acquire.argtypes = []
    lib.hso_urma_coherent_cpu_acquire.restype = None
    return lib


@dataclass
class Region:
    endpoint: object
    handle: object
    size: int
    wire: str | None
    imported: bool
    backing: object

    def close(self):
        if self.handle:
            if self.endpoint.lib.hso_lab_release_segment(self.handle, int(self.imported)):
                _quarantined.append(self)
                raise DrainError("URMA segment release unconfirmed")
            self.endpoint.live -= 1
            self.backing = self.handle = None


def pinned_slab(size):
    import torch

    slab = torch.empty(size + PAGESIZE - 1, dtype=torch.uint8, pin_memory=True)
    slab = slab.narrow(0, -slab.data_ptr() % PAGESIZE, size)
    slab.zero_()
    return slab


class Endpoint:
    def __init__(self, config, *, _test_provider=False):
        if config.get("coherent_host") is not True:
            raise ValueError("verify host DMA coherence before enabling direct reads or writes")
        self.lib = _load(config["library"])
        if hasattr(self.lib, "hso_lab_mock_only") != _test_provider:
            raise RuntimeError("test and hardware libraries must be kept separate")
        self.options = options(config)
        self.tp_type = config.get("tp_type", "rtp")
        self.compact = config.get("compact_io", True)
        if self.tp_type not in ("rtp", "ctp") or type(self.compact) is not bool:
            raise ValueError("invalid endpoint transport or compact_io")
        self._stats = (C.c_uint64 * len(NATIVE_COUNTERS))()
        self._args = (*self.options.values(), self._stats)
        self._submit = self.lib.hso_lab_transfer
        self.validation = None
        if self.compact:
            self._submit = self.lib.hso_lab_transfer_compact
            if hasattr(self.lib, "hso_lab_transfer_compact_timed"):
                self._submit = self.lib.hso_lab_transfer_compact_timed
                self.validation = C.c_uint64()
                self._args += (C.byref(self.validation),)
        self.ctx, self.live, self.lane = C.c_void_p(), 0, None
        info = C.create_string_buffer(128)
        eid = config["eid_index"]
        if type(eid) is not int or not 0 <= eid < 2**32:
            raise ValueError("expected a local EID index")
        rc = self.lib.hso_lab_open(config["device"].encode(), eid, self.options["depth"],
                                   self.options["max_sge"], C.byref(self.ctx), info)
        if rc:
            if self.ctx:
                self.close()
            raise OSError(f"cannot create URMA connection ({rc})")
        self.info = info.raw.hex()

    def connect(self, peer):
        data = bytes.fromhex(peer)
        if len(data) != 128 or self.lane:
            raise ValueError("invalid peer connection")
        rc = self.lib.hso_lab_connect_tp(self.ctx, C.create_string_buffer(data), int(self.tp_type == "ctp"))
        self.lane = self.lib.hso_lab_lane(self.ctx) if not rc else None
        if not self.lane:
            raise OSError(f"URMA peer import failed ({rc})")

    def register(self, data, kind):
        if hasattr(data, "data_ptr"):
            if not data.is_pinned() or not data.is_contiguous() or data.element_size() != 1:
                raise ValueError("destination must be contiguous, pinned host bytes")
            address, size = data.data_ptr(), data.numel()
        else:
            array = np.frombuffer(data, dtype=np.uint8)
            address, size = int(array.ctypes.data), array.size
        handle, seg = C.c_void_p(), _Segment()
        token = secrets.randbelow(2**32 - 1) + 1 if kind else 0
        rc = self.lib.hso_lab_register(self.ctx, address, size, token, kind, C.byref(seg), C.byref(handle))
        wire = _WIRE.pack(bytes(seg.eid), seg.uasid, seg.token_id, seg.va, seg.length, seg.attr, seg.token)
        return self._region(handle, size, wire.hex() if kind else None, False, data, rc)

    def imported(self, wire, size, kind):
        eid, *fields = _WIRE.unpack(bytes.fromhex(wire))
        seg = _Segment((C.c_uint8 * 16)(*eid), *fields)
        if seg.length != size or not seg.token or not size:
            raise ValueError("incorrect URMA segment length or authorization")
        handle = C.c_void_p()
        rc = self.lib.hso_lab_import(self.ctx, C.byref(seg), kind, C.byref(handle))
        return self._region(handle, size, None, True, None, rc)

    def _region(self, handle, size, wire, imported, data, rc):
        region = Region(self, handle, size, wire, imported, data)
        self.live += int(bool(handle))
        if rc or not handle:
            region.close()
            raise OSError(f"URMA segment registration or import failed ({rc})")
        return region

    def transfer(self, read, sources, destination, ranges, *, offset=0, capacity=None):
        start = perf_counter_ns()
        capacity = destination.size - offset if capacity is None else capacity
        if offset < 0 or capacity <= 0 or offset + capacity > destination.size:
            raise ValueError("invalid destination slice")
        dst = _Slice(destination.handle, offset, capacity)
        if self.compact:
            src = getattr(sources, "native", None)
            if src is None:
                src = (_Slice * len(sources))(*[b.native for b in sources])
            # Keep a private snapshot across ctypes' GIL release and the validation/post boundary.
            rows = np.array(ranges, dtype=np.uint32, order="C", copy=True)
            if rows.ndim != 2 or rows.shape[1] != 4:
                raise ValueError("expected four columns per range")
            pieces, count = rows.ctypes.data, len(rows)
        else:
            src = (_Slice * len(sources))(*((b.region.handle, b.offset, b.size) for b in sources))
            pieces = (_Range * len(ranges))(*((off, out, n, i, 0) for i, off, out, n in ranges))
            count = len(pieces)
        native = perf_counter_ns()
        rc = self._submit(self.lane, int(read), src, len(src), C.byref(dst), pieces, count, *self._args)
        finished = perf_counter_ns()
        if rc > 0:
            raise DrainError(f"URMA completion or acceptance unknown ({rc})")
        if rc < 0:
            raise OSError(f"URMA request failed ({rc})")
        return dict(zip(NATIVE_COUNTERS, self._stats), marshal_ns=native - start, native_ns=finished - native,
                    write_unpack_ns=0)

    def visible(self):
        self.lib.hso_urma_coherent_cpu_acquire()

    def close(self):
        if self.live or (self.ctx and self.lib.hso_lab_close(self.ctx)):
            _quarantined.append(self)
            raise DrainError("URMA endpoint still owns resources")
        self.ctx = self.lane = None
