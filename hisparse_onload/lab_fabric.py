"""Dedicated, synchronous Lab data plane. One SQ/JFC and one issuer per session."""

import ctypes as C
from dataclasses import dataclass, field
from errno import EIO
from mmap import PAGESIZE
from os import environ
import secrets
import struct
import sys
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
_HELLO = 128
_BOND_HEADER = struct.Struct("!4sBBBI")
_JETTY_LIMIT = 64 << 10
# Leave room in the 4 MiB control frame for 4096 hex-encoded grants and their bindings.
_SEGMENT_LIMIT = 384


def unpack_grant(wire, bonding):
    if not isinstance(wire, str) or len(wire) > 2 * (_WIRE.size + _SEGMENT_LIMIT):
        raise ValueError("invalid segment description")
    raw = bytes.fromhex(wire)
    if len(raw) < _WIRE.size or (len(raw) > _WIRE.size) != bonding:
        raise ValueError("invalid segment description")
    return _WIRE.unpack_from(raw), raw[_WIRE.size:]


def _export_context(fn, capacity, *args):
    buf, size = C.create_string_buffer(capacity), C.c_uint32()
    rc = fn(*args, buf, capacity, C.byref(size))
    if rc or not 0 < size.value <= capacity:
        raise OSError(-rc if rc < 0 else EIO, "invalid UMDK bonding context export")
    return buf[:size.value]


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


class _Split(C.Structure):
    _fields_ = [("tails", C.c_void_p), ("workspace", C.c_void_p), ("logical_count", C.c_uint32),
                ("capacity", C.c_uint32), ("extra_rows", C.c_uint32), ("plan_ns", C.c_uint64)]


def _source_vector(sources):
    vector = _Slice * len(sources)
    entries = [b.native for b in sources]
    if entries and type(entries[0]) is bytes:
        return vector.from_buffer_copy(b"".join(entries))
    return vector(*entries)


def _immutable_rows(rows):
    if (type(rows) is not np.ndarray or rows.flags.writeable or rows.ndim != 2 or rows.shape[1] != 4
            or rows.dtype != np.uint32 or not rows.flags.c_contiguous or not rows.flags.aligned):
        return None
    base = rows.base
    if type(base) is np.ndarray:
        base = base.base
    return base if type(base) is bytes and len(base) == rows.nbytes else None


class _Range(C.Structure):
    _fields_ = [("src", C.c_uint64), ("dst", C.c_uint64), ("length", C.c_uint64),
                ("source_index", C.c_uint32), ("reserved", C.c_uint32)]


def _load(path):
    lib = C.CDLL(path)
    ptr, u32, u64 = C.c_void_p, C.c_uint32, C.c_uint64
    lib.hso_lab_open.argtypes = [C.c_char_p, u32, u32, u32, C.POINTER(ptr), ptr]
    lib.hso_lab_connect_tp.argtypes = [ptr, ptr, u32]
    if hasattr(lib, "hso_lab_open_bonding"):
        lib.hso_lab_bonding_abi.argtypes = []
        lib.hso_lab_bonding_abi.restype = u32
        lib.hso_lab_open_bonding.argtypes = [C.c_char_p, u32, u32, u32, u32, C.POINTER(ptr), ptr]
        lib.hso_lab_export_jetty.argtypes = [ptr, ptr, u32, C.POINTER(u32)]
        lib.hso_lab_import_jetty.argtypes = [ptr, ptr, ptr, u32]
        lib.hso_lab_export_read.argtypes = [ptr, C.POINTER(_Segment), ptr, u32, C.POINTER(u32)]
        lib.hso_lab_import_read.argtypes = [ptr, C.POINTER(_Segment), ptr, u32, C.POINTER(ptr)]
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
        if hasattr(lib, "hso_lab_transfer_compact_split_timed"):
            lib.hso_lab_transfer_compact_split_timed.argtypes = [*compact_args, C.POINTER(u64),
                                                                  C.POINTER(_Split)]
    lib.hso_urma_coherent_cpu_acquire.argtypes = []
    lib.hso_urma_coherent_cpu_acquire.restype = None
    return lib


@dataclass
class Region:
    endpoint: object
    handle: object
    size: int
    wire: str | None = field(repr=False)
    imported: bool
    backing: object = field(repr=False)
    _uncertain: bool = field(default=False, init=False)

    def _isolate(self):
        self._uncertain = True
        _quarantined.append(self)

    def close(self):
        if self._uncertain:
            raise DrainError("URMA segment already quarantined")
        if not self.handle:
            return
        try:
            rc = self.endpoint.lib.hso_lab_release_segment(self.handle, int(self.imported))
            if rc:
                raise OSError(-rc, "URMA segment release failed")
        except BaseException as exc:
            self._isolate()
            raise DrainError("URMA segment release unconfirmed") from exc
        self.endpoint._regions.pop(id(self))
        self.backing = self.handle = self.wire = None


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
        self.bonding_context = config.get("bonding_context", False)
        if type(self.bonding_context) is not bool or ("priority" in config and not self.bonding_context):
            raise ValueError("priority requires explicit bonding_context=true")
        self._bond_header = b""
        self.bonding_stats = {}
        if self.bonding_context:
            priority = config.get("priority", 0)
            if self.tp_type != "ctp" or type(priority) is not int or not 0 <= priority <= 15:
                raise ValueError("bonding requires CTP and a priority from 0 to 15")
            if not hasattr(self.lib, "hso_lab_open_bonding"):
                raise RuntimeError("build the URMA transport with HISPARSE_WITH_LAB_BONDING=ON")
            self._bond_header = _BOND_HEADER.pack(b"BND1", priority, C.sizeof(C.c_void_p),
                                                   int(sys.byteorder == "big"), self.lib.hso_lab_bonding_abi())
        fast = environ.get("HISPARSE_LAB_FAST_BINDINGS", "0")
        if fast not in ("0", "1"):
            raise ValueError("HISPARSE_LAB_FAST_BINDINGS requires 0 or 1")
        self.fast_bindings = self.compact and fast == "1"
        self.fast_reads = self.borrowed_plans = 0
        self._stats = (C.c_uint64 * len(NATIVE_COUNTERS))()
        self._args = (*self.options.values(), self._stats)
        self._submit = self.lib.hso_lab_transfer
        self.validation = None
        self.split = None
        if self.compact:
            self._submit = self.lib.hso_lab_transfer_compact
            if hasattr(self.lib, "hso_lab_transfer_compact_timed"):
                self._submit = self.lib.hso_lab_transfer_compact_timed
                self.validation = C.c_uint64()
                self._args += (C.byref(self.validation),)
                if config.get("pool_split_bindings") and hasattr(self.lib, "hso_lab_transfer_compact_split_timed"):
                    self.split = _Split()
        self.ctx, self._regions, self.lane = C.c_void_p(), {}, None
        info = C.create_string_buffer(_HELLO)
        eid = config["eid_index"]
        if type(eid) is not int or not 0 <= eid < 2**32:
            raise ValueError("expected a local EID index")
        args = (config["device"].encode(), eid, self.options["depth"], self.options["max_sge"])
        if self.bonding_context:
            rc = self.lib.hso_lab_open_bonding(*args, priority, C.byref(self.ctx), info)
        else:
            rc = self.lib.hso_lab_open(*args, C.byref(self.ctx), info)
        if rc:
            if self.ctx:
                self.close()
            raise OSError(f"cannot create URMA connection ({rc})")
        try:
            desc = (_export_context(self.lib.hso_lab_export_jetty, _JETTY_LIMIT, self.ctx)
                    if self.bonding_context else b"")
            self.info = (info.raw + self._bond_header + desc).hex()
            if self.bonding_context:
                self.bonding_stats.update(direct_bonding_context=1, direct_bonding_priority=priority,
                                          direct_bonding_jetty_bytes=len(desc), direct_bonding_peer_jetty_bytes=0,
                                          direct_bonding_segments=0, direct_bonding_segment_bytes=0,
                                          direct_bonding_segment_max_bytes=0)
        except BaseException:
            self.close()
            raise

    @property
    def live(self):
        return len(self._regions)

    def connect(self, peer):
        if self.lane or not isinstance(peer, str) or len(peer) > 2 * (_HELLO + _BOND_HEADER.size + _JETTY_LIMIT):
            raise ValueError("invalid peer connection")
        data = bytes.fromhex(peer)
        if self.bonding_context:
            offset = _HELLO + _BOND_HEADER.size
            if len(data) <= offset or data[_HELLO:offset] != self._bond_header:
                raise ValueError("incompatible bonding context, ABI or priority")
            rc = self.lib.hso_lab_import_jetty(self.ctx, C.create_string_buffer(data[:_HELLO]),
                                               C.create_string_buffer(data[offset:]), len(data) - offset)
        else:
            if len(data) != _HELLO:
                raise ValueError("invalid peer connection")
            rc = self.lib.hso_lab_connect_tp(self.ctx, C.create_string_buffer(data), int(self.tp_type == "ctp"))
        self.lane = self.lib.hso_lab_lane(self.ctx) if not rc else None
        if not self.lane:
            raise OSError(f"URMA peer import failed ({rc})")
        if self.bonding_context:
            self.bonding_stats["direct_bonding_peer_jetty_bytes"] = len(data) - offset

    def register(self, data, kind):
        if hasattr(data, "data_ptr"):
            if not data.is_pinned() or not data.is_contiguous() or data.element_size() != 1:
                raise ValueError("destination must be contiguous, pinned host bytes")
            address, size = data.data_ptr(), data.numel()
        else:
            array = np.frombuffer(data, dtype=np.uint8)
            address, size = int(array.ctypes.data), array.size
        return self._register(address, size, kind, data)

    def register_pool(self, base: int, size: int, guard: object) -> Region:
        if getattr(guard, "base", None) != base or getattr(guard, "size", None) != size:
            raise ValueError("expected the exact SDK mapping length and page-aligned base")
        return self.register_pool_slice(base, size, guard)

    def register_pool_slice(self, base: int, size: int, guard: object) -> Region:
        origin = getattr(guard, "base", None)
        length = getattr(guard, "size", None)
        if (any(type(n) is not int or n <= 0 for n in (origin, length, base, size))
                or origin % PAGESIZE or origin + length >= 1 << (8 * C.sizeof(C.c_void_p))
                or base % PAGESIZE or base < origin or base + size > origin + length
                or (size % PAGESIZE and base + size != origin + length)):
            raise ValueError("expected a page-bounded slice within the SDK mapping")
        return self._register(base, size, READ, guard)

    def _register(self, address, size, kind, backing):
        if self.bonding_context and kind not in (LOCAL, READ):
            raise ValueError("bonding supports only READ")
        seg = _Segment()
        token = secrets.randbelow(2**32 - 1) + 1 if kind else 0
        region = self._region(size, False, backing, self.lib.hso_lab_register, address, size, token, kind, C.byref(seg))
        try:
            if kind:
                grant = _WIRE.pack(bytes(seg.eid), seg.uasid, seg.token_id, seg.va, seg.length, seg.attr, seg.token)
                if self.bonding_context:
                    grant += _export_context(self.lib.hso_lab_export_read, _SEGMENT_LIMIT, region.handle, C.byref(seg))
                region.wire = grant.hex()
            return region
        except BaseException:
            region.close()
            raise

    def imported(self, wire, size, kind):
        (eid, *fields), desc = unpack_grant(wire, self.bonding_context)
        seg = _Segment((C.c_uint8 * 16)(*eid), *fields)
        if seg.length != size or not seg.token or not size:
            raise ValueError("incorrect URMA segment length or authorization")
        if self.bonding_context:
            if kind != READ:
                raise ValueError("bonding supports only READ")
            region = self._region(size, True, None, self.lib.hso_lab_import_read, C.byref(seg),
                                  C.create_string_buffer(desc), len(desc))
            stats = self.bonding_stats
            stats["direct_bonding_segments"] += 1
            stats["direct_bonding_segment_bytes"] += len(desc)
            stats["direct_bonding_segment_max_bytes"] = max(stats["direct_bonding_segment_max_bytes"], len(desc))
            return region
        return self._region(size, True, None, self.lib.hso_lab_import, C.byref(seg), kind)

    def _region(self, size, imported, backing, operation, *args):
        region = Region(self, C.c_void_p(), size, None, imported, backing)
        self._regions[id(region)] = region
        try:
            rc = operation(self.ctx, *args, C.byref(region.handle))
        except BaseException as exc:
            region._isolate()
            raise DrainError("URMA segment creation unconfirmed") from exc
        if rc or not region.handle:
            if region.handle:
                region.close()
            else:
                self._regions.pop(id(region))
            action = "import" if imported else "registration"
            raise OSError(-rc if rc < 0 else EIO, f"URMA segment {action} failed")
        return region

    def transfer(self, read, sources, destination, ranges, *, offset=0, capacity=None):
        start = perf_counter_ns()
        capacity = destination.size - offset if capacity is None else capacity
        if offset < 0 or capacity <= 0 or offset + capacity > destination.size:
            raise ValueError("invalid destination slice")
        dst = _Slice(destination.handle, offset, capacity)
        fast = self.fast_bindings and read
        if self.compact:
            src = getattr(sources, "native", None)
            if src is None:
                src = _source_vector(sources)
            # ctypes drops the GIL. Only borrow a complete immutable bytes allocation.
            pieces = _immutable_rows(ranges) if fast else None
            if pieces is not None:
                count = len(pieces) // 16
            else:
                rows = np.array(ranges, dtype=np.uint32, order="C", copy=True)
                if rows.ndim != 2 or rows.shape[1] != 4:
                    raise ValueError("expected four columns per range")
                pieces, count = rows.ctypes.data, len(rows)
        else:
            src = (_Slice * len(sources))(*((b.region.handle, b.offset, b.size) for b in sources))
            pieces = (_Range * len(ranges))(*((off, out, n, i, 0) for i, off, out, n in ranges))
            count = len(pieces)
        tails = getattr(sources, "tails", None) if self.split is not None else None
        if tails is not None:
            split = self.split
            split.tails, split.logical_count = tails.ctypes.data, len(tails)
            required = min(count * 2, 65536)
            if split.capacity < required:
                capacity_rows = 1 << (required - 1).bit_length()
                self._pool_workspace = np.empty((capacity_rows, 4), dtype=np.uint32)
                split.workspace = self._pool_workspace.ctypes.data
                split.capacity = capacity_rows
            native = perf_counter_ns()
            rc = self.lib.hso_lab_transfer_compact_split_timed(
                self.lane, int(read), src, len(src), C.byref(dst), pieces, count, *self._args, C.byref(split))
        else:
            native = perf_counter_ns()
            rc = self._submit(self.lane, int(read), src, len(src), C.byref(dst), pieces, count, *self._args)
        finished = perf_counter_ns()
        if rc > 0:
            raise DrainError(f"URMA completion or acceptance unknown ({rc})")
        if rc < 0:
            raise OSError(f"URMA request failed ({rc})")
        if fast:
            self.fast_reads += 1
            self.borrowed_plans += type(pieces) is bytes
        return dict(zip(NATIVE_COUNTERS, self._stats), marshal_ns=native - start, native_ns=finished - native,
                    write_unpack_ns=0)

    def visible(self):
        self.lib.hso_urma_coherent_cpu_acquire()

    def close(self):
        if self.live or (self.ctx and self.lib.hso_lab_close(self.ctx)):
            _quarantined.append(self)
            raise DrainError("URMA endpoint still owns resources")
        self.ctx = self.lane = None
