"""CUDA destination holders and explicit consumer fences for A-initiated READ."""

from contextlib import contextmanager
import ctypes as C
from dataclasses import replace
import fcntl
import mmap
import os
from pathlib import Path
import re
from threading import RLock
from time import monotonic

from . import client_process
from .bar1_read import Bar1Window
from .ops import DrainError, _quarantined
from .providers import _installed_factory
from .registered_transport import BindRejected, BindUnsupported, _confirm_release


def _import_abi(capacity):
    class Import(C.Structure):
        _fields_ = [("fd", C.c_int), ("status", C.c_uint32), ("nents", C.c_uint32), ("reported", C.c_uint32),
                    ("pad", C.c_uint32), ("addresses", C.c_uint64 * capacity), ("lengths", C.c_uint64 * capacity)]

    size = C.sizeof(Import)
    if size >= 1 << 14:
        raise ValueError("DMA-BUF import argument exceeds ioctl size field")
    return Import, (3 << 30) | (size << 16) | (ord("D") << 8) | 1


_IMPORT_ABIS = {n: _import_abi(n) for n in (8, 1022)}
_Import, _IMPORT = _IMPORT_ABIS[8]
_RELEASE = (ord("D") << 8) | 2
_DMA_BUF_MMAP_SUPPORTED = 152
_DMA_BUF_FD = 1
_MAPPING_TYPE_PCIE = 1
_CURRENT_CONTEXT = 0
_FLUSH_TO_OWNER = 100


def _extent(arg, size, first, last):
    if arg.status or not 1 <= arg.nents == arg.reported <= len(arg.addresses):
        raise BindRejected("incomplete DMA-BUF mapping")
    start = cursor = arg.addresses[0]
    for i in range(arg.nents):
        if arg.addresses[i] != cursor or not arg.lengths[i]:
            raise BindRejected("nonlinear BAR1 mapping")
        cursor += arg.lengths[i]
    if (not 0 < first <= start < cursor <= last + 1 < 1 << 64 or cursor - start != size
            or start % (64 << 10) or (start - first) % mmap.PAGESIZE):
        raise BindRejected("DMA-BUF does not match the CUDA device BAR1 extent")
    return start - first


class _Cuda:
    def __init__(self, flush):
        try:
            self.lib = C.CDLL("libcuda.so.1")
            self.lib.cuCtxGetDevice.argtypes = [C.POINTER(C.c_int)]
            if flush:
                self.lib.cuFlushGPUDirectRDMAWrites.argtypes = [C.c_int, C.c_int]
        except (AttributeError, OSError) as exc:
            raise BindUnsupported("required CUDA driver API unavailable") from exc

    @contextmanager
    def select(self, target, stream):
        import torch

        if (not target.is_cuda or not target.is_contiguous() or stream is None
                or stream.device != target.device or target.nbytes <= 0):
            raise BindRejected("CUDA target and stream must be on the same device")
        with torch.cuda.device(target.device), torch.cuda.stream(stream):
            if torch.cuda.is_current_stream_capturing():
                raise BindUnsupported("direct GPU READ requires eager execution")
            device = C.c_int(-1)
            if self.lib.cuCtxGetDevice(C.byref(device)) or device.value != target.device.index:
                raise BindRejected("wrong active CUDA device")
            yield

    def export(self, target, single):
        try:
            export = self.lib.cuMemGetHandleForAddressRange
            export.argtypes = [C.POINTER(C.c_int), C.c_uint64, C.c_size_t, C.c_int, C.c_uint64]
            if not single:
                supported = C.c_int()
                query = self.lib.cuDeviceGetAttribute
                query.argtypes = [C.POINTER(C.c_int), C.c_int, C.c_int]
                if query(C.byref(supported), _DMA_BUF_MMAP_SUPPORTED, target.device.index) or supported.value != 1:
                    raise BindUnsupported("CUDA DMA-BUF mmap unavailable")
        except AttributeError as exc:
            raise BindUnsupported("CUDA DMA-BUF export unavailable") from exc
        fd = C.c_int(-1)
        flags = 0 if single else _MAPPING_TYPE_PCIE
        status = export(C.byref(fd), target.data_ptr(), target.nbytes, _DMA_BUF_FD, flags)
        if status or fd.value < 0:
            raise BindRejected(f"CUDA DMA-BUF export failed ({status})")
        return fd.value

    def pci_device(self, target):
        bus = C.create_string_buffer(32)
        self.lib.cuDeviceGetPCIBusId.argtypes = [C.c_char_p, C.c_int, C.c_int]
        if self.lib.cuDeviceGetPCIBusId(bus, len(bus), target.device.index):
            raise BindRejected("CUDA PCI address unavailable")
        bdf = bus.value.decode("ascii").lower()
        if not re.fullmatch(r"[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]", bdf):
            raise BindRejected("invalid CUDA PCI address")
        return Path("/sys/bus/pci/devices") / bdf

    def flush(self):
        if self.lib.cuFlushGPUDirectRDMAWrites(_CURRENT_CONTEXT, _FLUSH_TO_OWNER):
            raise DrainError("CUDA peer visibility not confirmed")


class _Mapping:
    def __init__(self, target):
        self.target = target
        self.fd = self.holder = self.mapping = None
        self.imported = False

    def open(self, cuda, import_abi):
        single = import_abi is not None
        target = self.target
        if target.data_ptr() % mmap.PAGESIZE or target.nbytes % mmap.PAGESIZE:
            raise BindRejected("pre-register a page-aligned whole CUDA slab")
        self.fd = cuda.export(target, single)
        if not single:
            self.mapping = mmap.mmap(self.fd, target.nbytes, flags=mmap.MAP_SHARED,
                                     prot=mmap.PROT_READ | mmap.PROT_WRITE)
            return
        pci = cuda.pci_device(target)
        bounds = (pci / "resource").read_text().splitlines()[1].split()
        first, last = (int(x, 16) for x in bounds[:2])
        self.holder = os.open("/dev/dmabuf_import", os.O_RDWR | os.O_CLOEXEC)
        fcntl.flock(self.holder, fcntl.LOCK_EX | fcntl.LOCK_NB)
        argument, command = import_abi
        arg = argument(fd=self.fd)
        self.imported = True
        fcntl.ioctl(self.holder, command, arg)
        offset = _extent(arg, target.nbytes, first, last)
        # The experimental holder has one global slot. Never accept a caller-supplied physical address.
        fd = os.open(pci / "resource1", os.O_RDWR | os.O_SYNC | os.O_CLOEXEC)
        try:
            self.mapping = mmap.mmap(fd, target.nbytes, flags=mmap.MAP_SHARED,
                                     prot=mmap.PROT_READ | mmap.PROT_WRITE, offset=offset)
        finally:
            os.close(fd)

    def release(self):
        if self.mapping is not None:
            self.mapping.close()
            self.mapping = None
        if self.imported:
            fcntl.ioctl(self.holder, _RELEASE)
            self.imported = False
        if self.holder is not None:
            os.close(self.holder)
            self.holder = None
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None
        self.target = None


class _Gpu:
    def __init__(self, cuda, mapper, import_abi, flush):
        self._cuda, self._mapper, self._import_abi, self._flush = cuda, mapper, import_abi, flush
        self._windows = {}
        self._process = client_process.epoch
        self._lock = RLock()
        self._unsafe = self._closed = False

    def _check(self):
        if self._closed or self._unsafe or self._process is not client_process.epoch:
            raise DrainError("BAR1 holder unavailable")

    def _fail(self, holder, cause):
        self._unsafe = True
        _quarantined.append((self, holder))
        raise DrainError("BAR1 access or release unresolved") from cause

    def _open_window(self, target, stream, rails, generation):
        if self._mapper is not None:
            window = self._mapper.map_bar1(target, stream=stream, rails=rails, generation=generation)
            if not isinstance(window, Bar1Window) or not callable(window.release):
                self._fail(window, None)
            return window
        if self._import_abi is not None and self._windows:
            raise BindRejected("single-window holder is busy, use one pre-registered GPU slab")
        holder = _Mapping(target)
        try:
            holder.open(self._cuda, self._import_abi)
            va = C.addressof(C.c_ubyte.from_buffer(holder.mapping))
            return Bar1Window(target.device, generation, target.data_ptr(), va, target.nbytes, holder.release)
        except BaseException as exc:
            try:
                holder.release()
            except BaseException as release:
                self._fail(holder, release)
            if isinstance(exc, (BindUnsupported, BindRejected)):
                raise
            raise BindRejected("CUDA DMA-BUF mapping rejected") from exc

    def map_bar1(self, target, *, stream, rails, generation):
        with self._lock:
            self._check()
            window = None
            try:
                with self._cuda.select(target, stream):
                    if self._flush and not self._windows:
                        self._cuda.flush()
                    window = self._open_window(target, stream, rails, generation)
            except (BindRejected, BindUnsupported):
                raise
            except BaseException as exc:
                self._fail((target, stream, window), exc)
            key = id(window)
            if key in self._windows:
                self._fail(window, None)
            self._windows[key] = (target, window)

            def release():
                with self._lock:
                    self._check()
                    if key not in self._windows:
                        return
                    try:
                        _confirm_release(window.release)
                    except BaseException as exc:
                        self._fail(window, exc)
                    del self._windows[key]

            return replace(window, release=release)

    def _barrier(self, kind, target, stream, timeout_s, *, after):
        with self._lock:
            self._check()
            try:
                deadline = monotonic() + timeout_s
                start, size = target.data_ptr(), target.nbytes
                if kind != "gpu" or not any(
                        w.device == target.device and w.cuda_base <= start and start + size <= w.cuda_base + w.nbytes
                        for _, w in self._windows.values()):
                    raise DrainError("GPU destination outside active BAR1 loan")
                with self._cuda.select(target, stream):
                    if after and self._flush:
                        self._cuda.flush()
                    else:
                        while not stream.query():
                            if monotonic() >= deadline:
                                raise TimeoutError("CUDA consumer still owns the target")
                            os.sched_yield()
                        stream.synchronize()
                if monotonic() >= deadline:
                    raise TimeoutError("CUDA fence deadline exceeded")
            except BaseException as exc:
                self._fail((target, stream), exc)

    def wait_reusable(self, *, kind, target, stream, timeout_s):
        self._barrier(kind, target, stream, timeout_s, after=False)

    def confirm_drained(self, *, kind, target, stream, timeout_s):
        self._barrier(kind, target, stream, timeout_s, after=True)

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._check()
            if self._windows:
                raise BufferError("close GPU bindings and deregister all windows first")
            if self._mapper is not None:
                try:
                    _confirm_release(self._mapper.close)
                except BaseException as exc:
                    self._fail(self._mapper, exc)
            self._closed = True


def open_gpu(options):
    if not isinstance(options, dict) or options.keys() - {"provider", "options", "visibility", "validated_stream_sync"}:
        raise ValueError("invalid CUDA mapping configuration")
    name, settings = options.get("provider"), options.get("options", {})
    visibility = options.get("visibility", "flush")
    if (type(name) is not str or not name or not isinstance(settings, dict)
            or visibility not in ("flush", "stream-sync")
            or options.get("validated_stream_sync", False) is not (visibility == "stream-sync")):
        raise ValueError("select a BAR1 provider and an explicitly validated visibility mode")
    import_abi = None
    if name == "dmabuf-single":
        if settings.keys() - {"exclusive", "import_sg_capacity"} or settings.get("exclusive") is not True:
            raise ValueError("the legacy holder needs exclusive use of a single window")
        capacity = settings.get("import_sg_capacity", 8)
        if type(capacity) is not int or capacity not in _IMPORT_ABIS:
            raise ValueError("select the installed DMA-BUF import ABI (8 or 1022 entries)")
        import_abi = _IMPORT_ABIS[capacity]
    if name == "dmabuf-mmap" and settings:
        raise ValueError("unexpected DMA-BUF mmap options")
    cuda = _Cuda(visibility == "flush")
    mapper = None
    if name not in ("dmabuf-mmap", "dmabuf-single"):
        mapper = _installed_factory("hisparse_onload.bar1_mappers", name)(options=dict(settings))
        if not all(callable(getattr(mapper, method, None)) for method in ("map_bar1", "close")):
            raise TypeError("expected a BAR1 mapping provider and close callback")
    return _Gpu(cuda, mapper, import_abi, visibility == "flush")
