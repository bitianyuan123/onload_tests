"""Shared destination binder for receiver-initiated staged, GPU and background reads."""

import ctypes as C
from dataclasses import dataclass
from functools import partial
from threading import RLock

from .bar1_read import Bar1ReadPool
from .ops import DrainError, _quarantined
from .registered_transport import BindRejected, BindUnsupported, _confirm_release
from .urma_host_cache import LANE, _pointer
from .urma_pull import open_read_session


@dataclass(frozen=True, slots=True)
class GpuReadGrant:
    destinations: object
    release: object
    address: int
    nbytes: int


class _LaneHead(C.Structure):
    _fields_ = [("send", C.c_void_p), ("peer", C.c_void_p), ("cq", C.c_void_p)]


def _validate_lanes(lanes, fill):
    if not lanes or (fill is not None and set(lanes) != set(fill)):
        raise ValueError("READ foreground and fill need the same rail names")
    jets, cqs = set(), set()
    for capsule in (*lanes.values(), *(fill or {}).values()):
        head = _LaneHead.from_address(_pointer(capsule, LANE))
        if not head.send or not head.peer or not head.cq or head.send in jets or head.cq in cqs:
            raise ValueError("READ lanes require distinct Jetty and completion queues")
        jets.add(head.send)
        cqs.add(head.cq)


class NativePullBinder:
    """One binder per connection generation. PullTransport serializes each queue group."""

    def __init__(self, importer, *, generation, is_live, wait_activity, wait_reusable, confirm_drained,
                 max_wr_bytes, queue_depth, borrow_gpu=None, fill_lanes=None, fill_options=None,
                 map_bar1=None, bar1_max_bytes=0, **options):
        if (type(generation) is not int or not 0 < generation < 1 << 63
                or not all(callable(fn) for fn in (is_live, wait_activity, wait_reusable, confirm_drained))
                or (borrow_gpu is not None and not callable(borrow_gpu))):
            raise ValueError("READ requires a generation, local authority and completion callbacks")
        self._options = dict(options, max_wr_bytes=max_wr_bytes, queue_depth=queue_depth)
        self._fill_options = dict(self._options, **(fill_options or {}))
        allowed = {"max_wr_bytes", "queue_depth", "max_dst_sge", "post_chain", "cq_batch", "spin_polls",
                   "stats", "native_default", "stripe_threshold_bytes", "timeout_s", "batch_routing", "zero_length_read_cqe"}
        if self._fill_options.keys() - allowed:
            raise ValueError("unsupported READ queue options")
        self._fill = None if fill_lanes is None else dict(fill_lanes)
        _validate_lanes(importer.lanes, self._fill)
        self._importer, self._rails = importer, tuple(importer.lanes)
        self._generation, self._live = generation, is_live
        self._wait, self._reuse, self._confirm = wait_activity, wait_reusable, confirm_drained
        if (map_bar1 is not None and borrow_gpu is not None) or (map_bar1 is None and bar1_max_bytes != 0):
            raise ValueError("choose one GPU READ provider and set the BAR1 budget only for map_bar1")
        self._bar1 = None if map_bar1 is None else Bar1ReadPool(importer, map_bar1, bar1_max_bytes)
        self._borrow = borrow_gpu
        self._lock = RLock()
        self._hosts = {}
        self._open = 0
        self._closed = self._unsafe = False

    def _check(self):
        if self._unsafe:
            raise DrainError("READ binder quarantined")
        if self._closed or self._live(self._generation) is not True:
            raise PermissionError("expired READ connection")

    def check_live(self):
        with self._lock:
            self._check()

    def _fail(self, resources, message, error):
        self._unsafe = True
        _quarantined.append((self, resources))
        raise DrainError(message) from error

    def register_host(self, kind, target):
        with self._lock:
            self._check()
            if kind not in ("staged", "fill") or (kind == "fill" and self._fill is None):
                raise ValueError("a dedicated fill queue is required for background READ")
            if kind in self._hosts:
                slab, handle, base, end = self._hosts[kind]
                if target is not slab or target.data_ptr() != base or target.nbytes != end - base:
                    raise ValueError("one fixed slab per host READ lane")
                return handle
            base = target.data_ptr()
            end = base + target.nbytes
            for _, _, other, limit in self._hosts.values():
                if other < end and base < limit:
                    raise ValueError("overlapping host READ slabs")
            try:
                handle = self._importer.register_host(target)
            except DrainError as exc:
                self._fail(target, "READ slab registration unresolved", exc)
            self._hosts[kind] = target, handle, base, end
            return handle

    def bar1_stats(self):
        with self._lock:
            return {} if self._bar1 is None else self._bar1.stats()

    def prepare_gpu(self, target, *, stream):
        with self._lock:
            self._check()
            if self._bar1 is None:
                raise BindUnsupported("prepare_gpu needs an authorized BAR1 mapper")
            self._gpu(target, stream)

    def _gpu(self, target, stream):
        if self._borrow is None and self._bar1 is None:
            raise BindUnsupported("site must provide a local GPU destination mapping")
        if (not target.is_cuda or not target.is_contiguous() or stream is None
                or target.device != stream.device or target.nbytes <= 0):
            raise ValueError("invalid GPU READ target or consumer stream")
        try:
            if self._bar1 is not None:
                slices = self._bar1.destinations(target, stream=stream, rails=self._rails, generation=self._generation)
                return GpuReadGrant(slices, lambda: None, target.data_ptr(), target.nbytes)
            grant = self._borrow(target, stream=stream, rails=self._rails, generation=self._generation)
        except (BindRejected, BindUnsupported):
            raise
        except BaseException as exc:
            self._fail((target, stream), "GPU destination loan outcome unknown", exc)
        if not isinstance(grant, GpuReadGrant) or not callable(grant.release):
            self._fail((target, grant), "unreleasable GPU READ grant", None)
        if (type(grant.address) is not int or grant.address != target.data_ptr()
                or type(grant.nbytes) is not int or grant.nbytes != target.nbytes):
            try:
                _confirm_release(grant.release)
            except BaseException as exc:
                self._fail((target, grant), "GPU grant mismatch and revocation unresolved", exc)
            raise PermissionError("GPU READ grant does not cover the requested tensor")
        return grant

    def __call__(self, view, target, *, kind, stream):
        with self._lock:
            self._check()
            if kind not in ("gpu", "staged", "fill") or (kind != "gpu" and stream is not None):
                raise ValueError("invalid READ target kind")
            args = dict(kind=kind, target=target, stream=stream)
            sizes = view.source_bytes
            cfg = self._fill_options if kind == "fill" else self._options
            grant = self._gpu(target, stream) if kind == "gpu" else None
            destinations = grant.destinations if grant else self.register_host(kind, target).destinations
            self._open += 1

            def release():
                with self._lock:
                    if grant is not None:
                        try:
                            _confirm_release(grant.release)
                        except BaseException as exc:
                            self._fail((target, grant), "GPU READ grant revocation unresolved", exc)
                    self._open -= 1

            try:
                reg = self._importer.bind(
                    view, destinations=destinations, destination_bytes=target.nbytes,
                    wait_activity=partial(self._wait, **args), confirm_drained=partial(self._confirm, **args),
                    release=release, lanes=self._fill if kind == "fill" else None)
                session = open_read_session(
                    reg, source_bytes=sizes, rails=self._rails, read_library=self._importer.library,
                    generation=self._generation, is_live=self._live, wait_reusable=partial(self._reuse, **args), **cfg)
            except DrainError as exc:
                self._fail((target, grant), "READ binding release unknown", exc)
            return session, self._generation

    def close(self):
        with self._lock:
            if self._unsafe:
                raise DrainError("READ binder needs an external drain")
            if self._open:
                raise BufferError("close active READ sessions first")
            self._closed = True
            if self._bar1 is not None:
                try:
                    self._bar1.close()
                except BaseException as exc:
                    self._fail(self._bar1, "BAR1 READ registration or holder still live", exc)
            while self._hosts:
                key = next(iter(self._hosts))
                try:
                    _confirm_release(self._hosts[key][1].close)
                except BaseException as exc:
                    self._fail(self._hosts, "READ slab still registered", exc)
                del self._hosts[key]
