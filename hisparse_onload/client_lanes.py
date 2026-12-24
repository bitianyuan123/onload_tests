"""A-side RM queues for the read-only endpoints carried by DataSystem grants."""

import ctypes as C
import os
import secrets

from . import client_process
from .ops import DrainError, _quarantined
from .registered_transport import BindRejected, BindUnsupported
from .urma_host_cache import CONTEXT, LANE, _WIRE


class _Config(C.Structure):
    _fields_ = [("device", C.c_char * 64), ("local_eid", C.c_uint8 * 16), ("peer_eid", C.c_uint8 * 16)] + [
        (field, C.c_uint32) for field in ("check_local", "eid_index", "peer_uasid", "jetty_id", "jetty_token",
                                         "local_token", "max_wr_bytes", "depth", "max_sge", "priority", "fill",
                                         "init_urma")]


class _Rail(C.Structure):
    _fields_ = [(field, C.c_void_p) for field in ("handle", "context", "lane", "fill")]


def _uint(value, minimum=0, maximum=0xffffffff):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("invalid client lane integer")
    return value


def _eid(value):
    if isinstance(value, str) and len(value) == 32:
        value = bytes.fromhex(value)
    if type(value) is not bytes or len(value) != 16 or not any(value):
        raise ValueError("expected a nonzero 16-byte EID")
    return value


def _peers(endpoints, names):
    if isinstance(endpoints, dict) and endpoints.keys() == set(names):
        endpoints = [endpoints[name] for name in names]
    if not isinstance(endpoints, (tuple, list)) or len(endpoints) != len(names):
        raise ValueError("expected one remote endpoint per configured device")
    result = []
    for i, peer in enumerate(endpoints):
        if (not isinstance(peer, dict) or _uint(peer.get("index", i)) != i
                or not {"eid", "uasid", "jetty_id", "jetty_token"} <= peer.keys()):
            raise ValueError("invalid or out-of-order DS READ endpoint")
        eid, uasid = _eid(peer["eid"]), _uint(peer["uasid"])
        if "segment" in peer:
            wire = peer["segment"]
            if type(wire) is not bytes or len(wire) != _WIRE.size or _WIRE.unpack(wire)[:2] != (eid, uasid):
                raise BindRejected("segment does not belong to the authorized endpoint")
        result.append((eid, uasid, _uint(peer["jetty_id"], 1), _uint(peer["jetty_token"], 1)))
    if len({p[:3] for p in result}) != len(names):
        raise BindRejected("duplicate remote Jetty")
    return tuple(result)


def _local(device):
    if (not isinstance(device, dict) or set(device) - {"device", "eid_index", "eid", "priority"}
            or not isinstance(device.get("device"), str)):
        raise ValueError("invalid local UDMA configuration")
    name = device["device"].encode("ascii")
    if not name or len(name) >= 64 or b"\0" in name:
        raise ValueError("invalid device name")
    eid = _eid(device["eid"]) if "eid" in device else None
    return name, _uint(device.get("eid_index")), eid, _uint(device.get("priority", 0), 0, 15)


def _capsule(ptr, key):
    create = C.pythonapi.PyCapsule_New
    create.argtypes, create.restype = [C.c_void_p, C.c_char_p, C.c_void_p], C.py_object
    return create(ptr, key, None)


class ClientLanes:
    """The caller drains sessions and releases local and remote registrations before close."""

    def __init__(self, library, *, devices, endpoints, max_wr_bytes, queue_depth, max_dst_sge=1, fill=False,
                 init_urma=True, gpu_wait_reusable=None, gpu_confirm_drained=None):
        if (not isinstance(devices, dict) or not 1 <= len(devices) <= 4
                or any(type(k) is not str or not k for k in devices)
                or type(fill) is not bool or type(init_urma) is not bool):
            raise ValueError("expected one to four named client devices")
        if not ((gpu_wait_reusable is None and gpu_confirm_drained is None)
                or (callable(gpu_wait_reusable) and callable(gpu_confirm_drained))):
            raise ValueError("both GPU consumer and visibility fences are required")
        self._gpu_wait, self._gpu_confirm = gpu_wait_reusable, gpu_confirm_drained
        self._process = client_process.epoch
        self._closed = self._unsafe = False
        self._names = tuple(sorted(devices))
        self._peers = _peers(endpoints, self._names)
        local = [_local(devices[name]) for name in self._names]
        if len({dev[0] for dev in local}) != len(local):
            raise ValueError("independent UDMA rails require distinct devices")
        settings = dict(max_wr_bytes=_uint(max_wr_bytes, 1), depth=_uint(queue_depth, 1),
                        max_sge=_uint(max_dst_sge, 1, 6), fill=int(fill), init_urma=int(init_urma))
        self._lib = library
        try:
            library.hso_urma_client_open.argtypes = [C.POINTER(_Config), C.POINTER(_Rail)]
            library.hso_urma_client_open.restype = C.c_int
            library.hso_urma_client_close.argtypes = [C.POINTER(_Rail)]
            library.hso_urma_client_close.restype = C.c_int
            library.hso_urma_coherent_cpu_acquire.argtypes = []
            library.hso_urma_coherent_cpu_acquire.restype = None
        except AttributeError as exc:
            raise BindUnsupported("rebuild the native URMA library with client lanes") from exc
        self._handles = []
        self.lanes, self.contexts = {}, {}
        self.fill_lanes = {} if fill else None
        try:
            for i, (name, dev, peer) in enumerate(zip(self._names, local, self._peers, strict=True)):
                device, index, eid, priority = dev
                config = _Config(device=device, eid_index=index, check_local=int(eid is not None),
                                 local_eid=(C.c_uint8 * 16).from_buffer_copy(eid or bytes(16)),
                                 peer_eid=(C.c_uint8 * 16).from_buffer_copy(peer[0]), peer_uasid=peer[1],
                                 jetty_id=peer[2], jetty_token=peer[3], local_token=1 + secrets.randbelow(0xffffffff),
                                 priority=priority, **settings)
                rail = _Rail()
                self._handles.append(rail)
                status = library.hso_urma_client_open(C.byref(config), C.byref(rail))
                if status and rail.handle:
                    self._unsafe = True
                    _quarantined.append(self)
                    raise DrainError("client lane construction rollback unresolved")
                if status or not (rail.handle and rail.context and rail.lane) or bool(rail.fill) != fill:
                    raise BindRejected(f"client rail {i} rejected ({status})")
                self.contexts[name] = _capsule(rail.context, CONTEXT)
                self.lanes[name] = _capsule(rail.lane, LANE)
                if fill:
                    self.fill_lanes[name] = _capsule(rail.fill, LANE)
        except BaseException:
            if not self._unsafe:
                self.close()
            raise

    def _check(self):
        if self._unsafe or self._closed or self._process is not client_process.epoch:
            raise DrainError("client lanes unavailable")

    def matches(self, endpoints):
        self._check()
        return self._peers == _peers(endpoints, self._names)

    def wait_activity(self, *, kind, target, stream, timeout_s):
        self._check()
        # Queue owners re-poll every JFC after a bounded native spin. No second CQ consumer.
        os.sched_yield()

    def _fence(self, callback, kind, target, stream, timeout_s):
        self._check()
        if timeout_s <= 0:
            raise DrainError("client fence deadline expired")
        if kind in ("staged", "fill") and stream is None and (kind != "fill" or self.fill_lanes):
            return
        if kind != "gpu" or stream is None or callback is None:
            raise BindUnsupported("GPU READ requires explicit reusable and visibility fences")
        try:
            if callback(kind=kind, target=target, stream=stream, timeout_s=timeout_s) is not None:
                raise DrainError("GPU fence did not confirm completion")
        except BaseException as exc:
            self._unsafe = True
            _quarantined.append((self, target, stream))
            raise DrainError("GPU READ fence unresolved") from exc

    def wait_reusable(self, *, kind, target, stream, timeout_s):
        self._fence(self._gpu_wait, kind, target, stream, timeout_s)

    def confirm_drained(self, *, kind, target, stream, timeout_s):
        self._check()
        self._lib.hso_urma_coherent_cpu_acquire()
        self._fence(self._gpu_confirm, kind, target, stream, timeout_s)

    def close(self):
        if self._closed:
            return
        self._check()
        while self._handles:
            rail = self._handles[-1]
            if rail.handle and self._lib.hso_urma_client_close(C.byref(rail)):
                self._unsafe = True
                _quarantined.append(self)
                raise DrainError("client lane teardown unconfirmed")
            self._handles.pop()
        self.lanes.clear()
        self.contexts.clear()
        if self.fill_lanes is not None:
            self.fill_lanes.clear()
        self._peers = ()
        self._closed = True
