"""A-initiated URMA READ into a registered local destination."""

from collections.abc import Mapping
import ctypes as C

from .multirail import PostRejected
from .ops import DrainError, _quarantined
from .registered_transport import _confirm_release
from .urma_owner import (
    OwnerQueueStats, OwnerRegistration, OwnerWriteGroup, RegisteredWriteQueue,
    _Binding, _CQE, _PollQueue, _Range, _VectorBindings, _uint64,
)


class _Read(C.Structure):
    _fields_ = [("src_offset", C.c_uint64), ("wr_id", C.c_uint64), ("count", C.c_uint32)]


def _configure_read(library):
    post = getattr(library, "hso_urma_post_read_chain", None)
    if post is None:
        raise NotImplementedError("rebuild the URMA library with READ support")
    if getattr(post, "_hso_read_ready", None) is True:
        return
    post.argtypes = [
        C.c_void_p, C.c_void_p, C.c_void_p, C.POINTER(_Read), C.c_uint32, C.POINTER(_Range),
        C.c_uint32, C.POINTER(C.c_uint32), C.POINTER(C.c_int),
    ]
    post.restype = C.c_int
    vector = getattr(library, "hso_urma_post_read_vector_chain", None)
    if vector is not None:
        vector.argtypes = [C.c_void_p, C.POINTER(C.c_void_p), *post.argtypes[2:]]
        vector.restype = C.c_int
    library.hso_urma_poll.argtypes = [C.c_void_p, C.POINTER(_CQE), C.c_uint32]
    library.hso_urma_poll.restype = C.c_int
    poll_many = getattr(library, "hso_urma_poll_many", None)
    if poll_many is not None:
        poll_many.argtypes = [C.POINTER(_PollQueue), C.c_uint32, C.c_uint32, C.c_uint32, C.POINTER(C.c_uint32)]
        poll_many.restype = C.c_int
    post._hso_read_ready = True


def load_read_library(path):
    library = C.CDLL(str(path))
    _configure_read(library)
    return library


class RegisteredReadQueue(RegisteredWriteQueue):
    """The scheduler transposes offsets, never bindings. Source is imported B, destination is A."""

    def __init__(self, library, rail, binding, *, cq_batch=16):
        if type(cq_batch) is not int or not 1 <= cq_batch <= 64:
            raise ValueError("cq_batch must be in [1, 64]")
        _configure_read(library)
        super().__init__(library, rail, binding, cq_batch=cq_batch)

    def post(self, wr_id, src_sges, dst_offset):
        _, rejection = self.post_chain(((self.name, wr_id, src_sges, dst_offset),))
        if rejection is not None:
            raise PostRejected(rejection)

    def post_chain(self, writes):
        return self._submit(writes, self._library.hso_urma_post_read_chain, self._binding.source)

    def _submit(self, writes, post, sources):
        """One contiguous remote source per WR, scattered to at most six local SGEs."""
        try:
            count = len(writes)
            if not 1 <= count <= 32:
                raise PostRejected("invalid URMA READ chain size")
            descriptors = (_Read * count)()
            ranges = (_Range * (count * 6))()
            vector = sources is None
            if vector:
                sources = (C.c_void_p * count)()
            n = 0
            for i, (rail, wr_id, local_sges, remote_offset) in enumerate(writes):
                if rail != self.name or not 1 <= len(local_sges) <= 6:
                    raise PostRejected("invalid URMA READ rail or local SGE count")
                if vector:
                    index, remote_offset = remote_offset
                    if type(index) is not int or not 0 <= index < len(self._sources):
                        raise PostRejected("source outside authorized READ set")
                    sources[i] = self._sources[index]
                desc = descriptors[i]
                desc.src_offset, desc.wr_id, desc.count = _uint64(remote_offset), _uint64(wr_id), len(local_sges)
                for offset, length in local_sges:
                    part = ranges[n]
                    part.offset, part.length = _uint64(offset), _uint64(length)
                    n += 1
        except (TypeError, ValueError) as exc:
            raise PostRejected("invalid URMA READ chain") from exc
        binding = self._binding
        accepted, status = C.c_uint32(), C.c_int()
        rc = post(
            binding.lane, sources, binding.destination, descriptors, count, ranges, n,
            C.byref(accepted), C.byref(status))
        if rc < 0:
            raise PostRejected(f"URMA READ validation failed on {self.name}: {rc}")
        if rc == 2 and accepted.value < count:
            return accepted.value, f"URMA rejected a READ suffix on {self.name}: {status.value}"
        if rc or accepted.value != count:
            raise DrainError(f"URMA READ acceptance unknown on {self.name}: {status.value}")
        return count, None


class RegisteredReadVectorQueue(_VectorBindings, RegisteredReadQueue):
    def __init__(self, library, rail, capsules, *, cq_batch):
        self._set_bindings(capsules)
        super().__init__(library, rail, self._capsules[0], cq_batch=cq_batch)
        if not hasattr(library, "hso_urma_post_read_vector_chain"):
            raise NotImplementedError("multi-source READ ABI unavailable")
        self._sources = tuple(b.source for b in self.bindings)

    def post_chain(self, writes):
        return self._submit(writes, self._library.hso_urma_post_read_vector_chain, None)


class RegisteredReadGroup(OwnerWriteGroup):
    @property
    def read_rails(self):
        return tuple(self._queues)


def open_registered_read_group(reg, *, source_bytes, rails, read_library, post_chain=1, cq_batch=16,
                               spin_polls=0, stats=None):
    """Take ownership of site registration. The caller drains submitted WRs before release."""
    original = reg
    try:
        if isinstance(reg, Mapping):
            reg = OwnerRegistration(**{name: reg[name] for name in (
                "bindings", "destination_bytes", "wait_activity", "confirm_drained", "release")})
        if not all(callable(f) for f in (reg.wait_activity, reg.confirm_drained, reg.release)):
            raise TypeError("registration requires queue wakeup, drain and release callbacks")
        if isinstance(rails, (str, bytes)):
            raise ValueError("expected a sequence of rail names")
        rails = tuple(rails)
        if (not 1 <= len(rails) <= 256 or len(set(rails)) != len(rails)
                or any(type(r) is not str or not r for r in rails) or set(reg.bindings) != set(rails)):
            raise ValueError("registration must bind exactly the requested distinct connections")
        if type(post_chain) is not int or not 1 <= post_chain <= 32:
            raise ValueError("post_chain must be in [1, 32]")
        if type(spin_polls) is not int or not 0 <= spin_polls <= 64:
            raise ValueError("spin_polls must be in [0, 64]")
        if stats is not None and not isinstance(stats, OwnerQueueStats):
            raise TypeError("stats must be an OwnerQueueStats instance")
        vector = isinstance(source_bytes, tuple)
        sizes = source_bytes if vector else (source_bytes,)
        cls = RegisteredReadVectorQueue if vector else RegisteredReadQueue
        queues = [cls(read_library, name, reg.bindings[name], cq_batch=cq_batch) for name in rails]
        if vector and any(len(q.bindings) != len(sizes) for q in queues):
            raise ValueError("expected one imported slice per remote object")
        poll_many = None
        if spin_polls or cq_batch != 16:
            poll_many = getattr(read_library, "hso_urma_poll_many", None)
            if poll_many is None:
                raise NotImplementedError("rebuild the URMA library for batched polling")
        check = read_library.hso_urma_validate_bindings
        check.argtypes = [C.POINTER(C.POINTER(_Binding)), C.c_uint32, C.c_uint64, C.c_uint64]
        check.restype = C.c_int
        for i, size in enumerate(sizes):
            pointers = (C.POINTER(_Binding) * len(queues))(*(
                C.pointer(q.bindings[i] if vector else q._binding) for q in queues))
            rc = check(pointers, len(queues), _uint64(size), _uint64(reg.destination_bytes))
            if rc:
                raise ValueError(f"invalid registered READ slices or completion queues: {rc}")
        return RegisteredReadGroup(
            queues, wait_activity=reg.wait_activity, confirm_visible=reg.confirm_drained,
            release=reg.release, post_chain=post_chain, poll_many=poll_many, spin_polls=spin_polls, stats=stats)
    except BaseException:
        try:
            _confirm_release(original["release"] if isinstance(original, Mapping) else original.release)
        except BaseException as exc:
            _quarantined.append(original)
            raise DrainError("invalid READ registration could not be revoked") from exc
        raise
