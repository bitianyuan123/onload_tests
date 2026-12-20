"""Isolate native URMA submit and poll costs on a pre-registered dedicated queue.

Run on the issuing node. The remote region is contiguous, the local region strided.
The site owns both allocations and must retain them after quarantine().
"""

import argparse
from collections import Counter
import ctypes as C
from hashlib import sha256, shake_256
import json

from .r9_read_probe import ProbeError, _factory, _latency


_HELD = []
_CONFIG = "read segments segment_bytes gap_bytes depth sge chain cq_batch timeout_ms verified_zero_write"
_COUNTS = "posts accepted completions windows polls empty_polls zero_length".split()


class _Config(C.Structure):
    _fields_ = [(k, C.c_uint32) for k in _CONFIG.split()]


class _Sample(C.Structure):
    _fields_ = ([(k, C.c_uint64) for k in ("submit_ns", "total_ns", "polls", "empty_polls")]
                + [(k, C.c_uint32) for k in ("posts", "accepted", "completions", "windows", "uncertain", "zero_length")]
                + [("provider_status", C.c_int32)])


def _buffers(read, segments, size, gap):
    payload = shake_256(b"r9-native-post-v1").digest(segments * size)
    arena = segments * (size + gap)
    buffers = []
    for poison in (0xA5, 0x5A):
        dst = bytearray([poison]) * arena
        stride = size + gap if read else size
        for j in range(segments):
            dst[j*stride:j*stride+size] = payload[j*size:(j+1)*size]
        buffers.append(bytes(dst))
    src = bytearray([0x87]) * arena
    stride = size if read else size + gap
    for j in range(segments):
        src[j*stride:j*stride+size] = payload[j*size:(j+1)*size]
    return bytes(src), buffers, sha256(payload).hexdigest()


def run(factory, library, *, route, target, segments=96, segment_bytes=584, gap_bytes=64,
        depth=8, sge=1, chain=1, cq_batch=8, timeout_ms=1000, warmup=100, iterations=1000,
        verified_zero_write=False):
    read = route == "read"
    if (route not in ("read", "write") or target not in ("host", "gpu")
            or type(verified_zero_write) is not bool or (verified_zero_write and read)
            or any(type(v) is not int for v in (segments, segment_bytes, gap_bytes, depth, sge, chain, cq_batch,
                                               timeout_ms, warmup, iterations))
            or not 1 <= segments <= 4096 or segment_bytes < 1 or gap_bytes < 0
            or segments * (segment_bytes + gap_bytes) > 16 << 20
            or not 1 <= depth <= 64 or not 1 <= sge <= min(segments, 6 if read else 13)
            or not 1 <= chain <= min(32, depth, 256 // sge) or not 1 <= cq_batch <= 64
            or not 1 <= timeout_ms <= 60000 or not 0 <= warmup <= 100000 or not 1 <= iterations <= 1000000):
        raise ProbeError("invalid_native_probe_options")
    fn = getattr(library, "hso_urma_post_probe", None)
    if fn is None:
        raise NotImplementedError("native probe unavailable")
    fn.argtypes = [C.c_void_p, C.POINTER(_Config), C.c_uint64, C.POINTER(_Sample)]
    fn.restype = C.c_int
    cfg = _Config(read, segments, segment_bytes, gap_bytes, depth, sge, chain, cq_batch, timeout_ms, verified_zero_write)
    src, expected, digest = _buffers(read, segments, segment_bytes, gap_bytes)
    node = factory(route=route, target=target, source=src, destination_bytes=len(src),
                   depth=depth, max_sge=sge, max_wr_bytes=sge*segment_bytes)
    unsafe = True
    try:
        if (node.route != route or node.target != target or not all(callable(getattr(node, k, None)) for k in
                ("reset", "confirm_drained", "snapshot", "release", "quarantine"))):
            raise ProbeError("invalid_native_site")
        unsafe = False
        if verified_zero_write and getattr(node, "verified_zero_write", None) is not True:
            raise ProbeError("missing_zero_write_evidence")
        binding = node.binding
        pointer = C.pythonapi.PyCapsule_GetPointer
        pointer.argtypes, pointer.restype = [C.py_object, C.c_char_p], C.c_void_p
        native = pointer(binding, b"hisparse_onload.urma_binding.v1")
        submit, total, wait, counts = [], [], [], Counter()
        wrs = (segments + sge - 1) // sge
        for i in range(warmup + iterations):
            idx = (i - warmup) % 2
            unsafe = True
            if node.reset((0xA5, 0x5A)[idx]) is not None:
                raise ProbeError("reset_unconfirmed")
            sample = _Sample()
            rc = fn(native, C.byref(cfg), 1 + i*wrs, C.byref(sample))
            if not sample.uncertain:
                if node.confirm_drained(timeout_s=timeout_ms/1000) is not None:
                    raise ProbeError("visibility_unconfirmed")
                unsafe = False
            if rc or unsafe:
                raise ProbeError(f"native_{rc}_provider_{sample.provider_status}_posts_{sample.posts}"
                                 f"_accepted_{sample.accepted}_cqes_{sample.completions}_unsafe_{int(unsafe)}")
            if sample.accepted != wrs or sample.completions != wrs or sample.total_ns < sample.submit_ns:
                raise ProbeError("native_accounting_mismatch")
            actual = node.snapshot()
            if type(actual) is not bytes or actual != expected[idx]:
                raise ProbeError("destination_or_guard_mismatch")
            if i >= warmup:
                submit.append(sample.submit_ns)
                total.append(sample.total_ns)
                wait.append(sample.total_ns - sample.submit_ns)
                counts.update({k: getattr(sample, k) for k in _COUNTS})
    finally:
        try:
            if not unsafe:
                unsafe = True
                if node.release() is not None:
                    raise ProbeError("release_unconfirmed")
                unsafe = False
        finally:
            if unsafe:
                _HELD.append((node, library))
                node.quarantine()
    return dict(status="VERIFIED", evidence="native_queue_and_checked_bytes_only", physical_path_verified=False,
                route=route, target=target, segments=segments, segment_bytes=segment_bytes, gap_bytes=gap_bytes,
                depth=depth, chain=chain, cq_batch=cq_batch, sge=sge, verified_zero_write=verified_zero_write,
                iterations=iterations, warmup=warmup, p99_exploratory=iterations < 1000, payload_sha256=digest,
                totals=dict(counts, sges=iterations*segments, payload_bytes=iterations*segments*segment_bytes),
                submit_ns=_latency(submit), completion_wait_ns=_latency(wait), total_ns=_latency(total))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--factory", required=True)
    parser.add_argument("--library", required=True)
    parser.add_argument("--route", required=True, choices=("read", "write"))
    parser.add_argument("--target", required=True, choices=("host", "gpu"))
    parser.add_argument("--verified-zero-write", action="store_true")
    for key, default in dict(segments=96, segment_bytes=584, gap_bytes=64, depth=8, sge=1, chain=1,
                             cq_batch=8, timeout_ms=1000, warmup=100, iterations=1000).items():
        parser.add_argument("--" + key.replace("_", "-"), type=int, default=default)
    opts = vars(parser.parse_args(argv))
    try:
        factory = _factory(opts.pop("factory"))
        library = C.CDLL(opts.pop("library"))
        row, rc = run(factory, library, **opts), 0
    except (ImportError, NotImplementedError):
        row, rc = dict(status="BLOCKED", reason="native_or_provider_unavailable"), 77
    except ProbeError as exc:
        row, rc = dict(status="FAILED", reason=str(exc)), 1
    except Exception:
        row, rc = dict(status="FAILED", reason="native_site_error"), 1
    print(json.dumps(row, sort_keys=True, allow_nan=False))
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
