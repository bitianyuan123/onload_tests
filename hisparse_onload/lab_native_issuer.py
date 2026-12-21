"""One native issuer owns the entire leased slab until GPU drain and thread join."""

import ctypes as ct
import os

from . import ops


class _Config(ct.Structure):
    _fields_ = [(name, ct.c_void_p) for name in ("io", "mail", "slab")] + [
        (name, ct.c_uint64) for name in ("scratch", "capacity", "timeout")] + [
        (name, ct.c_uint32) for name in ("spins", "park", "early")] + [("cpu", ct.c_int32)]


class NativeIssuer:
    def __init__(self, queue, options):
        from .lab_issuer_io import IssuerIO

        self.lib = queue.lib
        ptr = ct.c_void_p
        self.lib.hisparse_lab_issuer_start.argtypes = [ct.POINTER(_Config), ct.POINTER(ptr), ptr]
        self._launch = self.lib.hisparse_lab_issuer_start
        self._extra = ()
        if options.get("max_park_ns", options["park_ns"]) > options["park_ns"]:
            self._launch = self.lib.hisparse_lab_issuer_start_backoff
            self._launch.argtypes = [*self.lib.hisparse_lab_issuer_start.argtypes, ct.c_uint32]
            self._extra = (options["max_park_ns"],)
        self.lib.hisparse_lab_issuer_result.argtypes = [ptr, ct.c_uint32, ptr]
        self.lib.hisparse_lab_issuer_stop.argtypes = [ptr, ptr]
        self.queue, self.handle = queue, ptr()
        self.last = self.error = self.stages = None
        self.batch = (ct.c_uint64 * 10)()
        self.stats = dict(options, notifications=0)
        self.io = IssuerIO(queue.direct, queue.gpu)

    def start(self):
        q, s = self.queue, self.stats
        tid = ct.c_uint64()
        cfg = _Config(self.io.ptr, q.mail.ctypes.data, q.slab.data_ptr(), q.gpu.scratch, q.gpu.capacity,
                      q.timeout, s["spins"], s["park_ns"], q.early, -1 if s["cpu"] is None else s["cpu"])
        rc = self._launch(ct.byref(cfg), ct.byref(self.handle), ct.byref(tid), *self._extra)
        if rc:
            self.io.close()
            raise OSError(rc, os.strerror(rc))
        self.stats["tid"] = tid.value

    def collect(self, metrics):
        rc = self.lib.hisparse_lab_issuer_result(self.handle, self.stats["notifications"], self.batch)
        if not rc:
            return
        if rc != 1:
            raise RuntimeError("native cold batch failed or completion skipped")
        data = self.io.observe()
        seq, n, begin, planned, visible, credit, end, cpu, pages, ranges = self.batch
        if not (begin <= planned <= visible <= credit <= end and 0 < n <= 512 and 0 < pages <= 64
                and data["bytes"] == n*584 and data["metadata_hits"] == pages):
            raise RuntimeError("invalid native batch accounting")
        self.stats["notifications"] = seq
        self.last = (seq, n, begin, end, cpu)
        self.stages = (begin, planned, visible, credit, end)
        metrics.update(read_pages=pages, read_direct_pages=pages, read_worker_slot_batches=1,
                       read_submits=1, read_waits=1, read_object_bytes=pages*37440,
                       read_selected_bytes=n*584, read_ns=end-begin, read_direct_plan_ns=planned-begin,
                       read_direct_visible_ns=visible-planned, read_direct_ranges=ranges,
                       read_direct_descriptor_bytes=n*24, read_direct_planned_bytes=n*584,
                       read_direct_useful_bytes=n*584, read_direct_extra_bytes=0,
                       gpu_credit_wait_ns=credit-visible if self.queue.early else 0,
                       gpu_refill_rows=min(n, self.queue.gpu.capacity), gpu_refill_ns=end-credit)

    def stop(self, *, isolate=False):
        if not self.handle:
            return
        data = (ct.c_uint64 * 6)()
        rc = self.lib.hisparse_lab_issuer_stop(self.handle, data)
        if not rc:
            self.handle = None
        if rc or isolate or data[4]:
            ops._quarantined.append(self)
            if not rc:
                self.io.close(isolate=True)
            raise ops.DrainError("native queue, DMA or GPU not confirmed idle")
        self.io.close()
        polls, parks, cpu, last, _, failure = data
        self.stats.update(polls=polls, parks=parks, thread_ns=cpu)
        if failure or last != self.stats["notifications"]:
            raise RuntimeError(f"native queue error {failure} or unobserved completion")

    def close(self):
        self.stop()
