"""One stream, one mapped SPSC mailbox, one issuer for immutable C4 history."""

import ctypes as ct
import os
import threading
from time import perf_counter_ns, thread_time_ns, sleep

import numpy as np

from . import ops
from .lab_ranges import C4


def _functions():
    lib = ops._native()
    ptr, u32 = ct.c_void_p, ct.c_uint32
    for name, args, result in (
        ("wait", [ptr, u32, u32, u32, ptr], u32), ("ack", [ptr, u32, u32], None),
        ("store", [ptr, u32], None), ("load", [ptr], u32),
    ):
        fn = getattr(lib, "hisparse_lab_" + name)
        fn.argtypes, fn.restype = args, result
    return lib


def _setting(name, default, limit):
    value = int(os.getenv("HISPARSE_LAB_QUEUE_" + name, default))
    if not 0 <= value <= limit:
        raise ValueError("invalid miss queue " + name)
    return value


class Issuer:
    def __init__(self, mail, service):
        if (mail.shape != (4160,) or mail.dtype != np.int32 or not mail.flags.c_contiguous
                or mail.ctypes.data % 128 or mail.any() or not mail.flags.writeable):
            raise ValueError("expected clean, aligned SPSC mailbox")
        self.mail, self.service, self.addr = mail, service, mail.ctypes.data
        self.lib = _functions()
        self.spins = _setting("SPINS", 256, 1000000)
        self.park = _setting("PARK_NS", 10000, 10000000)
        self.cpu = None
        if os.getenv("HISPARSE_LAB_QUEUE_CPU") is not None:
            self.cpu = int(os.environ["HISPARSE_LAB_QUEUE_CPU"])
            if self.cpu not in os.sched_getaffinity(0):
                raise ValueError("issuer CPU outside allowed affinity")
        self.ready = threading.Event()
        self.shutdown = threading.Event()
        self.isolated = False
        self.error = self.last = None
        self.stats = dict(spins=self.spins, park_ns=self.park, cpu=self.cpu, notifications=0)
        self.thread = threading.Thread(target=self._run, name="c4-cold-read", daemon=True)

    def start(self):
        try:
            self.thread.start()
        except BaseException:
            self.service.cancel()
            raise
        if not self.ready.wait(10):
            self.close()
            raise TimeoutError("issuer startup")
        if self.error:
            self.close()
            raise RuntimeError("issuer startup") from self.error

    def _run(self):
        previous = 0
        polling = (ct.c_uint64 * 2)()
        start = thread_time_ns()
        active = False
        try:
            if self.cpu is not None:
                os.sched_setaffinity(0, {self.cpu})
            self.stats["tid"] = threading.get_native_id()
            self.service.start_issuer()
            active = True
            self.ready.set()
            while True:
                seq = self.lib.hisparse_lab_wait(self.addr, previous, self.spins, self.park, polling)
                if not seq:
                    break
                try:
                    begin, cpu = perf_counter_ns(), thread_time_ns()
                    n = int(self.mail[1])
                    if seq != previous + 1 or seq > 0x7fffffff or not 1 <= n <= 512:
                        raise ValueError("invalid request sequence or size")
                    self.service.drain()
                    self.service.read(self.mail[64:64+2*n].reshape(-1, 2),
                                      self.mail[1088:].view(np.uint32).reshape(-1, 3))
                    self.last = (seq, n, begin, perf_counter_ns(), thread_time_ns()-cpu)
                    previous = self.stats["notifications"] = seq
                except BaseException as exc:
                    self.error = exc
                    self.lib.hisparse_lab_ack(self.addr, seq, 1)
                    break
                self.lib.hisparse_lab_ack(self.addr, seq, 0)
        except BaseException as exc:
            self.error = exc
        finally:
            try:
                if active:
                    self.shutdown.wait()
                    if not self.isolated:
                        self.service.drain()
                        self.service.stop_issuer()
                else:
                    self.service.cancel()
            except BaseException as exc:
                self.error = ops.DrainError("failed to return issuer ownership")
                self.error.__cause__ = exc
            self.stats.update(polls=polling[0], parks=polling[1], thread_ns=thread_time_ns()-start)
            self.ready.set()

    def stop(self, *, isolate=False):
        self.isolated |= isolate
        self.lib.hisparse_lab_store(self.addr + 34*4, 1)
        self.shutdown.set()

    def close(self):
        self.stop()
        self.thread.join(10)
        if self.thread.is_alive() or isinstance(self.error, ops.DrainError):
            ops._quarantined.append(self)
            raise ops.DrainError("unconfirmed completion of miss service") from self.error


class MissQueue:
    def __init__(self, direct):
        import torch

        gpu = self.gpu = direct.gpu_hits
        self.timeout = _setting("TIMEOUT_US", 250000, 5000000) * 1000
        if not self.timeout:
            raise ValueError("GPU wait needs a finite timeout")
        raw = torch.zeros(4160 + 32, dtype=torch.int32, pin_memory=gpu.cuda)
        self.mailbox = raw.narrow(0, (-raw.data_ptr() % 128)//4, 4160)
        self.mail = self.mailbox.numpy()
        self.slab = direct.session.slab[:gpu.scratch]
        self.audit = torch.zeros(8, dtype=torch.int32, device=gpu.work.hot.device)
        self.plan = torch.empty(1025, dtype=torch.int32, device=gpu.work.hot.device)
        self.direct, self.lib = direct, _functions()
        self.seq = self.replays = 0
        if gpu.cuda:
            lib, ptr = self.lib, ct.c_void_p
            lib.hisparse_lab_queue_supported.argtypes = [ct.c_int]
            if lib.hisparse_lab_queue_supported(gpu.work.hot.device.index) != 1:
                raise RuntimeError("mapped system-scope notification unsupported")
            lib.hisparse_lab_partition_queued.argtypes = [ptr]*7 + [ct.c_int, ptr, ptr, ptr]
            lib.hisparse_lab_queue.argtypes = [ptr, ptr, ptr, ct.c_size_t, ptr, ptr, ct.c_uint64, ptr]
            self.aliases = []
            for tensor in (self.mailbox, self.slab):
                alias = ptr()
                if lib.hisparse_lab_mailbox(tensor.data_ptr(), ct.byref(alias)) or not alias:
                    raise RuntimeError("queue requires mapped pinned slab and mailbox")
                self.aliases.append(alias)

    def start(self):
        from .lab_cold_service import ColdService

        service = ColdService(self.direct, self.gpu)
        try:
            self.issuer = Issuer(self.mail, service)
        except BaseException:
            service.cancel()
            raise
        self.issuer.start()

    def capture(self, stream):
        gpu = self.gpu
        if self.lib.hisparse_lab_partition_queued(*gpu.args[:-2], self.plan.data_ptr(),
                                                  self.audit.data_ptr(), stream):
            raise RuntimeError("C4 partition launch failed")
        gpu.copy.copy()
        if self.lib.hisparse_lab_queue(self.plan.data_ptr(), *self.aliases, gpu.scratch, gpu.work.hot.data_ptr(),
                                       self.audit.data_ptr(), self.timeout, stream):
            raise RuntimeError("queue launch failed")

    def reference(self, rows):
        gpu, plan = self.gpu, self.plan.numpy()
        hits = gpu.oracle.split(rows, plan)
        if hits:
            ops.gather_rows(memoryview(gpu.cache.numpy()), gpu.work.hot, C4, C4, hits, mapped=False).wait()
        count = len(rows) - len(hits)
        if count:
            addr, seq = self.mail.ctypes.data, self.seq + 1
            self.mail[1] = count
            self.mail[64:64+2*count] = plan[1:1+2*count]
            self.lib.hisparse_lab_store(addr, seq)
            deadline = perf_counter_ns() + self.timeout
            while self.lib.hisparse_lab_load(addr + 128) != seq:
                if perf_counter_ns() > deadline:
                    raise TimeoutError("cold read timeout")
                sleep(0.00001)
            if self.mail[33]:
                raise RuntimeError("cold read failed") from self.issuer.error
            spans = self.mail[1088:1088+6*count].reshape(-1, 3)
            ops._host_copy(self.slab.numpy(), gpu.work.hot.numpy(), np.ascontiguousarray(spans, dtype=np.uint64))
        self.audit.numpy()[:5] = (1, self.seq + bool(count), 0, len(hits), count)

    def observe(self, metrics, ordinary):
        if self.gpu.cuda:
            last = self.issuer.last
            seq = last[0] if last else 0
            miss = last[1] if seq != self.seq else 0
            hit = ordinary - miss
        else:
            ok, seq, err, hit, miss, _, _, _ = self.audit.tolist()
            if ok != 1 or err:
                raise RuntimeError(f"failed CPU replay ({err})")
        if min(hit, miss) < 0 or hit+miss != ordinary or seq != self.seq + bool(miss) or self.issuer.error:
            raise RuntimeError("invalid miss service result") from self.issuer.error
        if miss:
            ticket, n, begin, end, cpu = self.issuer.last
            if (ticket, n) != (seq, miss):
                raise RuntimeError("unmatched issuer completion")
            metrics.update(gpu_service_ns=end-begin, gpu_service_cpu_ns=cpu)
        self.seq = seq
        self.replays += 1
        metrics.update(gpu_status_calls=0, gpu_hit_rows=hit, gpu_miss_rows=miss, gpu_notice_calls=int(bool(miss)),
                       gpu_plan_bytes=8 + 8*miss if miss else 0, gpu_queue_seq=seq,
                       gpu_queue_wait_ns=0, gpu_scatter_bytes=584*miss)

    def close(self):
        self.issuer.close()
        if self.issuer.error:
            raise RuntimeError("cold issuer failed") from self.issuer.error
        return dict(self.issuer.stats, replays=self.replays, timeout_ns=self.timeout,
                    planner="miss_plan" if self.issuer.service.miss_plan else "worker_plan",
                    mailbox_bytes=self.mail.nbytes, backend="cuda" if self.gpu.cuda else "cpu_oracle")
