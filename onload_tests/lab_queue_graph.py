"""Fixed HS-083 replay. Native resolve/COPY and SM89 launch use stable graph addresses."""

import ctypes as ct
import os
from time import perf_counter_ns

from hisparse_onload import ops
from hisparse_onload.lab_miss_queue import MissQueue
from .lab_worker import _Attention, _check


def _cuda(status):
    if status:
        raise RuntimeError(f"CUDA conditional graph error {status}")


class ReplayPath:
    def __init__(self, a, work, worker, reader):
        import torch

        self.work, self.worker = work, worker
        self.handle = ct.c_void_p()
        self.closed = self.started = False
        self.queue = None
        self.cuda, self.native = a.device == "cuda", a.arm == "native"
        self.replays = 0
        self.setup = perf_counter_ns()
        if os.getenv("HISPARSE_LAB_MISS_QUEUE") == "1":
            self.queue = MissQueue(reader.direct)
        self.fused = self.cuda and not a.fence and (self.native or bool(self.queue))
        if self.cuda:
            self.stream = torch.cuda.current_stream(work.hot.device)
            n = a.steps if a.sequence == "decode" else a.iterations + a.warmup
            self.capacity = n + int(os.getenv("HISPARSE_LAB_GRAPH_BURST", "0"))
            self.log = torch.zeros((self.capacity+1, 8), dtype=torch.int32, device=work.hot.device)
            self.audit = self.queue.audit if self.queue else torch.zeros(8, dtype=torch.int32, device=work.hot.device)
            if not self.queue:
                self.audit[0] = 1
            self._capture()
        if self.queue:
            try:
                self.queue.start()
                self.started = True
            except BaseException:
                if self.handle:
                    self.lib.hisparse_lab_gate_close(self.handle)
                raise
        self.setup = perf_counter_ns() - self.setup

    def _bind(self):
        import torch

        w, worker = self.work, self.worker
        self.query = w.queries[:1].clone()
        slots = torch.arange(512, device=w.hot.device, dtype=torch.int32)
        w.output[0].copy_(slots)
        worker.graph_inputs = {}
        try:
            worker.decode(self.query, False)
            self.inputs = worker.graph_inputs
        finally:
            worker.graph_inputs = None
        args = self.inputs
        self.base = 0 if self.native else 64
        _check(w.output.dtype == torch.int32 and w.output.numel() == 512 and w.output.is_contiguous()
               and worker.hot_meta.block_table.tolist() == [list(range(self.base//64, 9+self.base//64))]
               and args["query"].data_ptr() == self.query.data_ptr()
               and args["out"].data_ptr() == w.args["out"].data_ptr()
               and torch.equal(args["extra_sparse_indices"].flatten(), slots+self.base),
               "graph requires the fixed HS-083 dense hot block table")
        self.tensors = tuple(args[k] for k in (
            "query", "swa_kv_cache", "sparse_indices", "swa_topk_lens", "compressed_kv_cache",
            "extra_sparse_indices", "extra_sparse_topk_lens", "sinks", "out"))
        _check(self.tensors[6].tolist() == [512], "unexpected C4 length")

    def _capture(self):
        import torch

        w = self.work
        self._bind()
        self.attention = _Attention(w)
        self.attention(**self.inputs)
        self.lib = lib = ops._native()
        ptr = ct.c_void_p
        lib.hisparse_lab_gate_begin.argtypes = [ct.POINTER(ptr), ptr, ptr]
        lib.hisparse_lab_gate_attention.argtypes = lib.hisparse_lab_gate_end.argtypes = [ptr]
        lib.hisparse_lab_gate_launch.argtypes = [ptr, ptr]
        lib.hisparse_lab_gate_close.argtypes = [ptr]
        lib.hisparse_lab_indices.argtypes = [ptr, ptr, ct.c_int, ptr, ptr, ct.c_uint, ptr]
        self.capture_stream = torch.cuda.Stream(device=w.hot.device)
        w.sync()
        with torch.cuda.stream(self.capture_stream):
            stream = self.capture_stream.cuda_stream
            _cuda(lib.hisparse_lab_gate_begin(ct.byref(self.handle), stream, self.audit.data_ptr()))
            try:
                if self.fused:
                    self.prefix(stream)
                _cuda(lib.hisparse_lab_indices(w.output.data_ptr(), self.tensors[5].data_ptr(),
                                               self.base, self.audit.data_ptr(), self.log.data_ptr(), self.capacity, stream))
                _cuda(lib.hisparse_lab_gate_attention(self.handle))
                _check(self.attention.launch(1, *(t.data_ptr() for t in (*self.tensors, *self.attention.scratch)),
                                             self.tensors[1].stride(0), self.tensors[4].stride(0),
                                             self.inputs["bmm1_scale"], stream), "cannot capture FlashInfer")
                _cuda(lib.hisparse_lab_gate_end(self.handle))
            except BaseException:
                lib.hisparse_lab_gate_close(self.handle)
                self.handle = ptr()
                raise

    def prefix(self, stream):
        self.work.bound.resolve()
        if self.queue:
            self.queue.capture(stream)
        else:
            self.work.bound.copy()

    def launch(self, query, metrics):
        import torch

        _check(torch.cuda.current_stream(query.device) == self.stream, "stream changed during replay")
        start = perf_counter_ns()
        self.query.copy_(query)
        submitted = perf_counter_ns()
        _cuda(self.lib.hisparse_lab_gate_launch(self.handle, self.stream.cuda_stream))
        metrics.update(graph_query_submit_ns=submitted-start, graph_submit_ns=perf_counter_ns()-submitted)

    def observe(self, metrics, ordinary):
        if self.queue:
            self.queue.observe(metrics, ordinary)
        if self.cuda:
            self.replays += 1
            self.worker.evidence["graph_hot_calls"] = self.replays
            metrics["graph_replays"] = 1

    def verify(self, rows):
        if not self.cuda:
            return
        records = self.log.tolist()
        _check(records[0][0] == self.capacity, "incomplete device audit")
        for i, (ok, seq, err, hit, miss, lo, hi, window) in enumerate(records[1:]):
            _check(ok == 1 and not err, f"graph replay {i} failed ({err})")
            if self.queue:
                if i >= len(rows):
                    _check((seq, hit, miss) == (self.queue.seq, 108, 0), "unexpected cold read in warm burst")
                    continue
                m = rows[i]["metrics"]
                _check((seq, hit, miss) == (m["gpu_queue_seq"], m["gpu_hit_rows"], m["gpu_miss_rows"]),
                       "inconsistent device and issuer records")
                wait = (hi << 32) | (lo & 0xffffffff)
                window &= 0xffffffff
                _check(window <= wait and (not window or self.queue.early and hit and miss),
                       "invalid overlapped COPY interval")
                m.update(gpu_queue_wait_ns=wait, gpu_copy_window_ns=window, gpu_exposed_wait_ns=wait-window)

    def burst(self, n, expected):
        """Second-step stress only. No host visibility or stream fence inside the submit loop."""
        import torch

        w = self.work
        _check(self.fused and 1 <= n <= 256 and (not self.queue or self.queue.gpu.capacity >= 108),
               "burst requires a fused graph and space for a warm second step")
        seed = w.refs[0]
        initial = [(w.hot, seed["hot"].to(w.hot.device))]
        for target, key in ((w.tags, "tags"), (w.order, "order")):
            initial.append((target[0], torch.as_tensor(seed[key], dtype=target.dtype, device=w.hot.device)))
        out = w.args["out"]
        snapshots = out.new_empty((n, *out.shape))
        records = snapshots.unbind()
        begin, end = (torch.cuda.Event(enable_timing=True) for _ in range(2))
        w.sync()
        start = perf_counter_ns()
        begin.record()
        for result in records:
            for target, source in initial:
                target.copy_(source)
            out.fill_(float("nan"))
            _cuda(self.lib.hisparse_lab_gate_launch(self.handle, self.stream.cuda_stream))
            result.copy_(out)
        end.record()
        issued = perf_counter_ns()
        end.synchronize()
        elapsed = perf_counter_ns()-start
        sequence = self.queue.seq if self.queue else 0
        _check(torch.equal(snapshots, expected.expand_as(snapshots))
               and torch.equal(w.hot.cpu(), w.refs[1]["hot"]), "warm graph burst failed")
        return dict(replays=n, submit_ns=issued-start, wall_ns=elapsed, stream_ns=round(begin.elapsed_time(end)*1e6),
                    sequence=sequence, output_verified=True)

    def close(self, summary):
        if self.closed:
            return
        self.closed = True
        if self.cuda:
            try:
                self.stream.synchronize()
            except BaseException as exc:
                if self.started:
                    self.queue.issuer.stop(isolate=True)
                ops._quarantined.append(self)
                raise ops.DrainError("graph ownership uncertain") from exc
        closed = self.lib.hisparse_lab_gate_close(self.handle) if self.handle else 0
        if self.started:
            summary["miss_queue"] = self.queue.close()
        _cuda(closed)
        if self.cuda:
            summary["cuda_graph"] = dict(replays=self.replays, conditional=True, fused=self.fused,
                                         index_base=self.base, setup_ns=self.setup,
                                         audit_rows=self.capacity, audit_bytes=self.log.numel()*4)
        elif self.started:
            summary["miss_queue"]["setup_ns"] = self.setup
