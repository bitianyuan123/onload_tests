"""HS-074 Worker and V4 decode adapter for the HS-083 single-layer replay."""

from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import os
import sys
from time import perf_counter_ns
from uuid import uuid4

from hisparse_onload import DrainError
from hisparse_onload.ops import _quarantined

from .lab_source import LAB_HEAD, _load, _validate
from .sparse_probe import ProbeError, Unsupported


_PITCH = 37440
_ROWS = 64
_WORKER = "35beec236f7289b5615d09d196b71e2244e396a1"
_CONFIG_SHA = "a956f9dfdb617094f2e3f22824b4bf8cbc5c0542e75b9807c0d6720dd8e332c6"


def _check(ok, message):
    if not ok:
        raise ProbeError(message)


def _worker_source(layer):
    class WorkerSource(layer):
        def gather(self, destination, pairs, stream=None, *, require_valid=True):
            # Worker page zero is reserved. Direct/SDK consumers share a 513-slot view.
            direct = getattr(self, "worker_slots", None)
            if direct and require_valid and type(pairs) is list and pairs:
                sys.modules[layer.__module__].check_host_io(destination)
                self.guard.check()
                self.guard.poll_seals()
                with self.guard:
                    if direct.gather_slots(self, destination[1:], pairs, stream):
                        return
            slots = []
            for src, dst in pairs:
                if not _ROWS <= dst < _ROWS + 513:
                    raise ProbeError("Worker C4 destination outside its registered hot pages")
                slots.append((src, dst - _ROWS))
            super().gather(destination[1:], slots, stream=stream, require_valid=require_valid)
    return WorkerSource


class _Attention:
    """Reuse the Lab launcher and one stream-local workspace after a checked reference run."""

    def __init__(self, work):
        import torch
        from v4_sm89 import validate_inputs

        _check(torch.cuda.get_device_capability(work.hot.device) == (8, 9), "SM89 decoder required")
        self.launch = work.decode.launch
        self.validate = validate_inputs
        self.stream = torch.cuda.current_stream(work.hot.device)
        self.scratch = (work.queries.new_empty((1, 64, 10, 512)),
                        work.args["sinks"].new_empty((1, 64, 10)),
                        work.args["sinks"].new_empty((1, 64)))

    def __call__(self, *, query, swa_kv_cache, sparse_indices, swa_topk_lens,
                 compressed_kv_cache, extra_sparse_indices, extra_sparse_topk_lens,
                 sinks, out, bmm1_scale, kv_layout, workspace_buffer):
        import torch

        start = perf_counter_ns()
        _check(query.shape[0] == 1 and torch.cuda.current_stream(query.device) == self.stream
               and kv_layout == "NHD" and bmm1_scale == 512 ** -0.5 and workspace_buffer is None,
               "SM89 replay shape, stream or layout changed")
        tensors = (query, swa_kv_cache, sparse_indices, swa_topk_lens, compressed_kv_cache,
                   extra_sparse_indices, extra_sparse_topk_lens, sinks, out)
        self.validate(*tensors)
        validated = perf_counter_ns()
        with torch.cuda.device(query.device):
            _check(self.launch(1, *(t.data_ptr() for t in (*tensors, *self.scratch)), swa_kv_cache.stride(0),
                               compressed_kv_cache.stride(0), bmm1_scale, self.stream.cuda_stream),
                   "FlashInfer SM89 launch failed")
        return dict(attention_validate_ns=validated - start, attention_submit_ns=perf_counter_ns() - validated)


class _Replay:
    def __init__(self, a, work, layer, adapter, directory):
        import torch
        import hs052_worker
        from hs071_binding import overlay
        from v4_vllm_case import decode_layer

        self.a, self.work, self.adapter = a, work, adapter
        lab = Path(a.lab_root).resolve()
        for module in (hs052_worker, sys.modules[overlay.__module__], sys.modules[decode_layer.__module__]):
            _check(Path(module.__file__).resolve().is_relative_to(lab), "shadowed Lab Worker adapter")
        report = dict(dependencies=dict(vllm=_WORKER))
        root = lab / "third_party/hisparse-phase1/vllm"
        trees = overlay(hs052_worker, root, directory, report,
                        residency_patch=lab / "patches/vllm-phase1-c4-residency.patch", unified=True)
        path = root / "vllm/v1/hisparse/external_source.py"
        _check(sha256(path.read_bytes()).hexdigest() == _CONFIG_SHA, "unexpected Worker config source")
        config = _load(path, "_lab_worker_config")
        source = SimpleNamespace(SourceLayer=_worker_source(layer),
                                 TransferGuard=sys.modules[layer.__module__].TransferGuard,
                                 source_store_config=config.source_store_config)
        self.fw = hs052_worker.framework(trees, source, hs052_worker.Backend(a.device == "cuda", 10))
        self.layer = decode_layer(directory / "overlay" / report["vllm"]["path"], self.consume)
        self.layer.compress_ratio, self.layer.kv_cache_torch_dtype = 4, torch.uint8
        self.layer.scale, self.layer.attn_sink = work.args["bmm1_scale"], work.args["sinks"]
        self.layer.swa_cache_layer = SimpleNamespace(kv_cache=work.args["swa_kv_cache"])
        self.swa = SimpleNamespace(num_decodes=1, num_decode_tokens=1,
                                   token_to_req_indices=torch.zeros(1, device=a.device, dtype=torch.int32),
                                   is_valid_token=torch.ones(1, device=a.device, dtype=torch.bool),
                                   decode_swa_indices=work.args["sparse_indices"],
                                   decode_swa_lens=work.args["swa_topk_lens"])
        self.full_meta = self._meta(65)
        self.hot_meta = self._meta(9)
        self.hot = work.cache
        self.connector = None
        reuse = os.getenv("HISPARSE_LAB_REUSE_ATTENTION", "0")
        if reuse not in ("0", "1") or (reuse == "1" and a.device != "cuda"):
            raise Unsupported("HISPARSE_LAB_REUSE_ATTENTION=1 requires a CUDA Worker run")
        self.attention = _Attention(work) if reuse == "1" else None
        self.measuring = False
        self.graph_inputs = None
        self.evidence = dict(reuse_attention=self.attention is not None, worker_revision=_WORKER,
                             worker_manifest_sha256=report["worker_manifest_sha256"],
                             decode_sha256=report["vllm"]["patched_sha256"], registered=False,
                             attention="flashinfer_sm89_cuda" if a.device == "cuda" else "torch_reference",
                             resolver="lab_dsv4" if work.bound else "reference_plan",
                             model_loaded=False, scheduler="hs083_replay", active_layers=1,
                             mirror_calls=0, swap_calls=0, full_calls=0, hot_calls=0)
        work.worker_decode = self.decode

    def _meta(self, pages):
        import torch

        return SimpleNamespace(block_size=256, block_table=torch.arange(
            pages, dtype=torch.int32, device=self.a.device)[None])

    def attach(self, reader):
        import torch
        import hs052_worker
        from hs071_binding import setup
        from .staged_c4_sweep import settings

        if reader is None:
            return
        fw, work = self.fw, self.work
        name = "lab-worker-" + uuid4().hex
        endpoint = SimpleNamespace(endpoint=dict(host="fixture", port=1))
        config, context, caches, tables = setup(hs052_worker, fw, self.a.device, endpoint, name,
                                                host_pages=65, top_k=512, slots=512)
        tables.input_block_tables[2] = torch.arange(1, 10, dtype=torch.int32, device=self.a.device)[None]
        opts = config.kv_transfer_config.kv_connector_extra_config["hisparse_source_store"]
        opts.update(window_bytes=reader.store.window_bytes)

        def factory(values, *, require_prefix_candidate):
            _check(not require_prefix_candidate and values == opts, "unexpected Worker store configuration")
            return reader.store

        self.connector = fw.HiSparseConnector(config, fw.KVConnectorRole.WORKER, caches)
        with settings(dict(HISPARSE_PROFILE="1")):
            kv = fw.init_hisparse_kv_cache(caches, torch.device(self.a.device), [256, 256, 256, 64],
                                           config, context, tables, store_factory=factory)
        self.bound = self.connector.connector_worker
        self.connector.register_kv_caches(kv)
        handle = self.bound.cache_handles[0]
        self.runtime = handle.runtime
        pool = fw._host_pools[name]
        source = self.bound.external_sources[0]
        _check(pool.backing.is_meta and source.public is pool.external_transfer
               and source.public.store is reader.store and self.runtime.external_source is source,
               "Worker did not bind the supplied DS source")
        _check(handle.host_block_table[0].tolist() == list(range(1, 66))
               and self.runtime.hot_block_table[0].tolist() == list(range(1, 10)),
               "unexpected Worker block assignment")
        if hasattr(reader.source, "private_batch"):
            source.private_batch = reader.source.private_batch
        reader.source, reader.tx = source, source.public
        self.reader = reader
        reader.worker_copy, reader.worker_mirror = self.swap, self.mirror
        self.hot = self.runtime.hot.cache.unsqueeze(2)
        self.hot_meta.block_table = self.runtime.hot_block_table
        self.device_cache = self.bound.device_caches[0].as_strided((10, _PITCH), (_PITCH, 1))
        work.hot = self.hot.as_strided((10, _PITCH), (_PITCH, 1))[1:].flatten()
        work.cache = self.hot[1:]
        if work.bound:
            previous = work.bound
            tensors = dict(previous.tensors, hot=work.hot)
            work.bound = self.adapter.bind(block_size=960, plan=work.plan, **tensors)
            previous.binding.close()
        self.runtime.index_group.device_global_indices = work.tags[:, :512]
        self.runtime.index_group.lru_slots = work.order
        self.evidence.update(registered=True, worker_class=type(self.bound).__name__,
                             hot_pages=9, shared_store=True, host_meta=True)

    def mirror(self, start, count):
        while count:
            page, offset = divmod(start, _ROWS)
            pages = min(9, (offset + count + 63) // 64)
            n = min(count, pages * 64 - offset)
            # A single appended row must not overwrite any live hot slot.
            first = 0 if start >= 4096 else 1
            if first:
                self.device_cache[first:first + pages].copy_(self.work.raw[page:page + pages])
            else:
                _check(n == 1, "expected a single C4 append")
                for pos, size in ((offset * 576, 576), (36864 + offset * 8, 8)):
                    self.device_cache[0, pos:pos + size].copy_(self.work.raw[page, pos:pos + size])
            self.bound._set_row_mirrors((SimpleNamespace(destination_start=_ROWS + start,
                                                        source_starts=(_ROWS * first + offset,),
                                                        num_rows=n),))
            self.bound._enqueue_row_dma([0])
            self.evidence["mirror_calls"] += 1
            start, count = start + n, count - n
        if first:
            retain = self.reader.keep_newest and os.getenv("HISPARSE_LAB_MISS_QUEUE") == "1"
            if retain:
                _check(start == 4096 and pages == 1, "unexpected last prefill tile")
                saved = [self.device_cache[first, base + 63*size:base + 64*size].clone()
                         for base, size in ((0, 576), (36864, 8))]
            self.work.hot.zero_()
            if retain:
                for base, data in zip((0, 36864), saved):
                    self.device_cache[9, base:base + len(data)].copy_(data)
                self.reader.kept_row = 4095
        else:
            if self.reader.keep_newest:
                _check(self.reader.kept_row is None, "unconsumed latest C4 row")
                for base, size in ((0, 576), (36864, 8)):
                    pos = base + offset * size
                    self.device_cache[9, base:base + size].copy_(self.device_cache[0, pos:pos + size])
                self.reader.kept_row = start - 1
            for pos, size in ((offset * 576, 576), (36864 + offset * 8, 8)):
                self.device_cache[0, pos:pos + size].zero_()

    def swap(self, pairs):
        group = self.runtime.index_group
        key = (0, 1)
        group.external_plans[key] = [(k + _ROWS, target + _ROWS) for k, target in pairs]
        try:
            self.runtime._swap_rows(slice(*key))
            self.evidence["swap_calls"] += 1
        finally:
            group.external_plans.pop(key, None)

    def consume(self, **values):
        expected = self.work.full if self.full else self.hot
        _check(values["compressed_kv_cache"].data_ptr() == expected.data_ptr()
               and values["compressed_kv_cache"].stride() == expected.stride(),
               "decode did not use the selected C4 cache")
        if self.graph_inputs is not None:
            self.graph_inputs.update(values)
            return
        if self.attention and self.measuring:
            self.attention_times = self.attention(**values)
        else:
            self.work.decode(**values)
        self.evidence["full_calls" if self.full else "hot_calls"] += 1

    def decode(self, query, full):
        self.full = full
        self.layer.topk_indices_buffer = self.work.top if full else self.work.output
        self.layer._forward_decode(query, self.work.full if full else self.hot, self.swa,
                                   self.full_meta if full else self.hot_meta, False, self.work.args["out"])

    def step(self, *args):
        from .lab_staged import _step
        self.measuring = True
        try:
            row = _step(*args)
        finally:
            self.measuring = False
        if self.attention and not row["metrics"].get("graph_replays"):
            row["metrics"].update(self.attention_times)
        return row

    def close(self):
        if self.connector:
            self.connector.shutdown()
            if self.evidence["registered"]:
                _check(not self.fw._host_pools and not self.bound._initialized, "undrained Worker binding")
                self.evidence["closed"] = True


@contextmanager
def bridge(a, work, layer, adapter):
    if a.device == "cuda" and not (a.resolver_lib and a.attention_lib):
        raise Unsupported("CUDA Worker replay requires both Lab resolver and SM89 attention libraries")
    _validate(a.lab_root, LAB_HEAD, (
        "scripts/v4_sm89.py", "scripts/hs052_worker.py", "scripts/hs071_binding.py", "scripts/v4_vllm_case.py",
        "scripts/hs052-sources.json", "scripts/hs074-sources.json",
        "patches/vllm-phase1-c4-binding.patch", "patches/vllm-phase1-c4-residency.patch",
        "patches/vllm-phase1-c4-unified.patch"))
    with TemporaryDirectory(prefix="lab-worker-") as tmp:
        worker = _Replay(a, work, layer, adapter, Path(tmp))
        try:
            yield worker
        except DrainError:
            _quarantined.append(worker)
            raise
        except BaseException:
            worker.close()
            raise
        else:
            worker.close()


def check_worker(summary, rows):
    from .lab_staged import _DS

    ev, arm = summary["worker"], summary["arm"]
    ds = arm in _DS
    cuda = summary["device"] == "cuda"
    full = len(set(r["step"] for r in rows)) + (len(rows) if arm == "hbm" else 0)
    hot = len(rows) if arm != "hbm" else 0
    graph = summary.get("cuda_graph")
    queue = summary.get("miss_queue")
    flags = summary.get("runtime", {}).get("flags", {})
    burst = int(flags.get("HISPARSE_LAB_GRAPH_BURST") or 0)
    evidence = summary.get("graph_burst", {})
    if (bool(graph) != (flags.get("HISPARSE_LAB_GRAPH") == "1") or burst != evidence.get("replays", 0)
            or burst and (not graph or not graph.get("fused") or summary["sequence"] != "second"
                          or not evidence.get("output_verified") or evidence.get("sequence") != (queue or {}).get("notifications", 0)
                          or not 0 < evidence.get("submit_ns", 0) <= evidence.get("wall_ns", 0))):
        raise ValueError("graph mode or warm replay count mismatch")
    if graph and (not cuda or not hot or graph.get("replays") != hot or not graph.get("conditional")
                  or graph.get("index_base") != (64 if ds else 0)
                  or graph.get("audit_rows") != hot + burst or graph.get("audit_bytes") != 32*(hot+burst+1)
                  or graph.get("fused") != (summary["timing"] == "end_sync" and bool(queue or arm == "native"))
                  or any(r["metrics"].get("graph_replays") != 1 for r in rows)):
        raise ValueError("unconfirmed conditional graph replay")
    if ev.get("graph_hot_calls", 0) != (hot if graph else 0):
        raise ValueError("wrong graph attention count")
    if (not rows or ev.get("worker_revision") != _WORKER or ev.get("registered") is not ds
            or ev.get("model_loaded") is not False or ev.get("active_layers") != 1
            or ev.get("full_calls") != full or ev.get("hot_calls") != (0 if graph else hot)
            or ev.get("attention") != ("flashinfer_sm89_cuda" if cuda else "torch_reference")
            or ev.get("resolver") != ("lab_dsv4" if cuda else "reference_plan")
            or ev.get("decode_sha256") != "29134bb907d90c94473f1c5ab0ffa1477b70169a993c99787256b83abc67ca01"
            or ev.get("worker_manifest_sha256") != "995c1eacf78d13e38483b88f70153710f7046f3abc1969984842f1dd9f086f0f"
            or (cuda and set(summary["native_libraries"]) != {"resolve", "attention"})):
        raise ValueError("missing Worker or V4 decode evidence")
    if ev.get("reuse_attention") and not graph and (not cuda or any(
            r["metrics"].get("attention_validate_ns", 0) <= 0 or r["metrics"].get("attention_submit_ns", 0) <= 0
            for r in rows)):
        raise ValueError("missing SM89 workspace and timing evidence")
    join = summary.get("runtime", {}).get("flags", {}).get("HISPARSE_LAB_JOIN_NEWEST") == "1"

    def latest(r):
        return r["newest"] - r["metrics"].get("gpu_kept_newest", 0)

    def cold(r):
        return r["metrics"].get("gpu_miss_rows", r["misses"])

    joined = sum(bool(latest(r) and cold(r)) for r in rows) if join else 0
    if any(r["metrics"].get("read_joined_calls", 0) != int(bool(join and latest(r) and cold(r)))
           for r in rows):
        raise ValueError("missing or unexpected joint Worker gather")
    if ds and (ev.get("worker_class") != "HiSparseConnectorWorker" or ev.get("hot_pages") != 9
               or not all(ev.get(k) is True for k in ("closed", "host_meta", "shared_store"))
               or ev.get("mirror_calls") != 8 + sum(r["step"] % 4 == 0 for r in rows)
               or ev.get("swap_calls") != (0 if queue else sum(bool(latest(r)) + bool(cold(r)) for r in rows) - joined)):
        raise ValueError("Worker binding, calls or cleanup incomplete")
    if not ds and (ev.get("mirror_calls") or ev.get("swap_calls")):
        raise ValueError("unexpected DS access on a memory control")
