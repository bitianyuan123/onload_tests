"""Standalone CPU check only. Real vLLM runtime and DS row bindings, fake transport and CUDA."""

if __name__ != "__main__":
    raise RuntimeError("Run this wiring fixture only as a separate test process")

import argparse
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import measure_rows_cpu

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("ds", type=Path)
parser.add_argument("--includes", required=True, type=Path)
args = parser.parse_args()
temp = TemporaryDirectory()
work = Path(temp.name)
rows_memory = measure_rows_cpu.build(args.ds.resolve(), str(work), args.includes.resolve())
client = measure_rows_cpu.load_client(args.ds.resolve(), rows_memory)
import ctypes
import json

import torch
from yr.datasystem import hisparse as sdk

from bw20_runtime import Case, trace
from bw20_runtime_backend import history
from bw20_sources import ResidentSource, source_layer
from test_adaptive_decode import Endpoint, LocalEndpoint


class Automatic(dict):
    def setdefault(self, k, v):
        if k not in self:
            self[k] = v
        return self[k]

    def __setitem__(self, k, v):
        super().__setitem__(k, v)
        client._client.Save(k, v)


objects = Automatic()
endpoint = Endpoint(objects, "deep")
for method in (
    "native_read_groups",
    "native_read_intervals",
    "select_native_rows",
    "plan_native_rows",
    "native_read_rows",
    "supports_native_rows",
    "native_row_backend",
):
    setattr(endpoint, method, getattr(client, method))


def opencfg(c):
    kv = (
        endpoint
        if c["native_read_mode"] == "client" and c["native_read_prebind"] == "all"
        else LocalEndpoint(objects)
    )
    return sdk.HiSparseStore(
        kv,
        c["window_bytes"],
        **{
            k: c[k]
            for k in (
                "namespace",
                "native_read_mode",
                "native_read_trusted",
                "native_read_prebind",
                "integrity_mode",
                "extent_pages",
                "profile",
                "request_index_format",
                "native_commit_bind",
            )
        },
    )


def copy(self, dst, pairs, stream=None):
    if not len(pairs):
        return
    direct, cached, l, r = self.split(pairs, dst.shape[0] * dst.shape[1])
    if direct is not None:
        for src, offset, size in direct.tolist():
            ctypes.memmove(dst.data_ptr() + offset, src, size)
    if cached is not None:
        for src, offset, size in cached.tolist():
            ctypes.memmove(dst.data_ptr() + offset, self.cache.data_ptr() + src, size)
    if len(r):
        self.primary.gather(dst, r)
    if len(l):
        self.local.gather(dst, l)


path = work / "cpu-config"
path.write_text(
    json.dumps({"owner": {"xx": 1}, "local": {}, "integrity_mode": "standard", "window_bytes": 16777216})
)
os.environ.update(
    HISPARSE_NATIVE_ROWS="1",
    HISPARSE_NATIVE_ROWS_MIN="1",
    HISPARSE_NATIVE_INDEX="1",
    HISPARSE_INDEX_CHUNK="768",
    HISPARSE_INDEX_STAGES="2",
    BW5_TRUSTED="1",
    DS_NATIVE_READ_FAST_ROWS="1",
    DS_NATIVE_READ_LINEAR_PLAN="1",
    DS_NATIVE_READ_PHYSICAL_INDEX="1",
    DS_NATIVE_READ_DENSE_PLAN="1",
    DS_NATIVE_READ_COMPACT_PLAN="1",
    DS_NATIVE_READ_ROW_MASK="1",
    DS_NATIVE_READ_PLAN_THREADS="2",
)
import vllm.v1.hisparse.runtime as rt

import bw20_runtime_backend as backend


class MockCuda:
    def __init__(self, *args, **kwargs):
        pass

    def record(self, *args):
        pass

    def synchronize(self, *args):
        pass

    def elapsed_time(self, *args):
        return 0.0

    def wait_stream(self, *args):
        pass

    def wait_event(self, *args):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass


class Kernel:
    stats_dtype = torch.uint64

    def check_available(self):
        return True

    def create_cache_ops(self, *args):
        return self

    def hisparse_resolve_residency(
        self,
        host,
        hot,
        hot_bt,
        logical,
        hot_ids,
        dgi,
        lru,
        state,
        stride,
        max_union,
        stats,
        indices,
        bs,
        reqs,
        host_bt,
        bs2,
        valid,
        src,
        dst,
        counts,
        dev_bt,
        dbs,
        nb,
    ):
        n = logical.shape[0]
        ids = dev_bt[reqs[:, None], logical // bs]
        device = ids * bs + logical % bs
        sources = host_bt[reqs[:, None], logical // bs] * bs + logical % bs
        targets = hot_bt[:, 0, None] * bs + torch.arange(logical.shape[-1])
        indices.copy_(torch.where(ids > 0, device, targets))
        for r in range(n):
            m = ids[r] == 0
            k = int(m.sum())
            src[r, :k] = sources[r][m]
            dst[r, :k] = targets[r][m]
            counts[r] = k

    def hisparse_gather_compact(self, host, hot, src, dst, counts):
        for s, d, n in zip(src, dst, counts, strict=False):
            hot.view(-1, hot.shape[-1])[d[:n].long()] = host[s[:n].long()]

    def swap_blocks_batch(self, src, dst, size):
        for a, b, n in zip(src, dst, size, strict=False):
            ctypes.memmove(int(b), int(a), int(n))


rt.get_hisparse_backend = lambda: Kernel()
rt.get_max_shared_memory_bytes = lambda i: 100000
torch.cuda.current_stream = MockCuda
torch.cuda.Event = torch.Event = MockCuda
torch.cuda.synchronize = torch.cuda.set_device = lambda *a: None
torch.cuda.is_available = lambda: True
torch.accelerator.current_stream = MockCuda
torch.Stream = MockCuda


def wrap(fn):
    def normalize(*args, **kw):
        kw.pop("pin_memory", None)
        if "device" in kw and str(kw["device"]).startswith("cuda"):
            kw["device"] = "cpu"
        return fn(*args, **kw)

    return normalize


for name in ("empty", "arange", "full", "zeros", "ones", "empty_like"):
    setattr(torch, name, wrap(getattr(torch, name)))
save = torch.Tensor.to
torch.Tensor.to = lambda self, *args, **kw: save(
    self, *("cpu" if str(x).startswith("cuda") else x for x in args), **kw
)
torch.Tensor.is_pinned = lambda *args: True
os.environ.update(HISPARSE_TAIL_BATCH="1", HISPARSE_PRIVATE_TAIL_BYTES="1048576")
for mode, frac in [("remote", 0), ("mixed", 50), ("local", 100), ("hbm", 0), ("pinned", 0)]:
    assert not path.with_suffix(".private").exists()
    case = Case(mode, 4, 4096, 512, 512, "seal", 2027, frac, local_mib=64, commit_bind=False)
    info = {}
    with (
        torch.inference_mode(),
        patch("bw20_sources.open_store", opencfg),
        patch.object(ResidentSource, "gather", copy),
        source_layer(case, path, path, "cpu", history, info) as layer,
    ):
        engine = backend.Runtime(
            mode=mode,
            batch=4,
            context=4096,
            topk=512,
            hot_rows=512,
            steps=128,
            source=layer,
            verify_rows=0,
        )
        for ids in trace(case):
            engine.step(ids)
        engine.close()
    assert not objects and not path.with_suffix(".private").exists()
    if mode in ("remote", "mixed"):
        assert info["remote_tx"]["read_index_batches"] > 0
    print(
        mode,
        info.get("remote_tx", {}).get("read_index_batches"),
        len(objects),
        "CPU fixture only",
        flush=True,
    )

temp.cleanup()
