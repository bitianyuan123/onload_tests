"""Verify a C8 layer against a private Mooncake TCP pair or an isolated staged store."""

import argparse
import json
import os
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import torch

from hisparse_onload import ReadPolicy, RowLayout, ShardLayout, open_store
from hisparse_onload.ascend import AscendPageSource
from hisparse_onload.portable import PageSchema
from onload_tests.mooncake_probe import _master


def _cpu_submit(staging, hot, slots):
    for i, slot in enumerate(slots):
        hot.view(torch.uint8)[divmod(slot, hot.shape[1])] = staging[i]


def exercise(producer, reader, device="cpu", read_policy="auto"):
    rows, width, stride = 128, 656, 132
    schema = PageSchema(
        sha256(b"ascend-c8-loopback-v1").hexdigest(),
        0,
        1,
        7,
        1,
        (ShardLayout("KV", "ascend-c8-int8-le-v1", (576,), RowLayout.linear(rows, width)),),
    )
    writer = AscendPageSource(producer, schema)
    source = AscendPageSource(reader, schema, staging_rows=2, profile=True, read_policy=ReadPolicy(read_policy))
    pages = torch.randint(-128, 128, (2, rows, width), dtype=torch.int8, generator=torch.Generator().manual_seed(100))
    host = torch.zeros((3 * rows, width), dtype=torch.int8)
    backing = torch.full((2 + stride + rows, width), 37, dtype=torch.int8, device=device)
    hot = torch.as_strided(backing, (2, rows, width), (stride * width, width, 1), storage_offset=width)
    expected = torch.full_like(backing, 37, device="cpu")
    staging = torch.empty((source.staging_rows, width), dtype=torch.uint8)
    ids = torch.tensor([[128, 254, 383, -7]], dtype=torch.int32, device=device)
    slots = torch.tensor([[0, 128, 255, -7]], dtype=torch.int32, device=device)
    counts = torch.tensor([3], dtype=torch.int32, device=device)
    expected[[1, 133, 260]] = pages[[0, 0, 1], [0, 126, 127]]
    ops = []
    with ExitStack() as stack:
        if device == "npu":
            from vllm_ascend.hisparse.external_pages import _MappedPageSource

            binding = _MappedPageSource(source, hot.device)
            stack.callback(binding.close)
            gather = binding.gather
        else:

            def gather(*args):
                source.gather(*args, staging=staging, submit=_cpu_submit)

        for prefix, page in zip(("p1", "p2"), pages):
            key = writer.publish(prefix, page, valid_rows=rows)
            with producer.retain(key) as refs:
                ops.extend([refs["KV"].op_id, "prefix-manifest/" + key])
        with source.admit({1: "p1", 2: "p2"}):
            gather(host, hot, ids, slots, counts, None, None, None, 0)
            gather(host, hot, ids, slots, torch.zeros_like(counts), None, None, None, 0)
    actual = backing.cpu()
    stats = source.stats()
    if (
        not torch.equal(actual, expected)
        or stats["store_rows"] != 3
        or stats["staging_batches"] != 2
        or stats["active_blocks"]
        or reader.window_used
        or producer.window_used
    ):
        raise RuntimeError("C8 byte, coverage or lifetime mismatch")
    snapshot = reader.profile_snapshot()
    producer.purge_offline(ops)
    return {
        "device": device,
        "read_policy": read_policy,
        "schema_sha256": schema.fingerprint,
        "output_sha256": sha256(actual.numpy().tobytes()).hexdigest(),
        "selected_bytes": 3 * width,
        "source": stats,
        "materialized_bytes": snapshot.get("materialized_bytes"),
        "mooncake_range_bytes": snapshot.get("mooncake_range_bytes"),
    }


def probe(*, master_bin=None, config=None, device="cpu", read_policy="auto"):
    if device == "npu":
        import torch_npu  # noqa: F401
    namespace = "ascend-probe-" + uuid4().hex
    env = {
        "HISPARSE_SPARSE_CHUNK_BYTES": "656",
        "HISPARSE_CHUNK_INDEX_MAX_BPS": "0",
        "HISPARSE_READ_PROMOTE_RANGES": "0",
        "HISPARSE_READ_PROMOTE_BUDGET_BYTES": "0",
        "MC_STORE_MEMCPY": "0",
    }
    with patch.dict(os.environ, env), ExitStack() as stack:
        if master_bin is not None:
            address = stack.enter_context(_master(master_bin))
            configs = [
                {
                    "backend": "mooncake",
                    "mooncake_options": {"ranges": "required"},
                    "window_bytes": 1 << 20,
                    "mooncake": {
                        "local_hostname": "127.0.0.1",
                        "metadata_server": "P2PHANDSHAKE",
                        "global_segment_size": capacity,
                        "local_buffer_size": 4 << 20,
                        "protocol": "tcp",
                        "rdma_devices": "",
                        "master_server_addr": address,
                    },
                }
                for capacity in (16 << 20, 0)
            ]
        else:
            configs = [json.loads(config.read_text())]
        stores = []
        for options in configs:
            store = open_store(dict(options, profile=True, namespace=namespace), require_prefix_candidate=True)
            if callable(getattr(store, "close", None)):
                stack.callback(store.close)
            stores.append(store)
        return exercise(stores[0], stores[-1], device, read_policy)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    path = parser.add_mutually_exclusive_group(required=True)
    path.add_argument("--master-bin", type=Path)
    path.add_argument("--config", type=Path)
    parser.add_argument("--device", choices=("cpu", "npu"), default="cpu")
    parser.add_argument("--read-policy", choices=("page", "sparse", "auto"), default="auto")
    print(json.dumps(probe(**vars(parser.parse_args())), sort_keys=True))
