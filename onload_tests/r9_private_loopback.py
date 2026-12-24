"""Private decode with separate A/B SDK roots. CPU fixtures replace DMA and CUDA only."""
import argparse
import json
import os
from unittest.mock import patch

import numpy as np
import torch

from hisparse_onload.private_read import PrivateOwnerReadControl, PrivateReadControl
from hisparse_onload.testing import load_test_sdk
from .growing_replay import GrowingHistory
from .r9_pull_loopback import Loopback, PoolKV, direct_mock
from .replay_kv import KVShape
from .replay_targets import GpuTargetPool
from .replay_workload import ReplaySpec, run_replay


class PrivateLoopback(Loopback):
    def __init__(self, kv, store, *, staging=None):
        super().__init__(kv, store, staging=staging, max_entries=4096)
        self.table.revoke(self.token)
        self.peers = set()
        self.messages = []
        settings = dict(session="private-loopback", generation=1)
        self.server = PrivateOwnerReadControl(self.owner, store, authorize_scope=self.peers.__contains__, **settings)
        self.client = PrivateReadControl(self.exchange, **settings)

    def exchange(self, request):
        self.messages.append(request)
        return super().exchange(request)

    def prepare_private(self, items):
        for _, ref in items:
            self.kv.map_page(ref, offset=self.offset, size=4 << 20)
            self.offset += ref.size
        return self.client.prepare_private(items)


def setup(mode="required", *, bound=False):
    sdk, kv = load_test_sdk(), PoolKV()
    opts = dict(namespace="private-loopback", profile=True, integrity_mode="standard")
    if bound:
        opts["expected_owner_id"] = "B"
    owner = sdk.HiSparseStore(kv, 4 << 20, **opts)
    reader = sdk.HiSparseStore(kv, 4 << 20, rh2d_mode=mode, **opts)
    staging = None if mode == "required" else np.zeros(65536, np.uint8)
    channel = PrivateLoopback(kv, owner, staging=staging)
    reader._hisparse_pull = channel.tx
    reader._hisparse_pull_foreground = True
    return channel, reader


def run(mode="required", *, batch=4, data_receipt=True, steps=12, pooled=False, join=False, events=None, delta=0, bound=False,
        queue=False, rows=None, spec=None, append_provider=None, layout="split-kv"):
    if join and not pooled:
        raise ValueError("joined loopback needs pooled targets")
    if delta:
        batch = 0
    spec = spec or ReplaySpec(requests=4, steps=steps, context_rows=8, layers=2, topk=4, hot_rows=4,
                      pattern="window", locality_rows=4)
    shape = KVShape(4, 1, 2, "float16", layout)
    with (patch.dict(os.environ, HISPARSE_PROFILE="1", HISPARSE_PULL_JOIN="0", HISPARSE_PRIVATE_TAIL_BYTES="0" if delta else "8192",
                     HISPARSE_DELTA_LAYERS=str(delta), HISPARSE_DELTA_BOUND=str(int(bound)),
                     HISPARSE_PRIVATE_DATA_RECEIPT=str(int(data_receipt)), HISPARSE_SEAL_BORROW="1",
                     HISPARSE_DIRECT_ASYNC_SEAL="1", HISPARSE_ASYNC_SEAL_DEPTH="16" if batch else "0",
                     HISPARSE_SEAL_BATCH_PAGES=str(batch or 1), HISPARSE_READ_POLICY="exact"),
          patch("onload_tests.replay_targets._destination",
                side_effect=lambda device, n, **kw: (torch.empty(n, dtype=torch.uint8),)),
          patch("hisparse_onload.row_cache.allocate_slab", side_effect=lambda n: np.empty(n, np.uint8)),
          patch("onload_tests.replay_kv._validate_direct_destination"), direct_mock()):
        channel, store = setup(mode, bound=bound)
        if append_provider:
            channel.tx.append_provider = append_provider(channel)
        if rows:
            store._hisparse_row_cache = rows
        original = store.private_request

        def admit(*args, **kwargs):
            request = original(*args, **kwargs)
            channel.peers.add(request.store._source_scope)
            return request

        store.private_request = admit
        backend = GrowingHistory(shape, context_rows=spec.context_rows, decode_steps=spec.steps,
                                 layers=spec.layers, hot_rows=spec.hot_rows, store=store,
                                 owner_id="B", consumer_id="A", warmup_steps=1)
        if pooled:
            backend.gpu_targets = GpuTargetPool(
                backend.transfer, slots=2, shape=(spec.layers, spec.hot_rows, 2, shape.heads, shape.head_dim),
                dtype=torch.float16, factory=None, prepare_bar1=False)
            backend.join_gpu_read = join
        if queue:
            from .replay_misses import ReplayMisses
            if not join:
                raise ValueError("miss queue requires joined READ")
            backend.misses = ReplayMisses(backend, spec.topk)
        try:
            result = run_replay(spec, backend, max_active=2, batch_size=2,
                                layer_trace=events.append if events is not None else None)
        finally:
            backend.close()
    data = backend.stats()
    if store.window_used or channel.store.window_used or channel.kv.objects or not channel.client.closed:
        raise AssertionError("private replay did not drain")
    return data, result, channel


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=int, default=12)
    parser.add_argument("--join-read", action="store_true", help="add pooled host and GPU READ per-request and joined controls")
    parser.add_argument("--miss-queue", action="store_true", help="compare CPU queue producer on both joined routes")
    parser.add_argument("--delta-layers", type=int, choices=(0, 1, 2), default=0)
    parser.add_argument("--bound", action="store_true")
    args = parser.parse_args()
    if args.miss_queue and not args.join_read:
        parser.error("--miss-queue requires --join-read")
    if args.bound and not args.delta_layers:
        parser.error("--bound requires --delta-layers")
    if not 8 <= args.steps <= 256:
        parser.error("use 8..256 steps for this bounded fixture")
    for mode in ("staged", "required"):
        for group in ((0,) if args.delta_layers else (0, 4)):
            for joined in ((False, True) if args.join_read else (False,)):
                stats, result, link = run(mode, batch=group, steps=args.steps, pooled=args.join_read, join=joined,
                                          delta=args.delta_layers, bound=args.bound, queue=joined and args.miss_queue)
                print(json.dumps(dict(mode=mode, batch=group, joined=joined, trace=result["trace_id"],
                                      rows=stats["verified_decode_rows"], attention=stats["verified_attention_outputs"],
                                      selected_bytes=stats["selected_onload_bytes"],
                                      sealed_rows=stats.get("sealed_read_rows", 0),
                                      tail_bytes=stats["transfer"].get("read_tail_selected_bytes", 0),
                                      miss_queue=stats.get("miss_queue"), step_delta=stats.get("step_delta"), retirement=stats.get("retirement"),
                                      physical_transport_verified=False, owner=link.server.stats(),
                                      **link.tx.stats()), sort_keys=True))


if __name__ == "__main__":
    main()
