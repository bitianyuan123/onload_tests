"""Deterministic CPU replay. Real SDK, pool, queue scheduler and cache. Simulated DMA and GPU."""

from collections import Counter
from hashlib import sha256
import json
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from hisparse_onload import PageTransfer, ReadPolicy
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.multirail import Completion
from hisparse_onload.ops import _bytes
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.pull_control import OwnerReadControl, ReadControl
from hisparse_onload.pull_transport import PullTransport
from hisparse_onload.read_segments import OwnerReadPool, ReadPoolImports
from hisparse_onload.testing import load_test_sdk
from hisparse_onload.urma_pull import RegisteredReadSession
from .test_read_segments import PoolKV
from .staged_c4_probe import _C4


class _Group:
    read_rails = ("a", "b")

    def __init__(self, view, target, owner):
        self.regions, self.target = view.regions, _bytes(target, True)
        self.release = view.pin()
        self.owner = owner
        self.events = []

    def post_chain(self, batch):
        for rail, wr_id, local, (index, pos) in batch:
            data = self.regions[index].array
            start = pos
            for offset, n in local:
                self.target[offset:offset+n] = data[pos:pos+n]
                pos += n
            self.events.append(Completion(wr_id, rail, pos - start, self.owner.fail))
        return len(batch), None

    def wait_completions(self, *, timeout_s):
        sent, self.events = self.events[::-1], []
        return sent

    def wait_visible(self, *, timeout_s):
        return None


class Loopback:
    def __init__(self, kv, store, *, staging, demand=False, max_entries=128):
        self.kv, self.store = kv, store
        self.fail = 0
        self.live = True
        self.table = OwnerMetadata()
        self.counters = Counter()
        self.regions = {}
        self.offset = 0
        self.published = set()
        self.token = self.table.install("simulation", 1, store, [], is_live=self.published.__contains__)
        opts = dict(max_bytes=4 << 20, max_registered_bytes=4 << 20, max_entries=max_entries, max_segments=32,
                    isolated=True)
        self.owner = OwnerReadPool(self.table, self.register, reserve_bytes=256, owner_id="B", **opts)
        self.allowed = {}
        settings = dict(session="loopback", generation=1)
        self.server = OwnerReadControl(self.owner, lambda rows: [self.allowed[k] for k in rows], **settings)
        self.client = ReadControl(self.exchange, **settings)
        imports = ReadPoolImports(self.import_region, **opts)
        self.tx = PullTransport(self, imports, self.bind, staging=staging, demand_prepare=demand)

    def check_live(self):
        if not self.live or self.client.closed or self.client.failed:
            raise PermissionError("expired loopback session")

    def exchange(self, request):
        self.counters[request["op"]] += 1
        return json.loads(json.dumps(self.server(json.loads(json.dumps(request)))))

    def prepare(self, refs):
        additions = [r for r in refs if r not in self.published]
        for ref in additions:
            self.kv.map_page(ref, offset=self.offset, size=4 << 20)
            self.offset += ref.size
        self.published.update(additions)
        self.table.append(self.token, additions)
        ids = self.table.describe(self.token, refs)
        for r, i in zip(refs, ids):
            self.allowed[(r.key, r.size, r.digest)] = (self.token, r, i)
        return self.client.prepare(refs)

    def retire(self, tickets):
        self.client.retire(tickets)

    def close(self):
        self.client.close()
        self.table.close()
        self.live = False

    @staticmethod
    def region(descriptor, array):
        return SimpleNamespace(read_only=True, isolated=True, descriptor=descriptor, registered_bytes=len(array),
                               array=array, revoke_and_drain=lambda: None)

    def register(self, addr, n, guard):
        key = str(len(self.regions))
        self.regions[key] = np.frombuffer(guard.slab, dtype=np.uint8, count=n, offset=addr - guard.base)
        return self.region(key, self.regions[key])

    def import_region(self, key, n):
        self.counters["imports"] += 1
        return self.region(key, self.regions[key])

    def bind(self, view, target, *, kind, stream):
        self.counters["bind_" + kind] += 1
        group = _Group(view, target, self)
        return RegisteredReadSession(group, rails=group.read_rails, source_bytes=view.source_bytes,
                                     destination_bytes=len(group.target), generation=1, is_live=lambda g: self.live,
                                     wait_reusable=lambda **kw: None, max_wr_bytes=65536, queue_depth=8,
                                     post_chain=4, max_dst_sge=4, batch_routing="contiguous"), 1


def setup(mode="staged", *, demand=False, objects=4):
    kv, sdk = PoolKV(), load_test_sdk()
    shared = dict(namespace="pull", integrity_mode="standard", profile=True)
    owner = sdk.HiSparseStore(kv, 4 << 20, **shared)
    reader = sdk.HiSparseStore(kv, 4 << 20, rh2d_mode="staged" if mode == "staged" else "required", **shared)
    refs = [owner.put(f"row{i}", np.random.default_rng(i).bytes(_C4.page_bytes)) for i in range(objects)]
    channel = Loopback(kv, owner, staging=np.zeros(65536, np.uint8) if mode == "staged" else None, demand=demand)
    reader._hisparse_pull = reader._host_cache_provider = channel.tx
    reader._hisparse_pull_foreground = True
    cache = None
    if mode == "hybrid":
        cache = HostPageCache(objects * 40960, pin_memory=False, register_with=reader, max_pending=objects,
                              background_read=dict(rate_bytes_per_sec=1 << 30, burst_bytes=1 << 20,
                                                   max_pending_bytes=1 << 20))
    transfer = PageTransfer(reader, read_policy=ReadPolicy("exact"), host_cache=cache, allow_required_hits=bool(cache),
                            group_lookahead=False, profile=True)
    return channel, transfer, refs


def direct_mock():
    return patch("hisparse_onload.bridge._rh2d_destination", side_effect=lambda dst, stream: (dst, stream))


def run(mode, steps=128):
    channel, transfer, refs = setup(mode)
    release = transfer.retain_read_cache(refs)
    before = channel.counters.copy()
    owner = channel.store.profile_snapshot()
    digest = sha256()
    dst = bytearray(_C4.page_bytes)
    with direct_mock():
        for step in range(steps):
            dst[:] = b"\xff" * len(dst)
            expected = dst.copy()
            items = []
            for i, ref in enumerate(refs):
                row = (step * 7 + i) % 64
                items.append((ref, dst, _C4, _C4, [(row, i)]))
                for base, n in ((0, 576), (36864, 8)):
                    j, k = base + i * n, base + row * n
                    expected[j:j+n] = channel.kv.objects[ref.key][k:k+n].tobytes()
            transfer.gather_batch(items)
            if transfer.host_cache and step == 1:
                transfer.host_cache.wait_prefetch()  # Deterministic admission barrier, excluded from performance claims.
            if dst != expected:
                raise AssertionError(f"guard or row mismatch at step {step}")
            digest.update(dst)
    counters = transfer.stats()
    delta = channel.counters - before
    if delta["prepare"] or delta["retire"] or delta["imports"] or owner != channel.store.profile_snapshot():
        raise AssertionError("unexpected owner work during steady READ")
    release()
    transfer.close_reads()
    channel.store.purge_offline([ref.op_id for ref in refs])
    if channel.store.window_used or transfer.store.window_used or channel.kv.objects:
        raise AssertionError("resource leak")
    keys = ("wrs", "sges", "posts", "completions", "bytes")
    counts = {k: v for k, v in counters.items() if k.startswith("pull_") and k.endswith(keys)}
    return dict(mode=mode, steps=steps, checks="guarded", output_sha256=digest.hexdigest(),
                admission_prepare=before["prepare"], admission_imports=before["imports"],
                steady_owner_calls=0, steady_get=0, hits=counters.get("read_host_cache_pages", 0),
                bindings=sum(delta.values()), released=True, physical_transport_verified=False, **counts)


if __name__ == "__main__":
    for arm in ("staged", "required", "hybrid"):
        print(json.dumps(run(arm), sort_keys=True))
