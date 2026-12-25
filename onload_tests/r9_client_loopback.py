"""Exercise client admission and real replay with simulated URMA and GPU memory."""
import argparse
from collections import Counter
import json
from mmap import PAGESIZE
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from hisparse_onload.ds_direct import DirectControl, DirectImports
from hisparse_onload.pull_transport import PullTransport
from hisparse_onload.testing import load_test_sdk
from hisparse_onload.urma_host_cache import _WIRE
from . import r9_private_loopback as replay
from .r9_pull_loopback import Loopback, PoolKV


class ClientFixture(PoolKV):
    rail_count = 2

    def __init__(self, source="snapshot"):
        self.source = source
        super().__init__()
        self.regions, self.imported, self._by_base = {}, set(), {}
        self.events = []
        self.serial = self.fail = 0
        self.live = True
        self.counters = Counter()
        self.epoch = "11111111-1111-1111-1111-111111111111"

    @staticmethod
    def supports_direct_reads():
        return True

    def prepare_direct_reads(self, keys, rails, session):
        assert rails == 2 and len(session) == 32
        self.events.append(("grant", len(keys)))
        result = []
        for key in keys:
            value = self.objects[key]
            self.serial += 1
            n = ((len(value) + PAGESIZE - 1) // PAGESIZE) * PAGESIZE
            base = self.serial << 24
            partition = self.source != "snapshot"
            self.regions[session, key] = (base, value if partition else memoryview(value).tobytes())
            self._by_base[base] = self.regions[session, key][1]
            rows = []
            for i in range(rails):
                eid = bytes([1 + i]) * 16
                segment = _WIRE.pack(eid, 2, i, base, n, 0x41, self.serial)
                rows.append(dict(index=i, eid=eid, uasid=2, jetty_id=4, jetty_token=5, segment=segment))
            result.append(dict(key=key, size=len(value), owner="B", epoch=self.epoch, token=f"11111111-1111-1111-1111-{self.serial:012x}",
                               version=self.serial, rails=rows, read_partition=partition,
                               preregistered=self.source == "prepared"))
        return result

    def release_direct_reads(self, keys, session, *, rails):
        self.events.append(("release", len(keys)))
        assert rails == 2
        for key in keys:
            region = self.regions.pop((session, key), None)
            assert not region or region[0] not in self.imported
            if region:
                del self._by_base[region[0]]

    def connect(self, rails):
        assert len(rails) == self.rail_count

    def import_region(self, descriptor, n):
        base = _WIRE.unpack_from(descriptor)[3]
        data = self._by_base[base]
        self.imported.add(base)
        return SimpleNamespace(read_only=True, isolated=True, registered_bytes=self.rail_count * n,
                               array=np.frombuffer(data, dtype=np.uint8),
                               revoke_and_drain=lambda: self.imported.remove(base))

    def check_live(self):
        if not self.live:
            raise PermissionError("closed fixture")

    def shutdown(self):
        assert not self.regions and not self.imported and not self._by_base
        self.live = False

    bind = Loopback.bind


def setup(mode, *, bound=False, entries=4096, batch=128, group_retire=True, source="snapshot",
          max_bytes=4 << 20, registered=32 << 20):
    sdk, kv = load_test_sdk(), ClientFixture(source)
    opts = dict(namespace="ds-client-loopback", profile=True, integrity_mode="standard")
    if bound:
        opts["expected_owner_id"] = "B"
    store = sdk.HiSparseStore(kv, 4 << 20, rh2d_mode=mode, **opts)
    store._hisparse_backend = "datasystem"
    imports = DirectImports(kv, max_bytes=max_bytes, max_registered_bytes=registered,
                            max_entries=entries, max_segments=entries)
    control = DirectControl(kv, kv, imports, batch_size=batch, group_retire=group_retire,
                            read_source="partition" if source != "snapshot" else "snapshot")
    staging = None if mode == "required" else np.zeros(65536, np.uint8)
    tx = PullTransport(control, imports, kv.bind, staging=staging)
    store._hisparse_pull = tx
    store._hisparse_pull_foreground = True
    channel = SimpleNamespace(kv=kv, tx=tx, client=control, peers=set(), store=store)
    return channel, store


def run(mode, steps, *, group_retire=True, source="snapshot", **kwargs):
    from functools import partial
    with patch.object(replay, "setup", partial(setup, group_retire=group_retire, source=source)):
        data, result, channel = replay.run(mode, pooled=True, join=True, steps=steps, **kwargs)
    tx = data["transfer"]
    assert not channel.kv.live and not channel.kv.regions
    assert tx["pull_ds_granted"] == tx["pull_prepared_objects"] == tx["pull_ds_released"]
    assert not tx["pull_ds_live_registered_bytes"] and not tx.get("pull_demand_prepare_calls")
    return data, result, channel


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--ungrouped", action="store_true")
    parser.add_argument("--source", choices=("snapshot", "partition", "prepared"), default="snapshot")
    args = parser.parse_args()
    for mode in ("staged", "required"):
        data, _, _ = run(mode, args.steps, group_retire=not args.ungrouped, source=args.source)
        tx = data["transfer"]
        print(json.dumps(dict(simulated=True, source=args.source, mode=mode, steps=args.steps, misses=data["miss_rows"],
                              **{k: v for k, v in tx.items() if k.startswith("pull_ds_") or "_rail_" in k})))


if __name__ == "__main__":
    main()
