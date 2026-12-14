"""Compare two staged fill paths with native loopback workers and an in-process CPU WRITE emulator."""

import argparse
import hashlib
import json
from pathlib import Path
from uuid import uuid4

from hisparse_onload import PageTransfer, RowLayout, open_store
from hisparse_onload.host_cache import HostPageCache
from yr.datasystem.hisparse import HiSparseStore


class OwnerWrites:
    def __init__(self, owner, refs):
        self.owner = owner
        self.refs = {r.key: r for r in refs}
        self.writes = 0
        self.nbytes = 0
        self.slab = None

    def register_host_cache(self, slab):
        if self.slab is not None:
            raise RuntimeError("duplicate mock registration")
        self.slab = memoryview(slab).cast("B")
        return self

    def fill(self, key, size, digest, offset):
        ref = self.refs[key]
        if (ref.size, ref.digest) != (size, digest) or not 0 <= offset <= self.slab.nbytes - size:
            raise ValueError("fill outside issued object or slot")
        with self.owner.acquire_read(ref) as source:
            self.slab[offset:offset + size] = source.view
        self.writes += 1
        self.nbytes += size
        return size

    def close(self):
        self.slab.release()
        self.slab = None


def run_arm(config, owner_id, consumer_id, mode):
    config = {**config, "namespace": "cpu-dualreg-" + uuid4().hex, "profile": True}
    if config.get("host_cache") or config.get("rh2d_mode", "staged") != "staged":
        raise ValueError("supply a staged base configuration")
    owner = open_store({**config, "local": config["owner"]})
    base = open_store(config)
    layout, destination_layout = RowLayout.linear(8, 64), RowLayout.linear(4, 64)
    payloads, refs = {}, {}
    try:
        for req in range(3):
            for layer in range(2):
                for page in range(8):
                    k = (req, layer, page)
                    data = bytes((37 * req + 23 * layer + 41 * page + i * 7 + i // 64) % 256 for i in range(512))
                    payloads[k] = data
                    refs[k] = owner.put(f"{req}/{layer}/{page}", data)
        locations = base.locations(list(refs.values()))
        if (len(locations) != len(refs) or owner_id == consumer_id or
                any(size != 512 or set(workers) != {owner_id} for size, workers in locations)):
            raise RuntimeError("source shards must start exclusively on B")
        writer = OwnerWrites(owner, refs.values())
        store = HiSparseStore(base._reader, config["window_bytes"], owner_client=base._writer, profile=True,
                              durable=config.get("durable", False), namespace=config["namespace"], host_cache_provider=writer)
        cache = HostPageCache(8192, pin_memory=False, register_with=store if mode == "dualreg" else None)
        transfer = PageTransfer(store, host_cache=cache, profile=True, admission_hits=2, group_lookahead=False)
        outputs = hashlib.sha256()
        try:
            for step in range(12):
                for req in range(3):
                    for layer in range(2):
                        k = (req, layer, int(step in (3, 9)))
                        offset = 4 * (step % 2)
                        target = bytearray(256)
                        transfer.gather(refs[k], target, layout, destination_layout, [(offset + i, i) for i in range(4)])
                        if target != payloads[k][64 * offset:64 * offset + 256]:
                            raise ValueError("sparse output differs from expected rows")
                        outputs.update(target)
        finally:
            transfer.discard_host_cache()
            cache.close()
        sdk, hits, stats = store.profile_snapshot(), transfer.stats(), cache.stats()
        if store.window_used or owner.window_used or stats["used_bytes"] or stats["active_leases"] or stats["pending_prefetch"]:
            raise ValueError("window or cache slot was not drained")
        return dict(output_sha256=outputs.hexdigest(), verified_outputs=72, verified_selected_bytes=72 * 256,
                    ready_hits=hits.get("host_cache_hit_pages", 0),
                    A_sdk_buffer_calls=sdk.get("read_native_calls", 0),
                    A_sdk_materialized_bytes=sdk.get("materialized_bytes", 0),
                    B_verified_source_bytes=owner.profile_snapshot().get("materialized_bytes", 0),
                    cache_admission_copy_bytes=stats["cpu_copy_bytes"],
                    A_registered_fill_bytes=stats["registered_fill_bytes"], mock_B_write_bytes=writer.nbytes,
                    mock_B_writes=writer.writes, cache_and_windows_drained=True)
    finally:
        owner.purge_offline([ref.op_id for ref in refs.values()])


def compare(config, owner_id, consumer_id):
    copy, dual = (run_arm(config, owner_id, consumer_id, mode) for mode in ("copy", "dualreg"))
    if (copy["output_sha256"] != dual["output_sha256"] or copy["ready_hits"] != dual["ready_hits"] or
            not 0 < copy["cache_admission_copy_bytes"] == dual["A_registered_fill_bytes"] == dual["mock_B_write_bytes"]
            or dual["cache_admission_copy_bytes"] or dual["B_verified_source_bytes"] != dual["mock_B_write_bytes"]
            or copy["A_sdk_materialized_bytes"] - dual["A_sdk_materialized_bytes"] != dual["A_registered_fill_bytes"]):
        raise AssertionError("the two paths did not account for the same work")
    return dict(copy=copy, dualreg=dual)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    a = parser.parse_args()
    print(json.dumps(compare(json.loads(a.config.read_bytes()), a.owner_id, a.consumer_id), indent=2))


if __name__ == "__main__":
    main()
