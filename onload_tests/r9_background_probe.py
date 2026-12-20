"""CPU accounting for causal full-page background fills with one C4 row per demand."""

import json

from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.testing import NativeKVFixture, load_test_sdk

from .staged_c4_probe import _C4


class _LocalReader:
    def __init__(self):
        self.data = {}
        self.slots = None

    def register_host_cache(self, slab):
        self.slots = memoryview(slab)
        return self

    def fill(self, key, size, digest, offset):
        self.slots[offset:offset + size] = self.data[key]
        return size

    def close(self):
        self.slots.release()


def run(steps, keys, *, pages=2, window_pages=0):
    if any(type(n) is not int or not 0 < n <= 256 for n in (steps, keys, pages)):
        raise ValueError("expected bounded nonempty trajectory")
    size = _C4.page_bytes
    client, registration = NativeKVFixture(), _LocalReader()
    store = load_test_sdk().HiSparseStore(client, 4 * size, host_cache_provider=registration)
    refs = [store.put(f"page-{i}", bytes((i,)) * size) for i in range(keys)]
    registration.data = {r.key: client.objects[r.key] for r in refs}
    cache = HostPageCache(size * pages, pin_memory=False, register_with=store, reuse_window_bytes=size * window_pages,
                          background_read=dict(max_pending_bytes=size, burst_bytes=size * steps, rate_bytes_per_sec=size))
    row_size = sum(s.length for s in _C4.segments)
    try:
        for step in range(steps):
            i = step % keys
            ref = refs[i]
            with cache.foreground():
                loan, admit = cache.observe(store, ref, 2)
                if loan is not None:
                    with loan:
                        expected = registration.data[ref.key]
                        for part in _C4.segments:
                            start = part.offset + step % 64 * part.stride
                            if loan.view[start:start + part.length] != expected[start:start + part.length]:
                                raise ValueError("stale or incomplete C4 payload")
                elif admit:
                    cache.prefetch(store, ref)
            # Inject a full idle gap to show what the policy can save when a fill finishes between demands.
            cache.wait_prefetch()
        stats = cache.stats()
    finally:
        cache.close()
        store.purge_offline([ref.op_id for ref in refs])
    if store.window_used or client.objects:
        raise RuntimeError("leaked bytes after mock drain")
    demand_bytes = stats["misses"] * row_size
    fill_bytes = stats["registered_fill_bytes"]
    return dict(steps=steps, keys=keys, cache_pages=pages, window_pages=window_pages,
                page_bytes=size, row_bytes=row_size, hits=stats["hits"], fills=stats["registered_fill_pages"],
                no_cache_payload=steps * row_size, foreground_model_bytes=demand_bytes,
                mock_fill_bytes=fill_bytes, combined_model_bytes=fill_bytes + demand_bytes,
                physical_transport_verified=False)


def main():
    for steps, keys, window in ((16, 1, 0), (128, 1, 0), (128, 128, 0), (128, 8, 0), (128, 8, 2)):
        print(json.dumps(run(steps, keys, window_pages=window), sort_keys=True))


if __name__ == "__main__":
    main()
