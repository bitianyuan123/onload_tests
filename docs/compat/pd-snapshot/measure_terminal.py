"""Time frozen 64-row private seals. No transport, worker, bind or GPU is simulated as real."""

import json
import os
import platform
from statistics import median
from time import thread_time_ns
from unittest.mock import patch

from hisparse_onload.async_seal import commit_confirmed
from hisparse_onload.testing import ConfirmedKVFixture
from yr.datasystem import hisparse
from cold_decode import PAGE, page
from compare_extents import quantiles
from compare_writes import VARIANTS


class Endpoint(ConfirmedKVFixture):
    def supports_native_reads(self):
        return True

    def release_native_keys(self, keys):
        pass


def trial(data, fast, identity):
    client = Endpoint()
    with patch.dict(os.environ, HISPARSE_CONFIRM_CREATED=str(int(fast)),
                    HISPARSE_DECODE_IDENTITY=str(int(identity)), HISPARSE_PRIVATE_DATA_RECEIPT="0"):
        root = hisparse.HiSparseStore(client, 8 << 20, profile=True, integrity_mode="standard",
                                     native_read_mode="worker")
        owner = root.private_request()
    store = owner.store
    times = []
    for i, payload in enumerate(data):
        op_id = f"step/{(i+1)*64}"
        start = thread_time_ns()
        lease = store.begin_decode_write(op_id, payload)
        ref = commit_confirmed(store, lease, op_id, PAGE)
        times.append(thread_time_ns() - start)
        assert (ref.digest is None) == identity and client.objects[ref.key] == payload
    stats = store.profile_snapshot()
    assert stats.get("write_confirm_bytes", 0) == (0 if fast else PAGE * len(data))
    assert stats.get("write_checksum_bytes", 0) == (0 if identity else PAGE * len(data))
    assert stats.get("write_decode_identity_keys", 0) == (len(data) if identity else 0)
    owner.close(batch_size=64)
    assert not root.window_used and not client.objects
    return times


if __name__ == "__main__":
    inputs = [memoryview(page(i)) for i in range(128)]
    samples = {key: [] for key in VARIANTS}
    with patch.object(hisparse, "perf_counter_ns", thread_time_ns):
        for i in range(9):
            for name in (list(VARIANTS) if i % 2 == 0 else list(reversed(VARIANTS))):
                times = trial(inputs, *VARIANTS[name])
                if i:
                    samples[name].append(times)
    stats = {key: quantiles([x for row in rows for x in row]) for key, rows in samples.items()}
    ratio = median(1 - median(b) / median(a) for a, b in zip(samples["created"], samples["identity"]))
    print(json.dumps(dict(source="CPU fixture, frozen single page, no READ, RPC, GPU or real grant",
                          machine=platform.machine(), page_bytes=PAGE, clock="thread_time_ns",
                          percentiles=stats, paired_identity_reduction=ratio, samples=samples)))
