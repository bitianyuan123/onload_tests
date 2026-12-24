"""CPU-only paired P/D SDK measurement with a fixed in-memory KV fixture."""

import json
import platform
from statistics import median
from time import thread_time_ns

from hisparse_onload.testing import NativeKVFixture
from yr.datasystem.hisparse import HiSparseStore

from cold_decode import page, role
from probe_pd import PAGE

WIDTH = 64
EXTENTS = 16


def trial(fmt, data):
    kv = NativeKVFixture()
    p = HiSparseStore(
        kv,
        16 << 20,
        profile=True,
        extent_pages=WIDTH,
        integrity_mode="standard",
        request_index_format="hsp3" if fmt == "hsp3" else "compact",
    )
    d = HiSparseStore(kv, 16 << 20, integrity_mode="standard")
    owner = p.private_request()
    entries = {}
    start = thread_time_ns()
    for i in range(0, len(data), WIDTH):
        refs = owner.put_extent(role(i), data[i : i + WIDTH])
        entries.update({role(i + j): (owner.store, ref) for j, ref in enumerate(refs)})
    written = thread_time_ns()
    offer = p.publish_request("cpu", entries, {})
    published = thread_time_ns()
    owner.close()
    begin = thread_time_ns()
    claim = d.claim_request("cpu", "D")
    reader = claim.adopt()
    claim.ack()
    acked = thread_time_ns()
    p.finish_request("cpu")
    for i in (0, WIDTH - 1, WIDTH, len(data) - 1):
        with reader.acquire_read(claim.shards[role(i)]) as lease:
            assert bytes(lease.view) == data[i]
    reader.close()
    assert offer.root not in kv.objects and not any(kv.refcounts.values())
    stats = p.profile_snapshot()
    assert stats["pd_" + fmt + "_indexes"] == 1
    assert stats["extent_page_hash_bytes"] == (len(data) * PAGE if fmt == "hsp3" else 0)
    return {
        "write_ns": written - start,
        "publish_ns": published - written,
        "claim_adopt_ack_ns": acked - begin,
        **{
            k: stats.get(k, 0)
            for k in (
                "extent_page_hash_ns",
                "extent_page_hash_bytes",
                "write_checksum_ns",
                "write_checksum_bytes",
                "write_data_created_keys",
                "write_confirm_bytes",
                "write_confirm_ns",
                "pd_index_bytes",
            )
        },
    }


if __name__ == "__main__":
    data = [page(i) for i in range(WIDTH * EXTENTS)]
    samples = {"hsp3": [], "hsp4": []}
    for i in range(9):
        for fmt in list(samples) if i % 2 == 0 else list(reversed(samples)):
            sample = trial(fmt, data)
            if i:
                samples[fmt].append(sample)
    summary = {
        fmt: {key: median(x[key] for x in rows) for key in rows[0]}
        for fmt, rows in samples.items()
    }
    print(
        json.dumps(
            {
                "source": "cpu-thread-time-only",
                "machine": platform.machine(),
                "kv_bytes": len(data) * PAGE,
                "extent_pages": WIDTH,
                "median": summary,
                "samples": samples,
            },
            indent=2,
        )
    )
