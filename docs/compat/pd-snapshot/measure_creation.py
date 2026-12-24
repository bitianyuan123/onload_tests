"""Paired SDK thread-CPU probe. Only the in-memory transport and grant counters are simulated."""

import json
import os
import platform
from statistics import median
from time import thread_time_ns
from unittest.mock import patch

from hisparse_onload.testing import ConfirmedKVFixture
from yr.datasystem import hisparse
import measure_seal as bench
from cold_decode import PAGE, page


def run():
    payload = [page(i) for i in range(bench.WIDTH * bench.EXTENTS)]
    samples = {"legacy": [], "created": []}
    with patch.object(bench, "NativeKVFixture", ConfirmedKVFixture), \
            patch.object(hisparse, "perf_counter_ns", thread_time_ns):
        for i in range(9):
            for mode in (list(samples) if i % 2 == 0 else list(reversed(samples))):
                fast = mode == "created"
                with patch.dict(os.environ, HISPARSE_CONFIRM_CREATED=str(int(fast)),
                                HISPARSE_PRIVATE_DATA_RECEIPT="0", HISPARSE_DECODE_IDENTITY="0"):
                    row = bench.trial("hsp4", payload)
                size = len(payload) * PAGE
                assert row["write_checksum_bytes"] == size
                assert row["write_confirm_bytes"] == (0 if fast else size)
                assert row["write_data_created_keys"] == (bench.EXTENTS if fast else 0)
                if i:
                    samples[mode].append(row)
    return dict(source="CPU fixture only, no RPC/URMA/GPU", clock="thread_time_ns", machine=platform.machine(),
                bytes=size, extent_pages=bench.WIDTH, samples=samples,
                medians={k: {f: median(row[f] for row in rows) for f in rows[0]} for k, rows in samples.items()},
                paired_cpu_reduction=median(1 - b["write_ns"] / a["write_ns"] for a, b in
                                            zip(samples["legacy"], samples["created"])))


if __name__ == "__main__":
    print(json.dumps(run(), indent=2))
