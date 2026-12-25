"""Time SDK plan building and lease acquisition with the same in-memory endpoint on both revisions."""

import json
import os
import platform
from hashlib import sha256
from pathlib import Path

from hisparse_onload.testing import load_test_sdk
from test_shared_decode import fixture


def measure(rows):
    run = fixture("worker", "batch", 1, rows=rows, steps=128, delay_us=0, warmup=8)
    assert run["peak"] == 1 and all(r["calls"] == 1 for r in run["samples"])
    return dict(rows=rows, digest=run["digest"], cpu_ns=run["cpu_ns"], wall_ns=run["wall_ns"],
                samples=[[s["cpu_ns"], s["wall_ns"]] for s in run["samples"]])


if __name__ == "__main__":
    os.environ["HISPARSE_NATIVE_READ_GROUPS"] = "0"
    sdk = sha256(Path(load_test_sdk().__file__).read_bytes()).hexdigest()
    print(json.dumps(dict(machine=platform.machine(), python=platform.python_version(), sdk_sha256=sdk,
                          columns=["process_cpu_ns", "wall_ns"], requests=2, warmup=8, steps=128,
                          transport="InstrumentedEndpoint, no wait, no native binding or URMA",
                          runs=[measure(n) for n in (1, 16, 64)]), separators=(",", ":")))
