"""Paired CPU replay on real SourceLayer tails and the SDK table. No network or GPU."""

import argparse
import json
import sys
import os
from pathlib import Path
from statistics import median
from time import process_time_ns, thread_time_ns
from unittest.mock import patch

from bw27_shm import trial

SWITCH = {
    "index": "HISPARSE_INDEX_BATCH_APPEND",
    "writer": "HISPARSE_SEAL_NOTIFY",
    "both": "HISPARSE_INDEX_BATCH_APPEND",
}


def run(client, batch, setting, changed, probe=False):
    flag = str(int(changed))
    config = {k: "0" for k in SWITCH.values()}
    config[SWITCH[setting]] = flag
    if setting == "both":
        config["HISPARSE_SEAL_NOTIFY"] = flag
    with patch.dict(os.environ, config):
        t, c = thread_time_ns(), process_time_ns()
        r = trial(client, batch, True, False, probe)
        r.update(
            thread_including_fixture_ns=thread_time_ns() - t,
            process_including_fixture_ns=process_time_ns() - c,
            ordinary_ns_per_row=r["ordinary_ns"] / r["ordinary_count"] / batch,
            mirror_and_confirm_ms=(r["mirror_ns"] + r["drain_ns"]) / 1e6,
            changed=changed,
        )
        return r


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("binding", type=Path)
    p.add_argument("--batch", type=int, choices=(16, 64, 256), default=64)
    p.add_argument("--rounds", type=int, choices=range(1, 9), default=3)
    p.add_argument("--arm", choices=SWITCH, default="index")
    a = p.parse_args()
    sys.path.insert(0, str(a.binding.resolve()))
    import rows_memory

    client = rows_memory.KVClient()
    client.ConfigureShm(4 << 20, 4 << 20, 2)
    for mode in (False, True):
        run(client, a.batch, a.arm, mode)
    rows = [
        run(client, a.batch, a.arm, bool(i % 2) ^ x)
        for i in range(a.rounds)
        for x in (False, True, True, False)
    ]
    metrics = {}
    for k in (
        "ordinary_ns_per_row",
        "mirror_and_confirm_ms",
        "drain_ns",
        "ordinary_cpu_ns",
        "ordinary_process_ns",
        "mirror_cpu_ns",
        "mirror_process_ns",
    ):
        if k not in rows[0]:
            continue
        a0, b0 = ([r[k] for r in rows if r["changed"] == x] for x in (False, True))
        ratios = [b / a for a, b in zip(a0, b0, strict=True)]
        metrics[k] = dict(
            A=median(a0), B=median(b0), paired_B_A=median(ratios), wins=sum(x < 1 for x in ratios)
        )
    diag = run(client, a.batch, a.arm, True, True)
    if a.arm in ("both", "writer") and diag.get("seal_notify_groups", 0) <= 0:
        raise RuntimeError("writer notification switch was not exercised")
    print(
        json.dumps(dict(batch=a.batch, arm=a.arm, rounds=a.rounds, samples=rows, summary=metrics, probe=diag))
    )


if __name__ == "__main__":
    main()
