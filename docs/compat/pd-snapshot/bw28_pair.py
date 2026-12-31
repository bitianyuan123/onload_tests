"""Run or re-audit one Runtime switch. Never mix annotated and scored steps."""

import argparse
import json
import os
import subprocess
from pathlib import Path

from bw20_runtime import cases
from bw23_review import digest, inspect_runtime, provenance, workload
from probe_pd import require

SWITCHES = {
    "index": ("HISPARSE_INDEX_BATCH_APPEND", 0, 1),
    "writer": ("HISPARSE_SEAL_NOTIFY", 0, 1),
    "pin": ("HISPARSE_SEAL_PIN_WORKERS", 0, 1),
    "gpu2": ("HISPARSE_INDEX_GPU_GROUP", 1, 2),
    "gpu4": ("HISPARSE_INDEX_GPU_GROUP", 1, 4),
    "gpu8": ("HISPARSE_INDEX_GPU_GROUP", 1, 8),
}


def verify_activity(info, factor, changed):
    tx = [info.get(k, {}) for k in ("remote_tx", "local_tx")]
    notifications = info.get("seal_notifications", {})
    counts = dict(
        appends=info.get("plan", {}).get("mirror_index_append_pages", 0),
        declines=info.get("plan", {}).get("mirror_index_append_declines", 0),
        notifications=notifications.get("seal_notify_groups", 0),
        skipped=notifications.get("seal_notify_checks_avoided", 0),
        pins=sum(t.get("seal_pinned_workers", 0) for t in tx),
        waits_saved=sum(t.get("read_row_gpu_waits_saved", 0) for t in tx),
    )
    for layer in tx:
        require(
            layer.get("read_row_gpu_events", 0) - layer.get("read_row_gpu_groups", 0)
            == layer.get("read_row_gpu_waits_saved", 0)
            >= 0,
            "GPU wait accounting",
        )
    selected = {"index": "appends", "writer": "notifications", "pin": "pins"}.get(factor, "waits_saved")
    require((counts[selected] > 0) == changed, "switch not exercised or baseline contaminated")
    return counts


def compare(docs, factor, order):
    key, base, candidate = SWITCHES[factor]
    common, rows = set(), []
    last = 0
    require(order in ("ABBA", "BAAB") and len(docs) == 4, "need four ordered legs")
    for doc, leg in zip(docs, order, strict=True):
        row, phases = inspect_runtime(doc, score=True)
        provenance(doc)
        require(last < doc["start"] < doc["stop"], "overlap or reused leg")
        last = doc["stop"]
        settings = doc["settings"].copy()
        require(int(settings.pop(key)) == (base if leg == "A" else candidate), "unexpected setting")
        common.add(
            digest(
                [
                    settings,
                    workload(doc, False),
                    doc["trace"],
                    doc["builds"],
                    doc["cpu_placement"],
                    doc["source_sha"],
                    doc["runtime_sha"],
                ]
            )
        )
        info = doc["info"]
        rows.append(
            dict(
                arm=leg,
                sha=digest(doc),
                activity=verify_activity(info, factor, leg == "B"),
                time_ns=row["wall_ns"] + row["drain_ns"],
                cpu_ns=info["replay_cpu_ns"],
                active_ns=row["wall_ns"],
                confirm_ns=row["drain_ns"],
                confirm_cpu_ns=info["drain_cpu_ns"],
                step_p99_us=row["wall_p99_us"],
                steps=phases,
            )
        )
    require(len(common) == 1, "case, binary, misses, placement or second switch changed")
    ratios = []
    for i in (0, 2):
        a, b = sorted(rows[i : i + 2], key=lambda x: x["arm"])
        ratios.append({key: b[key] / a[key] for key in ("time_ns", "cpu_ns", "active_ns", "step_p99_us")})
    return dict(factor=factor, order=order, shape=docs[0]["case"], paired_B_A=ratios, legs=rows)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("action", choices=("run", "audit"))
    p.add_argument("path", type=Path)
    p.add_argument("factor", choices=SWITCHES)
    p.add_argument("group", choices=("focus", "pressure", "equalrows"))
    p.add_argument("case", type=int)
    p.add_argument("--profile", default="fusion")
    p.add_argument("--order", choices=("ABBA", "BAAB"), default="ABBA")
    a = p.parse_args()
    key, base, candidate = SWITCHES[a.factor]
    matrix = cases(a.group, seed=int(os.getenv("BW27_SEED", "3037")), export="packed")
    require(0 <= a.case < len(matrix), "case index out of range")
    expected = matrix[a.case]
    require(expected.mode in ("local", "remote", "mixed"), "use a DS case")
    if a.action == "run":
        a.path.mkdir(mode=0o700)
    docs = []
    for i, label in enumerate(a.order):
        leg = a.path / str(i)
        if a.action == "run":
            env = dict(os.environ, **{key: str(base if label == "A" else candidate)})
            subprocess.run(
                [
                    "bash",
                    str(Path(__file__).with_name("bw27-runtime.sh")),
                    "one",
                    str(leg),
                    a.group,
                    str(a.case),
                    a.profile,
                    "0",
                    "none",
                ],
                env=env,
                check=True,
            )
        (data,) = (leg / "run-0").glob("*.json")
        docs.append(json.loads(data.read_bytes()))
        require(docs[-1]["group"] == a.group and data.stem == expected.key(), "wrong workload or seed")
    result = compare(docs, a.factor, a.order)
    if a.action == "run":
        with (a.path / "result.json").open("x") as out:
            json.dump(result, out, allow_nan=False)
    print(json.dumps(dict(factor=a.factor, paired_B_A=result["paired_B_A"]), allow_nan=False))


if __name__ == "__main__":
    main()
