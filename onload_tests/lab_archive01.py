"""Recompute the archived Lab comparison tables offline. Never execute archived scripts."""

import argparse
import csv
import json
from pathlib import Path

_DIRECT = tuple(f"{op}-{policy}" for op in ("read", "write") for policy in ("exact", "adaptive", "scale-span"))
_SDK = ("local-page", "remote-page", "remote-exact")
_ARMS = ("hbm", "native", "pinned") + _SDK + _DIRECT


def require(condition, label):
    if not condition:
        raise ValueError(f"inconsistent archive-01 counters: {label}")


def arm_name(row):
    if "direct_policy" in row:
        return row["arm"].removeprefix("urma-") + "-" + row["direct_policy"]
    return row["placement"] + "-" + row["arm"] if row["placement"] else row["arm"]


def load(root):
    with (root / "matrix-summary.csv").open(encoding="utf-8-sig", newline="") as stream:
        matrix = list(csv.DictReader(stream))
    indexed = {(r["round"], r["arm"]): r for r in matrix}
    require(len(indexed) == len(matrix) == 53 and all(r["status"] == "VERIFIED" for r in matrix), "matrix")
    data = {}
    for group, samples, steps in (("smoke", 2, 2), ("smoke2", 2, 2), ("fixed-01", 1024, 1024), ("decode-01", 128, 127)):
        runs = json.loads((root / f"{group}-comparison.json").read_text(encoding="utf-8"))["runs"]
        data[group] = {arm_name(r): r for r in runs}
        require(len(runs) == len(_ARMS) and set(data[group]) == set(_ARMS), "comparison arms")
        require(len({r["active"]["output_sha256"] for r in runs}) == 1, "attention output")
        for key, r in data[group].items():
            a = r["active"]
            t = a["totals"]
            timing = a["timings"]
            row = indexed[group, key]
            require(int(row["n"]) == r["samples"] == samples and a["samples"] == steps, "sample count")
            phases = ("resolve_submit_ns", "plan_export_ns", "onload_ns", "attention_and_drain_ns")
            require(abs(sum(timing[k]["mean"] for k in phases) - timing["wall_ns"]["mean"]) < 0.1, "wall")
            require(r["env"]["HISPARSE_LAB_MAPPED_GATHER"] == "0", "mapped")
            if key in _SDK:
                require(t["read_native_calls"] == (1810 if steps == 127 else steps*14), "SDK call count")
                require(t["read_native_keys"] == (3525 if steps == 127 else steps*28), "SDK key count")
                require(r["acquire"] == r["submit"] == 2, "SDK width")
            if key in _DIRECT:
                require(t["read_direct_h2d_calls"] == 2*t["direct_transfers"], "staging")
                require(t["direct_wr_count"] == t["direct_cqe_count"], "CQEs")
                require(t.get("direct_control_calls", 0) == (t["direct_transfers"] if key.startswith("write") else 0),
                        "control")
                require(t["direct_bytes"] == t["read_direct_planned_bytes"], "payload")
                require(r["direct_options"]["source"] == "arena" and r["reclaim"]["remaining"] == 0, "lifetime")
                final = r["direct_after_close"]
                volume = final if steps == 127 else t
                require(int(row["direct_bytes"]) == volume["direct_bytes"], "CSV bytes")
                require(int(row["useful_bytes"]) == r["selected_bytes"], "selected")
                if steps == 127:
                    update = r["direct_active"]["incremental_totals"]
                    require((final["direct_prepared_pages"], final["direct_metadata_hits"], final["direct_transfers"])
                            == (96, 3556, 161), "decode counts")
                    require((update["direct_prepare_calls"], update["direct_retire_calls"],
                             update["direct_control_calls"]) == (32, 31, 63), "tail versions")
    return data["fixed-01"], data["decode-01"]


def compare(fixed, decode):
    for key in _ARMS:
        a, b = (group[key]["active"]["timings"] for group in (fixed, decode))
        fields = [f"{tm[k]['p50']/1e3:.2f} / {tm[k]['p99']/1e3:.2f}"
                  for tm in (a, b) for k in ("onload_ns", "wall_ns")]
        inc = b["incremental_write_ns"]["mean"] / 1e3
        wall = b["wall_ns"]["mean"] / 1e3
        yield "| " + " | ".join([key, *fields, f"{inc:.2f}", f"{wall+inc:.2f}"]) + " |"
    yield ""
    for key in _SDK:
        a = fixed[key]["active"]
        t = a["totals"]
        fields = [t[k] / a["samples"] / 1e3 for k in
                  ("read_native_ns", "acquire_ns", "gather_submit_ns", "gather_drain_release_ns", "read_ns")]
        fields.append(t["read_native_ns"] / t["read_native_calls"] / 1e3)
        yield "| " + key + " | " + " | ".join(f"{n:.2f}" for n in fields) + " |"
    yield ""
    for key in _DIRECT:
        row = decode[key]
        a = row["active"]
        counters = row["direct_after_close"]
        write = a["timings"]["incremental_write_ns"]["mean"] * a["samples"] / 1e6
        share = write / (write + a["timings"]["wall_ns"]["mean"] * a["samples"] / 1e6)
        control = row["direct_active"]["incremental_totals"]["direct_control_ns"] / 1e6
        data = [key, *(str(counters[k]) for k in ("direct_bytes", "direct_wr_count", "direct_post_calls")),
                f"{write:.2f}", f"{write/32:.3f}", f"{share:.1%}", f"{control:.2f}"]
        yield "| " + " | ".join(data) + " |"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    print("\n".join(compare(*load(parser.parse_args().root))))
