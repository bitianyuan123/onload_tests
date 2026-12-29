"""Cross-check repetitions and exact D policies after the individual BW20 audits."""

import argparse
import itertools
import json
from dataclasses import replace
from pathlib import Path

from bw5_native import check
from bw20_linear import BATCHES, Shape, window_signatures
from bw20_runtime import cases
from bw20_sdk import ARMS


def paired(data, labels, keys):
    check(len(data) == len(labels), "missing repetition")
    for d, label in zip(data, labels, strict=False):
        settings = d["settings"]
        check(all(int(settings.get(k, -1)) == v for k, v in ARMS[label].items()), "wrong D policy")
    invariant = [{k: v for k, v in d["settings"].items() if k not in ARMS["base"]} for d in data]
    check(all(g == invariant[0] for g in invariant), "geometry drift")
    for key in keys:
        check(all(d[key] == data[0][key] for d in data), "changed " + key)


def linear(root, arm, require_holdout=False):
    result = []
    groups = [("linear-", 2027)]
    if require_holdout:
        groups.append(("linear-holdout-", 3037))
    for batch in BATCHES:
        prior = None
        for prefix, seed in groups:
            paths = [root / (prefix + label) / f"b{batch}.json" for label in ("a1", "b1", "b2", "a2")]
            data = [json.loads(p.read_text()) for p in paths]
            paired(data, ["base", arm, arm, "base"], ("trace", "shape"))
            check(len({d["pid"] for d in data}) == 4, "linear baseline or candidate reused")
            if require_holdout:
                shape = Shape(**data[0]["shape"])
                check(shape.batch == batch and shape.seed == seed and 128 <= shape.windows <= 1024,
                      "wrong linear batch or seed")
                signature, windows = window_signatures(shape)
                check(data[0]["trace"] == signature, "linear trace does not match recorded seed")
                if prior is None:
                    prior = (shape, windows, data)
                else:
                    check(shape == replace(prior[0], seed=seed)
                          and windows.isdisjoint(prior[1]), "linear holdout overlaps tuning or shape changed")
                    check([d["settings"] for d in data] == [d["settings"] for d in prior[2]],
                          "linear holdout policy drift")
            totals = [sum(c["ns"] for s in d["samples"] for c in s["calls"]) for d in data]
            result.append({"batch": batch, "seed": data[0]["shape"]["seed"],
                           "duration_ratios": [totals[1] / totals[0], totals[2] / totals[3]]})
    return result


def runtime(root, arm, local_mib, export):
    runs = {}
    identities = set()
    for group in ("batch", "mixed", "mixed128", "holdout"):
        reverse = group != "holdout"
        order = []
        for c in cases(group, seed=3037 if not reverse else 2027, local_mib=local_mib, export=export):
            paths = [
                root / ("rt-" + group + suffix) / (c.key() + ".json")
                for suffix in (("", "-reverse") if reverse else ("",))
            ]
            pair = [json.loads(p.read_text()) for p in paths]
            for d in pair:
                d["settings"] = {k.removeprefix("DS_NATIVE_READ_"): v for k, v in d["settings"].items()}
                identities.add(
                    json.dumps(
                        [d[k] for k in ("builds", "device", "runtime_sha", "torch", "settings", "budget")],
                        sort_keys=True,
                    )
                )
            paired(pair, [arm] * len(pair), ("case", "trace", "group"))
            if reverse:
                check(pair[1]["start"] > pair[0]["stop"], "reused forward leg or concurrent timed GPU use")
                order.append((pair[0]["start"], pair[1]["start"]))
                check(
                    [s["misses_by_request"] for s in pair[0]["samples"]]
                    == [s["misses_by_request"] for s in pair[1]["samples"]],
                    "residency drift",
                )
        if reverse:
            check(
                all(a[0] < b[0] and a[1] > b[1] for a, b in itertools.pairwise(order)), "not a reverse pair"
            )
        runs[group] = "paired" if reverse else "independent seed"
    check(len(identities) == 1, "runtime policy or build drift")
    return runs


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("stage", choices=("linear", "runtime"))
    p.add_argument("directory", type=Path)
    p.add_argument("arm", choices=ARMS)
    p.add_argument("--export", default="packed")
    p.add_argument("--local-mib", type=int)
    p.add_argument("--require-holdout", action="store_true")
    a = p.parse_args()
    print(
        json.dumps(
            linear(a.directory, a.arm, a.require_holdout)
            if a.stage == "linear"
            else runtime(a.directory, a.arm, a.local_mib, a.export)
        )
    )
