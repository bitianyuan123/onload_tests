"""Revalidate independent 512-step indexed AB/BA directories before combining results."""
import argparse
import json
from pathlib import Path
from statistics import median

from diagnose_reads import compare

KEYS = ("mode", "pattern", "layout", "planes", "dst_sge", "chain", "depth",
        "events", "metrics", "compact_plan", "table", "steps", "requests", "pages", "inputs", "digest")


def summarize(rounds):
    ratios = {}
    identity, seen = {}, set()
    cost = []
    for records in rounds:
        if [r["order"] for r in records] != ["ab", "ba"]:
            raise ValueError("missing reversal")
        for record in records:
            for k in "ab":
                info = record["runs"][k]
                if info["profile"] or info["issuer_trace"] or info["gc_policy"]["trace"]:
                    raise ValueError("separate traced runs from pure timing")
                digest = info["raw_sha256"]
                if not digest or digest in seen:
                    raise ValueError("repeated measurement")
                seen.add(digest)
                signature = (record["axis"], info["lifecycle"]["input_sha256"], *(info.get(i) for i in KEYS))
                if identity.setdefault(k, signature) != signature:
                    raise ValueError("different workload or policy between rounds")
            cost.append(record["amortization"]["measured_net_saving_ns"])
            for shape, row in record["by_shape"].items():
                for key in ("wall_ns", "wall_plus_release_ns", "cpu_ns"):
                    for q in ("p50", "p99"):
                        base, test = [row[arm][key][q] for arm in "ab"]
                        if min(base, test) <= 0:
                            raise ValueError("invalid time")
                        ratios.setdefault((shape, key, q), []).append(test / base)
    if not ratios or len(cost) < 4:
        raise ValueError("need at least two independent AB/BA results")

    def stats(series):
        return dict(n=len(series), median=median(series), low=min(series), high=max(series),
                    lower=sum(x < 1 for x in series), ratios=series)

    if any(len(v) != len(cost) for v in ratios.values()):
        raise ValueError("missing shape")
    return dict(axis=records[0]["axis"], policy_keys=KEYS, policies={k: v[2:] for k, v in identity.items()},
                setup_and_reads_saving_ns=cost, shapes=[
                    dict(shape=shape, metric=k, quantile=q, **stats(series))
                    for (shape, k, q), series in sorted(ratios.items())])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("axis", choices=("events", "layout", "planes", "chain", "depth", "metrics", "compact", "gc"))
    parser.add_argument("directory", nargs="+", type=Path)
    args = parser.parse_args()
    print(json.dumps(summarize(list(compare(folder, args.axis, False, True))
                               for folder in args.directory), allow_nan=False))
