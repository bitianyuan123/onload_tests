"""List missing BW18 experiments and distinguish measurement coverage from a local plateau."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
from types import SimpleNamespace

import bw18_audit
import bw18_field
from bw5_native import check


def review(site, reports):
    required = {("map",584),("pages",584),("pmu",584),("numa",584),("scale",584),
                ("churn",584),("saturation",584),("confirm",584),("supply",584),("batch",584)}
    if site == "optical":
        required |= {(p,656) for p in ("order","bits","batch","saturation","confirm","supply")}
        required |= {(p,584) for p in ("reach","drift","drift-pmu","order","bits")}
    seen, used, logs, issues = set(), set(), set(), []
    by_shape = defaultdict(dict)
    paths, two_groups, topologies = set(), set(), set()
    axes = {}
    for d in reports:
        check(d["site"] == site, "mixed sites")
        if not d["complete"] or d["errors"]:
            issues.append(dict(first=d["first"],errors=d["errors"]))
            continue
        jobs = list(bw18_field.make(SimpleNamespace(**d)))
        rows = d["rows"]
        check(len(jobs) == d["expected"] == len(rows) > 0, "trial count mismatch")
        for job,row in zip(jobs,rows,strict=True):
            trial = row["trial"]
            check(trial == job.trial and trial not in used and row["arm"] == job.arm
                  and row["shape"] == job.describe(d["priority"])["shape_sha256"], "duplicated or wrong trial")
            used.add(trial)
            for side in "AB":
                ep=row[side]
                digest=ep["summary"]
                check(digest not in logs, "reused endpoint evidence")
                logs.add(digest)
                if job.phase == "map":
                    m = ep["mapping"]
                    check(m["leaf_verified"] or m["evidence"] == "shared_context_token","missing mapping evidence")
                if job.args().progress:
                    check(len(ep["pmu"]["eligible"]) >= 3, "missing PMCG evidence")
        bw18_audit.controls(rows,d["phase"])
        key = (d["phase"],d["size"])
        seen.add(key)
        if key == ("scale",584):
            aliases = frozenset(d["paths"].split(","))
            paths.add(len(aliases))
            if len(aliases)==2:
                two_groups.add(aliases)
                topologies.add(tuple(len(set(rows[0][s]["groups"])) for s in "AB"))
        if d["phase"] in ("saturation","confirm","supply"):
            signature = (d["paths"],d["size"],d["priority"], *(rows[0][s]["binary"] for s in "AB"))
            group = by_shape[signature]
            group.setdefault(d["phase"],[]).append(d)
        if d["phase"] in ("drift","drift-pmu") and len(d["paths"].split(","))!=4:
            issues.append(dict(first=d["first"],reason="four contexts required for drift"))
    gaps = [f"{p}-{n}" for p,n in sorted(required-seen)]
    for c in ({1,2,4} if site=="optical" else {1,2}) - paths:
        gaps.append(f"scale-584-{c}contexts")
    if (2,2) not in topologies:
        gaps.append("scale-584-cross-device-on-both-ends")
    if site=="optical" and (len(two_groups)<2 or (1,1) not in topologies):
        gaps.append("scale-584-distinct-same-and-cross")
    confirmed = set()
    for (aliases,size,*_),group in by_shape.items():
        for d in group.get("confirm",[]):
            seeds = {r["seed"] for r in d["rows"]}
            if not group.get("saturation") or seeds.intersection(x["seed"] for x in group["saturation"]):
                continue
            if not any(x["pick"]==d["pick"] and x["seed"]==d["seed"] for x in group.get("supply",[])):
                continue
            check(all("sq" in r["series"] for x in group["supply"] for r in x["rows"]),"missing SQ stats")
            evidence = [r for records in group.values() for x in records for r in x["rows"]]
            bw18_audit.controls(evidence,"confirm")
            result = bw18_audit.summarize(d["rows"],"confirm")
            axes[str(d["first"])] = dict(paths=aliases,size=size,**result)
            if len(aliases.split(",")) == (4 if site=="optical" and size==584 else 2 if site=="electric" else 1):
                confirmed.add(size)
    for size in ({584,656} if site=="optical" else {584}) - confirmed:
        gaps.append(f"holdout-with-controls-{size}")
    return dict(site=site, scope="raw_READ_only", missing=sorted(gaps), rejected=issues, tests=len(used),
                matrix_complete=not gaps and not issues, holdouts=axes)


def close(site, reports, application=None, raw_only=False):
    raw = review(site, reports)
    if site == "optical" or raw_only:
        check(application is None, "unexpected application ledger in a raw-only check")
        return raw
    import bw18_app
    app = bw18_app.audit(application) if application else bw18_app.coverage({}, [])
    app.pop("records")
    return dict(site=site, scope="raw_READ_and_B089_application", raw=raw, application=app,
                matrix_complete=raw["matrix_complete"] and app["matrix_complete"])


if __name__ == "__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("site", choices=("optical","electric"))
    p.add_argument("reports", type=Path,nargs="+")
    mode=p.add_mutually_exclusive_group()
    mode.add_argument("--application", type=Path, help="electric site's local application ledger directory")
    mode.add_argument("--raw-only", action="store_true", help="interim raw checkpoint only")
    a=p.parse_args()
    result=close(a.site,[json.loads(path.read_bytes()) for path in a.reports],a.application,a.raw_only)
    print(json.dumps(result,indent=2))
    raise SystemExit(0 if result["matrix_complete"] else 2)
