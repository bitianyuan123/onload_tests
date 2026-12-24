"""Check isolated DS client READ before running the growing decode matrix."""

import argparse
import json
from pathlib import Path

from .portable_onload_probe import run
from .read_replay import check, configure
from .r9_pull_compare import _check_route


def receipt(report, rails, *, require_native=True):
    cap = report["capabilities"]
    direct = cap["route"] == "required"
    arm, lane = ("pull-gpu", "pull_gpu_") if direct else ("pull-host", "pull_staged_")
    check(report["status"] == "verified" and report["cleanup"] == "purged"
          and cap["read_authority"] == "datasystem-client" and cap["preauthorize"]
          and cap["route"] in ("staged", "required") and cap["intervals"] == "pull",
          "not a completed DataSystem client READ probe")
    _check_route(arm, report)
    admission = report["admission"]["transfer"]
    evidence = report["evidence"]
    tx, closed = evidence["transfer"], evidence["client_after_close"]
    trace = report["trace"]
    check(0 < admission["pull_ds_prepare_calls"] <= trace["published"] == admission["pull_ds_granted"]
          and closed["pull_ds_prepare_calls"] == admission["pull_ds_prepare_calls"]
          and closed["pull_ds_rails"] == rails and closed["pull_ds_released"] == trace["published"]
          and not any(closed[k] for k in ("pull_ds_pending", "pull_ds_live", "pull_ds_live_registered_bytes"))
          and not any(tx.get(k) for k in ("pull_ds_prepare_calls", "pull_ds_release_calls", "pull_prepare_calls",
                                          "pull_demand_prepare_calls", "read_owner_batches"))
          and not any(evidence["sdk"].get(k) for k in ("read_native_calls", "resolve_calls", "materialized_bytes")),
          "missing, late, mixed or undrained DS authorization")
    check(not require_native or tx[lane + "native_issues"] == tx[lane + "batches"] > 0, "non-native client READ")
    volume = [tx.get(lane + f"rail_{i}_bytes", 0) for i in range(rails)]
    wrs, posts, sges, cqes, payload = [tx[lane + k] for k in ("wrs", "posts", "sges", "completions", "bytes")]
    check(sum(volume) == payload and min(volume) > 0 and 0 < posts <= wrs == cqes <= sges,
          "rail inactive, inconsistent bytes or missing completions")
    check(payload == (report["selected_bytes"] if direct else report["unique_source_bytes"]),
          "unexpected transfer amplification")
    return dict(arm=arm, trace=trace, digest=report["output_sha256"], rail_bytes=volume,
                posted_bytes=payload, unique_bytes=report["unique_source_bytes"],
                posts=posts, wrs=wrs, sges=sges, cqes=cqes, wr_per_post=wrs/posts, sge_per_wr=sges/wrs,
                admission_ns=report["admission_ns"], publication_ns=report["publication_ns"],
                release_ns=report["release_ns"], teardown_ns=report["teardown_ns"],
                authorization=closed, steady=report["steps"]["all"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", type=Path, required=True)
    parser.add_argument("--host", type=Path)
    parser.add_argument("--gpu", type=Path)
    parser.add_argument("--rails", type=int, choices=range(1, 5), required=True)
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--warmup", type=int, default=8)
    parser.add_argument("--seed", type=int, default=917)
    parser.add_argument("--fanout", type=int, default=2)
    parser.add_argument("--layout", choices=("linear", "c4"), default="c4")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    if not (args.host or args.gpu):
        parser.error("choose host, GPU or both")
    base = json.loads(args.base.read_bytes())
    args.out.mkdir(mode=0o700)
    rows = []
    for overlay, arm, mode in ((args.host, "pull-host", "staged"), (args.gpu, "pull-gpu", "required")):
        if not overlay:
            continue
        cfg = configure(base, arm, overlay)
        check(cfg["read_transport"]["provider"] == "datasystem", "expected built-in DS direct READ")
        check(len(cfg["read_transport"]["options"]["devices"]) == args.rails, "unexpected UDMA count")
        cfg.update(profile=True, integrity_mode="standard", rh2d_mode=mode)
        def record(namespace, count):
            (args.out / (arm + "-cleanup.json")).write_text(json.dumps(dict(namespace=namespace, count=count)))
        report = run(cfg, mode=mode, device="cuda", objects=8, steps=args.steps, warmup=args.warmup,
                     seed=args.seed, row_bytes=584 if args.layout == "c4" else 576, ranges=4, layout=args.layout,
                     fanout=args.fanout, pattern="mixed", prepare_bar1=mode == "required", announce=record)
        (args.out / (arm + ".json")).write_text(json.dumps(report) + "\n")
        rows.append(receipt(report, args.rails))
    check(all((r["trace"], r["digest"]) == (rows[0]["trace"], rows[0]["digest"]) for r in rows),
          "unpaired traces or different destination bytes")
    print(json.dumps(rows))


if __name__ == "__main__":
    main()
