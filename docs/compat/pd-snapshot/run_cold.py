"""Run independent P/D pairs against an isolated B089 deployment and retain each measurement."""

import argparse
import json
import math
import subprocess
import sys
from pathlib import Path


def variants(trusted):
    cases = [("worker", "lazy", False, "compact"), ("worker", "all", False, "compact")]
    if trusted:
        cases.extend(
            [
                ("client", "lazy", False, "json"),
                ("client", "lazy", False, "compact"),
                ("client", "prefetch", False, "compact"),
                ("client", "all", False, "compact"),
                ("client", "all", True, "compact"),
            ]
        )
    return cases


def quantiles(values):
    v = sorted(values)
    return {
        **{f"p{i}": v[math.ceil(len(v) * i / 100) - 1] for i in (50, 95, 99)},
        "n": len(v),
        "max": v[-1],
    }


def summarize(out, variant, steps):
    mode, policy, bind, fmt = variant
    actual = tuple(out[k] for k in ("mode", "policy", "commit_bind", "index_format"))
    rows = out["samples"]
    if (
        actual != variant
        or out["status"] != "pass"
        or out["steps"] != steps
        or [r["step"] for r in rows] != list(range(1, steps + 1))
        or not out["digest"]
    ):
        raise ValueError("incomplete or mismatched P/D result")
    for r in rows:
        if (
            r["seal"] != (r["step"] % 64 == 0)
            or r["bytes"] != (2 + int(r["seal"])) * 584
            or r["completed"] != r["wrs"]
            or not r["wrs"]
            or r["read_wall_ns"] <= 0
        ):
            raise ValueError("bad step or incomplete READ")
    summary = {
        k: out[k]
        for k in (
            "index_bytes",
            "publish_ns",
            "claim_ns",
            "adopt_ns",
            "prepare_ns",
            "ack_ns",
            "close_ns",
            "prepared",
            "digest",
        )
    }
    for metric in (
        "bytes",
        "intervals",
        "wrs",
        "completed",
        "rpc_calls",
        "binds",
        "refreshes",
        "rotations",
        "read_rpc_calls",
        "bind_rpc_calls",
        "seal_commit_bind_installed",
        "seal_commit_bind_verified_bytes",
        "seal_commit_bind_created_bytes",
        "seal_refreshes",
        "seal_rpc_calls",
    ):
        summary[metric] = sum(r.get(metric, 0) for r in rows)
    if mode == "worker":
        summary["refreshes"] = None
    summary["variant"] = "-".join([mode, policy, "bind" if bind else "plain", fmt])
    summary["read_ns"] = quantiles(r["read_wall_ns"] for r in rows)
    summary["ordinary_ns"] = quantiles(r["read_wall_ns"] for r in rows if not r["seal"])
    summary["seal_read_ns"] = quantiles(r["read_wall_ns"] for r in rows if r["seal"])
    summary["seal_write_ns"] = quantiles(r["commit_wall_ns"] for r in rows if r["seal"])
    summary["lease_release_ns"] = quantiles(r["lease_release_ns"] for r in rows)
    summary["lease_release_sum_ns"] = sum(r["lease_release_ns"] for r in rows)
    summary["read_sum_ns"] = sum(r["read_wall_ns"] for r in rows)
    summary["seal_write_sum_ns"] = sum(r["commit_wall_ns"] for r in rows)
    summary["admission_ns"] = sum(
        out[k] for k in ("claim_ns", "adopt_ns", "prepare_ns", "ack_ns")
    )
    summary["accounted_ns"] = sum(
        summary[k]
        for k in (
            "admission_ns",
            "read_sum_ns",
            "lease_release_sum_ns",
            "seal_write_sum_ns",
            "close_ns",
        )
    )
    summary["drop_calls"] = out["released"].get("drop_calls", 0) - out["after"].get(
        "drop_calls", 0
    )
    return summary


def run(args):
    cases = variants(args.trusted_client)
    if not 1 <= args.rounds <= 20 or not 64 <= args.steps <= 1024:
        raise ValueError("use 1–20 rounds, 64–1024 steps")
    args.output.mkdir(exist_ok=False)
    digest = None
    with (args.output / "summary.jsonl").open("x") as stream:
        for i in range(args.rounds):
            shift = (i // 2) % len(cases)
            ordered = cases[shift:] + cases[:shift]
            if i % 2:
                ordered.reverse()
            pair = []
            for j, case in enumerate(ordered):
                mode, policy, bind, fmt = case
                raw = args.output / f"pair-{i + 1:02d}-{j + 1}.json"
                cmd = [
                    sys.executable,
                    str(Path(__file__).with_name("cold_decode.py")),
                    "--mode",
                    mode,
                    "--config",
                    str(args.config),
                    "--policy",
                    policy,
                    "--format",
                    fmt,
                    "--steps",
                    str(args.steps),
                    "--output",
                    str(raw),
                ]
                if mode == "client":
                    cmd.append("--trusted-client")
                if bind:
                    cmd.append("--commit-bind")
                subprocess.run(cmd, check=True)
                row = summarize(json.loads(raw.read_text()), case, args.steps)
                if digest is not None and digest != row["digest"]:
                    raise ValueError("output mismatch across variants or rounds")
                digest = row["digest"]
                pair.append(dict(row, order=j + 1, round=i + 1, raw=raw.name))
            ref = {
                r["variant"].split("-")[0]: r
                for r in pair
                if r["variant"].endswith("-lazy-plain-compact")
            }
            for r in pair:
                base = ref[r["variant"].split("-")[0]]
                r["baseline"] = base["variant"]
                r["delta_read_p99_ns"] = r["read_ns"]["p99"] - base["read_ns"]["p99"]
                r["delta_accounted_ns"] = r["accounted_ns"] - base["accounted_ns"]
                print(json.dumps(r), file=stream, flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--steps", type=int, default=128)
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--trusted-client", action="store_true")
    run(p.parse_args())
