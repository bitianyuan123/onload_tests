"""Require admission and retirement evidence in addition to verified Runtime steps."""

import argparse
import json
from pathlib import Path

from bw20_report import metrics
from bw20_runtime import Case
from probe_pd import require


def validate(report):
    info, config, case = report["info"], report["settings"], report["case"]
    local, remote = info["local_requests"], info["remote_requests"]
    require(
        report["observed"] and local + remote == case["batch"] and case["context"] % 4096 == 0,
        "use BW23_SOURCE_STAGES=1 for an integral extent history",
    )
    n = case["context"] // 4096
    require(n and max(local, remote) > 0 and min(local, remote) >= 0, "invalid placement")
    costs = info["source_cost"]

    def check(phase, count, names):
        for name in names.split():
            row = costs[phase][name]
            require(
                row["calls"] == count
                and type(row["calls"]) is int
                and all(type(row[k]) is int and row[k] >= 0 for k in ("wall_ns", "process_ns", "thread_ns"))
                and row["wall_ns"] > 0,
                f"invalid evidence for {phase}/{name}",
            )

    check("open", 1, "journal_sync")
    for phase, requests in (("remote", remote), ("local", local)):
        if requests:
            check(phase, requests, "private_request history_put_extent")
            check(phase, n * requests, "generate_history")
            width = int(config.get("DS_NATIVE_PD_EXTENTS", 0))
            if not width:
                check(phase, n * requests, "put_extent")
                continue
            side = "producer" if phase == "remote" else "local"
            actual = info["extent_width"][side]
            require(0 < actual <= width <= 32, "invalid extent width")
            groups = ((n + actual - 1) // actual) * requests
            check(phase, groups, "put_extents")
            counters = info["admission_sdk"][side]
            parallel = int(config.get("DS_NATIVE_PD_HASH_WORKERS", 0)) > 1 and actual > 1
            eligible = n - int(n % actual == 1)
            require(counters.get("pd_parallel_hash_parents", 0) == (requests * eligible if parallel else 0),
                    "unexpected parallel hash coverage")
            require("put_extent" not in costs[phase] and counters["pd_extent_groups"] == groups
                    and counters["pd_extent_parents"] == requests * n
                    and counters["pd_extent_borrowed_bytes"] == requests * case["context"] * case["row_bytes"]
                    and side in info["retirement_sdk"], "history commit evidence mismatch")
    if remote:
        check("remote", remote * 2 + 1, "journal_sync")
        if case.get("cache_pages"):
            check("cache", remote, "fill_cache")
        check(
            "remote",
            remote,
            "make_roles publish_request owner_close claim_request claim_adopt expand_pages "
            "prepare_native_reads claim_ack finish_request install_pages",
        )
        check("retire", remote, "reader_close")
        check(
            "retire",
            1,
            "primary_close far_release_native_reads purge_requests_offline p_release_native_reads",
        )
        batches = info["remote_admit_counts"]["history_batches"]
        require(
            batches == (n * remote if config.get("DS_NATIVE_READ_INSTALL_SLICES") == "1" else 0),
            "unexpected number of slice batches",
        )
        require(config.get("DS_NATIVE_PD_PROFILE") == "1", "enable DS_NATIVE_PD_PROFILE=1 for diagnosis")
        for side in ("producer", "consumer"):
            profile = info["pd_profile"][side]
            require(profile["pd_lookup_calls"] > 0 and profile["pd_get_calls"] > 0, "missing control path")
    if local:
        check("local", local, "bind_addresses bind_table journal_sync")
        check("retire", local, "local_binding_close local_owner_close")
        check("retire", 1, "local_layer_close cleanup_close here_release_native_reads")
    return dict(
        source_cost=costs,
        history_batches=info.get("remote_admit_counts", {}).get("history_batches", 0),
        control=info.get("pd_profile", {}),
        admitted=info.get("admission_sdk", {}), released=info.get("retirement_sdk", {}),
        retire_ns=info["retire_ns"],
        remote_admit_ns=info.get("remote_admit_ns", 0),
        local_admit_ns=info.get("local_admit_ns", 0),
    )


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("files", type=Path, nargs="+")
    for path in cli.parse_args().files:
        data = json.loads(path.read_text())
        case = Case(**data["case"])
        metrics(data, case)
        print(json.dumps(dict(case=case.key(), trace=data["trace"], **validate(data))))
