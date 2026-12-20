"""Audit a portable admission and its decode-only counters. Never infer wire bytes or directory RPCs."""

import argparse
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import Mock, patch


def audit(name, report):
    sdk = report["evidence"]["sdk"]
    route = report["evidence"]["transfer"]
    admit = report["admission"]["sdk"]
    steps = report["trace"]["steps"]
    if (report["status"] != "verified" or not report["all_hit_unchanged"] or report["cleanup"] != "purged"
            or steps < 1 or report["steps"]["all"]["wall_ns"]["n"] != steps):
        raise ValueError("incomplete or unsafe run")
    if admit.get("resolve_calls") != 1 or sdk.get("resolve_calls", 0):
        raise ValueError("unexpected manifest lookup count")
    unique = report["unique_source_bytes"]
    materialized = report["measured_source_bytes"]
    pull = report.get("capabilities", {}).get("intervals") == "pull"
    if not unique or (materialized is None and not pull):
        raise ValueError("missing source counters")
    rails = report["evidence"]["rails"].values()
    def total(key):
        values = [r[key] for r in rails if key in r]
        return sum(values) if values else None

    return dict(case=name, trace=report["trace"], output_sha256=report["output_sha256"],
                admission_resolve=admit["resolve_calls"], decode_resolve=sdk.get("resolve_calls", 0),
                reader_native_calls=sdk.get("read_native_calls", 0),
                owner_native_calls=total("owner_native_calls"), owner_batches=route.get("read_owner_batches", 0),
                pipeline_submitted=route.get("read_pipeline_submitted", 0),
                pipeline_retries=route.get("read_pipeline_window_retries", 0),
                selected=report["selected_bytes"], unique=unique, cold=report["cold_group_bytes"],
                planned=report["planned_source_bytes"], materialized=materialized,
                materialized_per_unique=None if materialized is None else materialized / unique,
                **({"pull": {k: v for k, v in route.items() if k.startswith("pull_")}} if pull else {}),
                directory_queries=None, physical_transport_verified=False)


def simulate(steps=128):
    from hisparse_onload.testing import load_test_sdk
    from .portable_onload_probe import run
    from .staged_c4_probe import _PackedKV

    config = dict(namespace="test", local=dict(host="local", port=1), window_bytes=4194304)
    settings = dict(HISPARSE_INTEGRITY_MODE="1", HISPARSE_PACKED_INTERVALS="1",
                    HISPARSE_SPARSE_CHUNK_BYTES="0", HISPARSE_SHARE_RANGES="1",
                    HISPARSE_BATCH_ACQUIRE="1")
    cases = [("page", 0, 0, 0), ("exact", 0, 0, 0), ("exact_split", 4, 0, 0),
             ("exact_pipeline", 4, 1, 0), ("exact_cache", 0, 0, 4194304)]
    results = []
    for name, pages, pipeline, cache in cases:
        kv = _PackedKV()
        kv.init = Mock()
        modules = {"yr.datasystem.hisparse": load_test_sdk(),
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: kv)}
        flags = dict(settings, HISPARSE_READ_POLICY="0" if name == "page" else "3",
                     HISPARSE_STAGED_ACQUIRE_PAGES=str(pages), HISPARSE_STAGED_SUBMIT_PAGES=str(pages),
                     HISPARSE_STAGED_PIPELINE=str(pipeline), HISPARSE_STAGED_RANGE_CACHE_BYTES=str(cache))
        base = {k: v for k, v in os.environ.items() if not k.startswith("HISPARSE_")}
        with patch.dict(sys.modules, modules), patch.dict(os.environ, dict(base, **flags), clear=True):
            report = run(config, mode="staged", steps=steps, warmup=0, seed=917, ranges=3, fanout=2)
        if kv.objects:
            raise ValueError("unreclaimed objects")
        results.append(audit(name, report))
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--simulate", action="store_true")
    source.add_argument("--reports", nargs="+", type=Path)
    args = parser.parse_args()
    rows = simulate() if args.simulate else [audit(p.stem, json.loads(p.read_text())) for p in args.reports]
    if any((row["trace"], row["output_sha256"]) != (rows[0]["trace"], rows[0]["output_sha256"]) for row in rows):
        raise ValueError("unpaired trace or destination mismatch")
    for row in rows:
        print(json.dumps(row, sort_keys=True))


if __name__ == "__main__":
    main()
