"""Show the same public row before import, in a packed lease and after gather."""

import hashlib
import json
import os
import sys
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

import capture_import as c


def capture():
    sdk = c.load(
        "chain_sdk",
        Path(os.environ["DS_B089"]) / "python/yr/datasystem/hisparse.py",
    )
    result = {}
    load_request = c.PrefixWorker._load_request
    copy_leases = c.PageTransfer._copy_leases
    gather = c.SourceLayer.gather

    def load(worker, req_id, pages):
        store = worker.transfer.store
        client = store._reader
        start = client.calls.copy()
        with profile_calls(result, "worker_load"):
            load_request(worker, req_id, pages)
        result["worker_load_calls"] = dict(client.calls - start)
        page = pages[2]
        assert req_id == "D" and page.source_blocks == (17,)
        key = store._key("manifest", page.key)
        result["PrefixPage"] = asdict(page)
        result["manifest_key"] = key
        result["manifest"] = json.loads(client.objects[key])
        assert result["manifest"]["page"] == page.key

    def copy(tx, leases, items, *args, **kwargs):
        for lease, item in zip(leases, items, strict=True):
            ref, _, source, _, pairs = item
            if not any(tuple(p) == (46, 65) for p in pairs) or "offset" in result:
                continue
            assert ref.key == result["manifest"]["shards"]["source/L/0"]["key"]
            offset = source.mapping.offset(46 * c.WIDTH, c.WIDTH)
            assert offset == c.WIDTH
            result["ranges"] = lease.ranges
            result["offset"] = offset
            result["lease_bytes"] = lease.view.nbytes
            row = bytes(lease.view[offset : offset + c.WIDTH])
            assert row == bytes(tx.store._reader.objects[ref.key][26864:27448])
            result["row_digest"] = hashlib.sha256(row).hexdigest()
        return copy_leases(tx, leases, items, *args, **kwargs)

    def read(layer, destination, pairs, *args, **kwargs):
        if "manifest" not in result or "first_gather" in result:
            return gather(layer, destination, pairs, *args, **kwargs)
        with profile_calls(result, "first_gather"):
            result_value = gather(layer, destination, pairs, *args, **kwargs)
        if "row_digest" in result and "hot_slot" not in result:
            page = layer.pages[17]
            assert page.ref.key == result["manifest"]["shards"]["source/L/0"]["key"]
            result["valid"] = hex(page.valid)
            result["hot_slot"] = 65
            row = bytes(destination.view(-1, c.WIDTH)[65].tolist())
            assert result["row_digest"] == hashlib.sha256(row).hexdigest()
        return result_value

    match = c.PrefixScheduler.match

    def on_match(scheduler, request, computed):
        client = scheduler.store._reader
        start = client.calls.copy()
        with profile_calls(result, "scheduler_match"):
            out = match(scheduler, request, computed)
        result["scheduler_match_calls"] = dict(client.calls - start)
        result["match"] = out
        return out

    with (
        patch.object(c.PrefixScheduler, "match", on_match),
        patch.object(c.PrefixWorker, "_load_request", load),
        patch.object(c.PageTransfer, "_copy_leases", copy),
        patch.object(c.SourceLayer, "gather", read),
    ):
        rows = c.exercise(sdk, "worker")
        assert len(rows) == 128 and result["hot_slot"] == 65
    return result


@contextmanager
def profile_calls(result, name):
    previous = sys.getprofile()
    calls = []
    try:
        sys.setprofile(trace_calls(calls))
        yield
    finally:
        sys.setprofile(previous)
    result[name] = calls


def trace_calls(calls):
    paths = {
        "external_source.py",
        "external_prefix.py",
        "prefix_snapshot.py",
        "batch_groups.py",
        "bridge.py",
        "sparse_reads.py",
        "hisparse.py",
        "capture_import.py",
        "packed_reads.py",
        "ops.py",
    }
    selected = {
        "match",
        "_keys",
        "keys",
        "matched_pages",
        "resolve",
        "_resolve_unique",
        "_read_records",
        "_manifest_refs",
        "_present",
        "resolve_snapshot",
        "_load_request",
        "retain",
        "_retain_shards",
        "_hold_keys",
        "get",
        "query_object_sizes",
        "_bind_sources",
        "bind_public",
        "gather_batch",
        "increase_refs",
        "gather",
        "gather_scoped",
        "_gather_scoped_chunk",
        "_gather_selected",
        "acquire_staged",
        "_fetch",
        "acquire_scoped_sparse_reads",
        "acquire_sparse_reads",
        "_acquire_sparse_reads",
        "acquire_batch",
        "_load_sparse_batch",
        "_read_intervals",
        "_read_interval_batch",
        "_native_batch",
        "native_read_intervals",
        "_copy_leases",
        "_copy_group",
        "_copy_read",
        "gather_rows",
        "_submit",
        "gather_packed",
    }

    def record(frame, event, arg):
        if event != "call" or frame.f_code.co_name not in selected:
            return
        code = frame.f_code
        path = Path(code.co_filename).name
        if path in paths:
            calls.append(f"{path}:{code.co_firstlineno} {code.co_qualname}")

    return record


if __name__ == "__main__":
    if not __debug__ or any(
        k.startswith("HISPARSE_") and v for k, v in os.environ.items()
    ):
        raise SystemExit("Use normal Python without -O or HISPARSE_* overrides")
    print(json.dumps(capture(), ensure_ascii=False, indent=2))
