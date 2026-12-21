"""Measure drained private writes on a fixed owner, without CUDA, replay scheduling or attention."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
from time import perf_counter_ns, process_time_ns
from unittest.mock import patch
from uuid import uuid4

from hisparse_onload import open_store
from .replay_evidence import resolve_client_options
from .residency_counters import WRITE
from .residency_matrix import TUNABLE


# MultiPublish and native batches already contribute to the per-stage set counters.
_TIMED_CALLS = ("write_intent_set_calls", "write_intent_verify_calls", "write_data_set_calls",
                "write_confirm_calls", "write_receipt_set_calls", "write_receipt_verify_calls")
_CONFIRM = ("write_confirm_calls", "write_confirm_bytes", "write_confirm_ns")


def probe(root, *, pages, group, workers, rounds, page_bytes):
    if (not 1 <= pages <= 256 or not 1 <= group <= pages or pages % group or workers not in (1, 2, 4, 8)
            or not 1 <= rounds <= 1000 or not 0 < page_bytes <= root.window_bytes // pages or root.durable):
        raise ValueError("invalid private seal probe dimensions, durability or window")
    payloads = [memoryview(bytes([i]) * page_bytes) for i in range(pages)]
    with ExitStack() as pool:
        executor = pool.enter_context(ThreadPoolExecutor(workers)) if workers > 1 else None
        for iteration in range(rounds + 1):
            with ExitStack() as cleanup:
                leases = []
                for payload in payloads:
                    request = root.private_request()
                    cleanup.callback(request.close)
                    write = request.store.begin_sealed_write("same-id", payload)
                    cleanup.callback(request.store.abort, write)
                    leases.append(write)
                before = Counter(root.profile_snapshot())
                refs = []
                cpu = process_time_ns()
                start = perf_counter_ns()
                for pos in range(0, pages, group):
                    writer = leases[pos].store
                    if group == 1:
                        refs.append(writer.commit(leases[pos]))
                    else:
                        refs.extend(writer.commit_sealed_batch(leases[pos:pos + group], executor=executor))
                wall = perf_counter_ns() - start
                cpu = process_time_ns() - cpu
                counts = Counter(root.profile_snapshot()) - before
                if (counts["commits"] != pages or counts["committed_bytes"] != pages * page_bytes
                        or root.window_used or len(refs) != pages):
                    raise AssertionError("incomplete seal")
                if root.integrity_mode == "strict":
                    if any(counts[k] for k in _CONFIRM):
                        raise AssertionError("unexpected strict write confirmation")
                elif (counts["write_confirm_calls"] < pages // group
                      or counts["write_confirm_bytes"] != pages * page_bytes):
                    raise AssertionError("incomplete payload confirmation")
                for write, payload, ref in zip(leases, payloads, refs, strict=True):
                    with write.store.acquire_read(ref) as lease:
                        if lease.view != payload:
                            raise AssertionError("private readback mismatch")
            if root.window_used:
                raise AssertionError("window not drained")
            if iteration:
                fields = (*WRITE, "write_metadata_ns", "write_owner_ns", "write_checksum_ns", "commits")
                yield dict(iteration=iteration, pages=pages, page_bytes=page_bytes, group=group, workers=workers,
                           wall_ns=wall, process_cpu_ns=cpu, verified=pages, integrity_mode=root.integrity_mode,
                           timed_sdk_calls=sum(counts[field] for field in _TIMED_CALLS),
                           **{field: counts[field] for field in fields if counts[field] or field in _CONFIRM})


def run(config, *, pages, group, workers, rounds, page_bytes, receipt, multi, integrity_mode=None):
    if (config.get("durable") or config.get("backend", "datasystem") != "datasystem"
            or (multi and (group < 2 or workers > 1)) or (workers > 1 and group < 2)):
        raise ValueError("use a volatile DataSystem session with one writer strategy")
    options = dict(config, namespace="seal-probe-" + uuid4().hex, profile=True, rh2d_mode="staged")
    if integrity_mode is not None:
        if integrity_mode not in ("strict", "standard"):
            raise ValueError("expected strict or standard integrity override")
        options["integrity_mode"] = integrity_mode
    with patch.dict(os.environ):
        for key in TUNABLE:
            os.environ.pop(key, None)
        os.environ.update(HISPARSE_PRIVATE_DATA_RECEIPT=str(int(receipt)),
                          HISPARSE_SEAL_MULTI_PUBLISH=str(int(multi)))
        root = open_store(options, host_only=True)
        if integrity_mode is not None and root.integrity_mode != integrity_mode:
            raise AssertionError("SDK integrity override inactive")
        for row in probe(root, pages=pages, group=group, workers=workers, rounds=rounds, page_bytes=page_bytes):
            if (row.get("write_multi_publish_calls", 0) != int(multi) * (3 - receipt) * (pages // group)
                    or row.get("write_data_receipts", 0) != pages * int(receipt)
                    or row["write_intent_verify_calls"] != pages // group):
                raise AssertionError("SDK writer strategy inactive")
            yield dict(row, data_receipt=receipt, multi_publish=multi)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    for field, default in (("pages", 16), ("page-bytes", 4096), ("group", 4), ("workers", 1), ("rounds", 5)):
        parser.add_argument("--" + field, type=int, default=default)
    parser.add_argument("--integrity-mode", choices=("strict", "standard"),
                        help="override the configured SDK integrity mode")
    parser.add_argument("--receipt", action="store_true", help="use private payload as the commit receipt")
    parser.add_argument("--multi", action="store_true", help="require fixed-owner NX MultiPublish")
    args = vars(parser.parse_args())
    args["config"] = resolve_client_options(json.loads(args["config"].read_bytes()))
    for row in run(**args):
        print(json.dumps(row, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
