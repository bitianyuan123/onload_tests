"""CPU-only end-to-end check against two isolated real DataSystem workers."""

import argparse
import json
import os
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from .replay_evidence import resolve_client_options
from .residency_matrix import TUNABLE, require


def check(config, owner, consumer):
    from hisparse_onload import open_store
    from .growing_replay import GrowingLocalStore, GrowingHistory
    from .replay_kv import KVShape
    from .replay_workload import ReplaySpec, run_replay

    require(owner and consumer and owner != consumer and not config.get("durable", False),
            "two distinct worker IDs and a non-durable test namespace are required")
    require(not config.get("host_cache"), "use a base config without host cache")
    spec = ReplaySpec(requests=4, steps=8, context_rows=8, layers=2, topk=4, hot_rows=4,
                      pattern="window", locality_rows=4)
    shape = KVShape(4, 1, 4, layout="split-kv")
    traces, rows = set(), []
    for local in (False, True):
        for opt in (0, 1):
            target = consumer if local else owner
            opts = dict(config, expected_owner_id=target, namespace="incremental-" + uuid4().hex,
                        profile=True, rh2d_mode="staged")
            if local:
                opts["owner"] = opts["local"]
            with patch.dict(os.environ):
                for var in TUNABLE:
                    os.environ.pop(var, None)
                os.environ.update(HISPARSE_ASYNC_SEAL_DEPTH=str(4 * opt), HISPARSE_ASYNC_SEAL_WORKERS="2",
                                  HISPARSE_SEAL_BORROW=str(opt), HISPARSE_NATIVE_NX_BATCH=str(opt), HISPARSE_PRIVATE_DATA_RECEIPT=str(opt),
                                  HISPARSE_PRIVATE_TAIL_BYTES="8192", HISPARSE_WRITE_PIPELINE="2",
                                  HISPARSE_PUBLISH_WORKERS="2", HISPARSE_CLOSE_BATCH_SIZE="16",
                                  HISPARSE_CACHE_OVERLAP=str(opt), HISPARSE_SCOPED_READS=str(opt),
                                  HISPARSE_REPLAY_OBSERVE_EVERY="1", HISPARSE_REPLAY_FENCE_LAYERS="1")
                store = open_store(opts, host_only=True)
                cls = GrowingLocalStore if local else GrowingHistory
                kv = cls(shape, context_rows=8, decode_steps=8, layers=2, hot_rows=4, store=store,
                         owner_id=target, consumer_id=consumer, io_workers=2, cache_bytes=2048,
                         admission_hits=1, group_lookahead=False, warmup_steps=1, measure_cpu=True)
                try:
                    result = run_replay(spec, kv, max_active=4, batch_size=4, layer_trace=lambda event: None)
                finally:
                    kv.close()
                data = kv.stats()
            tx, sdk = data["transfer"], data["sdk"]
            keys = sum(sdk.get("write_" + k + "_set_keys", 0) for k in ("intent", "data", "receipt"))
            require(data["verified_attention_outputs"] == data["verified_decode_rows"] == 64
                    and data["decode_commits"] == data["owner_only_pages_at_admission"] == 32
                    and data["observe_samples"] == 16 and not data["decode_unsealed_bytes"]
                    and not store.window_used and not tx.get("tail_used_bytes"), "incomplete decode or drain")
            require(tx.get("seal_confirmed", 0) == tx.get("seal_submitted", 0) == 32 * opt
                    and sdk.get("write_data_receipts", 0) == 64 * opt and keys == (3 - opt) * 64
                    and bool(sdk.get("write_native_batch_calls")) == bool(opt)
                    and tx.get("seal_borrowed_bytes", 0) == opt * data["decode_written_bytes"]
                    and bool(tx.get("read_scoped_batches")) == bool(opt), "inactive policy or stale SDK/DSO")
            traces.add((result["trace_id"], result["batch_schedule_id"], data["selected_onload_bytes"]))
            rows.append(dict(local_owner=local, optimized=bool(opt), verified_rows=data["verified_decode_rows"],
                             verified_attention=data["verified_attention_outputs"], set_keys=keys,
                             native_calls=sdk.get("write_native_batch_calls", 0), reads=sdk["read_native_calls"],
                             seals=tx.get("seal_confirmed", 0), borrowed_bytes=tx.get("seal_borrowed_bytes", 0),
                             window_end=store.window_used))
    require(len(traces) == 1, "trace, batch or payload drift")
    trace, batch, selected = traces.pop()
    return dict(status="CPU_WORKERS_OK", trace_id=trace, schedule_id=batch, selected_bytes=selected, runs=rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    a = parser.parse_args()
    print(json.dumps(check(resolve_client_options(json.loads(a.config.read_bytes())), a.owner_id, a.consumer_id)))


if __name__ == "__main__":
    main()
