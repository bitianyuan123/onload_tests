"""B089 creation smoke. Run after the native READ preflight in an isolated namespace."""

import argparse
import json
from pathlib import Path
from uuid import uuid4

from hisparse_onload import open_store
from probe_pd import PAGE, require


def probe(store):
    from yr.datasystem.hisparse import CommitConflict

    request = store.private_request()
    try:
        page = bytes(range(256)) * (PAGE // 256) + bytes(PAGE % 256)
        one = request.put("one", page)
        initial = store.profile_snapshot()
        require(initial.get("write_data_created_bytes") == PAGE and
                all(initial.get("write_" + s + "_created_keys") == 1 for s in ("intent", "data", "receipt"))
                and not initial.get("write_confirm_calls"), "fresh confirmation unavailable")
        old, new = request.put_batch([("one", page), ("two", page[::-1])])
        mixed = store.profile_snapshot()
        require(one == old and mixed["write_data_created_keys"] == 2 and
                mixed["write_confirm_bytes"] == PAGE, "duplicate or batch accounting mismatch")
        try:
            request.put("one", page[::-1])
        except CommitConflict:
            pass
        else:
            raise RuntimeError("conflicting operation was accepted")
        require(request.store.query_commit("one") == one, "first receipt changed")
        leases = request.store.acquire_reads([old, new])
        try:
            require(leases[0].view == page and leases[1].view == page[::-1], "incorrect payload")
        finally:
            for lease in leases:
                lease.release()
        return dict(fresh=2, duplicate_bytes=mixed["write_confirm_bytes"], conflict="rejected")
    finally:
        request.close()
        store.release_native_reads()
        require(not store.window_used, "leaked client window")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    cfg = json.loads(args.config.read_text())
    require(cfg["owner"] != cfg["local"] and cfg["integrity_mode"] == "standard"
            and cfg["native_read_trusted"] is False and not cfg.get("durable"), "invalid B089 base config")
    cfg.update(namespace="created-" + uuid4().hex, native_read_mode="worker",
               native_commit_bind=False, profile=True)
    print(json.dumps(probe(open_store(cfg))))
