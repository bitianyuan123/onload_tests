"""Trace the real SDK's admission operations with a memory transport, no native reads."""

import collections
import importlib.util
import json
import os
import sys
from pathlib import Path

from hisparse_onload.testing import NativeKVFixture

path = Path(os.environ["HS_NATIVE_SDK"]) / "python/yr/datasystem/hisparse.py"
spec = importlib.util.spec_from_file_location("snapshot_sdk", path)
sdk = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = sdk
spec.loader.exec_module(sdk)


class Counted(NativeKVFixture):
    def __init__(self):
        super().__init__()
        self.counts = collections.Counter()

    def supports_native_reads(self):
        return True

    def increase_refs(self, keys):
        self.counts.update(retain_calls=1, retain_keys=len(keys))
        return super().increase_refs(keys)

    def exist(self, keys):
        self.counts.update(exist_calls=1, exist_keys=len(keys))
        return super().exist(keys)

    def query_object_sizes(self, keys):
        self.counts.update(size_calls=1, size_keys=len(keys))
        return super().query_object_sizes(keys)

    def get(self, keys):
        self.counts.update(get_calls=1, get_keys=len(keys))
        return super().get(keys)

    def set_immutable(self, key, value, **kw):
        self.counts.update(set_calls=1)
        return super().set_immutable(key, value, **kw)

    def native_read_intervals(self, *args, **kwargs):
        raise AssertionError("Unexpected payload READ during admission")


def check(count):
    endpoint = Counted()

    def store():
        return sdk.HiSparseStore(
            endpoint,
            8 << 20,
            integrity_mode="standard",
            request_index_format=os.environ["PD_INDEX"],
            native_read_mode="client",
            native_read_trusted=True,
        )

    p, d = store(), store()
    owner = p.private_request()
    entries = {}
    for i in range(count):
        role = f"source/layer0/{i}"
        entries[role] = owner.store, owner.put(role, i.to_bytes(37440, "little"))
    ticket = "index-replay"
    meta = {"length": 64 * count, "layout": "example-c4"}
    p.publish_request(ticket, entries, meta)
    owner.close()
    pieces = [len(v) for k, v in endpoint.objects.items() if ".pd-index." in k]
    endpoint.counts.clear()
    claim = d.claim_request(ticket, "D-1", expected_metadata=meta)
    claim_calls = dict(endpoint.counts)
    endpoint.counts.clear()
    reader = claim.adopt()
    adopt_calls = dict(endpoint.counts)
    assert adopt_calls["retain_keys"] == 1
    assert adopt_calls.get("size_keys", 0) + adopt_calls.get("exist_keys", 0) == count + 3  # gate, live, root
    claim.ack()
    p.finish_request(ticket)
    reader.close()
    p.purge_requests_offline([ticket])
    assert not endpoint.objects
    print(
        json.dumps(
            {
                "objects": count,
                "page_bytes": 37440,
                "index_parts": pieces,
                "index_bytes": sum(pieces),
                "claim": claim_calls,
                "adopt": adopt_calls,
            }
        )
    )


if __name__ == "__main__":
    for n in (256, 1024, 2048):
        check(n)
