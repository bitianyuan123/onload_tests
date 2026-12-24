"""Count SDK operations at overlapping prefix admissions. No DS daemon required."""

import csv
import os
import sys
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

from hisparse_onload.prefix_snapshot import PrefixLookup

sys.path.insert(0, str(Path(os.environ["LAB"]) / "tests"))
from test_native_read_sdk import MockEndpoint, load


class Endpoint(MockEndpoint):
    def __init__(self):
        super().__init__()
        self.calls = Counter()

    def query_object_sizes(self, keys):
        self.calls.update(size=1, size_keys=len(keys))
        return super().query_object_sizes(keys)

    def exist(self, keys):
        self.calls.update(exist=1, exist_keys=len(keys))
        return super().exist(keys)

    def get(self, keys):
        self.calls.update(get=1)
        return super().get(keys)

    def increase_refs(self, keys):
        self.calls.update(inc=1)
        return super().increase_refs(keys)

    def decrease_refs(self, keys):
        self.calls.update(dec=1)
        return super().decrease_refs(keys)

    def native_read_intervals(self, mode, intervals, *, trusted):
        self.calls.update(read=1, payload=sum(n for _, _, n in intervals))
        return super().native_read_intervals(mode, intervals, trusted=trusted)


def exercise(sdk, version, limit, writer):
    local, remote = Endpoint(), Endpoint()
    local.objects = remote.objects
    store = sdk.HiSparseStore(
        local,
        8 << 20,
        owner_client=remote,
        profile=True,
        native_read_mode="worker",
        integrity_mode="standard",
        live_manifest_bytes=limit,
    )
    data = bytes(range(256)) * 146
    key = "sample-prefix"
    refs = {
        "kv0": store.put("sample-kv", data),
        "index0": store.put("sample-index", data[:64]),
    }
    store.publish_manifest(key, refs, op_id="publish", required_roles=refs.keys())
    local.calls.clear()

    def report(stage):
        holds = tuple(local.refcounts.get(ref.key, 0) for ref in refs.values())
        assert holds[0] == holds[1]
        writer.writerow(
            [
                version,
                limit,
                stage,
                *(
                    local.calls[k]
                    for k in (
                        "size",
                        "size_keys",
                        "exist",
                        "exist_keys",
                        "get",
                        "inc",
                        "dec",
                        "read",
                        "payload",
                    )
                ),
                holds[0],
                store.window_used,
            ]
        )
        local.calls.clear()

    def take(hold):
        (lease,), _ = store.acquire_sparse_reads(
            [(hold["kv0"], ((25112, 584), (26864, 584)))]
        )
        assert bytes(lease.view) == data[25112:25696] + data[26864:27448]
        return lease

    with ExitStack() as stack:
        first = stack.enter_context(PrefixLookup(store, [key, key]).retain(key))
        report("admit-1")
        second = stack.enter_context(PrefixLookup(store, [key]).retain(key))
        assert local.calls["get"] == int(limit == 0)
        report("admit-2")
        with take(first):
            report("acquire-1")
            with take(second):
                assert not local.calls and store.window_used == 1168
                report("acquire-2-held")
        report("drop-both")
        with take(second):
            assert local.calls["read"] == 1
            report("acquire-2-again")
    report("release-both")
    assert not any(local.refcounts.values()) and store.window_used == 0
    with PrefixLookup(store, [key]).retain(key):
        assert local.calls["get"] == 1
        report("admit-3")
    assert not any(local.refcounts.values())
    store.release_native_reads()


if __name__ == "__main__":
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        (
            "sdk",
            "live_budget",
            "stage",
            "size",
            "size_keys",
            "exist",
            "exist_keys",
            "get",
            "inc",
            "dec",
            "read",
            "payload",
            "users_per_key",
            "window",
        )
    )
    for version, name in (("B089", "DS_B089"), ("mainline", "DS_MAIN")):
        sdk = load(
            "native_sdk_" + version,
            Path(os.environ[name]) / "python/yr/datasystem/hisparse.py",
        )
        for limit in (0, 65536):
            exercise(sdk, version, limit, writer)
