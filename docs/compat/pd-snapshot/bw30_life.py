"""Replay P/D through the selected SDK. Count KV calls without treating them as wire RPCs."""

import argparse
from collections import Counter
from contextlib import contextmanager
import importlib.util
import json
import os
from pathlib import Path
import sys
from time import perf_counter_ns, thread_time_ns
from unittest.mock import patch

from hisparse_onload.testing import ConfirmedKVFixture
from test_cold_decode import GrantEndpoint
from probe_pd import require


ARMS = {"base": "0000", "batch": "1000", "confirm": "0100", "bitmap": "0010", "index": "0001", "all": "1111"}


def flags(arm):
    return dict(zip(("DS_NATIVE_PD_BATCH", "DS_NATIVE_PD_CONFIRM", "DS_NATIVE_PD_BITMAP", "DS_NATIVE_PD_INDEX"), ARMS[arm]),
                HISPARSE_CONFIRM_CREATED="1", DS_NATIVE_PD_PROFILE="1")


def load(path):
    spec = importlib.util.spec_from_file_location("bw30_sdk", path / "python/yr/datasystem/hisparse.py")
    sdk = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = sdk
    spec.loader.exec_module(sdk)
    return sdk


class Endpoint(GrantEndpoint, ConfirmedKVFixture):
    def __init__(self):
        super().__init__({})
        self.calls = Counter()

    def get(self, keys):
        self.calls.update(get=1, get_keys=len(keys))
        return super().get(keys)

    def exist(self, keys):
        self.calls.update(lookup=1, lookup_keys=len(keys))
        return super().exist(keys)

    def query_object_sizes(self, keys):
        self.calls.update(lookup=1, lookup_keys=len(keys))
        return super().query_object_sizes(keys)

    def delete(self, keys):
        self.calls.update(delete=1, deleted_keys=len(keys))
        return super().delete(keys)


def measure(sdk, arm, extents, pages, layout, passes, mode="client"):
    with patch.dict(os.environ, flags(arm)):
        kv = Endpoint()
        cfg = dict(native_read_mode=mode, native_read_trusted=mode == "client",
                   integrity_mode="standard", extent_pages=pages, profile=True, request_index_format="compact")
        p = sdk.HiSparseStore(kv, 8 << 20, **cfg)
        d = sdk.HiSparseStore(kv, 8 << 20, native_read_prebind="all", **cfg)
        require(p._pd_batch == (ARMS[arm][0] == "1") and p._pd_confirm == (ARMS[arm][1] == "1"),
                "wrong SDK or inactive switches")
        sections = {}

        @contextmanager
        def phase(name):
            before = kv.calls.copy()
            cpu = thread_time_ns()
            start = perf_counter_ns()
            yield
            sections[name] = dict(wall_ns=perf_counter_ns() - start, cpu_ns=thread_time_ns() - cpu,
                                  **(kv.calls - before))

        total = pages * extents
        meta = dict(layout=layout, count=total)
        with phase("create"):
            owner = p.private_request()
            entries = {}
            for i in range(extents):
                base = i * pages
                refs = owner.put_extent(f"h/{i}", [j.to_bytes(8, "little") for j in range(base, base + pages)])
                for j, ref in enumerate(refs, base):
                    role = f"source/0/{j}" if layout == "run" else f"piece-{j}"
                    entries[role] = owner.store, ref
        with phase("publish"):
            p.publish_request("job", entries, meta)
            owner.close()
        with phase("claim"):
            claim = d.claim_request("job", "D", expected_metadata=meta)
        with phase("hold"):
            reader = claim.adopt()
            require(reader.prepare_native_reads() == extents, "incomplete prebinding")
        with phase("ack_finish"):
            claim.ack()
            p.finish_request("job")
        with phase("materialize"):
            refs = [claim.shards[name] for name in entries]
        require(all(old[1] == ref for old, ref in zip(entries.values(), refs)), "page identity changed")
        with phase("permissions"):
            for _ in range(passes):
                require(all(ref in reader._allowed for ref in refs), "authorized slice missing")
        with phase("read"):
            with reader.acquire_read(refs[-1]) as lease:
                require(bytes(lease.view) == (total - 1).to_bytes(8, "little"), "wrong payload")
        with phase("release"):
            reader.close()
        with phase("purge"):
            p.purge_requests_offline(["job"])
        require(not kv.objects and not kv.groups and not kv.bound and not any(kv.refcounts.values()),
                "unreleased data, grant or logical reference")
        profile = Counter(p.profile_snapshot()) + Counter(d.profile_snapshot())
        return dict(arm=arm, layout=layout, extents=extents, pages=pages, grants=extents, mode=mode,
                    payload_bytes=total * 8, checks=passes * total, totals=dict(kv.calls), phases=sections,
                    sdk={k: v for k, v in profile.items() if k.startswith("pd_")})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ds", required=True, type=Path)
    parser.add_argument("--extents", type=int, default=32)
    parser.add_argument("--pages", type=int, default=64)
    parser.add_argument("--passes", type=int, default=8)
    parser.add_argument("--layout", choices=("run", "fragmented"), default="run")
    parser.add_argument("--mode", choices=("worker", "client"), default="client")
    parser.add_argument("--arms", nargs="+", choices=ARMS, default=["base", "all", "all", "base"])
    args = parser.parse_args()
    if not (1 <= args.extents and 2 <= args.pages <= 1024 and args.passes >= 1):
        parser.error("expected positive extents and checks, 2..1024 pages per extent")
    sdk = load(args.ds)
    for arm in args.arms:
        print(json.dumps(measure(sdk, arm, args.extents, args.pages, args.layout, args.passes, args.mode)),
              flush=True)


if __name__ == "__main__":
    main()
