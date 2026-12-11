"""Read each DataSystem SDK's published objects with the other SDK."""

import argparse
import runpy
from pathlib import Path

from hisparse_onload.testing import NativeKVFixture


def verify(writer_type, reader_type):
    kv = NativeKVFixture()
    writer = writer_type(kv, 64, namespace="interop")
    reader = reader_type(kv, 64, namespace="interop")
    payloads = {"kv": b"abcdefgh", "index": b"0123"}
    with writer.prefix_candidate("page", roles=payloads) as candidate:
        shards = {
            role: writer.put(candidate.shard_id(role), data)
            for role, data in payloads.items()
        }
        candidate.publish(shards, required_roles=payloads)
    with reader.retain("page") as held:
        for role, data in payloads.items():
            with reader.acquire_read(held[role]) as lease:
                if bytes(lease.view) != data:
                    raise AssertionError(f"prefix role {role} differs")

    source = writer.private_request()
    tail = source.put("tail", b"xy")
    source.seal_handoff("ticket", {"tail": tail}, {"valid_rows": 2})
    claim = reader.claim_handoff("ticket", "consumer")
    destination = reader.private_request()
    with claim.store.acquire_read(claim.shards["tail"]) as lease:
        if bytes(lease.view) != b"xy":
            raise AssertionError("private handoff payload differs")
        copied = destination.put("continued", bytes(lease.view) + b"z")
    claim.ack()
    source.finish_handoff("ticket")
    with destination.store.acquire_read(copied) as lease:
        if bytes(lease.view) != b"xyz":
            raise AssertionError("continued private tail differs")
    destination.close()
    if writer.window_used or reader.window_used or any(kv.refcounts.values()):
        raise AssertionError("active leases or references after handoff")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stable", type=Path, help="stable DataSystem source checkout")
    parser.add_argument("upstream", type=Path, help="current DataSystem source checkout")
    args = parser.parse_args()
    sdk = Path("python/yr/datasystem/hisparse.py")
    old, new = (
        runpy.run_path(str(tree / sdk))["HiSparseStore"]
        for tree in (args.stable, args.upstream)
    )
    for source, target in ((old, new), (new, old)):
        verify(source, target)
    print("Stable/current SDK prefix and private handoff passed in both directions (in-memory KV)")


if __name__ == "__main__":
    main()
