"""Byte-level check of both directions, sparse selection, replacement and drain on real Lab stores."""

import argparse
import json
from pathlib import Path
from uuid import uuid4

from hisparse_onload import open_store
from hisparse_onload.lab_direct import PITCH, open_direct
from hisparse_onload.lab_ranges import plan_c4


def probe(store, session, mode, iterations):
    requests, refs, pages, keys = [], [], [], []
    source = session.config["source"]
    evidence = {"source": source, "physical_urma_verified": None}
    if source == "pool":
        from .lab_staged import _check_pool_snapshot

        evidence.update(pool_bytes=session.config["pool_bytes"], pool_chunk_bytes=session.config["pool_chunk_bytes"],
                        pool_split_bindings=session.config.get("pool_split_bindings", False),
                        version=session.config["version"])

    def add(i):
        req = store.private_request()
        requests.append(req)
        data = bytes((p * 17 + i * 113 + (p >> 8)) % 256 for p in range(PITCH))
        pages.append(data)
        ref = req.put("synthetic", data)
        refs.append(ref)
        keys.append(ref.key)
        return req.store._source_scope, ref

    def check(indices, spans, expected):
        used = session.transfer(indices, spans)
        try:
            raw = used.numpy() if hasattr(used, "numpy") else used
            if bytes(raw) != expected:
                raise RuntimeError("wrong segment order, offset or bytes")
        finally:
            session.release_buffer()

    try:
        session.prepare([add(i) for i in range(3)])
        first = session.stats()
        if source == "pool":
            if mode != "read":
                raise ValueError("registered SHM pool requires READ")
            _check_pool_snapshot(session.config, first, 3, 3)
        for _ in range(iterations):
            check(refs, [(0, 0, 0, 64), (0, 4096, 64, 32), (2, 64, 96, 8)],
                  pages[0][:64] + pages[0][4096:4128] + pages[2][64:72])
            for policy in ("exact", "scale-span"):
                plan = plan_c4([(ref, [(r, i * 64 + r) for r in (2, 3, 15, 31, 63)])
                                for i, ref in enumerate(refs)], 3 * PITCH, policy)
                expected = b"".join(pages[i][off:off+n] for i, off, _, n in plan.ranges)
                check(plan.refs, plan.ranges, expected)
        stats = session.stats()
        controls = stats["direct_control_calls"] - first["direct_control_calls"]
        if (controls != (0 if mode == "read" else 3 * iterations)
                or stats["direct_wr_count"] != stats["direct_cqe_count"]):
            raise RuntimeError("unexpected cold-path activity or incomplete drain")
        if source == "pool":
            _check_pool_snapshot(session.config, stats, 3, 3)
            if any(stats[k] != first[k] for k in ("direct_imports", "direct_pool_registered_bytes")):
                raise RuntimeError("one-sided reads changed the pool registration")
        old = refs[0]
        session.retire(old)
        requests[0].close()
        session.prepare([add(3)])
        size = PITCH if evidence.get("pool_split_bindings") else 64
        check([refs[3]], [(0, 0, 0, size)], pages[3][:size])
        if source == "pool":
            _check_pool_snapshot(session.config, session.stats(), 4, 3)
        try:
            session.transfer([old], [(0, 0, 0, 1)])
        except KeyError:
            pass
        else:
            raise RuntimeError("stale source was accepted")
        evidence["steady_control_calls"] = controls
    finally:
        session.close()
        for request in requests[1:]:
            request.close()
        if requests:
            requests[0].close()
    if source == "pool":
        _check_pool_snapshot(session.config, session.stats(), 4, 0)
    for client in (store._reader, store._writer):
        sizes = client.query_object_sizes(keys)
        if len(sizes) != len(keys) or any(sizes):
            raise RuntimeError("retired source was not reclaimed")
    return dict(status="VERIFIED", mode=mode, reclaimed=len(keys), **session.stats(), **evidence)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--direct-config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--mode", choices=("read", "write"), required=True)
    parser.add_argument("--iterations", type=int, default=16)
    args = parser.parse_args()
    if args.iterations < 1:
        parser.error("iterations must be positive")
    ns = "lab-" + uuid4().hex
    cfg = json.loads(args.config.read_text())
    if cfg["local"] == cfg["owner"] or cfg.get("backend", "datasystem") != "datasystem":
        parser.error("expected two isolated DataSystem workers")
    direct = json.loads(args.direct_config.read_text())
    if direct["owner_id"] != args.owner_id or (direct.get("source") == "pool" and args.mode != "read"):
        parser.error("wrong owner ID or unsupported pool transfer mode")
    store = open_store(dict(cfg, namespace=ns, expected_owner_id=args.owner_id, durable=False,
                            rh2d_mode="staged", packed_intervals=False, window_bytes=PITCH * 8,
                            integrity_mode="standard"), host_only=True)
    store._lab_namespace = ns
    session = open_direct(args.direct_config, store, args.mode)
    print(json.dumps(probe(store, session, args.mode, args.iterations)))


if __name__ == "__main__":
    main()
