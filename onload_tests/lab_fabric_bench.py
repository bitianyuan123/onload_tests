"""CPU mock ABBA for the HS-023 second step. Measures binding and packing, never fabric latency."""

import argparse
from collections import defaultdict
from hashlib import sha256
import json
import os
from pathlib import Path
import random
from tempfile import TemporaryDirectory
from uuid import uuid4

import numpy as np

from hisparse_onload.lab_direct import PITCH
from hisparse_onload.lab_ranges import plan_c4
from .lab_plan_bench import inputs
from .test_lab_direct import KV, connected, setup_mock, store


def sample(cfg, groups, mode, iterations, warmup):
    ns = "lab-" + uuid4().hex
    kv = KV()
    reader = store(kv, ns)
    owner = type(reader)(kv, PITCH * 64, namespace=ns, integrity_mode="standard", packed_intervals=False)
    req = reader.private_request()
    pages = [random.Random(ref.page).randbytes(PITCH) for ref, _ in groups]
    plan = plan_c4([(req.put(str(ref.page), data), rows)
                    for (ref, rows), data in zip(groups, pages)], 9 * PITCH, "exact")
    spans = np.ascontiguousarray(plan.ranges, dtype=np.uint32)
    if spans.shape != (184, 4) or plan.payload != 63072 or len(plan.refs) != 28:
        raise RuntimeError("unexpected fixed case")
    legacy = spans.tolist()
    expected = b"".join(pages[i][off:off+n] for i, off, _, n in legacy)
    ranges = spans if cfg["compact_io"] else [tuple(row) for row in legacy]
    results = defaultdict(list)
    with connected(cfg, ns, lambda _: owner, mode) as session:
        session.prepare([(req.store._source_scope, x) for x in plan.refs])
        fields = ["transfer_ns", "lookup_ns", "marshal_ns", "native_ns"]
        if mode == "write":
            fields.extend(("write_encode_ns", "write_unpack_ns", "write_rpc_ns"))
        for i in range(warmup + iterations):
            before = session.counts.copy()
            data = session.transfer(plan.refs, ranges)
            try:
                if data != expected:
                    raise RuntimeError("mock payload mismatch")
            finally:
                session.release_buffer()
            if i >= warmup:
                for k in fields:
                    results[k].append(session.counts[k] - before[k])
        wrs, posts = (184, 12) if mode == "read" else (31, 2)
        for k, n in (("wr_count", wrs), ("cqe_count", wrs), ("post_calls", posts), ("bytes", plan.payload)):
            if session.counts[k] != (iterations + warmup) * n:
                raise RuntimeError("unexpected " + k)
    req.close()
    if kv.objects or reader.window_used or owner.window_used:
        raise RuntimeError("leaked Lab pages")
    return sha256(expected).hexdigest(), results


def run(cfg, groups, mode, iterations, warmup):
    rows = defaultdict(lambda: defaultdict(list))
    digest = None
    for compact in (False, True, True, False):
        current, values = sample(dict(cfg, compact_io=compact), groups, mode, iterations, warmup)
        if digest is not None and digest != current:
            raise RuntimeError("different bytes across ABBA")
        digest = current
        for name, samples in values.items():
            rows[compact][name].extend(samples)
    for compact, metrics in rows.items():
        result = dict(mode=mode, compact_io=compact, count=2*iterations, sha256=digest,
                      ranges="uint32" if compact else "list")
        for name, values in metrics.items():
            result[name] = dict(zip(("p50", "p95", "p99"), map(int, np.percentile(values, [50, 95, 99]))))
        yield result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lab-root", type=Path, required=True)
    parser.add_argument("--iterations", type=int, default=400)
    parser.add_argument("--warmup", type=int, default=20)
    args = parser.parse_args()
    if args.iterations <= 0 or args.warmup < 0:
        parser.error("invalid iteration count or warmup")
    groups = next(rows for step, rows in inputs(args.lab_root) if step == 2)
    with TemporaryDirectory() as root:
        cfg = setup_mock(Path(root), os.environ["HISPARSE_UMDK_INCLUDE_DIR"])
        cfg.update(depth=64, chain=16, cq_batch=16, max_sge=6, max_pages=64, source="arena", tp_type="ctp")
        print(json.dumps(dict(scope="CPU mock URMA, loopback mTLS, prebuilt plans, no GPU", order="ABBA",
                              warmup=args.warmup, iterations=args.iterations,
                              measurements=[row for mode in ("read", "write")
                                            for row in run(cfg, groups, mode, args.iterations, args.warmup)])))


if __name__ == "__main__":
    main()
