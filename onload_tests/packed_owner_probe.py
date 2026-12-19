"""Read one mixed packed batch from two independently verified DataSystem owners."""

import argparse
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import random
from time import perf_counter_ns, sleep, thread_time_ns
from uuid import uuid4

from hisparse_onload import open_store
from .owner_hint_bench import _latency
from .packed_interval_probe import _verify
from .sparse_probe import ProbeError, Unsupported, _expect, _placement, _verify_mode


def probe(config, peer_config, owner_id, peer_id, consumer_id, *, allow_ephemeral_purge=False, iterations=100,
          warmup=8, seed=917, recreate=False):
    if allow_ephemeral_purge is not True:
        raise ProbeError("explicit permission needed for disposable probe objects")
    if (type(iterations) is not int or not 1 <= iterations <= 1000000 or type(warmup) is not int
            or not 0 <= warmup <= 100000 or type(seed) is not int or not 0 <= seed < 1 << 63):
        raise ProbeError("invalid sample counts or seed")
    if (any(not name.strip() for name in (owner_id, peer_id, consumer_id))
            or len({owner_id, peer_id, consumer_id}) != 3 or config.get("local") != peer_config.get("local")
            or not config.get("local") or config.get("owner") == peer_config.get("owner")):
        raise ProbeError("one consumer and two distinct owners required")
    namespace = "owner-probe-" + uuid4().hex
    owners = []
    for cfg, name in ((config, owner_id), (peer_config, peer_id)):
        if (cfg.get("backend", "datasystem") != "datasystem" or not cfg.get("owner")
                or cfg["owner"] == cfg["local"] or cfg.get("expected_owner_id") not in (None, name)):
            raise ProbeError("invalid fixed owner configuration")
        store = open_store(dict(cfg, namespace=namespace, expected_owner_id=name, packed_intervals=True,
                                durable=False, rh2d_mode="staged"), host_only=True)
        _verify_mode(store, True)
        owners.append(store)
    reader = owners[0]
    chunk = 576
    page = 16 * chunk
    ranges = tuple((row * chunk, chunk) for row in (0, 2, 4))
    selected = 4 * len(ranges) * chunk
    if min(store.window_bytes for store in owners) < max(page, selected):
        raise ProbeError("window cannot fit the fixture")
    rng = random.Random(seed)
    pages = [rng.randbytes(page) for _ in range(4)]
    refs = []
    inventory = [[], []]
    wall, cpu = [], []

    def publish(i):
        store = owners[i % 2]
        key = f"page-{i}"
        ref = store.put(key, pages[i])
        inventory[i % 2].append(key)
        if ref.chunk_bytes != chunk:
            raise ProbeError("set HISPARSE_SPARSE_CHUNK_BYTES=576 and HISPARSE_CHUNK_INDEX_MAX_BPS=0")
        return ref

    def check():
        for i, name in enumerate((owner_id, peer_id)):
            _placement(reader, refs[i::2], name, consumer_id, initial=True)

    def read(step):
        order = (3, 2, 1, 0) if step % 2 else (0, 1, 2, 3)
        plan = [(refs[i], ranges) for i in order]
        start_cpu = thread_time_ns()
        start = perf_counter_ns()
        leases, stats = reader.acquire_sparse_reads(plan)
        duration = perf_counter_ns() - start
        used = thread_time_ns() - start_cpu
        _verify(reader, leases, [(pages[i], ranges) for i in order], selected)
        _expect(stats, native_calls=1, native_keys=4, materialized_bytes=selected, sparse_ranges=12,
                sparse_contiguous_bytes=selected, sparse_copy_bytes=0, sparse_fallback_pages=0)
        return duration, used

    with ExitStack() as cleanup:
        for store, ops in zip(owners, inventory):
            cleanup.callback(store.purge_offline, ops)
        refs.extend(publish(i) for i in range(4))
        check()
        for i in range(-warmup, iterations):
            duration, used = read(i)
            if i >= 0:
                wall.append(duration)
                cpu.append(used)
        check()
        if recreate:
            # No outstanding reads. Only this probe owns these temporary keys.
            owners[1].purge_offline(inventory[1])
            inventory[1].clear()
            sleep(.02)
            for i in (1, 3):
                if publish(i) != refs[i]:
                    raise ProbeError("recreation changed immutable identity")
            read(0)
            read(1)
            check()
    return dict(status="VERIFIED", evidence="sdk_bytes_and_placement_only", owners=2, warmup=warmup,
                iterations=iterations, recreated=recreate, native_calls_per_iteration=1,
                selected_bytes_per_iteration=selected, verified_reads=warmup + iterations + 2 * int(recreate),
                workload_sha256=hashlib.sha256(b"".join(pages)).hexdigest(),
                wall_ns=_latency(wall), thread_cpu_ns=_latency(cpu))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("config", "peer-config"):
        parser.add_argument("--" + name, required=True, type=Path)
    for name in ("owner-id", "peer-id", "consumer-id"):
        parser.add_argument("--" + name, required=True)
    for name, value in (("warmup", 8), ("iterations", 100), ("seed", 917)):
        parser.add_argument("--" + name, type=int, default=value)
    parser.add_argument("--allow-ephemeral-purge", action="store_true", required=True)
    parser.add_argument("--recreate", action="store_true")
    args = vars(parser.parse_args(argv))
    try:
        for key in ("config", "peer_config"):
            args[key] = json.loads(args[key].read_bytes())
        report = probe(**args)
        code = 0
    except Unsupported:
        report, code = dict(status="BLOCKED", reason="missing packed interval binding"), 77
    except Exception as exc:
        report = dict(status="FAILED", reason=str(exc) if isinstance(exc, ProbeError) else type(exc).__name__)
        code = 1
    print(json.dumps(report, sort_keys=True, allow_nan=False))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
