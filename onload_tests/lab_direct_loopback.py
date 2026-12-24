"""CPU dev test: real isolated DataSystem workers, TLS, mock provider and CPU scatter."""

import argparse
from contextlib import ExitStack, nullcontext
import ipaddress
import json
import mmap
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import torch

from hisparse_onload.lab_local import HostConsumer

from . import lab_staged as lab
from .lab_review import _check_placement, _source_accounting
from hisparse_onload import open_store
from hisparse_onload.lab_direct import PITCH, settings as direct_settings
from .staged_c4_sweep import settings
from .test_lab_direct import connected, setup_mock


def owner_store(config, cfg, namespace):
    dst = config["owner"]
    return open_store(dict(config, local=dst, namespace=namespace, durable=False, integrity_mode="standard",
                           packed_intervals=False, rh2d_mode="staged", expected_owner_id=cfg["owner_id"],
                           window_bytes=direct_settings(cfg)["max_pages"] * PITCH), host_only=True)


class _HostReplay(HostConsumer):
    hybrid = False

    def __init__(self, device, mapped):
        self.mapped = mapped


def _metrics(metrics):
    fields = ("direct_transfers", "direct_bytes", "direct_wr_count", "direct_sge_count", "direct_cqe_count",
              "direct_post_calls", "direct_control_calls", "read_selected_bytes", "read_direct_ranges",
              "read_worker_slot_batches", "read_joined_calls")
    selected = {k: metrics.get(k, 0) for k in fields}
    selected.update((k, v) for k, v in metrics.items() if k.startswith(("direct_", "read_direct_", "row_cache_", "row_auto_", "gpu_")))
    return selected


def _check_cache(result, budget):
    if bool(result.get("row_cache")) != bool(budget):
        raise RuntimeError("unexpected C4 row cache activation")
    if not budget:
        return
    live, closed = result["row_cache"], result["row_cache_after_close"]
    if (live["capacity_rows"] != budget // 584 or live["peak_rows"] > live["capacity_rows"]
            or any(closed[k] for k in ("rows", "pages", "held_rows"))
            or closed.get("inserted", 0) != closed.get("invalidated", 0) + closed.get("evicted", 0)):
        raise RuntimeError("invalid C4 row cache capacity or retirement")


def replay(cfg, config, a):
    with ExitStack() as stack:
        def session(path, store, mode):
            sess = stack.enter_context(connected(cfg, store._lab_namespace,
                                                 lambda ns: owner_store(config, cfg, ns), mode))
            sess.slab = torch.frombuffer(sess.slab, dtype=torch.uint8)
            return sess

        switches = lab._options(a, mock_direct=True)
        with (patch("hisparse_onload.lab_direct.open_direct", session),
              patch("hisparse_onload.lab_ranges.C4Consumer", _HostReplay),
              settings(switches), torch.inference_mode(), lab.source_tree(a.lab_root, a.vllm_root) as source):
            seq, pairs, pins, layer, fixture, _, decode = source
            resolver = lab.Resolver(None, True)
            work = seq.Sequence({"probe": {"fixture": fixture}}, (lab.ops, None, None, layer),
                                resolver, decode, "cpu", {})
            if a.worker:
                from .lab_worker import bridge, check_worker
                context = bridge(a, work, layer, resolver)
            else:
                context = nullcontext(None)
            with context as worker:
                result, rows, _ = lab._arm(a, seq, work, resolver, pairs, pins, worker=worker)
            if worker:
                check_worker(dict(result, worker=worker.evidence, device="cpu", arm=a.arm,
                                  runtime=lab._runtime_profile(torch)), rows)
        result.update(arm=a.arm, placement=a.placement, sequence=a.sequence, tail_mode=a.tail)
        lab._check_direct_lifetime(result)
        _check_placement(result, a.steps // 4)
        for row in rows:
            lab._check_direct(a.arm, row["metrics"], a.direct_policy, a.overread_bps)
        if result["reclaim"]["remaining"]:
            raise RuntimeError("unreclaimed private versions")
        if a.row_auto or "gpu_directory" in result:
            lab._check_gpu_submits(dict(result, device="cpu", pipeline=a.pipeline,
                                        worker=worker.evidence if worker else None, runtime=lab._runtime_profile(torch)), rows)
        _check_cache(result, 0 if a.row_auto and len(result["row_auto"]["routes"]) == 1 else a.row_cache_bytes)
        return dict(placement=a.placement, op=a.arm.removeprefix("urma-"), policy=a.direct_policy, source=cfg["source"],
                    worker=worker.evidence if worker else None, miss_queue=result.get("miss_queue"),
                    pipeline=a.pipeline, tail=a.tail, tail_commits=result.get("tail_write", {}).get("commits"),
                    digest=result["output_sha256"], metrics=_metrics(result["totals"]), reclaim=result["reclaim"],
                    sdk=result["sdk_reads"], copies=result["direct_after_close"]["direct_source_copy_bytes"],
                    source_accounting=_source_accounting(result),
                    step1=_metrics(rows[0]["metrics"]), step2=_metrics(rows[1]["metrics"]),
                    transport="mock_urma", gpu="cpu", steps=a.steps,
                    row_auto=result.get("row_auto"), row_cache=result.get("row_cache"), row_cache_after_close=result.get("row_cache_after_close"),
                    row_cache_bytes=a.row_cache_bytes, slab_bytes=cfg["slab_bytes"], tile_pages=a.tile_pages,
                    mapped_simulated=a.mapped, cuda_events=False, physical_urma_verified=False)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("config", "lab-root", "vllm-root", "owner-id", "consumer-id"):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--worker", action="store_true")
    parser.add_argument("--pipeline", choices=("sync", "event", "tiled"), default="sync")
    parser.add_argument("--tile-pages", type=int, default=8)
    parser.add_argument("--row-auto", action="store_true")
    parser.add_argument("--row-epoch", type=int, default=16)
    parser.add_argument("--row-routes", choices=("compact",))
    parser.add_argument("--row-cache-bytes", type=int, default=0, help="enable row residency for exact reads only")
    parser.add_argument("--row-cache-policy", choices=("segmented", "lru"), default="segmented")
    parser.add_argument("--admission-hits", type=int, choices=(1, 2), default=1)
    parser.add_argument("--mapped", action="store_true", help="simulate registered host addressing using CPU scatter")
    parser.add_argument("--row-cache-direct-fill", action="store_true")
    parser.add_argument("--exact-only", action="store_true", help="run only exact for a no-cache control")
    parser.add_argument("--tail", choices=("commit", "private"), default="commit")
    parser.add_argument("--seal-every", type=int, default=0)
    parser.add_argument("--steps", type=int, default=128)
    parser.add_argument("--local-owner", action="store_true")
    parser.add_argument("--site-shape", action="store_true", help="CTP, 6 SGE, exact and adaptive; default arena")
    parser.add_argument("--source", choices=("arena", "borrow", "pool"),
                        help="pool requires a dedicated disposable SHM pool and exercises READ only")
    parser.add_argument("--pool-bytes", type=int, help="exclusive SHM registration budget for --source pool")
    parser.add_argument("--pool-chunk-bytes", type=int, help="aligned pool window size, 0 registers full mappings")
    parser.add_argument("--pool-split-bindings", action="store_true",
                        help="allow a C4 page to span adjacent pool registrations (protocol 4)")
    args = parser.parse_args(argv)
    if not 2 <= args.steps <= 128 or not 0 <= args.seal_every <= 32 or args.seal_every and args.tail != "private":
        parser.error("expected 2..128 steps and 0..32 writes per private snapshot")
    if not 1 <= args.tile_pages <= 65:
        parser.error("expected 1..65 pages per tile")
    if args.row_auto and (args.mapped or not args.row_cache_bytes or args.admission_hits != 1
                          or args.row_cache_policy != "segmented" or not 4 <= args.row_epoch <= 256):
        parser.error("automatic replay requires a segmented compact budget and a valid epoch")
    if not args.row_auto and (args.row_routes is not None or args.row_epoch != 16):
        parser.error("route selection requires --row-auto")
    if args.row_cache_bytes:
        if not 584 <= args.row_cache_bytes < 1 << 20:
            parser.error("--row-cache-bytes must fit in the 1 MiB mock slab and hold at least one row")
        if args.row_cache_direct_fill and not args.mapped:
            parser.error("--row-cache-direct-fill requires --mapped")
    elif args.row_cache_direct_fill or args.admission_hits != 1 or args.row_cache_policy != "segmented":
        parser.error("row cache options require --row-cache-bytes")
    if os.environ.get("HISPARSE_LAB_HYBRID", "0") != "0":
        parser.error("the CPU model does not simulate the hybrid CUDA path")
    if os.getenv("HISPARSE_LAB_JOIN_NEWEST") == "1" and not (args.exact_only or args.row_cache_bytes):
        parser.error("joining the newest row requires --exact-only or a row cache")
    if args.source == "pool":
        if not args.pool_bytes or args.pool_bytes < 0 or args.pool_bytes % mmap.PAGESIZE:
            parser.error("--source pool requires a positive, page-aligned --pool-bytes")
        chunk = args.pool_chunk_bytes or 0
        if not 0 <= chunk <= args.pool_bytes or chunk % mmap.PAGESIZE:
            parser.error("--pool-chunk-bytes must be page-aligned and within --pool-bytes")
        if args.pool_split_bindings and chunk < lab._PITCH:
            parser.error("--pool-split-bindings requires a pool chunk covering at least one C4 object")
    elif args.pool_bytes is not None or args.pool_chunk_bytes is not None or args.pool_split_bindings:
        parser.error("pool registration options require --source pool")
    config = json.loads(Path(args.config).read_text())
    if (not all(ipaddress.ip_address(config[k]["host"]).is_loopback for k in ("local", "owner"))
            or config["local"] == config["owner"] or args.owner_id == args.consumer_id
            or config.get("backend", "datasystem") != "datasystem"):
        parser.error("use a disposable two-worker loopback DataSystem deployment")
    if args.local_owner:
        config["owner"] = dict(config["local"])
    placement = "local" if args.local_owner else "remote"
    flags = ["--lab-root", args.lab_root, "--vllm-root", args.vllm_root, "--placement", placement,
             "--config", args.config, "--owner-id", args.owner_id, "--consumer-id", args.consumer_id,
             "--sequence", "decode", "--steps", str(args.steps), "--verify-reclaim", "--out", ".", "--diagnose",
             "--pipeline", args.pipeline, "--tile-pages", str(args.tile_pages), "--tail", args.tail,
             "--seal-every", str(args.seal_every), "--row-cache-bytes", str(args.row_cache_bytes),
             "--row-cache-policy", args.row_cache_policy, "--admission-hits", str(args.admission_hits)]
    if args.row_auto:
        flags.extend(["--row-auto", "--row-epoch", str(args.row_epoch)])
        if args.row_routes:
            flags.extend(["--row-routes", args.row_routes])
    if args.mapped:
        flags.append("--mapped")
    if args.row_cache_direct_fill:
        flags.append("--row-cache-direct-fill")
    if args.worker:
        flags.append("--worker")
    reference = None
    with TemporaryDirectory() as tmp:
        cfg = setup_mock(Path(tmp), os.environ["HISPARSE_UMDK_INCLUDE_DIR"])
        cfg.update(owner_id=args.consumer_id if args.local_owner else args.owner_id, max_pages=96, depth=64, chain=16, cq_batch=16, max_sge=13)
        if args.site_shape:
            cfg.update(tp_type="ctp", max_sge=6)
        if args.source == "pool":
            cfg.update(pool_bytes=args.pool_bytes, pool_isolated=True, pool_chunk_bytes=chunk)
            if args.pool_split_bindings:
                cfg["pool_split_bindings"] = True
        sources = (args.source,) if args.source else (("arena",) if args.site_shape else ("borrow", "arena"))
        policies = ("exact", "adaptive") if args.site_shape else ("exact", "adaptive", "scale-span")
        if args.row_cache_bytes or args.exact_only:
            policies = ("exact",)
        for source in sources:
            cfg.update(source=source)
            for policy in policies:
                read_only = source == "pool" or os.getenv("HISPARSE_LAB_GPU_HITS") == "1"
                for mode in (("read",) if read_only else ("read", "write")):
                    case = lab.arguments([*flags, "--arm", "urma-" + mode, "--direct-policy", policy])
                    record = replay(cfg, config, case)
                    if reference is not None and record["digest"] != reference:
                        raise RuntimeError("attention output mismatch")
                    reference = record["digest"]
                    print(json.dumps(record, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
