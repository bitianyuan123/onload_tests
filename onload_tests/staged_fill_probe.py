"""Exercise verified owner-to-pinned-slot fills, adjacent live slots and sparse CUDA consumption."""

import argparse
import json
import os
from pathlib import Path
import sys


def validate_counters(cache, sdk, page_size, *, owner_fill=False):
    if cache.get("fill_path") != "dualreg" or cache.get("quarantined_bytes") != 0 or cache.get("cpu_copy_bytes") != 0:
        raise ValueError("dual registration did not exclusively fill live slots")
    pages, nbytes = cache["registered_fill_pages"], cache["registered_fill_bytes"]
    if (min(pages, nbytes) < 1 or sdk.get("host_cache_registered_fills") != pages
            or sdk.get("host_cache_registered_bytes") != nbytes or sdk.get("host_cache_registered_uncertain", 0)):
        raise ValueError("SDK verified pages and registered cache deliveries disagree")
    reg = cache["registration"]
    if reg.get("owner_fill_calls", 0) != (pages if owner_fill else 0):
        raise ValueError("owner call count differs from the requested fill path")
    if any(cache.get(k, 0) for k in ("pipeline_pending", "pipeline_failures", "active_leases", "pending_prefetch")):
        raise ValueError("unfinished or failed host slot pipeline")
    if owner_fill:
        durations = [reg.get("owner_" + stage + "_ns") for stage in ("acquire", "bind", "queue", "transfer", "release")]
        if (any(type(n) is not int or n < 0 for n in durations)
                or type(reg.get("owner_fill_rpc_ns")) is not int or reg["owner_fill_rpc_ns"] <= 0
                or type(reg.get("owner_zero_length_cqes")) is not int
                or not 0 <= reg["owner_zero_length_cqes"] <= sum(r.get("completed_wrs", 0) for r in reg["rail_profile"].values())):
            raise ValueError("missing or inconsistent owner fill evidence")
    physical = cache["registered_capacity_bytes"]
    if type(page_size) is not int or page_size < 1 or page_size & (page_size - 1):
        raise ValueError("invalid system page size for the registering process")
    if physical % page_size or not 0 <= physical - cache["capacity_bytes"] < page_size:
        raise ValueError("registered byte range differs from the page-aligned slab")
    if (cache["slab_registrations"] != 1 or reg["registrations"] != 1 or reg["unregisters"] != 1
            or reg["registered_rails"] < 1 or reg["capacity_bytes"] != physical
            or reg["confirmed_fills"] != pages or reg["confirmed_bytes"] != nbytes
            or reg["quarantined"] is not False or reg["slot_exports"] < pages):
        raise ValueError("slab registration, confirmed transfer or teardown evidence differs")
    profile = reg["rail_profile"]
    if (set(profile) != {f"rail_{i}" for i in range(reg["registered_rails"])}
            or sum(r.get("completed_bytes", 0) for r in profile.values()) != nbytes):
        raise ValueError("native rail completions do not account for every registered full page")
    for r in profile.values():
        if (r.get("cq_errors", 0) or r.get("posted_wrs", 0) != r.get("completed_wrs", 0)
                or r.get("posted_bytes", 0) != r.get("completed_bytes", 0)
                or bool(r.get("posted_wrs", 0)) != bool(r.get("posted_bytes", 0))):
            raise ValueError("registered fill WR/CQE mismatch")


def probe(a):
    import torch
    from hisparse_onload import DrainError, PageTransfer, RowLayout, open_store
    from hisparse_onload.ops import _quarantined

    if not torch.cuda.is_available():
        raise NotImplementedError("no CUDA device for the dual-registration H2D probe")
    base = json.loads(a.config.read_bytes())
    size, width = 4096, 128
    if base.get("host_cache") or a.owner_id == a.consumer_id:
        raise ValueError("use distinct worker identities and the campaign base config")
    store = open_store({**base, "profile": True, "rh2d_mode": "staged", "host_cache": {
        "capacity_bytes": size * 3, "admission_hits": 1, "group_lookahead": False, "fill_path": "dualreg"}})
    owner = store.private_request()
    transfer = PageTransfer(store).for_store(owner.store)
    cache = transfer.host_cache
    leases = []
    uncertain = False
    dst = torch.full((width * 4,), 199, device="cuda", dtype=torch.uint8)
    stream = torch.cuda.Stream()
    stream.wait_stream(torch.cuda.current_stream())
    layout = RowLayout.linear(size // width, width)
    slots = RowLayout.linear(2, width)
    try:
        contents = [bytes((i + k * 67) % 251 for i in range(size)) for k in range(4)]
        refs = [owner.put(f"gate-{i}", data) for i, data in enumerate(contents)]
        locations = owner.store.locations(refs)
        if len(locations) != len(refs) or any(n != size or set(workers) != {a.owner_id} for n, workers in locations):
            raise ValueError("registered-slot probe needs its complete source pages exclusively on B")
        offsets = []
        if a.site_counters:
            from . import fill_cpu
            physical_before = fill_cpu.site_snapshot(a.site_counters)
        for i, ref in enumerate(refs):
            if i == 3:
                leases[1].release()
                transfer.discard_ref(refs[1], owner.discard)
            transfer.gather(ref, dst[width:width * 3], layout, slots, [(7, 1)], stream=stream)
            lease = cache.try_acquire(owner.store, ref)
            if lease is None:
                raise ValueError("cold demand failed to admit into its registered slot")
            leases.append(lease)
            if not lease.tensor.is_pinned() or bytes(lease.view) != contents[i]:
                raise ValueError("pinned host slot has wrong content or memory type")
            offsets.append(lease.tensor.data_ptr())
            transfer.gather(ref, dst[width:width * 3], layout, slots, [(7, 1)], stream=stream)
            expected = bytes([199]) * (2 * width) + contents[i][7 * width:8 * width] + bytes([199]) * width
            if bytes(dst.cpu().tolist()) != expected:
                raise ValueError("sparse H2D bytes or surrounding GPU sentinels differ")
        if offsets != [offsets[0], offsets[0] + size, offsets[0] + 2 * size, offsets[0] + size]:
            raise ValueError("probe did not exercise reuse of an interior slot between live pages")
        if any(bytes(leases[i].view) != contents[i] for i in (0, 2)):
            raise ValueError("registered WRITE modified an adjacent pinned slot")
        physical = None
        if a.site_counters:
            physical = fill_cpu.site_delta(physical_before, fill_cpu.site_snapshot(a.site_counters))
            if min(sum(r[k] for r in physical["ports"].values()) for k in ("a_rx_bytes", "b_tx_bytes")) < 4 * size:
                raise ValueError("physical A/B member counters below four registered page writes")
        locations = owner.store.locations([refs[i] for i in (0, 2, 3)])
        if len(locations) != 3 or any(n != size or set(workers) != {a.owner_id} for n, workers in locations):
            raise ValueError("registered fill unexpectedly left a worker replica outside B")
        reads = transfer.stats()
        if reads.get("host_cache_hit_pages") != 4:
            raise ValueError("warm demand did not read all four pages from their pinned slots")
    except DrainError:
        uncertain = True
        _quarantined.append((owner, transfer, leases, dst, stream))
        raise
    finally:
        if not uncertain:
            for lease in leases:
                lease.release()
            transfer.discard_host_cache()
            owner.close()
            cache.close()
    counters, sdk = cache.stats(), store.profile_snapshot()
    page_size = os.sysconf("SC_PAGESIZE")
    owner_fill = bool(base.get("rh2d_multirail", {}).get("owner_fill"))
    validate_counters(counters, sdk, page_size, owner_fill=owner_fill)
    if counters["registered_fill_bytes"] != 4 * size or sdk.get("materializations", 0) or store.window_used:
        raise ValueError("probe used an SDK GET, transferred a wrong size or leaked a window lease")
    return dict(status="VERIFIED", fill="dualreg", owner_fill=owner_fill, pages=4, system_page_bytes=page_size, full_page_bytes=4 * size, sparse_row_bytes=width,
                pinned_neighbors_verified=2, gpu_sentinels_verified=True, site_counter_deltas=physical, cache=counters, sdk=sdk)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--site-counters", type=Path)
    parser.add_argument("--cgroup", type=Path)
    parser.add_argument("--a-worker-pid", action="append", type=int)
    a = parser.parse_args(argv)
    from hisparse_onload.providers import MissingProviderEntry
    try:
        result, rc = probe(a), 0
    except (MissingProviderEntry, NotImplementedError) as exc:
        result, rc = dict(status="BLOCKED", reason=str(exc)), 77
    except (OSError, ValueError, RuntimeError, AssertionError) as exc:
        result, rc = dict(status="FAILED", reason=str(exc)), 1
    a.output.write_text(json.dumps(result, allow_nan=False) + "\n")
    return rc


if __name__ == "__main__":
    sys.exit(main())
