"""Measure P/D control, exact READ and independent logical release for a fixed private history."""

import argparse
import json
from contextlib import ExitStack, nullcontext
from hashlib import sha256
from mmap import PAGESIZE
from pathlib import Path
from time import perf_counter_ns
from uuid import uuid4

import numpy as np

from hisparse_onload import DrainError, PageTransfer, ReadPolicy, RowLayout
from hisparse_onload.batch_groups import gather_scoped
from hisparse_onload.extents import page_layout
from hisparse_onload.ops import _quarantined
from hisparse_onload.pd import HandoffPending, claim_request, publish_request

from .portable_onload_probe import aligned_gpu_storage
from .r9_pd_scale import _ceil, _Measure, _stores
from .r9_pull_loopback import direct_mock
from .read_replay import check, transport_config
from .staged_c4_probe import _C4

_LAYOUTS = {"c4": _C4, "linear": RowLayout.linear(64, 1152)}


def plan(layers, pages, width, layout, rails, scope="extent", alignment=PAGESIZE):
    if (
        min(layers, pages, width, rails, alignment) < 1
        or width > 256
        or rails > 4
        or scope not in ("extent", "layer")
    ):
        raise ValueError("invalid extent plan")
    size = _LAYOUTS[layout].page_bytes
    groups, tail = divmod(pages, width)
    count = layers * (groups + bool(tail))
    charged = groups * _ceil(width * size, alignment) + _ceil(tail * size, alignment)
    return {
        "layout": layout,
        "layers": layers,
        "pages_per_layer": pages,
        "extent_pages": width,
        "scope": scope,
        "source_scopes": layers if scope == "layer" else count,
        "logical_pages": pages * layers,
        "page_bytes": size,
        "kv_bytes": layers * pages * size,
        "largest_object_bytes": min(width, pages) * size,
        "physical_objects": count,
        "rails": rails,
        "planned_imports": count * rails,
        "alignment": alignment,
        "planned_registered_bytes": charged * alignment * layers * rails,
    }


def _payload(page, size):
    data = np.arange(size // 8, dtype="<u8")
    data <<= 32
    data |= page
    return data.view(np.uint8)


def _fill(owner, role, start, count, size):
    from hisparse_onload.async_seal import commit_confirmed

    write = owner.store.begin_write(role, count * size)
    try:
        for pos in range(count):
            write.view[pos * size : (pos + 1) * size] = _payload(start + pos, size)
        return commit_confirmed(owner.store, write, role, count * size)
    except BaseException:
        owner.store.abort(write)
        raise


def _replay(table, dst, stream, fixture, layout, pages, layers, miss, steps):
    digest = sha256()
    timings = []
    expected = bytearray([255]) * layout.page_bytes
    for step in range(steps):
        for layer in range(layers):
            jobs = []
            for i in range(miss):
                pos = (step + i) % pages
                row = (step * 7 + i // pages) % layout.page_rows
                page = pages * layer + pos
                reader, ref, view = table[page]
                jobs.append((reader, "pd", (ref, dst, view, layout, [(row, i)])))
                data = _payload(page, layout.page_bytes)
                for seg in layout.segments:
                    a = seg.offset + row * seg.stride
                    b = seg.offset + i * seg.stride
                    expected[b : b + seg.length] = data[a : a + seg.length].tobytes()
            start = perf_counter_ns()
            gather_scoped(jobs, stream=stream)
            if stream is not None:
                stream.synchronize()
            timings.append(perf_counter_ns() - start)
            actual = dst if fixture is not None else dst.cpu().numpy().tobytes()
            check(actual == expected, "mismatched row, scale, padding or sentinel")
            digest.update(actual)
    return digest.hexdigest(), dict(
        zip(("p50", "p95", "p99", "max"), map(int, np.percentile(timings, [50, 95, 99, 100])))
    )


def run(
    mode,
    *,
    layers=2,
    pages=8,
    width=4,
    layout="c4",
    scope="extent",
    steps=8,
    miss=4,
    base=None,
    overlay=None,
    trace=True,
):
    if (
        mode not in ("required", "staged")
        or (base is None) != (overlay is None)
        or not 1 <= miss <= 64
        or steps <= 0
    ):
        raise ValueError("invalid extent probe configuration")
    rails = 2 if base is None else len(transport_config(overlay)["options"]["devices"])
    spec = plan(layers, pages, width, layout, rails, scope)
    logical = _LAYOUTS[layout]
    size = logical.page_bytes
    total = spec["physical_objects"]
    budget = 4 << 20 if base is None else json.loads(base.read_bytes())["window_bytes"]
    check(spec["largest_object_bytes"] <= budget, "increase window_bytes or reduce extent width")
    p, d, fixture = _stores(mode, base, overlay, total, spec["largest_object_bytes"])
    tx = PageTransfer(d, read_policy=ReadPolicy("exact"), profile=True)
    m = _Measure()
    owners, refs, table = [], {}, []
    ticket = uuid4().hex
    sender = claim = admission = window = None
    releases = []
    adopted = quarantined = False
    with ExitStack() as stack:
        if trace:
            for client in {id(c): c for c in (p._writer, p._reader, d._writer, d._reader)}.values():
                m.instrument(stack, client)
        try:
            with m.phase("produce"):
                for layer in range(layers):
                    for pos in range(0, pages, width):
                        if pos == 0 or scope == "extent":
                            owners.append(p.private_request())
                        role = f"kv/{layer}/{pos}"
                        refs[role] = (
                            owners[-1],
                            _fill(owners[-1], role, layer * pages + pos, min(pages - pos, width), size),
                        )
            with m.phase("offer"):
                sender = publish_request(p, ticket, metadata=spec, public_keys=[], private=refs)
            with m.phase("claim"):
                claim = claim_request(d, ticket, uuid4().hex)
            with m.phase("assemble"):
                check(claim.metadata == spec and claim.shards.keys() == refs.keys(), "wrong P/D history")
                readers = {}
                for role, (_, original) in refs.items():
                    store = claim.store_for(role)
                    if store not in readers:
                        readers[store] = tx.for_store(store)
                    reader, ref = readers[store], claim.shards[role]
                    check(ref == original, "copied or stale KV object")
                    count = ref.size // size
                    table.extend((reader, ref, page_layout(logical, i, count)) for i in range(count))
                check(len(table) == layers * pages, "wrong page count")
            with m.phase("allocate"):
                if fixture is None:
                    import torch

                    window = aligned_gpu_storage(size)
                    dst = window[:size]
                    stream = torch.cuda.current_stream(dst.device)
                    dst.fill_(255)
                    stream.synchronize()
                else:
                    stream = None
                    window = dst = bytearray([255]) * size
            with m.phase("pregrant"):
                first = min(pages, width)
                groups = [[(reader.store, ref)] for reader, ref, _ in table[:first]]
                if len(table) > first:
                    groups.append([(reader.store, ref) for reader, ref, _ in table[first:]])
                admission = tx.begin_read_groups(groups)
            with m.phase("wait_grants"):
                releases = admission.finish()
            with m.phase("gpu_map"):
                if mode == "required" and fixture is None:
                    tx.pull.bind.prepare_gpu(window, stream=stream)
            with m.phase("adopt"):
                try:
                    claim.ack()
                except (RuntimeError, TimeoutError):
                    try:
                        claim.ack()
                    except BaseException as error:
                        raise HandoffPending(claim) from error
                adopted = True
                check(sender.poll(), "missing P/D receipt")
            before = tx.stats()
            check(before["pull_ds_live"] == total, "unexpected grant count")
            with m.phase("replay"), direct_mock() if fixture is not None else nullcontext():
                digest, times = _replay(table, dst, stream, fixture, logical, pages, layers, miss, steps)
            after = tx.stats()
            check(not (m.data["replay"].keys() - {"elapsed_ns"}), "steady SDK traffic")
            for key in ("pull_ds_prepare_calls", "pull_ds_release_calls", "pull_demand_prepare_calls"):
                check(before.get(key, 0) == after.get(key, 0), "steady control operation")
            payload = miss * steps * layers * sum(s.length for s in logical.segments)
            check(
                after["pull_unique_bytes"] - before.get("pull_unique_bytes", 0) == payload,
                "read amplification",
            )
            with m.phase("first_extent_drop"):
                for i in range(first):
                    releases[i]()
                    check(
                        tx.stats()["pull_ds_live"] == total - int(i + 1 == first),
                        "premature or missing release",
                    )
                del releases[:first]
        except (DrainError, HandoffPending) as exc:
            quarantined = True
            _quarantined.append(
                (
                    tx,
                    window,
                    p,
                    d,
                    owners,
                    table,
                    admission,
                    releases,
                    claim,
                    sender,
                    getattr(exc, "handle", None),
                )
            )
            raise
        finally:
            if not quarantined:
                with m.phase("retire_grants"):
                    if admission is not None:
                        admission.close()
                    for release in releases:
                        release()
                    tx.close_reads()
                with m.phase("retire_sources"):
                    if claim is not None:
                        if adopted:
                            claim.release()
                        else:
                            claim.abort()
                    if sender is not None:
                        sender.close()
                        sender.purge_offline()
                    else:
                        for owner in owners:
                            owner.close()
    final = tx.stats()
    check(
        final["pull_ds_granted"] == final["pull_ds_released"] == total
        and not final["pull_ds_live_registered_bytes"],
        "unreleased physical reads",
    )
    if fixture is not None:
        check(not fixture.objects and not any(fixture.refcounts.values()), "leaked KV or pins")
    return dict(
        status="verified",
        simulated=fixture is not None,
        mode=mode,
        **spec,
        steps=steps,
        miss=miss,
        digest=digest,
        payload=payload,
        gather_wait_ns=times,
        phases=m.data,
        trace=trace,
        immutable_groups=getattr(p._writer, "immutable_group_stats", dict)(),
        reads={k: v for k, v in final.items() if k.startswith("pull_")},
    )


def cpu_matrix():
    for layout in _LAYOUTS:
        digest = None
        for mode in ("staged", "required"):
            for width, scope in ((1, "extent"), (4, "extent"), (16, "extent"), (16, "layer")):
                r = run(mode, layout=layout, width=width, scope=scope, pages=32, steps=32, miss=8)
                check(r["simulated"] and digest in (None, r["digest"]), "non-equivalent histories")
                digest = r["digest"]
                reads = r.pop("reads")
                check(reads["pull_ds_preregistered"] == r["physical_objects"], "missing preregistration")
                check(reads["pull_ds_registered_bytes"] == r["planned_registered_bytes"], "wrong charge")
                r.pop("gather_wait_ns")
                r["phases"] = {
                    name: {k: v for k, v in values.items() if k != "elapsed_ns"}
                    for name, values in r["phases"].items()
                }
                r["reads"] = {
                    k: v
                    for k, v in reads.items()
                    if k
                    in (
                        "pull_ds_granted",
                        "pull_ds_released",
                        "pull_ds_live",
                        "pull_ds_prepare_calls",
                        "pull_ds_release_calls",
                        "pull_ds_preregistered",
                        "pull_ds_registered_bytes",
                        "pull_ds_live_registered_bytes",
                        "pull_ds_snapshot_bytes",
                        "pull_unique_bytes",
                        "pull_selected_bytes",
                        "pull_calls",
                        "pull_staged_posts",
                        "pull_gpu_posts",
                    )
                }
                yield r


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("staged", "required"), default="staged")
    parser.add_argument("--scope", choices=("extent", "layer"), default="extent")
    parser.add_argument("--layout", choices=tuple(_LAYOUTS), default="c4")
    parser.add_argument("--layers", type=int, default=2)
    parser.add_argument("--pages-per-layer", dest="pages", type=int, default=8)
    parser.add_argument("--extent-pages", dest="width", type=int, default=4)
    parser.add_argument("--steps", type=int, default=8)
    parser.add_argument("--miss", type=int, default=4)
    parser.add_argument("--base", type=Path)
    parser.add_argument("--overlay", type=Path)
    parser.add_argument("--no-trace", dest="trace", action="store_false")
    parser.add_argument("--plan-bytes", type=int)
    parser.add_argument("--rails", type=int, default=2)
    parser.add_argument("--cpu-matrix", action="store_true")
    args = vars(parser.parse_args())
    if args.pop("cpu_matrix"):
        if args["base"] or args["overlay"] or args["plan_bytes"] is not None:
            parser.error("CPU matrix does not use hardware or capacity options")
        for record in cpu_matrix():
            print(json.dumps(record, sort_keys=True))
        return
    target, rails = args.pop("plan_bytes"), args.pop("rails")
    if target is None:
        result = run(**args)
    else:
        layout, layers = args["layout"], args["layers"]
        if target <= 0 or layers <= 0:
            parser.error("positive target and layer count required")
        pages = _ceil(target, layers * _LAYOUTS[layout].page_bytes)
        result = dict(
            plan_only=True,
            target_bytes=target,
            **plan(layers, pages, args["width"], layout, rails, args["scope"]),
        )
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
