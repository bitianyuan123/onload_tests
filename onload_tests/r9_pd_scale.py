"""Measure P/D metadata and READ admission separately. This is not a token-latency benchmark."""

import argparse
import json
import os
from collections import Counter
from contextlib import ExitStack, contextmanager
from mmap import PAGESIZE
from pathlib import Path
from threading import Lock
from time import perf_counter_ns
from unittest.mock import patch
from uuid import uuid4

from hisparse_onload import PageTransfer, ReadPolicy, open_store
from hisparse_onload.ops import DrainError
from hisparse_onload.pd import HandoffPending, claim_request, publish_request
from hisparse_onload.testing import Buffer, NativeKVFixture, load_test_sdk

from .r9_client_loopback import setup
from .read_replay import check, configure


def _ceil(a, b):
    return (a + b - 1) // b


def capacity(target, page_bytes, scopes, rails, align, grant_keys, scope_keys, layer_keys=None):
    if (
        min(target, page_bytes, scopes, grant_keys, scope_keys) <= 0
        or grant_keys > 1024
        or scope_keys > 256
        or not 1 <= rails <= 4
        or align not in (4096, 16384, 65536)
        or (layer_keys is not None and not 1 <= layer_keys <= 65536)
    ):
        raise ValueError("invalid admission geometry")
    n = _ceil(target, page_bytes)
    if scopes > n:
        raise ValueError("more private scopes than pages")
    full, last = divmod(n, layer_keys or n)
    charged = n * _ceil(page_bytes, align) * align
    return {
        "requested_bytes": target,
        "page_bytes": page_bytes,
        "objects": n,
        "logical_bytes": n * page_bytes,
        "scopes": scopes,
        "scope_groups": _ceil(scopes, scope_keys),
        "rails": rails,
        "align": align,
        "partition_extent_bytes": charged,
        "registered_bytes": charged * rails,
        "per_rail_segments": n,
        "per_object_rail_imports": n * rails,
        "prepare_calls": full * _ceil(layer_keys or n, grant_keys) + _ceil(last, grant_keys),
        "grant_keys": grant_keys,
        "scope_keys": scope_keys,
        "layer_keys": layer_keys,
    }


class _Measure:
    def __init__(self):
        self.data = {}
        self.active = None
        self.lock = Lock()

    @contextmanager
    def phase(self, phase):
        count = self.active = Counter()
        start = perf_counter_ns()
        try:
            yield
        finally:
            self.active = None
            self.data[phase] = dict(count, elapsed_ns=perf_counter_ns() - start)

    def instrument(self, stack, client):
        def meter(name, method):
            def call(*args, **kwargs):
                if self.active is not None:
                    with self.lock:
                        self.active[name] += 1
                        if name.startswith("set_immutable"):
                            self.active["published_keys"] += 1 if name == "set_immutable" else len(args[0])
                        elif name.startswith(("increase_", "decrease_", "get_object_", "prepare_")):
                            self.active[name + "_keys"] += len(args[0])
                return method(*args, **kwargs)

            return call

        for name in (
            "set_immutable",
            "set_immutable_group",
            "set_immutable_batch",
            "get",
            "exist",
            "query_object_sizes",
            "get_object_locations",
            "get_commit_buffers",
            "get_read_only_buffers",
            "increase_refs",
            "decrease_refs",
            "delete",
            "prepare_direct_reads",
            "release_direct_reads",
        ):
            fn = getattr(client, name, None)
            if callable(fn):
                stack.enter_context(patch.object(client, name, new=meter(name, fn)))


def _budget(options, objects, size):
    limits, rails = options["limits"], len(options["devices"])
    charge = objects * _ceil(size, PAGESIZE) * PAGESIZE * rails
    check(
        1 <= rails <= 4
        and objects <= limits["max_entries"]
        and objects * size <= limits["max_bytes"]
        and charge <= limits["max_registered_bytes"],
        "insufficient D budget, use --plan-bytes before publishing",
    )


def _stores(mode, base, overlay, objects, size):
    if base is None:
        check(objects <= 16384 and objects * size <= 32 << 20, "use --plan-bytes for a large CPU case")
        channel, decoder = setup(
            mode,
            source="prepared",
            entries=objects,
            max_bytes=objects * size,
            registered=objects * _ceil(size, PAGESIZE) * PAGESIZE * 2,
        )
        client = channel.kv
        client.supports_immutable_group = True

        def write(items, *, durable):
            check(0 < len(items) <= 256, "group size")
            for key, value in items:
                NativeKVFixture.set_immutable(client, key, value, durable=durable)

        client.set_immutable_group = write

        def read_committed(keys):
            return [Buffer(client.objects[k]) for k in keys]

        client.get_commit_buffers = read_committed
        producer = load_test_sdk().HiSparseStore(
            client,
            4 << 20,
            namespace="ds-client-loopback",
            integrity_mode="standard",
            profile=True,
            expected_owner_id="B",
        )
        return producer, decoder, client
    cfg = json.loads(base.read_bytes())
    check(
        cfg.get("expected_owner_id") and not cfg.get("durable"), "set expected_owner_id, use volatile objects"
    )
    check(not set(cfg) & {"host_cache", "row_cache", "worker_read", "read_transport"}, "use clean DS base")
    cfg.update(
        namespace=cfg["namespace"] + "/scale-" + uuid4().hex,
        profile=True,
        integrity_mode="standard",
        rh2d_mode="staged",
    )
    d = configure(cfg, "pull-host" if mode == "staged" else "pull-gpu", overlay)
    check(d["read_transport"]["provider"] == "datasystem", "native READ overlay required")
    _budget(d["read_transport"]["options"], objects, size)
    return open_store(cfg, host_only=True), open_store(dict(d, rh2d_mode=mode)), None


def run(objects, scopes, size, mode, *, base=None, overlay=None, trace=True):
    if not 1 <= scopes <= objects or size < 8 or (base is None) != (overlay is None):
        raise ValueError("invalid probe configuration")
    p, d, fixture = _stores(mode, base, overlay, objects, size)
    tx = PageTransfer(d, read_policy=ReadPolicy("exact"), profile=True)
    measure = _Measure()
    ticket = uuid4().hex
    generation = {"objects": objects, "size": size}
    with ExitStack() as stack:
        if trace:
            clients = (p._writer, p._reader, d._writer, d._reader)
            for client in {id(c): c for c in clients}.values():
                measure.instrument(stack, client)
        with measure.phase("produce"):
            owners = [p.private_request() for _ in range(scopes)]
            refs = {}
            for i in range(objects):
                owner = owners[i % scopes]
                data = i.to_bytes(8, "little") + bytes(size - 8)
                refs[str(i)] = owner, owner.put(f"page{i}", data)
        with measure.phase("offer"):
            sender = publish_request(p, ticket, metadata=generation, public_keys=[], private=refs)
        claim = admission = None
        try:
            with measure.phase("claim"):
                claim = claim_request(d, ticket, uuid4().hex)
            with measure.phase("assemble"):
                check(claim.metadata == generation and len(claim.shards) == objects, "incomplete request")
                check(all(claim.shards[k] == v for k, (_, v) in refs.items()), "copied or stale source")
                items = [(claim.store_for(k), claim.shards[k]) for k in refs]
            with measure.phase("pregrant"):
                admission = tx.begin_read_groups([items])
            with measure.phase("wait_grants"):
                (release,) = admission.finish()
        except DrainError:
            raise
        except BaseException as error:
            if admission is not None:
                admission.close()
            tx.close_reads()
            if isinstance(error, HandoffPending):
                error.handle.abort()
            elif claim is not None:
                claim.abort()
            sender.close()
            sender.purge_offline()
            raise
        adopted = False
        try:
            with measure.phase("adopt"):
                try:
                    claim.ack()
                except (RuntimeError, TimeoutError):
                    claim.ack()
                adopted = True
            with measure.phase("producer_finish"):
                check(sender.poll(), "no handoff receipt")
            with measure.phase("reuse"):
                tx.retain_scoped_reads(items)()
        finally:
            with measure.phase("retire_grants"):
                release()
                tx.close_reads()
            if adopted:
                with measure.phase("retire_sources"):
                    claim.release()
                with measure.phase("offline"):
                    sender.close()
                    sender.purge_offline()
    counts = tx.stats()
    check(counts["pull_ds_granted"] == counts["pull_ds_released"] == objects, "physical grant leak")
    check(not counts["pull_ds_live_registered_bytes"], "registered source leak")
    check(not (measure.data["reuse"].keys() - {"elapsed_ns"}), "unexpected SDK call on live rebind")
    if fixture is not None:
        check(not fixture.objects and not any(fixture.refcounts.values()), "logical hold leak")
    return {
        "simulated": fixture is not None,
        "scope_count": scopes,
        "objects": objects,
        "size": size,
        "mode": mode,
        "phase": measure.data,
        "trace": trace,
        "status": "verified",
        "pipeline": tx.pd_pipeline,
        "consumer": {k: v for k, v in d.profile_snapshot().items() if k.startswith("handoff_")},
        "producer": {k: v for k, v in p.profile_snapshot().items() if k.startswith("handoff_")},
        "reads": {
            k: v
            for k, v in counts.items()
            if k.startswith(("pull_ds_", "pull_pd_"))
            or k
            in (
                "pull_prepare_ns",
                "pull_import_ns",
                "pull_prepare_rpc_ns",
                "pull_prepare_publish_ns",
                "pull_retire_ns",
                "pull_retire_rpc_ns",
            )
        },
    }


def cpu_matrix():
    """Emit reproducible SDK counts. No wall times from a simulated transport."""
    cases = [
        ("scalar", 256, 256, 4096, 0, 0, 128, 0),
        ("group", 256, 256, 4096, 1, 0, 128, 0),
        ("reuse", 256, 256, 4096, 1, 1, 256, 0),
        ("split", 1025, 1025, 512, 1, 1, 1024, 0),
        ("overlap", 1025, 1025, 512, 1, 1, 1024, 256),
        ("single-source", 10001, 1, 64, 1, 1, 1024, 0),
    ]
    for name, n, scopes, size, group, reuse, grants, chunk in cases:
        controls = {
            "BATCH_SCOPES": group,
            "SCOPE_KEYS": 256,
            "REUSE_COMMIT": reuse,
            "GRANT_KEYS": grants,
            "OFFER_WORKERS": 2 if chunk else 1,
            "PIPELINE": int(bool(chunk)),
            "LAYER_KEYS": chunk or grants,
        }
        env = {"HISPARSE_PD_" + k: str(v) for k, v in controls.items()}
        for mode in ("staged", "required"):
            with patch.dict(os.environ, HISPARSE_PRIVATE_DATA_RECEIPT="1", **env):
                result = run(n, scopes, size, mode)
            for section in [*result["phase"].values(), result["reads"]]:
                for field in list(section):
                    if field.endswith("_ns"):
                        del section[field]
            yield dict(result, case=name, controls=controls)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--objects", type=int, default=256)
    parser.add_argument("--scopes", type=int)
    parser.add_argument("--page-bytes", type=int, default=4096)
    parser.add_argument("--plan-bytes", type=int)
    parser.add_argument("--rails", type=int, default=2)
    parser.add_argument("--align", type=int, default=PAGESIZE)
    parser.add_argument("--mode", choices=("required", "staged"), default="staged")
    parser.add_argument("--base", type=Path)
    parser.add_argument("--overlay", type=Path)
    parser.add_argument("--no-trace", action="store_true")
    parser.add_argument("--cpu-matrix", action="store_true")
    args = parser.parse_args()
    if args.cpu_matrix:
        if args.base or args.overlay or args.plan_bytes is not None or args.no_trace:
            parser.error("CPU matrix uses its own simulated transports and SDK counters")
        for result in cpu_matrix():
            print(json.dumps(result, sort_keys=True), flush=True)
        return
    if args.plan_bytes is not None:
        if args.plan_bytes <= 0 or args.page_bytes <= 0 or args.base or args.overlay:
            parser.error("use positive geometry without a connection for planning")
        n = _ceil(args.plan_bytes, args.page_bytes)
        size = int(os.getenv("HISPARSE_PD_GRANT_KEYS", "128"))
        batch = (
            int(os.getenv("HISPARSE_PD_SCOPE_KEYS", "256"))
            if os.getenv("HISPARSE_PD_BATCH_SCOPES", "1") == "1"
            else 1
        )
        chunk = (
            int(os.getenv("HISPARSE_PD_LAYER_KEYS", str(size)))
            if os.getenv("HISPARSE_PD_PIPELINE") == "1"
            else None
        )
        result = dict(
            plan_only=True,
            **capacity(
                args.plan_bytes,
                args.page_bytes,
                n if args.scopes is None else args.scopes,
                args.rails,
                args.align,
                size,
                batch,
                chunk,
            ),
        )
    else:
        result = run(
            args.objects,
            args.objects if args.scopes is None else args.scopes,
            args.page_bytes,
            args.mode,
            base=args.base,
            overlay=args.overlay,
            trace=not args.no_trace,
        )
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
