"""Run a private CPU/TCP Mooncake master and two clients, only one contributing pool memory."""

import argparse
from contextlib import ExitStack, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from hisparse_onload import MissingRows, admit_prefix

from hisparse_onload import open_store, PageTransfer, ReadPolicy, RowLayout
from hisparse_onload.layout import ShardLayout
from hisparse_onload.portable import PageSchema


@contextmanager
def _master(binary):
    host = "127.0.0.1"
    with socket.socket() as rpc, socket.socket() as metrics:
        for endpoint in (rpc, metrics):
            endpoint.bind((host, 0))
        port, admin = rpc.getsockname()[1], metrics.getsockname()[1]
    args = [str(binary.resolve(strict=True)), f"--rpc_address={host}", f"--rpc_port={port}",
            f"--metrics_host={host}", f"--metrics_port={admin}", "--enable_metric_reporting=false",
            "--rpc_thread_num=1", "--handler_worker_thread_num=1", "--default_kv_lease_ttl=250ms"]
    with tempfile.TemporaryDirectory() as root, subprocess.Popen(args, cwd=root) as proc:
        try:
            deadline = time.monotonic() + 15
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    with socket.create_connection((host, port), timeout=.2):
                        break
                except OSError:
                    time.sleep(.05)
            else:
                raise RuntimeError("Mooncake master startup failed")
            yield f"{host}:{port}"
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def exercise(producer, consumer, steps=6, *, whole=False):
    rows, width = 16, 576
    page = rows * width
    layout = RowLayout.linear(rows, width)
    payload = [bytes((j + i) % 251 for j in range(page)) for i in range(2)]
    logical = ("first", "second")
    published = producer.put_batch(zip(logical, payload))
    roles = dict(zip(("kv", "index"), published))
    schema = PageSchema(model_digest=sha256(b"mooncake-probe:v1").hexdigest(), tp_rank=0, tp_size=1,
                        layer=0, compression=1,
                        shards=tuple(ShardLayout(role, "u8", (width,), layout) for role in roles))
    prefix = schema.page_key("prefix")
    storage = PageSchema.from_dict(schema.to_dict())
    producer.publish_manifest(prefix, roles, op_id="pub", required_roles=set(roles))
    locations = consumer.locations(published)
    if any(n != page or not endpoints for n, endpoints in locations):
        raise AssertionError("missing memory placement")
    tx = PageTransfer(consumer, profile=True, read_policy=ReadPolicy("page" if whole else "auto"))
    digest = sha256()
    request = consumer.private_request()
    with ExitStack() as active:
        for _ in range(2):
            admission = active.enter_context(admit_prefix(tx, storage, schema, ["prefix"], device="cpu"))
            held = {role: admission.reference(0, role) for role in roles}
            if held != roles:
                raise AssertionError("wrong shared prefix")
            for step in range(steps):
                out = bytearray([0xA5]) * page
                expected = out.copy()
                pairs = [(step % 3, 2), (7 + step % 3, 4)]
                admission.gather([MissingRows(0, "kv", pairs), MissingRows(0, "index", [(11, 6)])],
                                 {"kv": out, "index": out})
                for source, selected in zip(payload, (pairs, [(11, 6)])):
                    for pos, slot in selected:
                        expected[slot*width:(slot+1)*width] = source[pos*width:(pos+1)*width]
                if out != expected:
                    raise AssertionError("wrong scattered values or guard bytes")
                digest.update(out)
        before_cow = consumer.profile_snapshot()
        source = bytes([0xF7]) * page
        private = tx.for_store(request.store)
        updated = private.write("append", source, layout, layout, [(0, 15)], page,
                                base_ref=held["kv"], base_store=consumer)
        with request.store.acquire_read(updated) as newest, consumer.acquire_read(held["kv"]) as original:
            if bytes(newest.view) != payload[0][:-width] + source[:width] or bytes(original.view) != payload[0]:
                raise AssertionError("private CoW changed a shared row")
    request.close(batch_size=8)
    stats = consumer.profile_snapshot()
    count = 2 * steps
    selected = 3 * width * count
    touched = 2 * page * count
    if (before_cow.get("mooncake_range_bytes", 0) != (0 if whole else selected)
            or before_cow["materialized_bytes"] != (touched if whole else selected)
            or stats.get("resolve_manifest_get_keys") != 1
            or stats.get("mooncake_logical_holds") or stats.get("live_manifest_pages")
            or producer.window_used or consumer.window_used):
        raise AssertionError("invalid Mooncake counters or unretired lease")
    producer.purge_offline([*logical, "pub"])
    if consumer.resolve([prefix]) != [None]:
        raise AssertionError("prefix survived offline cleanup")
    return dict(status="VERIFIED", protocol="tcp", active_readers=2, selected_rows=3*count,
                touched_bytes=touched, selected_bytes=selected, materialized_bytes=before_cow["materialized_bytes"],
                output_sha256=digest.hexdigest(), schema_sha256=schema.fingerprint,
                decode_snapshot_reuses=before_cow.get("mooncake_snapshot_reuses", 0),
                decode_snapshot_prepares=before_cow.get("mooncake_snapshot_prepares", 0),
                compact_bytes=before_cow.get("sparse_contiguous_bytes", 0),
                copy_bytes=before_cow.get("sparse_copy_bytes", 0),
                **{key: value for key, value in stats.items() if key.startswith(("mooncake_", "resolve_manifest_"))})


def probe(binary, snapshot_keys=8, *, whole=False, source_pool=False, native_host=False):
    if whole and source_pool:
        raise ValueError("registered source pool requires native ranges")
    if whole:
        snapshot_keys = 0
    env = dict(HISPARSE_SPARSE_CHUNK_BYTES="576", HISPARSE_CHUNK_INDEX_MAX_BPS="0",
               HISPARSE_LIVE_MANIFEST_BYTES="65536", HISPARSE_NATIVE_NX_BATCH="1", MC_STORE_MEMCPY="0",
               HISPARSE_READ_PROMOTE_RANGES="0", HISPARSE_READ_PROMOTE_BUDGET_BYTES="0")
    with patch.dict(os.environ, env), _master(binary) as address, ExitStack() as stack:
        namespace = "mooncake-probe-" + uuid4().hex
        stores = []
        for segment in (16 << 20, 0):
            setup = dict(local_hostname="127.0.0.1", metadata_server="P2PHANDSHAKE", global_segment_size=segment,
                         local_buffer_size=4 << 20, protocol="tcp", rdma_devices="", master_server_addr=address)
            config = dict(backend="mooncake", mooncake=setup, namespace=namespace, window_bytes=1 << 20,
                          profile=True, mooncake_options=dict(ranges="off" if whole else "required",
                                                            snapshot_keys=snapshot_keys))
            store = open_store(config, require_prefix_candidate=True)
            stack.callback(store.close)
            stores.append(store)
        producer, client = stores
        if source_pool:
            def register(view):
                def bind(offset, size, descriptor, *, rails):
                    return bytes(view[offset:offset + size])
                return SimpleNamespace(close=lambda: None, bind_slice=bind)
            arena = client.register_mooncake_source_pool(256 << 10, register)
        report = exercise(*stores, whole=whole)
        if source_pool:
            refs = [producer.put(f"source-{i}", bytes([i]) * 2000) for i in (1, 2)]
            with client.acquire_read(refs[0]) as first, client.acquire_read(refs[1]) as second:
                for value, lease in enumerate((first, second), 1):
                    if arena.register_slices(lease.view, None, rails=("mock",)) != bytes([value]) * 2000:
                        raise AssertionError("wrong native source offset")
            producer.purge_offline(["source-1", "source-2"])
            stats = arena.stats()
            if (stats["mooncake_source_binds"] != 2 or stats["mooncake_source_active_bytes"]
                    or stats["mooncake_source_registrations"] != 1):
                raise AssertionError("invalid registered source retention")
            report.update(source_binding="mock", source_slice_checks=stats["mooncake_source_binds"])
        if native_host:
            import numpy as np
            from hisparse_onload.mooncake_transport import MooncakeHostProvider

            class CpuSlab(np.ndarray):
                def data_ptr(self):
                    return self.ctypes.data

            slab = np.full(8192, 0xA5, np.uint8).view(CpuSlab)
            payload = bytes(range(256)) * 4
            ref = producer.put("registered", payload)
            client._host_cache_provider = MooncakeHostProvider(client._reader)
            with patch("hisparse_onload.mooncake_transport.pinned_bytes", return_value=slab.nbytes):
                reg = client.register_host_cache(slab)
            try:
                for offset in (0, 4096):
                    client.read_into_host_cache(ref, reg, offset)
                    if bytes(slab[offset:offset + len(payload)]) != payload or slab[offset + len(payload)] != 0xA5:
                        raise AssertionError("wrong registered host destination")
            finally:
                reg.close()
            producer.purge_offline(["registered"])
            report.update(cuda_pin="mock", native_host=reg.stats())
        if snapshot_keys >= 2 and report["decode_snapshot_reuses"] != 11:
            raise AssertionError("native snapshot was not reused")
        return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master-bin", type=Path, required=True)
    parser.add_argument("--snapshot-keys", type=int, default=8)
    parser.add_argument("--whole", action="store_true")
    parser.add_argument("--source-pool", action="store_true", help="reuse a real BufferPool lease with mock site binding")
    parser.add_argument("--native-host", action="store_true", help="real native transfer into a CPU slab, CUDA pin mocked")
    args = parser.parse_args()
    print(json.dumps(probe(args.master_bin, args.snapshot_keys, whole=args.whole, source_pool=args.source_pool,
                           native_host=args.native_host), sort_keys=True))
