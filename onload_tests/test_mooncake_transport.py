"""CPU-only transport contract tests. CUDA allocations, URMA queues and grants are simulated."""

from dataclasses import replace
import json
import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest import skipUnless
from unittest.mock import Mock, patch

import torch

from hisparse_onload import DrainError, PageTransfer, RowLayout, open_store
from hisparse_onload import providers
from hisparse_onload.multirail import RailLimits
from hisparse_onload.owner_gather import OwnerGatherService
from hisparse_onload.registered_transport import DataSystemPoolEndpoint
from .test_mooncake import MooncakeFixture
from .test_multirail import MemoryTransport, MemoryWrites
from .mooncake_probe import _master

_MASTER = os.getenv("MOONCAKE_TEST_MASTER")
if _MASTER:
    import mooncake as _real_mooncake


class TestMooncakeTransport(MooncakeFixture):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.dict(os.environ, HISPARSE_READ_POLICY="2", HISPARSE_DIRECT_DEPTH="1"))
        self.enterContext(patch.object(self.sdk, "_device_gather_quarantine", []))
        self.enterContext(patch.object(self.sdk, "_host_cache_quarantine", []))
        self.enterContext(patch.object(self.sdk, "_live_host_registrations", set()))
        for name in ("mooncake._quarantine", "bridge._quarantined", "owner_gather._quarantined",
                     "registered_transport._quarantined", "host_cache._quarantined", "multirail._quarantined"):
            self.enterContext(patch("hisparse_onload." + name, []))
        self.enterContext(patch("hisparse_onload.registered_transport._registered_groups", set()))
        self.enterContext(patch("hisparse_onload.mooncake_transport._live_registrations", set()))
        self.layout = RowLayout.linear(8, 576)
        self.dest = torch.full((8 * 576,), 0xA5, dtype=torch.uint8)
        self.payloads = [bytes((i + k * 5) % 251 for i in range(8 * 576)) for k in range(2)]
        self.owner = self.open(snapshot_keys=8)
        self.refs = self.owner.put_batch(zip(("one", "two"), self.payloads))
        self.owner.publish_manifest("prefix", dict(zip(("kv", "index"), self.refs)), op_id="pub")
        self.issued = {}
        self.seen = []
        self.registered = self.closed = self.host_registrations = self.host_unregistered = 0
        self.bad_cq = False
        self.limits = {name: RailLimits(256, 4, 2, True) for name in ("r0", "r1")}
        self.options = dict(transport="registered", rails=list(self.limits), stripe_threshold_bytes=128,
                            max_wr_bytes=256, max_src_sge=4, queue_depth=2,
                            transport_options=dict(owner_endpoint="owner", destination_exporter="allocation"))
        self.site = dict(self.config, rh2d_provider="multirail", rh2d_multirail=self.options)
        self.enterContext(patch("hisparse_onload.providers._installed_factory", side_effect=self.factory))
        self.enterContext(patch("hisparse_onload.bridge._rh2d_destination",
                                side_effect=lambda tensor, stream: (memoryview(tensor.numpy()), stream)))

    def factory(self, group, name):
        factories = {"registered": providers.open_registered_transport,
                     "owner": lambda **kwargs: self.endpoint,
                     "allocation": lambda **kwargs: Mock(side_effect=self.export_one,
                                                          register_host_slab=self.register_host_slab,
                                                          export_device_batch=self.export_device_batch)}
        return factories[name]

    def bind_pool(self, view):
        self.assertTrue(view.readonly)
        self.registered += 1

        def bind_slice(offset, size, descriptor, *, rails):
            self.seen.append((offset, size, rails))
            transport = MemoryTransport()
            transport.data = view[offset:offset + size]
            if self.bad_cq:
                transport.cq_hook = lambda batch: [replace(c, status=1) if c.rail == "r1" else c for c in batch]
            return MemoryWrites(transport, descriptor, rails)

        def close():
            self.closed += 1
        return SimpleNamespace(bind_slice=bind_slice, close=close)

    def serve(self, *, batch=0):
        objects = {ref.key: ref for ref in self.refs}
        self.sources = self.owner.register_mooncake_source_pool(32768, self.bind_pool)
        self.endpoint = DataSystemPoolEndpoint(self.limits, resolve_object=lambda k: (self.owner, objects[k]),
                                               bind_registered_group=self.sources.register_slices)
        if batch:
            self.options["device_gather_limit"] = batch
            self.service = OwnerGatherService(self.endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=256,
                                              max_src_sge=4, queue_depth=2, max_source_bytes=32768)
            self.endpoint.gather_device_batch = self.rpc

    def rpc(self, request):
        return json.loads(json.dumps(self.service.gather_device_batch(json.loads(json.dumps(request)))))

    def claim(self, grant, *, call_id, rails, regions, destination_bytes):
        dst, allowed, offsets = self.issued[grant]
        self.assertEqual((grant, rails, regions, destination_bytes), (call_id, allowed, offsets, len(dst)))
        return SimpleNamespace(descriptor=dst, release=lambda: None)

    def export_device_batch(self, destination, *, stream, call_id, rails, regions):
        self.issued[call_id] = destination, rails, regions
        def release():
            del self.issued[call_id]
        return SimpleNamespace(descriptor=call_id, release=release, wait_visible=lambda **kw: None)

    def export_one(self, dst, *, stream, rails):
        return SimpleNamespace(descriptor=dst, release=lambda: None, wait_visible=lambda **kw: None)

    def register_host_slab(self, slab, *, rails):
        self.host_registrations += 1

        def export(offset, size, *, rails):
            return self.export_one(memoryview(slab.numpy())[offset:offset + size], stream=None, rails=rails)

        def close():
            self.host_unregistered += 1
        return SimpleNamespace(export_slot=export, segment_count=len(rails), close=close)

    def host(self, path):
        empty = torch.empty

        def cpu(*a, **kw):
            kw.pop("pin_memory", None)
            return empty(*a, **kw)

        with patch("torch.empty", side_effect=cpu), patch.object(torch.Tensor, "is_pinned", return_value=True):
            return open_store(dict(self.config if path == "mooncake" else self.site,
                                   host_cache=dict(fill_path=path, capacity_bytes=16384, admission_hits=1)))

    def items(self, refs=None):
        if refs is None:
            refs = self.refs
        return [(ref, self.dest, self.layout, self.layout, [(i, i), (i + 4, i + 4)]) for i, ref in enumerate(refs)]

    def check_rows(self, both=True):
        expect = bytearray([0xA5]) * len(self.dest)
        for i in range(2 if both else 1):
            for pos in (i * 576, (i + 4) * 576):
                expect[pos:pos+576] = self.payloads[i][pos:pos+576]
        self.assertEqual(bytes(self.dest.numpy()), bytes(expect))

    def test_required_batched_two_rails_no_staged_read(self):
        self.serve(batch=4)
        consumer = open_store(dict(self.site, rh2d_mode="required"))
        tx = PageTransfer(consumer, profile=True)
        with consumer.resolve_snapshot(["prefix"]).retain("prefix") as roles:
            for _ in range(2):
                tx.gather_batch(self.items((roles["kv"], roles["index"])))
                self.check_rows()
        self.assertEqual(consumer.profile_snapshot().get("mooncake_range_bytes", 0), 0)
        stats = self.owner.profile_snapshot()
        self.assertEqual(stats["mooncake_source_binds"], 4)
        self.assertEqual(stats["mooncake_source_active_bytes"], 0)
        self.assertEqual(stats["mooncake_range_bytes"], 4 * 1152)
        self.assertEqual(stats["mooncake_snapshot_reuses"], 1)
        self.assertEqual(tx.stats()["read_rh2d_pages"], 4)
        self.assertEqual(sum(r["posted_bytes"] for r in consumer.device_read_stats().values()), 4 * 1152)
        self.assertTrue(all(r["completed_wrs"] > 0 for r in consumer.device_read_stats().values()))
        self.assertFalse(self.issued)
        self.service.close()
        consumer.close()
        self.owner.close()
        self.assertEqual((self.registered, self.closed), (1, 1))

    def test_required_single_object_uses_registered_whole_source(self):
        self.serve()
        consumer = open_store(dict(self.site, rh2d_mode="required"))
        tx = PageTransfer(consumer, profile=True)
        tx.gather(*self.items()[0])
        self.check_rows(False)
        self.assertEqual(self.seen, [(0, 4608, tuple(self.limits))])
        self.assertEqual(self.sources.stats()["mooncake_source_active_bytes"], 0)
        consumer.close()
        self.owner.close()

    def _check_exact_owner(self, setup, *, corrupt_cq=False):
        from .sparse_layouts import _example

        self.enterContext(patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="0",
                                     HISPARSE_INTEGRITY_MODE="standard", HISPARSE_READ_POLICY="exact"))
        self.owner.close()
        self.site.update(namespace="r9-mooncake-c4", integrity_mode="standard", mooncake=setup)
        config = dict(self.config, namespace=self.site["namespace"], integrity_mode="standard")
        self.owner = open_store(dict(config, mooncake=dict(setup, global_segment_size=16 << 20),
                                     mooncake_options=dict(snapshot_keys=2, ranges="required")))
        src, dst, (pairs,) = _example("c4-strided")
        page = bytes((i + 17) % 251 for i in range(src.page_bytes))
        self.refs = [self.owner.put("payload", page)]
        self.owner.publish_manifest("prefix", {"kv": self.refs[0]}, op_id="manifest")
        self.serve(batch=4)
        consumer = open_store(dict(self.site, rh2d_mode="required"))
        tx = PageTransfer(consumer, profile=True)
        self.bad_cq = corrupt_cq
        output = torch.full((dst.page_bytes,), 0xA5, dtype=torch.uint8)
        expected = bytearray(output.numpy())
        for row, slot in pairs:
            expected[slot * 584:(slot + 1) * 584] = (
                page[row * 576:(row + 1) * 576] + page[36864 + row * 8:36864 + (row + 1) * 8])
        with consumer.resolve_snapshot(["prefix"]).retain("prefix") as held:
            items = [(held["kv"], output, src, dst, pairs)]
            if corrupt_cq:
                with self.assertRaises(DrainError):
                    tx.gather_batch(items)
                self.assertEqual(self.sources.stats()["mooncake_source_active_bytes"], 9344)
                self.assertTrue(self.issued)
                with self.assertRaises(BufferError):
                    self.owner.close()
                return
            for _ in range(2):
                output.fill_(0xA5)
                tx.gather_batch(items)
                self.assertEqual(bytes(output.numpy()), expected)
        stats = self.owner.profile_snapshot()
        self.assertEqual(stats["mooncake_range_bytes"], 2 * 9344)
        self.assertEqual(stats["mooncake_range_fragments"], 64)
        self.assertEqual(stats["mooncake_source_active_bytes"], 0)
        self.assertEqual(stats["mooncake_snapshot_reuses"], 1)
        self.assertEqual(consumer.profile_snapshot().get("mooncake_range_bytes", 0), 0)
        rails = consumer.device_read_stats().values()
        self.assertEqual(sum(r.get("owner_exact_bytes", 0) for r in rails), 2 * 9344)
        self.assertTrue(all(r["completed_wrs"] > 0 for r in rails))
        self.assertFalse(self.issued)
        self.service.close()
        consumer.close()
        self.owner.purge_offline(["payload", "manifest"])
        self.owner.close()

    def test_exact_owner_holds_selected_bytes_on_bad_cq(self):
        self._check_exact_owner({}, corrupt_cq=True)

    def test_exact_owner_with_smaller_registered_window_than_page(self):
        self._check_exact_owner({})

    @skipUnless(_MASTER, "set MOONCAKE_TEST_MASTER to run native TCP with simulated URMA and CUDA")
    def test_real_exact_owner_with_simulated_rails(self):
        self.enterContext(patch.dict(sys.modules, mooncake=_real_mooncake))
        self.enterContext(patch.dict(os.environ, MC_STORE_MEMCPY="0"))
        addr = self.enterContext(_master(Path(_MASTER)))
        self._check_exact_owner(dict(local_hostname="127.0.0.1", metadata_server="P2PHANDSHAKE",
                                     global_segment_size=0, local_buffer_size=4 << 20,
                                     protocol="tcp", rdma_devices="", master_server_addr=addr))

    def test_required_bad_cq_quarantines_both_ends(self):
        self.serve(batch=4)
        consumer = open_store(dict(self.site, rh2d_mode="required"))
        tx = PageTransfer(consumer)
        self.bad_cq = True
        for _ in range(2):
            with self.assertRaises(DrainError):
                tx.gather_batch(self.items())
        self.assertTrue(self.sources.stats()["mooncake_source_active_bytes"])
        self.assertTrue(self.issued)
        self.assertEqual(self.registered, 1)
        for store in (self.owner, consumer):
            with self.assertRaises(BufferError):
                store.close()
        self.assertEqual(self.closed, 0)
        self.assertFalse(self.native.closed)

    def test_dualreg_uses_host_slab_and_no_intermediate_copy(self):
        self.serve()
        consumer = self.host("dualreg")
        tx = PageTransfer(consumer, profile=True)
        for _ in range(2):
            tx.gather(*self.items()[0])
            self.check_rows(False)
        cache = tx.host_cache.stats()
        self.assertEqual(cache["registered_fill_pages"], 1)
        self.assertEqual(cache["cpu_copy_bytes"], 0)
        self.assertEqual(cache["hits"], 1)
        self.assertEqual(len(self.seen), 1)
        consumer.close()
        self.owner.close()
        self.assertEqual((self.host_registrations, self.host_unregistered), (1, 1))

    def test_native_host_reuses_slab_and_verifies_each_slot(self):
        consumer = self.host("mooncake")
        tx = PageTransfer(consumer, profile=True)
        for _ in range(2):
            for item in self.items():
                tx.gather(*item)
            self.check_rows()
        cache = tx.host_cache.stats()
        self.assertEqual(cache["registered_fill_pages"], 2)
        self.assertEqual(cache["cpu_copy_bytes"], 0)
        self.assertEqual(cache["hits"], 2)
        self.assertEqual(consumer.profile_snapshot()["mooncake_registered_bytes"], 9216)
        self.assertEqual(self.native.calls[-1][1], [[[4608]]])
        consumer.close()
        self.native.register_buffer.assert_called_once()
        self.native.unregister_buffer.assert_called_once_with(self.native.register_buffer.call_args.args[0])

    def test_native_short_host_fill_never_unregisters_or_reuses_slot(self):
        consumer = self.host("mooncake")
        self.native.results = [[[4607]]]
        tx = PageTransfer(consumer)
        with self.assertRaises(DrainError):
            tx.gather(*self.items()[0])
        self.assertTrue(tx.host_cache.stats()["quarantined_bytes"])
        self.assertTrue(consumer.window_used)
        self.native.unregister_buffer.assert_not_called()
        with self.assertRaises(BufferError):
            consumer.close()
        self.assertFalse(self.native.closed)

    def test_native_checksum_prevents_bad_rows_then_retry(self):
        consumer = self.host("mooncake")
        tx = PageTransfer(consumer)
        self.native.objects[self.refs[0].key] = bytes(4608)
        with self.assertRaisesRegex(ValueError, "checksum"):
            tx.gather(*self.items()[0])
        self.assertTrue(torch.all(self.dest == 0xA5))
        self.native.objects[self.refs[0].key] = self.payloads[0]
        tx.gather(*self.items()[0])
        self.check_rows(False)
        consumer.close()

    def test_source_slots_follow_last_view_and_reject_foreign_bytes(self):
        pool = self.owner.register_mooncake_source_pool(9216, self.bind_pool)
        with self.owner.acquire_read(self.refs[0]) as first:
            retained = first.view[5:]
        with self.owner.acquire_read(self.refs[1]) as second:
            self.assertEqual(bytes(retained), self.payloads[0][5:])
            pool.register_slices(second.view, self.dest, rails=("r0",))
            self.assertEqual(self.seen[-1][:2], (4608, 4608))
            with self.assertRaises(PermissionError):
                pool.register_slices(memoryview(b"other"), self.dest, rails=("r0",))
            with self.assertRaisesRegex(BufferError, "source pool exhausted"):
                self.owner.acquire_read(self.refs[0])
        with self.assertRaises(BufferError):
            self.owner.close()
        retained.release()
        first, second = self.owner.acquire_reads(self.refs)
        with first, second:
            self.assertEqual(bytes(first.view), self.payloads[0])
        self.assertEqual(pool.stats()["mooncake_source_peak_bytes"], 9216)
        self.owner.close()

    def test_provider_or_registration_failure_does_not_open_staged_store(self):
        self.serve()
        with patch("hisparse_onload.providers._installed_factory", side_effect=providers.MissingProviderEntry):
            with self.assertRaises(providers.MissingProviderEntry):
                open_store(dict(self.site, rh2d_mode="required"))
        with self.assertRaises(ValueError):
            open_store(dict(self.config, rh2d_mode="auto"))
        with self.assertRaises(ValueError):
            open_store(dict(self.site, rh2d_mode="required", host_cache=dict(fill_path="mooncake")))
        self.native.register_buffer = Mock(return_value=-1)
        self.native.closed = False
        with self.assertRaises(self.sdk.HostCacheDrainError):
            self.host("mooncake")
        self.assertFalse(self.native.closed)
        self.native.unregister_buffer.assert_not_called()

    def test_storage_mount_is_cuda_pinned_aligned_and_requires_offline_unmount(self):
        cfg = dict(self.config, mooncake=dict(protocol="ub", global_segment_size=0))
        store = open_store(cfg)
        mount = self.native.mount_segment = Mock(return_value=dict(ret=0, segment_ids=["uuidA", "uuidB"]))
        unmount = self.native.unmount_segment = Mock(return_value=0)
        with patch.object(mount, "__doc__", "mount_segment(path: str, size: int)"):
            with self.assertRaisesRegex(NotImplementedError, "buffer_ptr"):
                store.mount_mooncake_storage(16 << 20)
        mount.assert_not_called()
        empty = torch.empty
        with patch("torch.empty", side_effect=lambda n, **kw: empty(n, dtype=torch.uint8)), \
                patch.object(torch.Tensor, "is_pinned", return_value=True):
            with self.assertRaises(ValueError):
                store.mount_mooncake_storage(4096)
            store.mount_mooncake_storage(16 << 20)
        self.assertEqual(mount.call_args.kwargs["buffer_ptr"] % (16 << 20), 0)
        self.assertEqual(mount.call_args.kwargs["protocol"], "ub")
        self.assertEqual(store.profile_snapshot()["mooncake_storage_bytes"], 16 << 20)
        with self.assertRaises(BufferError):
            store.close()
        ref = store.put("mounted", b"test")
        with store.acquire_read(ref):
            with self.assertRaises(BufferError):
                store.unmount_mooncake_storage_offline()
        store.purge_offline(["mounted"])
        store.unmount_mooncake_storage_offline()
        unmount.assert_called_once_with(["uuidA", "uuidB"], grace_period_seconds=0)
        store.close()

    def test_storage_uncertain_unmount_fences_all_reuse(self):
        store = open_store(dict(self.config, mooncake=dict(protocol="ub", global_segment_size=0)))
        self.native.mount_segment = Mock(return_value=dict(ret=0, segment_ids=["uuid"]))
        self.native.unmount_segment = Mock(return_value=-1)
        empty = torch.empty
        with patch("torch.empty", side_effect=lambda n, **kw: empty(n, dtype=torch.uint8)), \
                patch.object(torch.Tensor, "is_pinned", return_value=True):
            store.mount_mooncake_storage(16 << 20)
        with self.assertRaisesRegex(RuntimeError, "uncertain"):
            store.unmount_mooncake_storage_offline()
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            store.put("unavailable", b"bad")
        self.assertEqual(store.profile_snapshot()["mooncake_storage_bytes"], 16 << 20)
        self.assertFalse(self.native.closed)

    def test_single_lease_holds_session_until_release(self):
        self.serve()
        consumer = open_store(dict(self.site, rh2d_mode="required"))
        lease = consumer.acquire_device_read(self.refs[0])
        with self.assertRaises(BufferError):
            consumer.close()
        with self.assertRaises(BufferError):
            consumer.purge_offline(["one"])
        lease.release()
        consumer.close()
        self.owner.close()

    @skipUnless(_MASTER, "set MOONCAKE_TEST_MASTER to run an isolated real CPU/TCP master")
    def test_real_store_with_simulated_urma_and_cuda(self):
        self.enterContext(patch.dict(sys.modules, mooncake=_real_mooncake))
        self.enterContext(patch.dict(os.environ, MC_STORE_MEMCPY="0"))
        addr = self.enterContext(_master(Path(_MASTER)))
        setup = dict(local_hostname="127.0.0.1", metadata_server="P2PHANDSHAKE", global_segment_size=0,
                     local_buffer_size=4 << 20, protocol="tcp", rdma_devices="", master_server_addr=addr)
        self.site["mooncake"] = setup
        self.owner = open_store(dict(self.config, mooncake=dict(setup, global_segment_size=16 << 20),
                                     mooncake_options=dict(snapshot_keys=8, ranges="required")))
        self.refs = self.owner.put_batch(zip(("one", "two"), self.payloads))
        self.owner.publish_manifest("prefix", dict(zip(("kv", "index"), self.refs)), op_id="pub")
        self.serve(batch=4)
        consumer = open_store(dict(self.site, rh2d_mode="required"))
        tx = PageTransfer(consumer, profile=True)
        with consumer.resolve_snapshot(["prefix"]).retain("prefix") as held:
            for _ in range(2):
                tx.gather_batch(self.items((held["kv"], held["index"])))
                self.check_rows()
        self.assertEqual(self.owner.profile_snapshot()["mooncake_range_bytes"], 4608)
        self.assertEqual(self.owner.profile_snapshot()["mooncake_snapshot_reuses"], 1)
        self.assertEqual(consumer.profile_snapshot().get("mooncake_range_bytes", 0), 0)
        self.service.close()
        consumer.close()
        self.options.pop("device_gather_limit")
        self.dest.fill_(0xA5)
        staged = self.host("dualreg")
        tx = PageTransfer(staged, profile=True)
        for _ in range(2):
            tx.gather(*self.items()[0])
            self.check_rows(False)
        self.assertEqual(tx.host_cache.stats()["registered_fill_pages"], 1)
        self.assertEqual(self.sources.stats()["mooncake_source_binds"], 5)
        self.assertEqual(self.sources.stats()["mooncake_source_active_bytes"], 0)
        staged.close()
        self.owner.purge_offline(["one", "two", "pub"])
        self.owner.close()
