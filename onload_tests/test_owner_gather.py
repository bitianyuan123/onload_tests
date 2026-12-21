import json
import os
from dataclasses import replace
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import torch

from hisparse_onload import DrainError, PageTransfer, RowLayout
from hisparse_onload.multirail import MultiRailProvider, RailLimits
from hisparse_onload.owner_gather import OwnerGatherService, _plan, _route_entries
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.owner_handles import OwnerHandleTable
from hisparse_onload.providers import multirail_settings
from hisparse_onload.registered_transport import DataSystemPoolEndpoint, RegisteredRailTransport
from hisparse_onload.sparse_reads import ReadPolicy
from hisparse_onload.routing import request_scope
from hisparse_onload.testing import Buffer, NativeKVFixture, load_test_sdk
from .test_multirail import MemoryTransport, MemoryWrites


class DeviceGatherTests(unittest.TestCase):
    def setUp(self):
        self.log, self.targets, self.objects = [], {}, {}
        self.groups = []
        self.kv = NativeKVFixture()
        self.sdk = load_test_sdk()
        quarantine = patch.object(self.sdk, "_device_gather_quarantine", [])
        quarantine.start()
        self.addCleanup(quarantine.stop)
        self.owner = self.sdk.HiSparseStore(self.kv, 2048, namespace="owner", profile=True)
        self.limits = {name: RailLimits(32, 4, 2, True) for name in ("first", "second")}
        self.response_hook = lambda r: r
        self.fail_cq = False
        self.endpoint = DataSystemPoolEndpoint(self.limits, resolve_object=self.resolve, bind_registered_group=self.bind)
        self.service = OwnerGatherService(self.endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=4,
                                          max_src_sge=4, queue_depth=2, max_source_bytes=2048)
        self.endpoint.gather_device_batch = self.rpc
        self.transport = RegisteredRailTransport(self.endpoint, self)
        self.provider = self.make_provider()
        self.consumer = self.sdk.HiSparseStore(self.kv, 2048, namespace="owner", profile=True,
                                                rh2d_mode="required", device_read_provider=self.provider)
        self.tx = PageTransfer(self.consumer, profile=True)
        self.dst = torch.full((128,), 255, dtype=torch.uint8)
        self.rows = RowLayout.linear(4, 4)
        self.refs = []
        for i in range(4):
            ref = self.consumer.put(f"p{i}", bytes(range(i * 16, i * 16 + 16)))
            self.objects[ref.key] = ref
            self.refs.append(ref)
        for key in ("hisparse_onload.owner_gather._quarantined", "hisparse_onload.bridge._quarantined",
                    "hisparse_onload.multirail._quarantined", "hisparse_onload.registered_transport._quarantined"):
            handle = patch(key, [])
            handle.start()
            self.addCleanup(handle.stop)
        handle = patch("hisparse_onload.bridge._rh2d_destination",
                       side_effect=lambda tensor, stream: (memoryview(tensor.numpy()), stream))
        handle.start()
        self.addCleanup(handle.stop)

    def make_provider(self, limit=4):
        return MultiRailProvider(self.transport, tuple(self.limits), stripe_threshold_bytes=8,
                                 max_wr_bytes=4, max_src_sge=4, queue_depth=2,
                                 time_control_calls=True, profile=True, device_gather_limit=limit)

    def export_device_batch(self, destination, *, stream, call_id, rails, regions):
        self.log.append("export")
        self.assertFalse(self.targets)
        self.targets[call_id] = (rails, regions, destination)
        def release():
            self.log.append("release")
            self.targets.pop(call_id)
        return SimpleNamespace(descriptor=call_id, release=release,
                               wait_visible=lambda **kw: self.log.append("visible"))

    def test_accounting_rejects_silent_bypass_and_partial_coverage(self):
        from .residency_counters import metrics
        self.tx.gather_batch([self.item(i, i) for i in range(4)])
        data = dict(device_gather_limit=4, rail_profile=self.provider.stats(), transfer=self.tx.stats())
        self.assertEqual(metrics(data, {})["objects_per_owner_call"], 4)
        for change in (dict(device_gather_limit=0), dict(rail_profile={}),
                       dict(transfer=dict(self.tx.stats(), read_rh2d_pages=5))):
            with self.assertRaisesRegex(ValueError, "accounting mismatch"):
                metrics(dict(data, **change), {})

    def claim(self, grant, *, call_id, rails, regions, destination_bytes):
        self.assertEqual(grant, call_id)
        allowed, spans, dst = self.targets[grant]
        self.assertEqual((allowed, spans, len(dst)), (rails, regions, destination_bytes))
        self.log.append("claim")
        return SimpleNamespace(descriptor=dst, release=lambda: self.log.append("revoke"),
                               owner_scopes=getattr(self, "owner_scopes", ()))

    def resolve(self, key):
        return self.owner, self.objects[key]

    def bind(self, view, dst, *, rails):
        self.log.append("bind")
        transport = MemoryTransport()
        transport.data = view
        if self.fail_cq:
            transport.cq_hook = lambda batch: [replace(c, status=1) if c.rail == "second" else c for c in batch]
        group = MemoryWrites(transport, dst, rails)
        self.groups.append(group)
        group.release = lambda: self.log.append("unbind")
        return group

    def rpc(self, request):
        self.log.append("rpc")
        response = self.service.gather_device_batch(json.loads(json.dumps(request)))
        return self.response_hook(json.loads(json.dumps(response)))

    def item(self, index, slot, *, dest=None, nrows=1):
        return self.refs[index], self.dst if dest is None else dest, self.rows, self.rows, [
            (r, slot + r) for r in range(nrows)]

    def enable_sparse(self, policy="auto", *, source_cache_bytes=0, budget=2048, chunk=256):
        self.intervals = []

        def read_intervals(triples):
            self.intervals.extend(triples)
            return [Buffer(self.kv.objects[key][offset:offset + length]) for key, offset, length in triples]

        self.kv.supports_read_intervals = lambda: True
        self.kv.read_intervals = read_intervals
        self.owner = self.sdk.HiSparseStore(self.kv, 2048, namespace="owner", profile=True, sparse_chunk_bytes=chunk)
        self.provider.max_wr_bytes = 32
        self.service = OwnerGatherService(self.endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=32,
                                          max_src_sge=4, queue_depth=2, max_source_bytes=budget,
                                          source_cache_bytes=source_cache_bytes,
                                          read_policy=ReadPolicy(policy) if policy else None)
        self.payload = bytes((i + (i // 256) * 53) % 256 for i in range(1024))
        ref = self.owner.put("chunked", self.payload)
        self.objects[ref.key] = ref
        self.layout = RowLayout.linear(64, 16)
        return ref

    def sparse_item(self, ref, pairs):
        return ref, self.dst, self.layout, self.layout, pairs

    def total(self, name):
        return sum(c.get(name, 0) for c in self.provider.stats().values())

    def use_metadata(self):
        self.table = OwnerMetadata()
        self.allowed = set(self.refs)
        self.owner_scopes = (self.table.install("decode", 1, self.owner, self.refs, is_live=self.allowed.__contains__),)
        endpoint = DataSystemPoolEndpoint(self.limits, resolve_object=self.table, bind_registered_group=self.bind)
        self.service = OwnerGatherService(endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=4,
                                          max_src_sge=4, queue_depth=2, max_source_bytes=2048,
                                          source_cache_bytes=128, admission_hits=1)

    def test_local_authority_still_checks_warm_owner_pages(self):
        self.use_metadata()
        for _ in range(2):
            self.tx.gather_batch([self.item(0, 0), self.item(1, 1)])
        self.assertEqual(self.total("owner_cached_pages"), 2)
        self.assertEqual(self.total("owner_resolve_keys"), 4)
        self.assertEqual(self.total("owner_local_metadata_hits"), 4)
        self.assertEqual(self.total("owner_resolve_calls"), 0)
        self.assertGreaterEqual(self.total("owner_acquire_ns"), self.total("owner_resolve_ns"))
        self.allowed.remove(self.refs[1])
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0), self.item(1, 1)])
        self.assertEqual(self.log.count("bind"), 4)
        self.table.close()

    def test_grant_expiring_during_acquire_never_binds(self):
        self.use_metadata()
        read = self.owner.acquire_reads_with_stats

        def expire(refs):
            result = read(refs)
            self.allowed.remove(refs[-1])
            return result

        with patch.object(self.owner, "acquire_reads_with_stats", expire), self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0), self.item(1, 1)])
        self.assertNotIn("bind", self.log)
        self.assertFalse(self.owner.window_used)
        self.table.close()

    def test_unconfirmed_completion_holds_metadata_grants(self):
        self.use_metadata()
        self.fail_cq = True
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(0, 0, nrows=2))
        with self.assertRaises(TimeoutError):
            self.table.close()

    def test_owner_must_account_for_every_resolved_identity(self):
        def corrupt(result):
            result["reads"]["owner_resolve_calls"] -= 1
            return result

        self.response_hook = corrupt
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(0, 0))
        self.assertNotIn("visible", self.log)

    def test_trial_rejects_owner_tuning_drift_even_with_identical_bytes(self):
        from .residency_counters import metrics
        self.response_hook = lambda result: dict(result, read_policy=["auto", 1, 50, 512, 0])
        self.tx.gather_batch([self.item(0, 0)])
        data = dict(device_gather_limit=4, rail_profile=self.provider.stats(), transfer=self.tx.stats())
        with self.assertRaisesRegex(ValueError, "owner read policy"):
            metrics(data, {})

    def exact(self, mode="standard", *, window=2048, packed=False, **options):
        self.enterContext(patch.dict(os.environ, HISPARSE_READ_POLICY="exact", HISPARSE_INTEGRITY_MODE=mode,
                                     HISPARSE_INTEGRITY_SAMPLE_BPS="10000"))
        ref = self.enable_sparse(None, chunk=256 if mode == "strict" else 0, **options)
        self.provider = self.make_provider()
        self.provider.max_wr_bytes = 32
        self.consumer = self.sdk.HiSparseStore(self.kv, window, namespace="owner", profile=True,
                                                rh2d_mode="required", device_read_provider=self.provider)
        self.tx = PageTransfer(self.consumer, profile=True)
        if packed:
            self.kv.packed_intervals = True
            read = self.kv.read_intervals

            class Result(list):
                def compact_view(self, start, count):
                    return b"".join(bytes(buf.immutable_data()) for buf in self[start:start + count])

            self.kv.read_intervals = lambda requests: Result(read(requests))
        return ref

    def enable_leases(self, refs, **options):
        self.service.close()
        self.table = OwnerMetadata()
        self.allowed = set(refs)
        self.owner_scopes = (self.table.install("owner", 1, self.owner, refs, is_live=self.allowed.__contains__),)
        endpoint = DataSystemPoolEndpoint(self.limits, resolve_object=self.table, bind_registered_group=self.bind)
        self.service = OwnerGatherService(endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=32,
                                          max_src_sge=4, queue_depth=2, max_source_bytes=2048,
                                          source_lease_bytes=512, admission_hits=1, **options)

    def install_handles(self, refs, *, rails=("first", "second")):
        self.handles = OwnerHandleTable(max_entries=16)
        self.records = self.service.describe(self.owner_scopes[0], refs)
        self.local = self.handles.install("decode", 1, self.records)
        self.wire = []
        def rpc(message):
            self.wire.append(json.loads(json.dumps(message)))
            return self.rpc(message)

        self.endpoint.gather_device_batch = rpc
        self.transport = RegisteredRailTransport(self.endpoint, self, owner_handles=self.handles)
        self.provider = MultiRailProvider(self.transport, rails, stripe_threshold_bytes=8, max_wr_bytes=32,
                                          max_src_sge=4, queue_depth=2, profile=True, device_gather_limit=4)
        self.consumer = self.sdk.HiSparseStore(self.kv, 2048, namespace="owner", profile=True,
                                               rh2d_mode="required", device_read_provider=self.provider)
        self.tx = PageTransfer(self.consumer, profile=True)

    def aggregate(self, mode, *, refs=None, sge=4, budget=64, savings=1, handles=True,
                  rails=("first",), batch_routing="legacy", threshold=8, quarantine=False, routed=False,
                  cache_spans=0):
        refs = self.refs if refs is None else refs
        self.enable_leases(refs)
        self.install_handles(refs, rails=rails)
        self.service.close()
        if not quarantine:
            self.addCleanup(self.table.close)
        opts = dict(mode=mode, pack_bytes=0 if mode == "vector" else budget, min_saved_wrs=savings)

        def bind(payload, dst, *, rails):
            self.log.append("vector" if isinstance(payload, (tuple, dict)) else "pack")
            if isinstance(payload, dict):
                self.routed_views = {k: tuple(bytes(v) for v in vv) for k, vv in payload.items()}
            group = self.bind(payload, dst, rails=rails)
            post = group.post

            def submit(rail, number, pieces, offset):
                if isinstance(payload, (tuple, dict)):
                    views = payload[rail] if isinstance(payload, dict) else payload
                    data = b"".join(views[i][start:start+n] for (i, start), n in pieces)
                    group.transport.data = data
                    pieces = [(0, len(data))]
                post(rail, number, pieces, offset)

            def chain(writes):
                for wr in writes:
                    submit(*wr)
                return len(writes), None

            group.post, group.post_chain = submit, chain
            return group

        endpoint = DataSystemPoolEndpoint(self.limits, resolve_object=self.table, bind_registered_group=bind,
                                          bind_registered_vector=None if routed else bind, post_chain=4,
                                          bind_registered_routed_vector=bind if routed else None)
        self.service = OwnerGatherService(endpoint, rails, claim=self.claim, max_wr_bytes=32, max_src_sge=sge,
                                          queue_depth=2, max_source_bytes=2048, source_lease_bytes=1024,
                                          admission_hits=1, owner_aggregation=opts, interleave_chains=routed,
                                          gather_plan_cache_spans=cache_spans)
        if not quarantine:
            self.addCleanup(self.service.close)
        transport = RegisteredRailTransport(self.endpoint, self, owner_handles=self.handles if handles else None)
        self.provider = MultiRailProvider(transport, rails, stripe_threshold_bytes=threshold, max_wr_bytes=32,
                                          max_src_sge=sge, queue_depth=2, profile=True, device_gather_limit=4,
                                          owner_aggregation=opts, batch_routing=batch_routing,
                                          time_control_calls=True, gather_plan_cache_spans=cache_spans)
        self.consumer = self.sdk.HiSparseStore(self.kv, 2048, namespace="owner", profile=True,
                                               rh2d_mode="required", device_read_provider=self.provider)
        self.tx = PageTransfer(self.consumer, profile=True)

    def test_plan_reuse_does_not_reuse_grants_or_object_identity_over_128_gathers(self):
        self.aggregate("vector", rails=("first", "second"), batch_routing="contiguous", routed=True, cache_spans=16)
        self.service.prime_read_leases(self.owner_scopes[0], self.refs)
        for step in range(128):
            self.dst.fill_(255)
            pages = [(step + i) % 4 for i in range(4)]
            self.tx.gather_batch([self.item(index, slot) for slot, index in enumerate(pages)], request_id="decode")
            self.assertEqual(bytes(self.dst[:16]), b"".join(bytes(range(i * 16, i * 16 + 4)) for i in pages))
            self.assertTrue((self.dst[16:] == 255).all())
        for arm in ("device", "owner"):
            self.assertEqual(self.total(arm + "_plan_batches"), 128)
            self.assertEqual(self.total(arm + "_plan_cache_hits"), 127)
            self.assertGreater(self.total(arm + "_plan_ns"), 0)
        self.assertLessEqual(self.total("owner_queue_ns") + self.total("owner_plan_ns"), self.total("owner_check_ns"))
        self.assertEqual([self.log.count(k) for k in ("rpc", "claim", "revoke", "visible")], [128] * 4)
        self.assertEqual(len({request["grant"] for request in self.wire}), 128)
        self.assertEqual(self.total("owner_local_metadata_hits"), 512)
        self.assertEqual(self.total("owner_resolve_calls"), 0)
        self.assertEqual(self.total("owner_lease_full_hit_batches"), 128)
        self.assertEqual(self.total("owner_native_calls"), 0)
        self.assertEqual(self.total("posted_bytes"), 128 * 16)
        self.assertEqual(self.total("posted_wrs"), 128 * 2)
        self.assertEqual(self.total("posted_sges"), 128 * 4)
        self.assertEqual(self.total("owner_pack_bytes"), 0)
        self.table.revoke(self.owner_scopes[0])
        self.assertEqual(self.owner.window_used, 0)
        with self.assertRaises(PermissionError):
            self.service.gather_device_batch(self.wire[0])
        self.assertEqual(self.log.count("bind"), 128)

    def test_cached_geometry_revalidates_bounds_routes_limits_types_and_charges_split_sges(self):
        from hisparse_onload.owner_gather import _GeometryPlans, _prepare
        self.aggregate("vector", rails=("first", "second"), batch_routing="contiguous")
        p = self.provider
        cache = _GeometryPlans(2)

        def compile_plan(dst=0, src=0, length=1, rail="first", bound=16):
            entries = [["key", 16, "digest", [[src, dst, length]], [rail]]]
            return _prepare(p, entries, bound, 4, cache)

        self.assertFalse(compile_plan()[1])
        self.assertTrue(compile_plan()[1])
        for args in (dict(src=False), dict(dst=0.), dict(length=True), dict(rail="third"), dict(src=16)):
            with self.assertRaises(ValueError):
                compile_plan(**args)
        self.assertFalse(compile_plan(dst=1)[1])
        self.assertFalse(compile_plan(rail="second")[1])
        self.assertFalse(compile_plan()[1])
        self.assertFalse(compile_plan(bound=17)[1])
        self.assertFalse(compile_plan(length=8)[1])
        p.max_wr_bytes = 2
        for _ in range(2):
            (plans, _, _, _), hit = compile_plan(length=8)
            self.assertFalse(hit)
            self.assertEqual(len(plans[0][1]), 4)
        self.assertLessEqual(cache.used, 2)

    def test_invalid_planning_receipt_never_releases_destination(self):
        self.response_hook = lambda row: dict(row, planning=[0, 0, 2])
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(0, 0))
        self.assertNotIn("visible", self.log)

    def test_receipt_from_owner_without_planning_metrics_is_accepted(self):
        def old_owner(row):
            row.pop("planning")
            return row

        self.response_hook = old_owner
        self.tx.gather(*self.item(0, 0))
        self.assertEqual(self.total("owner_plan_batches"), 0)
        self.assertEqual(self.total("device_plan_batches"), 1)
        self.assertEqual(self.total("device_plan_cache_hits"), 0)

    def test_fast_entry_plans_match_reference_with_merges_gaps_and_stripes(self):
        from random import Random
        from hisparse_onload.owner_gather import _entry_writes
        from hisparse_onload.rail_plan import plan_writes

        random = Random(917)
        for i in range(400):
            rows = []
            dst = 0
            for _ in range(random.randint(1, 10)):
                length = random.randint(1, 16)
                rows.append((random.randrange(64), dst, length))
                dst += length + random.randint(0, 1)
            if i % 3 == 0:
                random.shuffle(rows)
            rails = (0,) if i % 5 else (0, 1)
            cap, sge = random.randint(1, 64), random.randint(1, 8)
            ref = plan_writes(rows, source_bytes=128, destination_bytes=dst, rails=rails,
                              max_wr_bytes=cap, max_src_sge=sge)
            self.assertEqual(_entry_writes(tuple(rows), 128, dst, rails, cap, sge), ref)

    def test_configuration_rejects_invalid_plan_cache_bounds(self):
        for limit, spans in ((0, 1), (1, True), (1, -1), (1, 65537)):
            with self.assertRaises(ValueError):
                multirail_settings(dict(transport="registered", rails=["first"], device_gather_limit=limit,
                                        gather_plan_cache_spans=spans))

    def test_batch_routing_c4_two_independent_ports(self):
        transport = SimpleNamespace(limits=lambda _: RailLimits(8192, 4, 8, True),
                                    export_device_batch=self.export_device_batch, gather_device_batch=self.rpc)
        items = [(str(i), 37440, "digest", [(576*i, 584*i, 576), (36864+8*i, 584*i+576, 8)]) for i in range(32)]
        sources = [SimpleNamespace(view=memoryview(bytes([i])*36864 + bytes([i+64])*576), mapping=None)
                   for i in range(32)]
        expected_data = b"".join(bytes([i])*576 + bytes([i+64])*8 for i in range(32))
        for mode, request_id, expected in (
            ("legacy", "decode", [(18688, 16)]),
            ("legacy", None, [(9344, 16), (9344, 16)]),
            ("contiguous", "decode", [(9344, 8), (9344, 8)]),
            ("contiguous", None, [(9344, 8), (9344, 8)]),
        ):
            with self.subTest(mode=mode, request_id=request_id):
                _, rails, _, settings = multirail_settings(dict(
                    transport="registered", rails=list(self.limits), stripe_threshold_bytes=8192,
                    max_wr_bytes=8192, max_src_sge=4, device_gather_limit=32,
                    batch_routing=mode, owner_aggregation=dict(mode="vector")))
                provider = MultiRailProvider(transport, rails, **settings)
                entries = _route_entries(provider, items, request_id)
                _, _, counts, batch = _plan(provider, entries, 18688, 32)
                self.assertEqual([(c["posted_bytes"], c["posted_wrs"]) for c in counts.values()], expected)
                self.assertEqual(sum(c["posted_sges"] for c in counts.values()), 64)
                self.assertFalse(batch.packed)
                self.assertEqual(batch.nbytes, 18688)
                dense, _ = batch.materialize(sources, None)
                routed, writes = batch.materialize(sources, None, routed_rails=rails)
                self.assertEqual(len(dense) * len(counts), 32 * len(expected))
                self.assertEqual(sum(map(len, routed.values())), 32)
                dst = bytearray(batch.nbytes)
                for wr in writes:
                    views = routed[rails[wr.rail]]
                    dst[wr.dst_offset:wr.dst_offset+wr.nbytes] = b"".join(
                        views[i][off:off+n] for (i, off), n in wr.src_sges)
                self.assertEqual(dst, expected_data)

    def test_routed_vector_preserves_grants_and_rebases_only_used_sources(self):
        self.aggregate("vector", sge=2, rails=("first", "second"), batch_routing="contiguous", routed=True)
        items = [self.item(i, i) for i in (3, 1, 0, 2)]
        self.tx.gather_batch(items, request_id="decode")
        self.assertEqual(bytes(self.dst[:16]), b"".join(bytes(range(i*16, i*16+4)) for i in range(4)))
        self.assertTrue((self.dst[16:] == 255).all())
        self.assertEqual(sorted(tuple(v[0] for v in group) for group in self.routed_views.values()),
                         [(0, 16), (32, 48)])
        self.assertEqual([self.log.count(k) for k in ("rpc", "claim", "vector", "unbind", "revoke")], [1]*5)
        self.assertEqual([self.total(k) for k in ("owner_pack_bytes", "posted_wrs", "posted_sges")], [0, 2, 4])
        self.tx.gather_batch([self.item(1, 0, nrows=3)], request_id="decode")
        self.assertEqual(bytes(self.dst[:12]), bytes(range(16, 28)))
        self.assertEqual(list(self.routed_views.values()), [(bytes(range(16, 32)),)]*2)

    def test_routed_registration_never_changes_adaptive_pack(self):
        self.aggregate("adaptive", sge=1, rails=("first", "second"), batch_routing="contiguous", routed=True)
        self.tx.gather_batch([self.item(i, i) for i in range(4)], request_id="decode")
        self.assertEqual(bytes(self.dst[:16]), b"".join(bytes(range(i*16, i*16+4)) for i in range(4)))
        self.assertEqual(self.log.count("pack"), 1)
        self.assertEqual(self.total("owner_pack_bytes"), 16)

    def test_batch_routing_whole_objects_preserve_aggregation_and_order(self):
        self.aggregate("vector", sge=2, rails=("first", "second"), batch_routing="contiguous")
        self.service.prime_read_leases(self.owner_scopes[0], self.refs)
        items = [self.item(i, i) for i in (3, 1, 0, 2)]
        for _ in range(2):
            self.tx.gather_batch(items, request_id="decode")
            self.assertEqual(bytes(self.dst[:16]), b"".join(bytes(range(i*16, i*16+4)) for i in range(4)))
            self.assertTrue((self.dst[16:] == 255).all())
        entries = self.wire[0]["entries"]
        self.assertEqual(entries, self.wire[1]["entries"])
        self.assertEqual([e[0] for e in entries], [self.records[i][0] for i in (3, 1, 0, 2)])
        names = [e[2] for e in entries]
        self.assertEqual(names[0], names[3])
        self.assertEqual(names[1], names[2])
        self.assertNotEqual(names[0], names[1])
        self.assertEqual(self.log.count("rpc"), 2)
        self.assertEqual(self.log.count("bind"), 2)
        self.assertEqual(self.total("owner_native_calls"), 0)
        self.assertEqual(self.total("owner_pack_bytes"), 0)
        for stats in self.provider.stats().values():
            self.assertEqual((stats["posted_wrs"], stats["posted_sges"], stats["completed_bytes"]), (2, 4, 16))

    def test_batch_routing_below_threshold_rotates_batches_not_objects(self):
        self.aggregate("vector", handles=False, rails=("first", "second"),
                       batch_routing="contiguous", threshold=64)
        for _ in range(2):
            self.tx.gather_batch([self.item(i, i) for i in range(4)])
        self.assertEqual([g.rails for g in self.groups], [("first",), ("second",)])
        self.assertEqual(self.total("posted_wrs"), 2)
        self.assertEqual(self.total("posted_sges"), 8)

    def test_batch_routing_large_object_keeps_byte_striping(self):
        self.aggregate("vector", rails=("first", "second"), batch_routing="contiguous")
        self.tx.gather_batch([self.item(0, 0, nrows=3)], request_id="decode")
        self.assertEqual(bytes(self.dst[:12]), bytes(range(12)))
        self.assertEqual([s["completed_bytes"] for s in self.provider.stats().values()], [6, 6])

    def test_batch_routing_requires_independent_writes_before_export(self):
        self.limits["second"] = replace(self.limits["second"], independent_byte_writes=False)
        self.endpoint = DataSystemPoolEndpoint(self.limits, resolve_object=self.resolve, bind_registered_group=self.bind)
        self.aggregate("vector", rails=("first", "second"), batch_routing="contiguous")
        items = [(ref.key, ref.size, ref.digest, [(0, 4*i, 4)]) for i, ref in enumerate(self.refs)]
        with request_scope("decode"), self.assertRaisesRegex(ValueError, "independent byte writes"):
            self.provider.gather_verified_device_batch(items, self.dst, stream=None)
        self.assertNotIn("export", self.log)
        self.assertNotIn("rpc", self.log)

    def test_batch_routing_failure_blocks_visibility(self):
        self.aggregate("vector", rails=("first", "second"), batch_routing="contiguous", quarantine=True)
        self.fail_cq = True
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(i, i) for i in range(4)], request_id="decode")
        self.assertNotIn("visible", self.log)
        self.assertNotIn("release", self.log)
        self.assertNotIn("revoke", self.log)
        with self.assertRaises(DrainError):
            self.service.close()
        with self.assertRaises(TimeoutError):
            self.table.close()

    def test_vector_one_grant_merges_distinct_objects_and_hot_lease_hits(self):
        self.aggregate("vector", sge=2)
        self.service.prime_read_leases(self.owner_scopes[0], self.refs)
        self.tx.gather_batch([self.item(i, i) for i in range(4)], request_id="decode")
        self.assertEqual(bytes(self.dst[:16]), b"".join(bytes(range(i*16, i*16+4)) for i in range(4)))
        self.assertTrue((self.dst[16:] == 255).all())
        self.assertEqual(self.log.count("bind"), 1)
        self.assertEqual(self.log.count("rpc"), 1)
        self.assertEqual(self.wire[0]["version"], 4)
        self.assertTrue(self.wire[0]["compact"])
        self.assertNotIn(self.refs[0].key, json.dumps(self.wire))
        self.assertEqual([self.total(k) for k in ("owner_native_calls", "owner_original_wrs", "posted_sges",
                         "posted_wrs", "owner_post_calls", "owner_chain_calls", "owner_pack_bytes")],
                         [0, 4, 4, 2, 1, 1, 0])

    def test_packed_selected_bytes_skip_holes_and_legacy_identities(self):
        self.aggregate("pack", handles=False)
        self.tx.gather_batch([self.item(i, i*2) for i in range(4)])
        self.assertFalse(self.wire[0]["compact"])
        self.assertEqual(self.log.count("pack"), 1)
        for i in range(4):
            self.assertEqual(bytes(self.dst[8*i:8*i+8]), bytes(range(16*i, 16*i+4)) + bytes([255]*4))
        self.assertEqual([self.total(k) for k in ("owner_pack_bytes", "posted_bytes", "posted_wrs",
                         "owner_post_calls", "owner_chain_calls")], [16, 16, 4, 2, 2])

    def test_adaptive_saves_wrs_but_never_packs_across_gaps(self):
        self.aggregate("adaptive", sge=1, budget=16, savings=2)
        for stride in (1, 2):
            self.dst.fill_(255)
            self.tx.gather_batch([self.item(i, i*stride) for i in range(4)], request_id="decode")
        self.assertEqual([self.total(k) for k in ("owner_aggregated_batches", "owner_packed_batches",
                         "owner_pack_bytes", "posted_wrs", "owner_vector_wrs")], [2, 1, 16, 5, 8])

    def test_exact_compact_mapping_and_shared_references(self):
        ref = self.exact(packed=True)
        self.aggregate("vector", refs=[ref])
        self.tx.gather_batch([self.sparse_item(ref, [(7, 0)]), self.sparse_item(ref, [(55, 1)])],
                             request_id="decode")
        self.assertEqual(bytes(self.dst[:32]), self.payload[112:128] + self.payload[880:896])
        self.assertEqual(self.total("posted_bytes"), 32)
        self.assertEqual(self.total("owner_pack_bytes"), 0)

    def test_forced_packing_cannot_exceed_budget(self):
        self.aggregate("pack", budget=4)
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0), self.item(1, 1)], request_id="decode")
        self.assertNotIn("export", self.log)

    def test_bad_aggregate_receipt_blocks_visibility(self):
        self.aggregate("vector")
        self.response_hook = lambda r: dict(r, owner_post_calls=0)
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0), self.item(1, 1)], request_id="decode")
        self.assertNotIn("visible", self.log)

    def test_handle_gather_one_rail_cold_warm_and_revocation(self):
        from .residency_counters import metrics
        ref = self.exact(packed=True)
        self.enable_leases([ref])
        self.install_handles([ref], rails=("first",))
        for _ in range(2):
            self.tx.gather_batch([self.sparse_item(ref, [(0, 0), (32, 1)])], request_id="decode")
            self.assertEqual(bytes(self.dst[:32]), self.payload[:16] + self.payload[512:528])
        self.assertEqual(len(self.wire), 2)
        for w in self.wire:
            self.assertEqual(w["version"], 3)
            self.assertEqual(w["entries"][0][0], self.records[0][0])
            self.assertNotIn(ref.key, json.dumps(w))
            self.assertNotIn(ref.digest, json.dumps(w))
        self.assertEqual(self.total("owner_handle_objects"), 2)
        self.assertEqual(self.total("owner_lease_full_hit_batches"), 1)
        self.assertEqual(self.total("owner_native_calls"), 1)
        self.assertEqual(self.total("owner_handle_bytes"), 16)
        self.assertEqual(self.total("owner_identity_bytes"), (len(ref.key) + len(ref.digest) + 8) * 2)
        metrics(dict(device_gather_limit=4, rail_profile=self.provider.stats(), transfer=self.tx.stats()),
                dict(HISPARSE_REQUIRE_OWNER_HANDLES=1, HISPARSE_REQUIRE_OWNER_LEASES=1,
                     HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1))
        self.table.revoke(self.owner_scopes[0])
        with self.assertRaises(PermissionError):
            self.service.gather_device_batch(self.wire[0])
        self.assertEqual(self.log.count("bind"), 2)
        self.assertEqual(self.owner.window_used, 0)

    def test_primed_handles_skip_worker_for_changing_exact_spans(self):
        ref = self.exact(packed=True)
        self.enable_leases([ref])
        self.service.close()
        endpoint = DataSystemPoolEndpoint(self.limits, resolve_object=self.table, bind_registered_group=self.bind)
        self.service = OwnerGatherService(endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=32,
                                          max_src_sge=4, queue_depth=2, max_source_bytes=2048,
                                          source_lease_bytes=1024, admission_hits=1)
        self.install_handles([ref])
        primed = self.service.prime_read_leases(self.owner_scopes[0], [ref])
        self.assertEqual(primed["admitted_bytes"], ref.size)
        for r in range(4):
            self.dst.fill_(255)
            self.tx.gather_batch([self.sparse_item(ref, [(r, 0), (r + 32, 1)])], request_id="decode")
            start = r * 16
            self.assertEqual(bytes(self.dst[:32]), self.payload[start:start+16]+self.payload[start+512:start+528])
            self.assertTrue((self.dst[32:] == 255).all())
        self.assertFalse(self.intervals)
        self.assertEqual(self.total("owner_native_calls"), 0)
        self.assertEqual(self.total("owner_copy_bytes"), 0)
        self.assertEqual(self.total("posted_bytes"), 128)
        self.assertEqual(self.total("owner_lease_full_hit_batches"), 4)
        self.assertEqual(self.log.count("rpc"), 4)
        self.assertEqual(self.service.trim_read_leases(), 0)
        self.table.close()
        self.assertFalse(self.owner.window_used)

    def test_same_grant_swapped_handle_mapping_rejected_before_bind(self):
        self.enable_leases(self.refs)
        self.install_handles(self.refs)
        a, b = self.records[:2]
        self.handles.revoke("decode", self.local)
        self.handles.install("decode", 2, [(b[0], *a[1:]), (a[0], *b[1:])])
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0), self.item(1, 1)], request_id="decode")
        self.assertNotIn("bind", self.log)
        self.table.close()

    def test_v3_mismatched_or_missing_handle_receipt_blocks_visibility(self):
        self.enable_leases(self.refs)
        self.install_handles(self.refs)
        self.response_hook = lambda r: dict(r, handles=list(reversed(r["handles"])))
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0), self.item(1, 1)], request_id="decode")
        self.assertNotIn("visible", self.log)
        self.assertNotIn("release", self.log)
        self.table.close()

    def test_v3_foreign_request_and_revoked_generation_never_bind(self):
        self.enable_leases(self.refs)
        self.install_handles(self.refs)
        other = self.table.install("another", 2, self.owner, self.refs, is_live=self.allowed.__contains__)
        self.owner_scopes = (other,)
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0)], request_id="decode")
        self.assertNotIn("bind", self.log)
        self.table.close()

    def test_missing_local_handle_never_exports_or_downgrades(self):
        self.enable_leases(self.refs)
        self.install_handles(self.refs[:1])
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(1, 0)], request_id="decode")
        self.assertNotIn("export", self.log)
        self.assertFalse(self.wire)
        self.table.close()

    def test_leased_owner_bytes_do_not_bypass_grants_or_duplicate_bindings(self):
        from .residency_counters import metrics

        ref = self.exact(packed=True)
        self.enable_leases([ref])
        for _ in range(3):
            self.dst.fill_(255)
            self.tx.gather_batch([self.sparse_item(ref, [(0, 0), (32, 1)]),
                                  self.sparse_item(ref, [(32, 2), (48, 3)])])
            self.assertEqual(bytes(self.dst[:64]), self.payload[:16]+self.payload[512:528]*2+self.payload[768:784])
        self.assertEqual(self.owner.window_used, 48)
        self.assertEqual(self.log.count("bind"), 3)
        self.assertEqual(self.total("owner_native_calls"), 1)
        self.assertEqual(self.total("owner_lease_batches"), 3)
        self.assertEqual(self.total("owner_lease_hits"), 4)
        self.assertEqual(self.total("owner_lease_hit_bytes"), 192)
        self.assertEqual(self.total("owner_lease_full_hit_batches"), 2)
        self.assertEqual(self.total("owner_local_metadata_hits"), 6)
        self.assertEqual(self.service.lease_stats()["entries"], 1)
        metrics(dict(device_gather_limit=4, rail_profile=self.provider.stats(), transfer=self.tx.stats()),
                dict(HISPARSE_READ_POLICY=3, HISPARSE_INTEGRITY_MODE=1, HISPARSE_REQUIRE_OWNER_LEASES=1))
        self.allowed.clear()
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.sparse_item(ref, [(0, 0)])])
        self.assertEqual(self.log.count("bind"), 3)
        self.table.revoke(self.owner_scopes[0])
        self.assertEqual(self.owner.window_used, 0)
        self.service.close()
        self.table.close()

    def test_mixed_cold_and_hot_compact_plans_keep_independent_sge_offsets(self):
        ref = self.exact(packed=True)
        self.enable_leases([ref])
        self.tx.gather_batch([self.sparse_item(ref, [(4, 0), (8, 1)])])
        for _ in range(2):
            self.dst.fill_(255)
            self.tx.gather_batch([self.sparse_item(ref, [(8, 0)]), self.sparse_item(ref, [(32, 1)])])
            self.assertEqual(bytes(self.dst[:32]), self.payload[128:144]+self.payload[512:528])
        self.assertEqual(self.total("owner_materialized_bytes"), 48)
        self.assertEqual(self.total("owner_lease_hits"), 3)
        self.assertEqual(self.total("owner_lease_full_hit_batches"), 1)
        self.assertEqual(self.total("owner_native_calls"), 2)
        self.assertEqual(self.service.lease_stats()["entries"], 2)
        self.assertEqual(self.service.trim_read_leases(), 0)
        self.assertEqual(self.owner.window_used, 0)
        self.table.close()
        self.service.close()

    def test_compact_warm_superset_cannot_break_a_smaller_legal_cold_plan(self):
        ref = self.exact(packed=True)
        self.enable_leases([ref])
        self.tx.gather_batch([self.sparse_item(ref, [(4, 0), (8, 1), (32, 2)])])
        self.service._budget = 16
        self.tx.gather_batch([self.sparse_item(ref, [(8, 0)])])
        self.assertEqual(bytes(self.dst[:16]), self.payload[128:144])
        self.assertEqual(self.total("owner_native_calls"), 2)
        self.assertEqual(self.total("owner_materialized_bytes"), 64)
        self.table.close()
        self.service.close()

    def test_cross_step_exact_plan_count_is_bounded(self):
        ref = self.exact(packed=True)
        self.enable_leases([ref])
        for row in range(10):
            self.tx.gather_batch([self.sparse_item(ref, [(row, 0)])])
            self.assertEqual(bytes(self.dst[:16]), self.payload[row*16:row*16+16])
            self.assertLessEqual(self.service.lease_stats()["entries"], 4)
        self.assertEqual(self.owner.window_used, 64)
        self.table.discard(self.owner_scopes[0], [ref])
        self.assertEqual(self.owner.window_used, 0)
        self.service.close()
        self.table.close()

    def test_strict_indexed_owner_hits_use_the_verified_compact_mapping(self):
        ref = self.exact("strict", packed=True)
        self.enable_leases([ref])
        for row in (33, 40):
            self.tx.gather_batch([self.sparse_item(ref, [(row, 0)])])
            self.assertEqual(bytes(self.dst[:16]), self.payload[row*16:row*16+16])
        self.assertEqual(self.total("owner_verified_bytes"), 256)
        self.assertEqual(self.total("owner_lease_hits"), 1)
        self.assertEqual(self.owner.window_used, 256)
        self.service.close()
        self.assertEqual(self.owner.window_used, 0)
        self.table.close()

    def test_bad_reuse_receipt_is_not_counted_as_verified(self):
        self.enable_leases(self.refs)
        self.response_hook = lambda r: dict(r, reuse=dict(r["reuse"], owner_lease_full_hit_batches=1))
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(0, 0))
        self.assertNotIn("release", self.log)
        self.service.close()
        self.table.close()

    def test_failed_cq_keeps_warm_owner_bytes_and_permit_quarantined(self):
        self.enable_leases(self.refs)
        self.tx.gather(*self.item(0, 0, nrows=2))
        self.fail_cq = True
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(0, 0, nrows=2))
        self.assertEqual(self.service.trim_read_leases(), 16)
        self.assertEqual(self.service.lease_stats()["active_borrows"], 1)
        with self.assertRaises(TimeoutError):
            self.table.revoke(self.owner_scopes[0])
        with self.assertRaises(DrainError):
            self.service.close()
        self.assertEqual(self.owner.window_used, 16)

    def test_exact_union_and_fanout_use_one_packed_plan_without_page_budget(self):
        ref = self.exact(packed=True, window=48, budget=48, source_cache_bytes=1024)
        self.assertIsNone(self.service._cache)
        for _ in range(2):
            self.tx.gather_batch([self.sparse_item(ref, [(0, 0), (32, 1)]),
                                  self.sparse_item(ref, [(32, 2), (48, 3)])])
            self.assertEqual(bytes(self.dst[:64]), self.payload[:16]+self.payload[512:528]*2+self.payload[768:784])
            self.assertEqual(self.owner.window_used, 0)
        self.assertEqual(self.intervals, [(ref.key, 0, 16), (ref.key, 512, 16), (ref.key, 768, 16)] * 2)
        self.assertEqual(self.log.count("bind"), 2)
        self.assertEqual(self.log.count("unbind"), 2)
        for metric, value in dict(owner_raw_cold_bytes=96, owner_exact_bytes=96, owner_verified_bytes=0,
                                  owner_planned_bytes=96, owner_materialized_bytes=96, owner_copy_bytes=0,
                                  owner_unmeasured_integrity_groups=0, device_gather_calls=2,
                                  owner_sparse_contiguous_bytes=96, completed_bytes=128).items():
            self.assertEqual(self.total(metric), value, metric)
        self.service.close()

    def test_exact_fanout_checks_every_grant_before_single_bind(self):
        ref = self.exact(packed=True)
        table = OwnerMetadata()
        self.owner_scopes = (table.install("s", 1, self.owner, [ref], is_live=lambda _: True),)
        endpoint = DataSystemPoolEndpoint(self.limits, resolve_object=table, bind_registered_group=self.bind)
        self.service = OwnerGatherService(endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=32,
                                          max_src_sge=4, queue_depth=2, max_source_bytes=32)
        acquire = endpoint.acquire_verified_sources

        def expire_second(*args, **kwargs):
            sources, stats = acquire(*args, **kwargs)
            def expired():
                raise PermissionError("revoked after acquiring source")
            sources[1]._permit.check = expired
            return sources, stats

        with patch.object(endpoint, "acquire_verified_sources", expire_second), self.assertRaises(DrainError):
            self.tx.gather_batch([self.sparse_item(ref, [(0, 0)]), self.sparse_item(ref, [(8, 1)])])
        self.assertNotIn("bind", self.log)
        self.assertEqual(self.intervals, [(ref.key, 0, 16), (ref.key, 128, 16)])
        self.assertEqual(self.owner.window_used, 0)
        self.assertIn("revoke", self.log)
        table.close()
        self.service.close()

    def test_exact_fanout_cq_failure_retains_union_and_both_consumers(self):
        ref = self.exact(packed=True, budget=32)
        self.fail_cq = True
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.sparse_item(ref, [(0, 0)]), self.sparse_item(ref, [(8, 1)])])
        self.assertEqual(self.log.count("bind"), 1)
        self.assertEqual(self.owner.window_used, 32)
        self.assertNotIn("unbind", self.log)
        self.assertNotIn("revoke", self.log)
        self.assertNotIn("visible", self.log)
        self.assertTrue(self.targets)

    def test_exact_many_segments_split_packed_sdk_but_preserve_owner_wr_plan(self):
        ref = self.exact(budget=514)
        batches = []

        class Result(list):
            native_calls = 1

            def compact_view(self, start, count):
                return b"".join(bytes(buf.immutable_data()) for buf in self[start:start + count])

        class Client(NativeKVFixture):
            packed_intervals = True

            def supports_read_intervals(self):
                return True

            def supports_exact_packed_intervals(self):
                return True

            def set_packed_intervals(self, enabled):
                self.packed_intervals = enabled

            def read_intervals(self, requests):
                batches.append(len(requests))
                return Result(Buffer(self.objects[k][o:o+n]) for k, o, n in requests)

        reader = Client()
        reader.objects = self.kv.objects
        self.owner = self.sdk.HiSparseStore(reader, 514, namespace="owner", profile=True)
        layout = RowLayout.linear(1024, 1)
        dst = torch.full((264,), 255, dtype=torch.uint8)
        self.tx.gather(ref, dst, layout, layout, [(i*2, i) for i in range(257)])
        self.assertEqual(bytes(dst[:257]), self.payload[:514:2])
        self.assertTrue((dst[257:] == 255).all())
        self.assertEqual(batches, [256, 1])
        self.assertEqual(self.total("owner_exact_bytes"), 257)
        self.assertEqual(self.total("owner_native_calls"), 2)
        self.assertEqual(self.total("owner_sparse_pack_bytes"), 257)
        self.assertEqual(self.total("owner_sparse_split_plans"), 1)
        self.assertEqual(self.total("owner_sparse_split_bytes"), 257)
        self.assertEqual(self.total("owner_sparse_contiguous_bytes"), 0)
        self.assertEqual(self.owner.window_used, 0)

    def test_exact_version_requires_policy_and_sample_rate_before_claim(self):
        self.exact("sample")
        contract = self.service._contract
        for key, val in (("version", 1), ("integrity", ["sample", 1]), ("integrity", ["sample", 10000.]),
                         ("read_policy", ["auto"]), ("integrity", ["standard"])):
            with self.subTest(key=key, val=val), self.assertRaisesRegex(ValueError, "incompatible owner"):
                self.service.gather_device_batch(dict(contract, **{key:val}))
        self.assertFalse(self.log)

    def test_exact_rounds_charge_scratch_before_any_read_or_bind(self):
        ref = self.exact(budget=63)
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(0, 0), (32, 1)]))
        self.assertFalse(self.intervals)
        self.assertFalse(self.groups)
        self.assertEqual(self.owner.window_used, 0)
        self.assertIn("revoke", self.log)
        self.service.close()

    def test_exact_sampled_object_checked_whole_without_admission(self):
        ref = self.exact("sample", source_cache_bytes=1024)
        self.tx.gather(*self.sparse_item(ref, [(5, 0)]))
        self.assertEqual(self.total("owner_raw_cold_bytes"), 16)
        self.assertEqual(self.total("owner_planned_bytes"), 1024)
        self.assertEqual(self.total("owner_sampled_pages"), 1)
        self.assertEqual(self.total("owner_verified_bytes"), 1024)
        self.assertEqual(self.total("owner_exact_bytes"), 0)
        self.assertFalse(self.intervals)
        self.assertEqual(bytes(self.dst[:16]), self.payload[80:96])
        self.service.close()

    def test_strict_whole_object_verified_before_slice_and_fanout(self):
        ref = self.exact("strict")
        released = []

        def verified_slices(requests):
            (first, spans), (second, other) = requests
            self.assertEqual((first, spans), (second, other))
            with self.owner.acquire_read(first) as whole:
                packed = b"".join(whole.view[start:start + size] for start, size in spans)
            leases = [SimpleNamespace(view=memoryview(packed), ranges=spans,
                                      release=lambda: released.append(True)) for _ in requests]
            return leases, dict(materialized_bytes=len(packed), verified_bytes=len(packed), exact_bytes=0,
                                native_calls=1, native_keys=1, native_ns=0, checksum_ns=0,
                                sparse_copy_bytes=len(packed))

        self.owner.acquire_sparse_reads = verified_slices
        self.tx.gather_batch([self.sparse_item(ref, [(1, 0)]), self.sparse_item(ref, [(1, 1)])])
        self.assertEqual(bytes(self.dst[:32]), self.payload[16:32] * 2)
        self.assertEqual(self.total("owner_raw_cold_bytes"), 16)
        self.assertEqual(self.total("owner_planned_bytes"), 256)
        self.assertEqual(self.total("owner_verified_bytes"), 256)
        self.assertEqual(self.total("owner_exact_bytes"), 0)
        self.assertEqual(self.total("owner_materialized_bytes"), 256)
        self.assertEqual(len(released), 2)
        self.assertEqual(self.owner.window_used, 0)

    def test_strict_mislabeled_exact_bytes_fail_before_binding(self):
        ref = self.exact("strict")
        acquire = self.owner.acquire_sparse_reads

        def mislabel(requests):
            leases, stats = acquire(requests)
            stats["exact_bytes"], stats["verified_bytes"] = stats["verified_bytes"], 0
            return leases, stats

        self.owner.acquire_sparse_reads = mislabel
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(1, 0)]))
        self.assertNotIn("bind", self.log)
        self.assertNotIn("visible", self.log)
        self.assertEqual(self.owner.window_used, 0)

    def test_exact_indexed_strict_aligns_only_verified_blocks(self):
        ref = self.exact("strict", budget=1024)
        self.tx.gather(*self.sparse_item(ref, [(1, 0), (35, 1)]))
        self.assertEqual(self.intervals, [(ref.key, 0, 256), (ref.key, 512, 256)])
        self.assertEqual(self.total("owner_raw_cold_bytes"), 32)
        self.assertEqual(self.total("owner_planned_bytes"), 512)
        self.assertEqual(self.total("owner_verified_bytes"), 512)
        self.assertEqual(self.total("owner_exact_bytes"), 0)
        self.assertEqual(bytes(self.dst[:32]), self.payload[16:32] + self.payload[560:576])

    def test_exact_missing_intervals_cannot_silently_read_whole_page(self):
        ref = self.exact()
        self.kv.supports_read_intervals = lambda: False
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(1, 0)]))
        self.assertNotIn("bind", self.log)
        self.assertFalse(self.owner.profile_snapshot().get("materializations"))

    def test_exact_legacy_no_table_never_downgrades(self):
        self.exact()
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(0, 0))
        self.assertNotIn("bind", self.log)
        self.assertFalse(self.owner.profile_snapshot().get("materializations"))

    def test_exact_mismatched_service_refuses_before_claim(self):
        old = self.service
        ref = self.exact()
        self.service = old
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(4, 0)]))
        self.assertEqual(self.log, ["export", "rpc"])
        self.assertFalse(self.intervals)

    def test_exact_mismatched_owner_sdk_refuses_before_source_access(self):
        ref = self.exact()
        self.owner = self.sdk.HiSparseStore(self.kv, 2048, namespace="owner", integrity_mode="strict")
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(8, 0)]))
        self.assertNotIn("bind", self.log)
        self.assertFalse(self.intervals)

    def test_exact_nonconforming_receipt_prevents_consumption(self):
        ref = self.exact()
        self.response_hook = lambda receipt: dict(receipt, integrity=["sample", 10000])
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(4, 0)]))
        self.assertNotIn("visible", self.log)
        self.assertTrue(self.targets)

    def test_exact_detects_invalid_byte_accounting(self):
        ref = self.exact()
        def bad(receipt):
            receipt["accounting"]["owner_raw_cold_bytes"] += 1
            return receipt
        self.response_hook = bad
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(4, 0)]))
        self.assertNotIn("visible", self.log)

    def test_explicit_provider_policy_and_integrity_without_environment(self):
        provider = MultiRailProvider(self.transport, tuple(self.limits), stripe_threshold_bytes=8,
                                     max_wr_bytes=4, max_src_sge=4, queue_depth=2,
                                     device_gather_limit=4, read_policy=ReadPolicy("exact"),
                                     integrity_mode="sample", integrity_sample_bps=82)
        self.assertEqual(provider.device_read_policy, ReadPolicy("exact").signature())
        self.assertEqual(provider._batch_client._contract["integrity"], ["sample", 82])

    def test_legacy_receipt_cannot_claim_new_integrity_semantics(self):
        self.response_hook = lambda receipt: dict(receipt, integrity=["standard"])
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(0, 0))
        self.assertNotIn("visible", self.log)

    def test_legacy_receipt_without_optional_accounting(self):
        def legacy(receipt):
            del receipt["accounting"], receipt["integrity"]
            return receipt
        self.response_hook = legacy
        self.tx.gather(*self.item(0, 0))
        self.assertEqual(self.total("owner_unmeasured_integrity_groups"), 1)
        self.assertEqual(self.dst[:4].tolist(), [0, 1, 2, 3])

    def test_exact_ambiguous_completion_retains_only_compact_source(self):
        ref = self.exact(budget=16)
        self.fail_cq = True
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(1, 0)]))
        self.assertEqual(self.owner.window_used, 16)
        self.assertNotIn("visible", self.log)
        self.assertTrue(self.targets)

    def test_compact_owner_rebases_per_rail_without_repacking_sges(self):
        with patch.dict(os.environ, HISPARSE_READ_POLICY="2"):
            ref = self.enable_sparse(None)
        self.tx.gather(*self.sparse_item(ref, [(48, 0), (2, 1), (49, 2)]))
        self.assertEqual(self.intervals, [(ref.key, 0, 256), (ref.key, 768, 256)])
        self.assertEqual(bytes(self.dst[:48]), self.payload[768:784] + self.payload[32:48] + self.payload[784:800])
        self.assertTrue((self.dst[48:] == 255).all())
        posts = sorted(self.groups[0].posted, key=lambda p: p[3])
        self.assertEqual([p[2] for p in posts], [((256, 16), (32, 8)), ((40, 8), (272, 16))])
        for metric, value in dict(posted_wrs=2, posted_sges=4, completed_bytes=48, owner_sparse_policy_pages=1,
                                  owner_sparse_auto_pages=1, owner_sparse_capable_pages=1, owner_sparse_pages=1,
                                  owner_sparse_ranges=2, owner_sparse_bytes=512, owner_sparse_saved_bytes=512,
                                  owner_sparse_pack_bytes=512, owner_native_keys=2, owner_materialized_bytes=512,
                                  owner_sparse_fallback_pages=0).items():
            self.assertEqual(self.total(metric), value, metric)
        self.assertFalse(self.owner.window_used)
        self.assertFalse(self.consumer.profile_snapshot().get("materializations"))

    def test_auto_mixes_old_and_dense_full_pages_with_single_interval(self):
        ref = self.enable_sparse()
        self.tx.gather_batch([self.sparse_item(ref, [(35, 0)]), self.sparse_item(ref, [(0, 1), (16, 2), (32, 3)]),
                              self.item(0, 16)])
        self.assertEqual(self.intervals, [(ref.key, 512, 256)])
        self.assertEqual(bytes(self.dst[:64]), b"".join(self.payload[i:i + 16] for i in (560, 0, 256, 512)))
        self.assertEqual(self.dst[64:68].tolist(), [0, 1, 2, 3])
        self.assertEqual(self.total("owner_sparse_auto_pages"), 3)
        self.assertEqual(self.total("owner_sparse_capable_pages"), 2)
        self.assertEqual(self.total("owner_sparse_fallback_pages"), 1)
        self.assertEqual(self.total("owner_sparse_saved_bytes"), 768)
        self.assertEqual(self.total("owner_sparse_pack_bytes"), 0)

    def test_auto_hot_promotion_never_caches_a_fragment_as_a_page(self):
        ref = self.enable_sparse(source_cache_bytes=1024)
        for row in (57, 1, 40):
            self.tx.gather(*self.sparse_item(ref, [(row, 0)]))
            self.assertEqual(bytes(self.dst[:16]), self.payload[row * 16:row * 16 + 16])
        self.assertEqual(self.total("owner_sparse_pages"), 1)
        self.assertEqual(self.total("owner_copy_bytes"), 1024)
        self.assertEqual(self.total("owner_cached_pages"), 1)
        self.assertEqual(self.total("owner_materialized_bytes"), 1280)
        self.service.close()

    def test_shared_owner_reads_each_chunk_once_and_preserves_write_targets(self):
        with patch.dict(os.environ, HISPARSE_SHARE_RANGES="1", HISPARSE_READ_POLICY="1"):
            ref = self.enable_sparse(None)
        self.kv.packed_intervals = True
        read = self.kv.read_intervals

        class Result(list):
            def compact_view(self, start, count):
                return b"".join(bytes(buf.immutable_data()) for buf in self[start:start+count])

        self.kv.read_intervals = lambda requests: Result(read(requests))
        self.tx.gather_batch([self.sparse_item(ref, [(0, 0), (32, 1)]), self.sparse_item(ref, [(32, 2), (48, 3)])])
        self.assertEqual(self.intervals, [(ref.key, 0, 256), (ref.key, 512, 512)])
        self.assertEqual(self.total("owner_sparse_contiguous_bytes"), 768)
        self.assertEqual(bytes(self.dst[:64]), self.payload[:16]+self.payload[512:528]*2+self.payload[768:784])
        self.assertEqual(self.owner.window_used, 0)

    def test_packed_owner_fits_without_second_window_and_proves_compact_bytes(self):
        ref = self.enable_sparse("sparse", budget=1024)
        self.kv.packed_intervals = True
        read = self.kv.read_intervals

        class Result(list):
            def compact_view(self, start, count):
                return b"".join(bytes(buf.immutable_data()) for buf in self[start:start+count])

        self.kv.read_intervals = lambda requests: Result(read(requests))
        self.tx.gather(*self.sparse_item(ref, [(0, 0), (32, 1), (48, 2)]))
        self.assertEqual(self.intervals, [(ref.key, 0, 256), (ref.key, 512, 512)])
        self.assertEqual(self.total("owner_sparse_contiguous_bytes"), 768)
        self.assertEqual(self.total("owner_sparse_pack_bytes"), 0)
        self.assertEqual(self.total("owner_sparse_fallback_pages"), 0)
        self.assertEqual(bytes(self.dst[:48]), self.payload[:16] + self.payload[512:528] + self.payload[768:784])
        self.assertEqual(self.owner.window_used, 0)

    def test_sparse_capability_and_temporary_budget_fall_back_before_binding(self):
        ref = self.enable_sparse("sparse", budget=1024)
        self.tx.gather(*self.sparse_item(ref, [(0, 0), (32, 1), (48, 2)]))
        self.kv.supports_read_intervals = lambda: False
        self.tx.gather(*self.sparse_item(ref, [(17, 0)]))
        self.assertFalse(self.intervals)
        self.assertEqual(self.total("owner_sparse_fallback_pages"), 2)
        self.assertEqual(self.total("owner_materialized_bytes"), 2048)
        self.assertEqual(bytes(self.dst[:16]), self.payload[272:288])

    def test_corrupt_selected_block_aborts_whole_batch_before_first_bind(self):
        ref = self.enable_sparse()
        self.kv.objects[ref.key] = self.payload[:-1] + bytes([self.payload[-1] ^ 1])
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0), self.sparse_item(ref, [(49, 1)])])
        self.assertEqual(self.intervals, [(ref.key, 768, 256)])
        self.assertFalse(self.groups)
        self.assertFalse(self.owner.window_used)
        self.assertTrue((self.dst == 255).all())

    def test_ambiguous_cq_retains_compact_source_and_destination(self):
        ref = self.enable_sparse()
        self.fail_cq = True
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(53, 0)]))
        self.assertEqual(self.owner.window_used, 256)
        self.assertTrue(self.targets)
        self.assertNotIn("release", self.log)

    def test_wrong_compact_offsets_fail_before_binding_any_page(self):
        ref = self.enable_sparse()
        acquire = self.owner.acquire_sparse_reads

        def misplaced(items):
            leases, stats = acquire(items)
            leases[-1].ranges = ((0, len(leases[-1].view)),)
            return leases, stats

        with patch.object(self.owner, "acquire_sparse_reads", misplaced), self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0), self.sparse_item(ref, [(57, 1)])])
        self.assertFalse(self.groups)
        self.assertFalse(self.owner.window_used)
        self.assertNotIn("visible", self.log)
        self.assertTrue((self.dst == 255).all())

    def test_inconsistent_compact_receipt_quarantines_destination(self):
        ref = self.enable_sparse()

        def inflate(receipt):
            receipt["reads"]["owner_sparse_saved_bytes"] += 1
            return receipt

        self.response_hook = inflate
        with self.assertRaises(DrainError):
            self.tx.gather(*self.sparse_item(ref, [(52, 0)]))
        self.assertTrue(self.targets)
        self.assertNotIn("visible", self.log)
        self.assertNotIn("release", self.log)

    def test_one_call_one_registration_multi_object_reordered_completions(self):
        self.tx.gather_batch([self.item(i, 3*i, nrows=2) for i in range(4)], request_id="request")
        self.assertEqual(self.log, ["export", "rpc", "claim"] + ["bind", "unbind"] * 4 +
                         ["revoke", "visible", "release"])
        self.assertEqual(self.dst.tolist()[:48], sum([list(range(i*16, i*16+8)) + [255]*4 for i in range(4)], []))
        self.assertEqual(self.owner.profile_snapshot()["read_native_calls"], 1)
        self.assertEqual(self.total("owner_resolve_calls"), 4)
        self.assertEqual(self.total("owner_local_metadata_hits"), 0)
        self.assertEqual(sum(c.get("owner_materialized_bytes", 0) for c in self.provider.stats().values()), 64)
        self.assertEqual(self.consumer.profile_snapshot().get("materializations", 0), 0)
        self.assertEqual(self.tx.stats()["read_owner_batch_pages"], 4)
        self.assertEqual(self.tx.stats()["read_rh2d_selected_bytes"], 32)
        stats = self.provider.stats()
        self.assertEqual(sum(c["completed_bytes"] for c in stats.values()), 32)
        self.assertEqual(sum(c.get("device_gather_calls", 0) for c in stats.values()), 1)
        self.assertEqual(self.owner.window_used, 0)
        self.assertFalse(self.targets)

    def test_budget_alias_and_empty_split(self):
        self.provider.device_gather_limit = 2
        tx = PageTransfer(self.consumer, profile=True)
        tx.gather_batch([self.item(0, 0), self.item(1, 1), self.item(2, 2), self.item(3, 2),
                         self.item(1, 3, dest=self.dst.view(-1)), self.item(1, 3, nrows=0)])
        self.assertEqual(self.log.count("rpc"), 4)
        self.assertEqual(self.dst[8:12].tolist(), [48, 49, 50, 51])
        self.assertEqual(tx.stats()["read_rh2d_pages"], 5)

    def test_one_page_and_missing_capability(self):
        with patch.object(self.owner, "acquire_reads_with_stats", None):
            self.tx.gather(*self.item(1, 1))
        self.assertEqual(self.log.count("rpc"), 1)
        self.assertEqual(sum(r.get("owner_unmeasured_groups", 0) for r in self.provider.stats().values()), 1)
        self.transport.gather_device_batch = None
        with self.assertRaises(NotImplementedError):
            self.make_provider()
        with patch.dict(os.environ, HISPARSE_DIRECT_DEPTH="2", HISPARSE_DIRECT_CONCURRENT="1"):
            with self.assertRaises(ValueError):
                PageTransfer(self.consumer)

    def test_growing_decode_with_sparse_owner_and_async_seal(self):
        with patch.dict(os.environ, HISPARSE_READ_POLICY="2"):
            self.kv.supports_read_intervals = lambda: True
            self.kv.read_intervals = lambda batch: [
                Buffer(self.kv.objects[k][start:start+n]) for k, start, n in batch]
            self.service = OwnerGatherService(self.endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=4,
                                              max_src_sge=4, queue_depth=2, max_source_bytes=2048)
            self.provider = self.make_provider()
            self.consumer = self.sdk.HiSparseStore(self.kv, 2048, namespace="owner", profile=True,
                                                   rh2d_mode="required", device_read_provider=self.provider,
                                                   sparse_chunk_bytes=16)
            stats = self._growing_case()
        self.assertGreater(self.total("owner_sparse_pages"), 0)
        self.assertGreater(self.total("owner_sparse_saved_bytes"), 0)
        self.assertEqual(self.total("owner_policy_mismatches"), 0)
        self.assertFalse(stats["sdk"].get("materializations"))
        self.assertGreater(stats["cache_phases"]["later"]["owner_sparse_pages"], 0)

    def test_growing_decode_batches_selected_rows_and_seals_private_tails(self):
        self._growing_case()

    def test_required_grouped_seals_preserve_same_step_attention(self):
        with patch.dict(os.environ, HISPARSE_SEAL_BATCH_PAGES="2", HISPARSE_TAIL_ARENA="1",
                        HISPARSE_SEAL_NX_WORKERS="2", HISPARSE_PRIVATE_DATA_RECEIPT="1"):
            data = self._growing_case()
        self.assertEqual(data["transfer"]["seal_batch_groups"], 4)
        self.assertEqual(data["decode_write_intent_verify_calls"], 4)

    def _growing_case(self):
        from .growing_replay import GrowingHistory
        from .replay_kv import KVShape
        from .replay_workload import ReplaySpec, run_replay

        spec = ReplaySpec(requests=2, steps=10, layers=2, context_rows=16, topk=4,
                          hot_rows=4, pattern="controlled", miss_count=3)
        readers = {}

        def authorize(key):
            for state in history.requests.values():
                for ref in state.pages.values():
                    if getattr(ref, "key", None) == key:
                        name = state.scope.store._source_scope
                        if name not in readers:
                            readers[name] = self.sdk.HiSparseStore(self.kv, 2048, namespace=name)
                        return readers[name], ref
            raise PermissionError("outside active requests")

        def export(tensor, stream):
            return memoryview(tensor.view(torch.uint8).numpy()).cast("B"), stream

        self.endpoint._resolve = authorize
        self.kv.get_object_locations = lambda keys: [(len(self.kv.objects[k]), ["B"]) for k in keys]
        with (patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="2048", HISPARSE_DIRECT_ASYNC_SEAL="1",
                         HISPARSE_ASYNC_SEAL_DEPTH="4", HISPARSE_SEAL_BORROW="1"),
              patch("onload_tests.replay_kv._validate_direct_destination"),
              patch("hisparse_onload.bridge._rh2d_destination", export)):
            history = GrowingHistory(KVShape(4, 1, 4), context_rows=16, decode_steps=10, layers=2,
                                     hot_rows=4, owner_id="B", consumer_id="A", store=self.consumer, verify=True,
                                     warmup_steps=2)
            try:
                run_replay(spec, history, max_active=2, batch_size=2)
            finally:
                history.close()
        stats = history.stats()
        tx = stats["transfer"]
        self.assertEqual(stats["verified_attention_outputs"], 40)
        self.assertEqual(stats["verified_decode_rows"], 40)
        self.assertEqual(tx["seal_confirmed"], 8)
        self.assertEqual(tx["read_owner_batches"], self.log.count("rpc"))
        self.assertLess(tx["read_owner_batches"], tx["read_rh2d_pages"])
        self.assertEqual(tx["read_owner_batch_pages"], tx["read_rh2d_pages"])
        self.assertFalse(self.targets)
        self.assertFalse(any(reader.window_used for reader in readers.values()))
        self.assertEqual(self.consumer.window_used, 0)
        return stats

    def test_bounded_owner_cache_rechecks_identity_without_another_native_get(self):
        self.service = OwnerGatherService(self.endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=4,
                                          max_src_sge=4, queue_depth=2, max_source_bytes=2048,
                                          source_cache_bytes=16, admission_hits=2)
        for _ in range(3):
            self.tx.gather(*self.item(0, 0))
        self.assertEqual(self.owner.profile_snapshot()["read_native_calls"], 2)
        stats = self.provider.stats()
        self.assertEqual(sum(r.get("owner_copy_bytes", 0) for r in stats.values()), 16)
        self.assertEqual(sum(r.get("owner_cached_bytes", 0) for r in stats.values()), 16)
        self.assertEqual(sum(r.get("owner_materialized_bytes", 0) for r in stats.values()), 32)
        self.assertEqual(sum(r.get("owner_native_calls", 0) for r in stats.values()), 2)
        self.assertFalse(any(r.get("owner_unmeasured_groups") for r in stats.values()))
        self.assertEqual(self.owner.window_used, 0)
        self.objects[self.refs[0].key] = self.refs[1]
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(0, 1))
        self.assertEqual(self.log.count("bind"), 3)

    def test_owner_cache_eviction_and_close(self):
        self.service = OwnerGatherService(self.endpoint, tuple(self.limits), claim=self.claim, max_wr_bytes=4,
                                          max_src_sge=4, queue_depth=2, max_source_bytes=2048,
                                          source_cache_bytes=16, admission_hits=1)
        for i in (0, 1, 0):
            self.tx.gather(*self.item(i, i))
        self.assertEqual(self.owner.profile_snapshot()["read_native_calls"], 3)
        self.service.close()
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(0, 2))

    def test_owner_lost_reply_keeps_private_guard_and_destination(self):
        scope = self.consumer.private_request()
        ref = scope.store.put("private", bytes(range(16)))
        self.endpoint._resolve = lambda key: (scope.store, ref)
        self.response_hook = lambda _: (_ for _ in ()).throw(TimeoutError())
        with self.assertRaises(DrainError):
            self.tx.for_store(scope.store).gather(ref, *self.item(0, 0)[1:])
        self.assertTrue(self.targets)
        with self.assertRaises(BufferError):
            scope.close()

    def test_cross_scope_and_unverified_source_never_post(self):
        scope = self.consumer.private_request()
        try:
            with self.assertRaises(ValueError):
                self.tx.for_store(scope.store).gather_batch([self.item(0, 1)])
        finally:
            scope.close()
        self.assertFalse(self.log)
        self.objects[self.refs[1].key] = self.refs[2]
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(0, 0), self.item(1, 1)])
        self.assertNotIn("bind", self.log)
        self.assertEqual(self.owner.window_used, 0)

    def test_bad_receipt_blocks_reuse(self):
        self.response_hook = lambda r: dict(r, call="0"*32)
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(1, 1))
        with self.assertRaises(DrainError):
            self.tx.gather(*self.item(1, 1))
        self.assertEqual(self.log.count("rpc"), 1)
        self.assertTrue(self.targets)
        self.assertNotIn("visible", self.log)

    def test_single_rail_failure_quarantines_batch(self):
        self.fail_cq = True
        with self.assertRaises(DrainError):
            self.tx.gather_batch([self.item(1, 1, nrows=2), self.item(3, 3)])
        self.assertEqual(self.log.count("bind"), 1)
        self.assertTrue(self.targets)
        self.assertNotIn("visible", self.log)
        self.assertNotIn("release", self.log)
        self.assertGreater(self.owner.window_used, 0)

    def test_sparse_spans_with_overlap_or_foreign_ranges_rejected_before_claim(self):
        ref = self.refs[0]
        for spans in ([[0, 1, 2], [1, 2, 2]], [[15, 0, 2]], [[1, 31, 2]], [[1, 1, True]]):
            request = dict(version=1, call="0"*32, grant="invalid", destination_bytes=32,
                           entries=[(ref.key, ref.size, ref.digest, spans, ["first"])])
            with self.assertRaises(ValueError):
                self.service.gather_device_batch(request)
        self.assertFalse(self.log)
