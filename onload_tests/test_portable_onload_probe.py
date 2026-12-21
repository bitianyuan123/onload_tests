import os
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest import TestCase, skipUnless
from unittest.mock import Mock, patch

from hisparse_onload import PageTransfer
from hisparse_onload.testing import NativeKVFixture
from . import portable_onload_probe as probe
from .mooncake_probe import _master
from .test_mooncake import MooncakeFixture

_MASTER = os.getenv("MOONCAKE_TEST_MASTER")
if _MASTER:
    import mooncake as _real_mooncake


class TestPortableProbe(MooncakeFixture):
    def setUp(self):
        super().setUp()
        self.enterContext(patch.dict(os.environ, HISPARSE_READ_POLICY="2"))
        self.enterContext(patch.object(probe, "_quarantine", []))
        self.args = dict(mode="staged", steps=6, warmup=2, seed=7, objects=2, page_rows=8, row_bytes=576,
                         ranges=2, cold_groups=2)

    def test_all_hot_owner_requires_full_coverage_and_no_cold_read(self):
        tx = dict(read_owner_batches=3, read_owner_batch_pages=6)
        rail = dict(device_gather_objects=6, device_gather_calls=3, owner_lease_batches=3,
                    owner_lease_full_hit_batches=3, owner_lease_hits=6, owner_lease_hit_bytes=576,
                    owner_cached_pages=6, owner_local_metadata_hits=6,
                    owner_cached_bytes=65536, owner_logical_bytes=65536)
        self.assertTrue(probe.owner_all_hot(tx, {"rail_0": rail}, 6))
        for change in (dict(owner_lease_full_hit_batches=2), dict(owner_policy_mismatches=1)):
            self.assertFalse(probe.owner_all_hot(tx, {"rail_0": dict(rail, **change)}, 6))
        for change in (dict(owner_native_keys=1), dict(owner_local_metadata_hits=5),
                       dict(owner_lease_hit_bytes=0)):
            with self.assertRaises(ValueError):
                probe.owner_all_hot(tx, {"rail_0": dict(rail, **change)}, 6)

    def test_shared_readers_keep_logical_bytes_and_reduce_physical_bytes(self):
        opts = dict(self.args, page_rows=16, fanout=2)
        runs = []
        for enabled in ("0", "1"):
            with patch.dict(os.environ, HISPARSE_SHARE_RANGES=enabled, HISPARSE_READ_POLICY="1"):
                runs.append(probe.run(self.config, **opts))
        a, b = runs
        self.assertEqual(a["output_sha256"], b["output_sha256"])
        self.assertEqual(a["selected_bytes"], b["selected_bytes"])
        self.assertEqual(a["evidence"]["sdk"]["materialized_bytes"], a["selected_bytes"])
        self.assertEqual(b["evidence"]["sdk"]["materialized_bytes"], b["selected_bytes"] * 3 // 4)
        self.assertGreater(b["evidence"]["sdk"]["read_joined_refs"], 0)

    def test_diagnostic_step_ledger_keeps_warmup_out(self):
        rows = []
        report = probe.run(self.config, **self.args, step_records=rows)
        self.assertEqual([r["step"] for r in rows], list(range(self.args["steps"])))
        self.assertEqual(rows[0]["wall_ns"], report["steps"]["first"]["wall_ns"])
        self.assertEqual(report["steps"]["after_first"]["wall_ns"]["n"], len(rows) - 1)
        for section, key in (("sdk", "read_native_calls"), ("transfer", "read_selected_bytes")):
            self.assertEqual(sum(r["evidence"][section].get(key, 0) for r in rows), report["evidence"][section][key])

    def test_exact_fanout_counts_physical_source_only_once(self):
        with patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="0", HISPARSE_READ_POLICY="3",
                        HISPARSE_INTEGRITY_MODE="1"):
            result = probe.run(self.config, **dict(self.args, page_rows=17, fanout=2))
        self.assertEqual(result["unique_source_bytes"] * 4, result["selected_bytes"] * 3)
        self.assertEqual(result["source_amplification"], 1)
        self.assertEqual(result["planned_source_bytes"], result["unique_source_bytes"])
        self.assertEqual(result["measured_source_bytes"], result["unique_source_bytes"])
        self.assertGreater(result["publication"]["write_confirm_bytes"], 0)

    def test_exact_all_hot_fanout_requires_complete_cache_evidence(self):
        from .staged_c4_probe import _PackedKV
        kv = _PackedKV()
        kv.init = Mock()
        modules = {"yr.datasystem.hisparse": self.sdk,
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: kv)}
        config = dict(namespace="test", local=dict(host="local", port=1), window_bytes=65536)
        opts = dict(self.args, pattern="hot", fanout=2)
        with patch.dict(sys.modules, modules), patch.dict(os.environ, HISPARSE_PACKED_INTERVALS="1",
                HISPARSE_STAGED_CACHE_BYTES="65536", HISPARSE_SPARSE_CHUNK_BYTES="0",
                HISPARSE_READ_POLICY="3", HISPARSE_INTEGRITY_MODE="1"):
            result = probe.run(config, **opts)
            self.assertEqual(result["cold_group_bytes"], 0)
            self.assertEqual(result["planned_source_bytes"], 0)
            self.assertEqual(result["measured_source_bytes"], 0)
            self.assertEqual(result["evidence"]["transfer"]["read_staged_cache_entries"], 2)
            self.assertEqual(result["evidence"]["transfer"]["read_staged_cache_capacity_bytes"], 65536)
            self.assertFalse(kv.objects)
            original = probe._counters

            def incomplete(tx):
                counters = original(tx)
                counters["transfer"].pop("read_staged_cache_hit_bytes", None)
                return counters

            with patch.object(probe, "_counters", incomplete), self.assertRaisesRegex(RuntimeError, "accounting"):
                probe.run(config, **opts)

    def test_backends_use_identical_trace_and_separate_admissions(self):
        original = self.config.copy()
        mc = probe.run(self.config, **self.args)
        self.assertFalse(self.native.objects)
        self.assertEqual(self.config, original)
        self.assertEqual(mc["evidence"]["sdk"]["mooncake_range_bytes"], 6 * 2 * 2 * 576)
        self.assertEqual(mc["steps"]["cold"]["call_ns"]["n"], 3)
        self.assertEqual(mc["steps"]["hot"]["wall_ns"]["n"], 3)
        self.assertTrue(mc["all_hit_unchanged"])
        self.assertFalse(mc["physical_transport_verified"])
        kv = NativeKVFixture()
        kv.init = Mock()
        modules = {"yr.datasystem.hisparse": self.sdk,
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kw: kv)}
        cfg = dict(namespace="test", local=dict(host="local", port=1), window_bytes=65536)
        with patch.dict(sys.modules, modules):
            ds = probe.run(cfg, writer_config=cfg, **self.args)
        self.assertEqual(ds["output_sha256"], mc["output_sha256"])
        self.assertEqual(ds["capabilities"]["backend"], "datasystem")
        self.assertNotEqual(ds["namespace"], mc["namespace"])
        self.assertFalse(kv.objects)
        self.assertEqual(ds["admission"]["sdk"]["resolve_manifest_get_keys"], 6)
        self.assertEqual(ds["evidence"]["sdk"].get("resolve_manifest_get_keys", 0), 0)

    def test_guards_fail_without_reclaiming_data(self):
        original = PageTransfer.gather_batch
        def corrupt(tx, items, **kw):
            original(tx, items, **kw)
            items[0][1][0] = 0
        with patch.object(PageTransfer, "gather_batch", corrupt), self.assertRaisesRegex(AssertionError, "guard"):
            probe.run(self.config, **self.args)
        self.assertTrue(self.native.objects)
        self.assertFalse(self.native.removed)
        self.assertFalse(self.native.closed)
        self.assertTrue(probe._quarantine)

    def test_transfer_failure_keeps_quarantined_buffers_and_namespace(self):
        with patch.object(PageTransfer, "gather_batch", side_effect=TimeoutError), self.assertRaises(TimeoutError):
            probe.run(self.config, **self.args)
        self.assertTrue(probe._quarantine)
        self.assertFalse(self.native.removed)
        self.assertFalse(self.native.closed)

    def test_mismatched_backend_and_unsafe_routes_rejected_before_open(self):
        with patch.object(probe, "open_store") as open_store:
            for overlay in (dict(mode="auto"), dict(mode="required"), dict(mode="required", device="cuda",
                            config=dict(self.config, host_cache={})), dict(ranges=5),
                            dict(writer_config=dict(self.config, backend="datasystem")),
                            dict(writer_config=dict(self.config, namespace="other"))):
                with self.assertRaises(ValueError):
                    probe.run(**dict(dict(self.args, config=self.config), **overlay))
            open_store.assert_not_called()

    def test_warmup_does_not_contribute_bytes_or_change_trace(self):
        first = probe.run(self.config, **self.args)
        second = probe.run(self.config, **dict(self.args, warmup=0))
        self.assertEqual(first["selected_bytes"], second["selected_bytes"])
        self.assertEqual(first["output_sha256"], second["output_sha256"])
        self.assertEqual(first["evidence"]["transfer"]["read_pages"], 12)

    @skipUnless(_MASTER, "set MOONCAKE_TEST_MASTER for two real CPU clients")
    def test_real_mooncake_reader_and_writer(self):
        self.enterContext(patch.dict(sys.modules, mooncake=_real_mooncake))
        self.enterContext(patch.dict(os.environ, MC_STORE_MEMCPY="0"))
        address = self.enterContext(_master(Path(_MASTER)))
        base = dict(local_hostname="127.0.0.1", metadata_server="P2PHANDSHAKE", protocol="tcp",
                    rdma_devices="", local_buffer_size=4 << 20, master_server_addr=address)
        writer = dict(self.config, mooncake=dict(base, global_segment_size=16 << 20))
        reader = dict(self.config, mooncake=dict(base, global_segment_size=0), mooncake_options=dict(ranges="required"))
        result = probe.run(reader, writer_config=writer, **self.args)
        self.assertEqual(result["cleanup"], "purged")
        sdk = result["evidence"]["sdk"]
        self.assertEqual(sdk["mooncake_range_bytes"], result["selected_bytes"])
        self.assertEqual(sdk["read_native_keys"], sdk["mooncake_range_keys"])
        self.assertEqual(sdk["mooncake_range_fragments"], 2 * sdk["read_native_keys"])


class TestHolderTarget(TestCase):
    def test_holder_view_requires_exact_size_and_current_gpu(self):
        from contextlib import ExitStack, nullcontext

        class Tensor:
            is_cuda = True
            device = SimpleNamespace(index=1)
            shape = (100,)
            dtype = layout = 0
            is_contiguous = lambda self: True
            is_neg = lambda self: False

        dst = Tensor()
        cuda = SimpleNamespace(current_device=lambda: 1, current_stream=Mock(), is_available=lambda: True)
        torch = SimpleNamespace(Tensor=Tensor, cuda=cuda, strided=0, uint8=0)
        site = SimpleNamespace(target=Mock(return_value=nullcontext(dst)))
        with patch.dict(sys.modules, torch=torch, site_holder=site), ExitStack() as lease:
            args = dict(factory="site_holder:target", lease=lease)
            self.assertIs(probe._destination("cuda", 100, **args)[0], dst)
            site.target.assert_called_once_with(nbytes=100)
            with self.assertRaises(ValueError):
                probe._destination("cuda", 99, **args)
            dst.device = SimpleNamespace(index=0)
            with self.assertRaises(ValueError):
                probe._destination("cuda", 100, **args)
            with self.assertRaises(ValueError):
                probe._destination("cpu", 100, **args)
