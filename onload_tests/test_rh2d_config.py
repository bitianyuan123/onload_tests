import io
import json
import sys
import tempfile
import unittest
from contextlib import ExitStack, nullcontext, redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import torch
from torch._subclasses.fake_tensor import FakeTensor, FakeTensorMode

from hisparse_onload.bridge import PageTransfer, _rh2d_destination, open_store
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.testing import NativeKVFixture, load_test_sdk
from onload_tests import two_host
from onload_tests.test_rh2d import OwnerProvider


class EndpointKV(NativeKVFixture):
    def __init__(self, **options):
        super().__init__()
        self.options = options
        self.initialized = False

    def init(self):
        self.initialized = True


class TestRH2DConfig(unittest.TestCase):
    def setUp(self):
        self.kv = Mock(side_effect=EndpointKV)
        self.config = dict(
            local=dict(host="reader.test", port=1001),
            owner=dict(host="owner.test", port=1002),
            client_options=dict(tenant_id="test-tenant"),
            window_bytes=128,
            namespace="config-test",
        )
        stack = ExitStack()
        self.addCleanup(stack.close)
        modules = {
            "yr.datasystem.hisparse": load_test_sdk(),
            "yr.datasystem.kv_client": SimpleNamespace(KVClient=self.kv),
        }
        for name, module in modules.items():
            if name in sys.modules:
                stack.callback(sys.modules.__setitem__, name, sys.modules[name])
            else:
                stack.callback(sys.modules.pop, name, None)
            sys.modules[name] = module
        self.entries = stack.enter_context(patch("hisparse_onload.providers.entry_points"))

    def test_provider_binds_per_initialized_session(self):
        def bind(*, reader, owner):
            self.assertTrue(reader.initialized and owner.initialized)
            self.assertEqual(reader.options["host"], "reader.test")
            self.assertEqual(owner.options["host"], "owner.test")
            self.assertEqual(reader.options["tenant_id"], owner.options["tenant_id"])
            return OwnerProvider(owner)

        entry = Mock()
        factory = Mock(side_effect=bind)
        entry.load.return_value = factory
        self.entries.return_value = [entry]
        for mode in ("auto", "required"):
            with self.subTest(mode=mode):
                store = open_store(dict(self.config, rh2d_mode=mode, rh2d_provider="device-read"))
                self.assertEqual(PageTransfer(store).rh2d_mode, mode)
                private = store.private_request()
                self.assertEqual(PageTransfer(private.store).rh2d_mode, mode)
                ref = private.put("decode-page", b"abcd")
                lease = private.store.acquire_device_read(ref)
                self.assertEqual(factory.call_args.kwargs["owner"].objects[ref.key], b"abcd")
                self.assertNotIn(ref.key, factory.call_args.kwargs["reader"].objects)
                lease.release()
                private.close()
                self.entries.assert_called_with(group="hisparse_onload.device_reads", name="device-read")
        first, second = factory.call_args_list
        for role in ("reader", "owner"):
            self.assertIsNot(first.kwargs[role], second.kwargs[role])

    def test_staged_and_unnamed_auto_do_not_load_an_entry_point(self):
        staged = open_store(dict(self.config, rh2d_provider="inactive"))
        self.assertEqual(PageTransfer(staged).rh2d_mode, "staged")
        with self.assertRaises(NotImplementedError):
            staged.acquire_device_read(staged.put("p", b"staged"))

        native_read = Mock()
        with patch.object(EndpointKV, "acquire_verified_device_read", native_read, create=True):
            auto = open_store(dict(self.config, rh2d_mode="auto"))
            ref = auto.put("p", b"auto")
            self.assertIs(auto.acquire_device_read(ref), native_read.return_value)
            native_read.assert_called_once_with(ref.key, ref.size, ref.digest)
        self.entries.assert_not_called()

    def test_explicit_missing_provider_and_invalid_mode_fail(self):
        with self.assertRaisesRegex(ValueError, "rh2d_mode"):
            open_store(dict(self.config, rh2d_mode="sometimes"))
        self.kv.assert_not_called()
        self.entries.return_value = []
        with self.assertRaisesRegex(RuntimeError, "found 0"):
            open_store(dict(self.config, rh2d_mode="auto", rh2d_provider="missing"))

    def test_staged_registered_cache_binds_only_data_plane_and_uses_owner(self):
        from onload_tests.test_dualreg_cache import OwnerWrite
        from hisparse_onload import RowLayout

        cfg = dict(self.config, rh2d_provider="multirail", rh2d_multirail={"rails": ["one"]},
                   host_cache=dict(capacity_bytes=16, admission_hits=1, fill_path="dualreg"))
        def mock_provider(settings, reader, owner, *, profile):
            self.assertIsNot(reader, owner)
            return OwnerWrite(owner)
        with (patch("hisparse_onload.bridge.open_multirail_provider", side_effect=mock_provider) as provider,
              patch("hisparse_onload.bridge.HostPageCache", side_effect=lambda **kw: HostPageCache(pin_memory=False, **kw))):
            open_store(cfg, host_only=True)
            provider.assert_not_called()
            transfer = PageTransfer(open_store(cfg))
            ref = transfer.store.put("p", b"abcd")
            layout = RowLayout.linear(2, 2)
            dst = bytearray(4)
            transfer.gather(ref, dst, layout, layout, [(1, 0)])
            transfer.host_cache.close()
            self.assertEqual(dst, b"cd\0\0")
            self.assertEqual(transfer.host_cache.stats()["registered_fill_pages"], 1)
            provider.assert_called_once()
        with self.assertRaisesRegex(ValueError, "requires staged"):
            open_store(dict(cfg, rh2d_mode="required"))

    def test_metadata_session_shares_config_without_opening_device_backend(self):
        config = dict(self.config, rh2d_mode="required", rh2d_provider="missing-provider")
        self.entries.return_value = []
        metadata = open_store(config, host_only=True, require_prefix_candidate=True)
        self.assertEqual(metadata.rh2d_mode, "staged")
        self.assertEqual(metadata.resolve(["cold"]), [None])
        self.entries.assert_not_called()
        with self.assertRaisesRegex(ValueError, "rh2d_mode"):
            open_store(dict(config, rh2d_mode="unknown"), host_only=True)
        with self.assertRaisesRegex(RuntimeError, "found 0"):
            open_store(config)

    def test_required_native_session_checks_reader_at_open(self):
        config = dict(self.config, rh2d_mode="required")
        with self.assertRaisesRegex(RuntimeError, "verified device reads"):
            open_store(config)
        with patch.object(EndpointKV, "acquire_verified_device_read", Mock(), create=True):
            self.assertEqual(open_store(config).rh2d_mode, "required")

    def test_explicit_route_cannot_change_when_binding_a_private_or_claimed_store(self):
        for mode, other in (("required", "staged"), ("required", "auto"), ("staged", "required")):
            transfer = PageTransfer(SimpleNamespace(rh2d_mode=mode))
            with self.subTest(mode=mode, other=other), self.assertRaisesRegex(ValueError, "cannot bind"):
                transfer.for_store(SimpleNamespace(rh2d_mode=other))
            self.assertEqual(transfer.for_store(SimpleNamespace()).rh2d_mode, mode)

    def test_two_host_explicit_modes_use_one_config(self):
        config = dict(self.config, rh2d_mode="auto", rh2d_provider="missing-provider")
        # The CPU loopback shares the owner's backing; require both roles to initialize normally.
        client = EndpointKV()
        self.kv.side_effect = lambda **options: client
        self.entries.return_value = []
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "config.json")
            path.write_text(json.dumps(config))
            base = ["--backend", "datasystem", "--config", str(path), "--run-id", "mode-proof",
                    "--rows", "4", "--pages", "2", "--width", "1", "--topk", "2",
                    "--iterations", "3", "--warmup", "1", "--bench-workload", "attention"]
            out = io.StringIO()
            with redirect_stdout(out):
                two_host.main([*base, "--device", "cpu", "--mode", "staged"])
            report = json.loads(out.getvalue())
            stats = report["bench"]["transfer_profile_measured"]
            self.assertEqual(report["rh2d_mode"], "staged")
            self.assertEqual(report["check"]["attention"], "passed")
            self.assertEqual((stats["read_host_pages"], stats["read_selected_bytes"]), (6, 48))
            self.assertGreater(report["bench"]["sdk_profile_measured"]["materializations"], 0)
            for phase in ("prepare", "purge"):
                with self.subTest(phase=phase), redirect_stdout(io.StringIO()) as admin:
                    two_host.main([*base, "--phase", phase, "--device", "cpu", "--mode", "required"])
                result = json.loads(admin.getvalue())
                self.assertEqual((result["requested_mode"], result["rh2d_mode"]), ("required", "staged"))
                self.assertFalse(result["require_rh2d"])
            self.entries.assert_not_called()
            gpu = [*base, "--phase", "bench", "--device", "cuda", "--owner-id", "B", "--consumer-id", "A"]
            with (patch.object(torch.cuda, "is_available", return_value=True),
                  patch.object(torch.cuda, "reset_peak_memory_stats"),
                  patch.object(torch, "set_float32_matmul_precision"),
                  self.assertRaisesRegex(RuntimeError, "found 0")):
                two_host.main([*gpu, "--mode", "required"])
            self.assertEqual(json.loads(path.read_text()), config)
            with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                two_host.main([*gpu, "--mode", "staged", "--require-rh2d"])

    def test_legacy_sdk_auto_uses_existing_constructor(self):
        class LegacyStore:
            def __init__(self, reader, window_bytes, *, owner_client, namespace, durable, profile):
                pass

        with patch.dict(sys.modules, {"yr.datasystem.hisparse": SimpleNamespace(HiSparseStore=LegacyStore)}):
            with self.assertRaisesRegex(RuntimeError, "lacks RH2D"):
                open_store(dict(self.config, rh2d_mode="required"))
            with self.assertRaisesRegex(RuntimeError, "lacks RH2D"):
                open_store(dict(self.config, rh2d_mode="auto", rh2d_provider="explicit"))
            self.kv.assert_not_called()
            store = open_store(dict(self.config, rh2d_mode="auto"))
            self.assertEqual(PageTransfer(store).rh2d_mode, "staged")
        self.entries.assert_not_called()


class TestRH2DDestination(unittest.TestCase):
    def test_cuda_subview_boundaries_and_stream_validation(self):
        device = torch.device("cuda:0")
        stream = SimpleNamespace(device=device)
        base = torch.empty(48, dtype=torch.float16, device="meta")
        view, strided = base[7:12], base[3:16:2]
        with FakeTensorMode() as mode:
            tensor = FakeTensor(mode, view, device)
            with (patch.object(torch.cuda, "current_stream", return_value=stream) as current,
                  patch.object(torch.cuda, "stream", return_value=nullcontext()),
                  patch.object(torch.cuda, "is_current_stream_capturing", return_value=False) as capturing):
                result, selected_stream = _rh2d_destination(tensor, None)
                self.assertIs(selected_stream, stream)
                current.assert_called_once_with(device)
                self.assertEqual(result.device, device)
                self.assertEqual(result.dtype, torch.uint8)
                self.assertEqual((result.numel(), result.storage_offset()), (10, 14))
                self.assertIs(result.untyped_storage(), tensor.untyped_storage())
                with self.assertRaisesRegex(NotImplementedError, "contiguous"):
                    _rh2d_destination(FakeTensor(mode, strided, device), stream)
                with self.assertRaisesRegex(ValueError, "different device"):
                    _rh2d_destination(tensor, SimpleNamespace(device=torch.device("cuda:1")))
                capturing.return_value = True
                with self.assertRaisesRegex(RuntimeError, "eager CUDA"):
                    _rh2d_destination(tensor, stream)
