import sys
import unittest
from contextlib import ExitStack, nullcontext
from types import SimpleNamespace
from unittest.mock import Mock, patch

import torch
from torch._subclasses.fake_tensor import FakeTensor, FakeTensorMode

from hisparse_onload.bridge import PageTransfer, _rh2d_destination, open_store
from hisparse_onload.testing import NativeKVFixture, load_test_sdk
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
        stack.enter_context(patch.dict(sys.modules, {
            "yr.datasystem.hisparse": load_test_sdk(),
            "yr.datasystem.kv_client": SimpleNamespace(KVClient=self.kv),
        }))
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
