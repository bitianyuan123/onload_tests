from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from hisparse_onload import PageTransfer, ReadPolicy, StoreRequest, negotiate, open_store, page_store
from hisparse_onload.testing import NativeKVFixture


class PluginTest(unittest.TestCase):
    def setUp(self):
        self.client = NativeKVFixture()
        self.config = dict(backend="plugin", store_plugin="example", window_bytes=128, namespace="job")
        self.requests = []

    def factory(self, req):
        self.requests.append(req)
        store = page_store.HiSparseStore(self.client, req.window_bytes, namespace=req.namespace)
        store.close = Mock()
        return store

    def test_external_factory_uses_public_protocol_and_same_configuration(self):
        with patch("hisparse_onload.store_plugins._installed_factory", return_value=self.factory) as load:
            store = open_store(dict(self.config, rh2d_mode="required"), host_only=True, require_prefix_candidate=True)
        load.assert_called_once_with("hisparse_onload.stores.v1", "example")
        req, = self.requests
        self.assertIsInstance(req, StoreRequest)
        self.assertTrue(req.require_prefix_candidate and req.host_only)
        self.assertEqual(req.route, "staged")
        ref = store.put("row", b"abcd")
        with store.acquire_read(ref) as held:
            self.assertEqual(bytes(held.view), b"abcd")
        self.assertEqual(store.window_used, 0)

    def test_public_interval_negotiation_requires_no_private_client(self):
        store = SimpleNamespace(window_bytes=128, resolve_snapshot=Mock(), supports_read_intervals=lambda: True,
                                acquire_sparse_reads=Mock(), sparse_read_granularity=Mock(), packed_intervals=True)
        tx = PageTransfer(store, read_policy=ReadPolicy("sparse"))
        self.assertEqual(negotiate(tx, "cpu", require_packed=True).intervals, "packed")
        store.sparse_read_granularity = None
        with self.assertRaises(NotImplementedError):
            negotiate(tx, "cpu", require_packed=True)

    def test_configuration_cannot_silently_drop_requirements(self):
        for setting in ({"durable": True}, {"rh2d_mode": "required"}):
            with patch("hisparse_onload.store_plugins._installed_factory", return_value=self.factory):
                with self.assertRaisesRegex(ValueError, "did not honor"):
                    open_store(dict(self.config, **setting))
        with patch("hisparse_onload.store_plugins._installed_factory") as load:
            for setting in ({"window_bytes": True}, {"store_options": []}, {"rh2d_mode": "auto"},
                            {"host_cache": {}}, {"profile": 1}):
                with self.assertRaises(ValueError):
                    open_store(dict(self.config, **setting))
            load.assert_not_called()
        broken = SimpleNamespace(close=Mock())
        with patch("hisparse_onload.store_plugins._installed_factory", return_value=lambda _: broken):
            with self.assertRaisesRegex(TypeError, "resolve_snapshot"):
                open_store(self.config)
        broken.close.assert_called_once()

    def test_no_datasystem_dependency_for_default_mooncake(self):
        from hisparse_onload import mooncake
        with patch.dict("os.environ", HISPARSE_PROTOCOL_FILE=""), patch.dict("sys.modules", {"yr": None}):
            self.assertIs(mooncake._protocol(), page_store)


class PortableProtocolTest(unittest.TestCase):
    def test_b089_has_only_one_known_difference(self):
        from .protocol_parity import verify, _MAINLINE, _B089
        self.assertEqual(len(verify(_MAINLINE, _MAINLINE, _B089)), 64)
        for files in ((_MAINLINE + b"change", _MAINLINE, _B089), (_MAINLINE, _MAINLINE, _B089 + b"change"),
                      (b"", b"", b"")):
            with self.assertRaises(ValueError):
                verify(*files)
