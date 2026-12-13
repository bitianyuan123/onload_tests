import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np

from hisparse_onload.providers import (
    open_multirail_provider, open_registered_transport, registered_binding_entries,
)
from hisparse_onload.registered_transport import DataSystemPoolEndpoint
from hisparse_onload.testing import fixture_store
from onload_tests.test_multirail import MemoryTransport, MemoryWrites


class RegisteredProviderTest(unittest.TestCase):
    def setUp(self):
        self.reader, self.owner = object(), object()
        self.options = dict(owner_endpoint="site-owner", destination_exporter="site-allocator")
        self.settings = dict(transport="registered", rails=["left", "right"],
                             transport_options=self.options, stripe_threshold_bytes=8)
        self.owner_factory = Mock()
        self.exporter_factory = Mock()
        self.entries = {
            ("hisparse_onload.rail_transports", "registered"): open_registered_transport,
            ("hisparse_onload.owner_endpoints", "site-owner"): self.owner_factory,
            ("hisparse_onload.destination_exporters", "site-allocator"): self.exporter_factory,
        }

        def installed(*, group, name):
            factory = self.entries.get((group, name))
            return [] if factory is None else [SimpleNamespace(load=lambda: factory)]

        self.enter_patch = patch("hisparse_onload.providers.entry_points", side_effect=installed)
        self.enter_patch.start()
        self.addCleanup(self.enter_patch.stop)

    def open(self):
        return open_multirail_provider(self.settings, self.reader, self.owner, profile=True)

    def test_installed_pair_writes_scoped_rows_and_fences_consumer(self):
        store = fixture_store(128)
        ref = store.put("page", bytes(range(32)))
        transport = MemoryTransport()
        allocation = bytearray([255] * 24)
        dst = memoryview(allocation)[4:20]
        stream, descriptor = object(), object()
        events = []

        def resolve(key):
            if key != ref.key:
                raise PermissionError("object outside session")
            return store, ref

        def bind(source, target, *, rails):
            self.assertIs(target, descriptor)
            self.assertEqual(rails, ("left", "right"))
            transport.data = source
            return MemoryWrites(transport, dst, rails)

        endpoint = DataSystemPoolEndpoint({r: transport.capacity for r in self.settings["rails"]},
                                          resolve_object=resolve, bind_registered_group=bind)
        self.owner_factory.return_value = endpoint
        export = self.exporter_factory.return_value
        export.return_value = SimpleNamespace(descriptor=descriptor,
                                              wait_visible=lambda **kw: events.append("visible"),
                                              release=lambda: events.append("revoked"))
        provider = self.open()
        session = dict(reader=self.reader, owner=self.owner, rails=("left", "right"))
        self.owner_factory.assert_called_once_with(**session)
        self.exporter_factory.assert_called_once_with(**session, owner_endpoint=endpoint)
        with self.assertRaises(PermissionError):
            provider.acquire_verified_device_read("unavailable", ref.size, ref.digest)
        export.assert_not_called()

        lease = provider.acquire_verified_device_read(ref.key, ref.size, ref.digest)
        self.addCleanup(lease.release)
        done = lease.submit_gather(dst, np.array([[9, 1, 4], [1, 8, 4]]), stream=stream)
        self.assertEqual(done.wait_visible(), 8)
        lease.release()
        export.assert_called_once_with(dst, stream=stream, rails=("left", "right"))
        expected = bytearray([255] * 24)
        expected[5:9] = bytes(range(9, 13))
        expected[12:16] = bytes(range(1, 5))
        self.assertEqual(allocation, expected)
        self.assertEqual(events, ["visible", "revoked"])
        self.assertEqual(store.window_used, 0)

    def test_selectors_are_complete_and_exact(self):
        self.assertEqual(registered_binding_entries(self.options), tuple(self.entries)[1:])
        for options in (None, {}, {"owner_endpoint": "site-owner"},
                        dict(self.options, destination_exporter="  "), dict(self.options, address=0)):
            with self.subTest(options=options), self.assertRaises(ValueError):
                registered_binding_entries(options)
        for selector in ("owner_endpoint", "destination_exporter"):
            with self.subTest(selector=selector):
                options = dict(self.options, **{selector: "missing"})
                with self.assertRaisesRegex(RuntimeError, "missing"):
                    open_registered_transport(reader=self.reader, owner=self.owner,
                                              rails=("left",), transport_options=options)
        self.owner_factory.assert_not_called()
        self.exporter_factory.assert_not_called()

    def test_malformed_installed_binding_fails_during_startup(self):
        self.owner_factory.return_value = None
        with self.assertRaisesRegex(TypeError, "acquire_verified_source"):
            self.open()
        self.exporter_factory.assert_not_called()
        self.owner_factory.return_value = SimpleNamespace(limits=lambda rail: None, acquire_verified_source=Mock())
        self.exporter_factory.return_value = None
        with self.assertRaisesRegex(TypeError, "allocation exporter"):
            self.open()

    def test_exporter_startup_failure_closes_only_the_new_endpoint(self):
        for borrowed in (False, True):
            with self.subTest(borrowed=borrowed):
                endpoint = SimpleNamespace(limits=Mock(), acquire_verified_source=Mock(), close=Mock())
                if borrowed:
                    self.owner = endpoint
                self.owner_factory.return_value = endpoint
                self.exporter_factory.side_effect = PermissionError("peer refused")
                with self.assertRaisesRegex(PermissionError, "peer refused"):
                    self.open()
                if borrowed:
                    endpoint.close.assert_not_called()
                else:
                    endpoint.close.assert_called_once_with()

        endpoint = SimpleNamespace(limits=Mock(), acquire_verified_source=Mock(),
                                   close=Mock(side_effect=OSError("channel close failed")))
        self.owner_factory.return_value = endpoint
        with self.assertRaisesRegex(PermissionError, "peer refused") as ctx:
            self.open()
        self.assertIsInstance(ctx.exception.__cause__, OSError)

    def test_partial_export_is_revoked_before_binding_on_b(self):
        source, revoke = Mock(), Mock(return_value=None)
        source.release.return_value = None
        self.owner_factory.return_value = SimpleNamespace(limits=MemoryTransport().limits,
                                                          acquire_verified_source=lambda *args: source)
        self.exporter_factory.return_value = lambda *args, **kw: SimpleNamespace(descriptor=object(), release=revoke)
        lease = self.open().acquire_verified_device_read("page", 8, "digest")
        with self.assertRaisesRegex(TypeError, "wait_visible"):
            lease.prepare_plan(bytearray(8), np.array([[1, 2, 3]]))
        source.bind.assert_not_called()
        revoke.assert_called_once_with()
        lease.release()
        source.release.assert_called_once_with()

    def test_failed_export_release_retains_destination_and_stream(self):
        source, dst, stream = Mock(), bytearray(8), object()
        source.release.return_value = None
        self.owner_factory.return_value = SimpleNamespace(limits=MemoryTransport().limits,
                                                          acquire_verified_source=lambda *args: source)
        target = SimpleNamespace(descriptor=object(), release=Mock(side_effect=RuntimeError("revocation lost")))
        self.exporter_factory.return_value = lambda *args, **kw: target
        lease = self.open().acquire_verified_device_read("page", 8, "digest")
        with patch("hisparse_onload.registered_transport._quarantined", []) as retained:
            with self.assertRaisesRegex(RuntimeError, "release was not confirmed"):
                lease.prepare_plan(dst, np.array([[1, 2, 3]]), stream=stream)
            self.assertEqual(retained, [(target, dst, stream)])
        source.bind.assert_not_called()
        lease.release()

    def test_prior_transports_keep_their_factory_signature(self):
        registered = Mock(return_value=MemoryTransport())
        self.entries["hisparse_onload.rail_transports", "external"] = registered
        self.settings = dict(transport="external", rails=["left"])
        self.open()
        registered.assert_called_once_with(reader=self.reader, owner=self.owner, rails=("left",))
        self.settings["transport_options"] = {"site_key": "value"}
        self.open()
        registered.assert_called_with(reader=self.reader, owner=self.owner, rails=("left",),
                                      transport_options={"site_key": "value"})
        self.settings["transport_options"] = None
        with self.assertRaisesRegex(ValueError, "transport_options"):
            self.open()
