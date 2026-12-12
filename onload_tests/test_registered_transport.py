import unittest
from types import SimpleNamespace

import numpy as np

from hisparse_onload.multirail import MultiRailProvider, RailLimits
from hisparse_onload.registered_transport import DataSystemPoolEndpoint, RegisteredRailTransport
from hisparse_onload.testing import NativeKVFixture, fixture_store
from onload_tests.test_multirail import MemoryTransport, MemoryWrites


class TestRegisteredTransport(unittest.TestCase):
    def setUp(self):
        self.kv = NativeKVFixture()
        self.owner = fixture_store(128, client=self.kv)
        self.ref = self.owner.put("page", bytes(range(64)))
        self.cap = RailLimits(32, 4, 2, True)
        self.calls = []
        self.buf = bytearray([255] * 64)

        def resolve(key):
            if key != self.ref.key:
                raise PermissionError("outside the issued object scope")
            return self.owner, self.ref

        def export(dst, *, stream, rails):
            self.assertIs(dst, self.buf)
            self.assertEqual(stream, "stream")
            return SimpleNamespace(
                descriptor="granted-allocation", release=lambda: self.calls.append("revoke A"),
                wait_visible=lambda **kw: self.calls.append("visible on A"),
            )

        def bind(source, descriptor, *, rails):
            self.assertEqual(descriptor, "granted-allocation")
            self.assertTrue(source.readonly)
            transport = MemoryTransport()
            transport.data = source
            writes = MemoryWrites(transport, self.buf, rails)
            writes.release = lambda: self.calls.append("release B")
            return writes

        self.endpoint = DataSystemPoolEndpoint({"a": self.cap, "b": self.cap}, resolve_object=resolve,
                                               bind_registered_group=bind)
        self.transport = RegisteredRailTransport(self.endpoint, export)
        self.provider = MultiRailProvider(self.transport, ("a", "b"), stripe_threshold_bytes=8,
                                          max_wr_bytes=32, max_src_sge=4, queue_depth=2)

    def test_write_two_rails_from_pinned_owner_and_fence_consumer(self):
        lease = self.provider.acquire_verified_device_read(self.ref.key, self.ref.size, self.ref.digest)
        self.assertEqual(self.owner.window_used, self.ref.size)
        spans = np.array([[13, 4, 2], [34, 6, 2], [0, 12, 4]], dtype=np.int64)
        lease.prepare_plan(self.buf, spans, stream="stream")
        done = lease.submit_gather(self.buf, spans, stream="stream")
        with self.assertRaises(BufferError):
            lease.release()
        self.assertEqual(done.wait_visible(), 8)
        lease.release()
        self.assertEqual([*self.buf[4:8], *self.buf[12:16]], [13, 14, 34, 35, 0, 1, 2, 3])
        self.assertEqual(self.buf.count(255), 56)
        self.assertEqual(self.calls, ["visible on A", "release B", "revoke A"])
        self.assertEqual(self.owner.window_used, 0)

    def test_owner_guards_scope_read_integrity_and_failure_before_post(self):
        with self.assertRaises(PermissionError):
            self.transport.acquire_verified_source("other", self.ref.size, self.ref.digest)
        with self.assertRaises(ValueError):
            self.transport.acquire_verified_source(self.ref.key, 5, self.ref.digest)
        source = self.transport.acquire_verified_source(self.ref.key, self.ref.size, self.ref.digest)
        with self.assertRaises(PermissionError):
            source.prepare_group(self.buf, stream="stream", rails=("unknown",))
        source.release()
        self.assertEqual(self.calls, ["revoke A"])
        self.kv.objects[self.ref.key] = bytes(64)
        with self.assertRaises(ValueError):
            self.transport.acquire_verified_source(self.ref.key, self.ref.size, self.ref.digest)
        self.assertEqual(self.owner.window_used, 0)

    def test_owner_keeps_page_until_every_posted_write_drains(self):
        source = self.endpoint.acquire_verified_source(self.ref.key, self.ref.size, self.ref.digest)
        group = source.bind("granted-allocation", rails=("a", "b"))
        group.post("a", 7, ((1, 2),), 2)
        with self.assertRaises(BufferError):
            group.release()
        with self.assertRaises(BufferError):
            source.release()
        self.assertEqual(group.wait_completions(timeout_s=1)[0].wr_id, 7)
        with self.assertRaises(BufferError):
            group.release()
        group.wait_visible(timeout_s=1)
        group.release()
        source.release()
        self.assertEqual(self.owner.window_used, 0)
