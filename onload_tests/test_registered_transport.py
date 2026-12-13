import unittest
from contextlib import ExitStack
from unittest.mock import Mock, patch
from types import SimpleNamespace

import numpy as np

from hisparse_onload.multirail import MultiRailProvider, PostRejected, RailLimits
from hisparse_onload.ops import DrainedWriteError, DrainError
from hisparse_onload.registered_transport import DataSystemPoolEndpoint, RegisteredRailTransport, _PoolGroup, _RegisteredGroup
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

    def test_control_calls_keep_every_cqe_and_consumer_fence(self):
        for size in (3, 16):
            for enabled in (False, True):
                with self.subTest(size=size, enabled=enabled), ExitStack() as stack:
                    counts = {}
                    for method in ("post", "post_batch", "wait_completions", "finish_completions", "wait_visible"):
                        original = getattr(_PoolGroup, method)
                        counts[method] = stack.enter_context(patch.object(_PoolGroup, method, autospec=True,
                                                                         side_effect=original))
                    provider = MultiRailProvider(self.transport, ("a", "b"), stripe_threshold_bytes=8,
                                                 max_wr_bytes=4, max_src_sge=4, queue_depth=2,
                                                 profile=True, batch_control=enabled)
                    spans = np.array([[1, 2, size]])
                    lease = provider.acquire_verified_device_read(self.ref.key, self.ref.size, self.ref.digest)
                    done = lease.submit_gather(self.buf, spans, stream="stream")
                    self.assertEqual(done.wait_visible(), size)
                    lease.release()
                    wrs = 1 if size == 3 else 4
                    self.assertEqual(sum(c["completed_wrs"] for c in provider.stats().values() if c), wrs)
                    self.assertEqual(sum(c.call_count for c in counts.values()), 2 if enabled else wrs + 2)
                    self.assertEqual(self.buf[2:2+size], bytes(range(1, 1+size)))
                    self.assertEqual(self.calls[-3:], ["visible on A", "release B", "revoke A"])

    def test_old_remote_proxy_does_not_advertise_synthesized_methods(self):
        class OldProxy:
            def __getattr__(self, name):
                raise AssertionError(f"probed an unadvertised RPC: {name}")
        group = _RegisteredGroup(OldProxy(), None)
        self.assertIsNone(group.post_batch)
        self.assertIsNone(group.wait_final_completions)

    def test_group_requires_separate_owner_and_export_revoke_acks(self):
        for owner_ack, export_ack in ((False, None), (None, -1)):
            with self.subTest(owner_ack=owner_ack), patch("hisparse_onload.registered_transport._quarantined", []) as retained:
                remote, target = Mock(), Mock()
                remote.release.return_value, target.release.return_value = owner_ack, export_ack
                group = _RegisteredGroup(remote, target, self.buf, "stream")
                for _ in range(2):
                    with self.assertRaises(DrainError):
                        group.release()
                remote.release.assert_called_once_with()
                self.assertEqual(target.release.call_count, int(owner_ack is None))
                self.assertIs(retained[0], group)
                self.assertEqual(group._allocation, (self.buf, "stream"))
                with self.assertRaises(PostRejected):
                    group.post("a", 1, ((0, 1),), 0)
                remote.post.assert_not_called()

    def test_remote_cleanup_failure_holds_target_even_before_any_wr(self):
        source = self.transport.acquire_verified_source(self.ref.key, self.ref.size, self.ref.digest)
        remote = SimpleNamespace(release=Mock(return_value=False))
        with (patch.object(source._source, "bind", return_value=remote),
              patch("hisparse_onload.registered_transport._RegisteredGroup", side_effect=TypeError),
              patch("hisparse_onload.registered_transport._quarantined", []) as retained):
            with self.assertRaises(DrainError):
                source.prepare_group(self.buf, stream="stream", rails=("a",))
            self.assertEqual(len(retained), 1)
            self.assertIn(self.buf, retained[0])
            with self.assertRaises(BufferError):
                source.release()
        self.assertEqual(self.calls, [])
        self.assertEqual(self.owner.window_used, self.ref.size)
        remote.release.assert_called_once_with()

    def test_cleanup_after_local_validation_failure_retains_unconfirmed_target(self):
        source = self.transport.acquire_verified_source(self.ref.key, self.ref.size, self.ref.digest)
        target = SimpleNamespace(descriptor=None, release=Mock(return_value=False))
        with (patch.object(source, "_export", return_value=target),
              patch("hisparse_onload.registered_transport._quarantined", []) as retained):
            with self.assertRaisesRegex(RuntimeError, "release was not confirmed"):
                source.prepare_group(self.buf, stream="stream", rails=("a",))
            self.assertEqual(retained, [(target, self.buf, "stream")])
        source.release()
        self.assertEqual(self.owner.window_used, 0)

    def test_owner_backend_revoke_refusal_keeps_source_pin(self):
        source = self.endpoint.acquire_verified_source(self.ref.key, self.ref.size, self.ref.digest)
        group = source.bind("granted-allocation", rails=("a",))
        with patch.object(group._backend, "release", return_value=-1) as revoke:
            with self.assertRaises(DrainError):
                group.release()
            with self.assertRaises(BufferError):
                group.release()
            revoke.assert_called_once_with()
        with self.assertRaises(BufferError):
            source.release()
        self.assertEqual(self.owner.window_used, self.ref.size)

    def test_each_source_release_waits_for_its_own_ack(self):
        for layer in ("sdk", "rpc"):
            with self.subTest(layer=layer):
                source = self.transport.acquire_verified_source(self.ref.key, self.ref.size, self.ref.digest)
                resource = source._source._read if layer == "sdk" else source._source
                with patch.object(resource, "release", return_value=False) as release:
                    with self.assertRaises(DrainError):
                        source.release()
                    with self.assertRaises(BufferError):
                        source.release()
                    release.assert_called_once_with()

    def test_batch_refusal_drains_the_accepted_prefix(self):
        spans = np.array([[1, 2, 12]])
        post = MemoryWrites.post
        def reject_right(group, rail, *args):
            if rail == "b":
                raise PostRejected("rail b refused")
            return post(group, rail, *args)

        with patch.object(MemoryWrites, "post", reject_right):
            lease = self.provider.acquire_verified_device_read(self.ref.key, self.ref.size, self.ref.digest)
            done = lease.submit_gather(self.buf, spans, stream="stream")
            with self.assertRaisesRegex(DrainedWriteError, "rail b refused"):
                done.wait_visible()
            lease.release()
        self.assertEqual(self.buf[2:8], bytes(range(1, 7)))
        self.assertEqual(self.buf[8:14], bytes([255])*6)
        self.assertEqual(self.owner.window_used, 0)
        self.assertEqual(self.calls, ["visible on A", "release B", "revoke A"])

    def test_lost_batch_reply_holds_registration_and_source(self):
        def lost(backend, writes):
            backend.post(*writes[0])
            raise TimeoutError("test lost response")
        lease = self.provider.acquire_verified_device_read(self.ref.key, self.ref.size, self.ref.digest)
        with patch.object(_PoolGroup, "post_batch", lost), self.assertRaises(DrainError):
            lease.submit_gather(self.buf, np.array([[1, 2, 16]]), stream="stream")
        with self.assertRaises(BufferError):
            lease.release()
        self.assertEqual(self.owner.window_used, self.ref.size)
        self.assertEqual(self.calls, [])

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

    def test_lost_bind_response_keeps_target_and_pin(self):
        for error in (TimeoutError, ValueError):
            with self.subTest(error=error):
                source = self.transport.acquire_verified_source(self.ref.key, self.ref.size, self.ref.digest)
                bind = source._source.bind

                def lose_response(*args, **kwargs):
                    bind(*args, **kwargs)
                    raise error("lost or undecodable owner bind response")

                with patch.object(source._source, "bind", lose_response), self.assertRaises(DrainError):
                    source.prepare_group(self.buf, stream="stream", rails=("a",))
                with self.assertRaises(BufferError):
                    source.release()
                with self.assertRaises(DrainError):
                    source.prepare_group(self.buf, stream="stream", rails=("a",))
                self.assertEqual(self.calls, [])
                self.assertEqual(self.owner.window_used, self.ref.size)
