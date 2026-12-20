import ctypes
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np

from hisparse_onload.multirail import Completion, MultiRailProvider, PostRejected, RailLimits, _Gather, _interleave_chains
from hisparse_onload.owner_aggregation import VectorWrite
from hisparse_onload.ops import DrainError, DrainedWriteError
from hisparse_onload.registered_transport import BindRejected, RegisteredRailTransport
from hisparse_onload.urma_owner import (OwnerQueueStats, OwnerRegistration, OwnerWriteGroup, RegisteredWriteQueue,
                                      load_write_library, open_registered_pool_endpoint)


ROOT = Path(__file__).resolve().parents[1]
CAPSULE = b"hisparse_onload.urma_binding.v1"


class TestOwnerGroup(unittest.TestCase):
    def test_owner_rejects_invalid_tuning_and_missing_optional_symbols(self):
        settings = dict(resolve_object=None, register_slices=None, write_library=object())
        for option in (dict(post_chain=33), dict(cq_batch=65), dict(spin_polls=-1), dict(cq_batch=True)):
            with self.subTest(option=option), self.assertRaises(ValueError):
                open_registered_pool_endpoint({}, **settings, **option)
        for option in (dict(post_chain=2), dict(spin_polls=1), dict(cq_batch=32)):
            with self.subTest(option=option), self.assertRaises(NotImplementedError):
                open_registered_pool_endpoint({}, **settings, **option)
        with self.assertRaises(ValueError):
            MultiRailProvider(None, ["a"], stripe_threshold_bytes=1, max_wr_bytes=1, max_src_sge=1,
                              queue_depth=2, batch_control=False, grouped_post=True)

    def test_interleave_respects_256_sge_boundary_and_rail_order(self):
        batch = [(i, VectorWrite(i // 4, 0, (None,)*120, 120)) for i in range(8)]
        order = [i for i, _ in _interleave_chains(batch, 32)]
        self.assertEqual(order, [0, 1, 4, 5, 2, 3, 6, 7])

    def test_wait_wakes_for_second_queue_and_release_is_idempotent(self):
        a, b = Mock(), Mock()
        a.name, b.name = "a", "b"
        expected = Completion(5, "b", 2)
        a.poll.return_value = []
        b.poll.side_effect = [[], [expected]]
        wait, visible, release = Mock(), Mock(return_value=None), Mock(return_value=None)
        group = OwnerWriteGroup((a, b), wait_activity=wait, confirm_visible=visible, release=release)
        self.assertEqual(group.wait_completions(timeout_s=1), [expected])
        self.assertGreater(wait.call_args.kwargs["timeout_s"], 0)
        self.assertLessEqual(wait.call_args.kwargs["timeout_s"], 1)
        self.assertIsNone(group.wait_visible(timeout_s=0.5))
        visible.assert_called_once_with(timeout_s=0.5)
        group.release()
        group.release()
        release.assert_called_once_with()
        with self.assertRaises(PostRejected):
            group.post("b", 10, [(1, 1)], 0)

    def test_empty_poll_with_expired_deadline(self):
        queue = Mock()
        queue.poll.return_value = []
        wait = Mock()
        group = OwnerWriteGroup([queue], wait_activity=wait, confirm_visible=Mock(), release=Mock())
        with self.assertRaises(TimeoutError):
            group.wait_completions(timeout_s=0)
        wait.assert_not_called()

    def test_unregister_refusal_keeps_capsule_and_disables_queue(self):
        queue = SimpleNamespace(name="a", poll=Mock(), post=Mock())
        revoke = Mock(return_value=False)
        group = OwnerWriteGroup([queue], wait_activity=Mock(), confirm_visible=Mock(), release=revoke)
        for _ in range(2):
            with self.assertRaises(DrainError):
                group.release()
        revoke.assert_called_once_with()
        with self.assertRaises(PostRejected):
            group.post("a", 1, [(0, 1)], 0)
        with self.assertRaises(DrainError):
            group.wait_completions(timeout_s=1)
        queue.poll.assert_not_called()
        queue.post.assert_not_called()


class TestRegisteredWriteQueue(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        include = os.environ.get("HISPARSE_URMA_INCLUDE_DIR")
        compiler = shutil.which(os.environ.get("CC", "cc"))
        if include is None:
            include = next((path for path in (
                ROOT / "umdk/src/urma/lib/urma/core/include",
                Path("/usr/include/ub/umdk/urma"),
                Path("/usr/include/urma"),
                Path("/usr/include"),
            ) if (path / "urma_api.h").is_file()), None)
        if not compiler or include is None:
            raise unittest.SkipTest("set HISPARSE_URMA_INCLUDE_DIR to stock headers and install a C compiler")
        temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(temp.cleanup)
        output = Path(temp.name) / "test_registry.so"
        native = ROOT / "hisparse_onload/native"
        subprocess.run([compiler, "-std=gnu11", "-Wall", "-Wextra", "-Werror", "-fPIC", "-shared",
                        "-DHISPARSE_URMA_OWNER_FIXTURE", "-I", str(include), "-I", str(native),
                        str(native / "urma_writes.c"), str(ROOT / "onload_tests/test_urma_writes.c"),
                        "-o", str(output)], check=True)
        cls.lib = load_write_library(output)
        lib = cls.lib
        byte_ptr = ctypes.POINTER(ctypes.c_uint8)
        lib.test_queue_new.argtypes = [ctypes.c_uint32, byte_ptr, byte_ptr, ctypes.c_uint32]
        lib.test_queue_new.restype = ctypes.c_void_p
        lib.test_sibling_source.argtypes = [ctypes.c_void_p, byte_ptr, ctypes.c_uint32]
        lib.test_sibling_source.restype = ctypes.c_void_p
        lib.test_queue_free.argtypes = [ctypes.c_void_p]
        lib.test_queue_free.restype = None
        lib.test_reset.argtypes = []
        lib.test_reset.restype = None
        for func in (lib.test_lost_reply, lib.test_reject_at, lib.test_skip_polls, lib.test_zero_completion):
            func.argtypes = [ctypes.c_int]
            func.restype = None
        lib.test_post_calls.argtypes = []
        lib.test_post_calls.restype = ctypes.c_int

    def setUp(self):
        self.lib.test_reset()
        self.source = (ctypes.c_uint8 * 32)(*range(32))
        self.destination = (ctypes.c_uint8 * 32)(*([0xfa] * 32))

    def capsule(self, local_id):
        binding = self.lib.test_queue_new(local_id, self.source, self.destination, len(self.source))
        return self.wrap(binding)

    def wrap(self, binding):
        self.addCleanup(self.lib.test_queue_free, binding)
        new_capsule = ctypes.pythonapi.PyCapsule_New
        new_capsule.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p]
        new_capsule.restype = ctypes.py_object
        return new_capsule(binding, CAPSULE, None)

    def queue(self, rail, local_id):
        return RegisteredWriteQueue(self.lib, rail, self.capsule(local_id))

    def pinned_source(self, registration, **options):
        view = memoryview(self.source).cast("B")[1:-1].toreadonly()
        store = Mock()
        store.acquire_read.return_value.view = view
        store.acquire_read.return_value.release.return_value = None
        ref = SimpleNamespace(key="test-page", size=view.nbytes, digest="test-digest")
        register = Mock(return_value=registration)
        endpoint = open_registered_pool_endpoint(dict.fromkeys(("a", "b"), RailLimits(32, 4, 32, True)),
                                                 resolve_object=lambda key: (store, ref),
                                                 register_slices=register, write_library=self.lib, **options)
        pinned = endpoint.acquire_verified_source(ref.key, ref.size, ref.digest)
        return pinned, view, register, store.acquire_read.return_value.release

    def test_vector_chain_two_sources_one_list_and_bounds(self):
        other = (ctypes.c_uint8 * 32)(*range(100, 132))
        ptr = self.lib.test_queue_new(7, self.source, self.destination, 32)
        sibling = self.lib.test_sibling_source(ptr, other, 32)
        reg = OwnerRegistration({"a": (self.wrap(ptr), self.wrap(sibling))}, 30, Mock(),
                                Mock(return_value=None), Mock(return_value=None))
        endpoint = open_registered_pool_endpoint(
            {"a": RailLimits(32, 4, 32, True)}, resolve_object=None, register_slices=None, write_library=self.lib,
            register_vector=Mock(return_value=reg), post_chain=4)
        views = tuple(memoryview(buf).cast("B")[1:-1].toreadonly() for buf in (self.source, other))
        group = endpoint._bind_vector(views, "grant", rails=("a",))
        batch = [("a", 1, (((0, 0), 3), ((1, 2), 2)), 1), ("a", 2, (((1, 0), 1),), 20)]
        for invalid in (((1, 29), 2), ((2, 0), 2)):
            with self.assertRaises(PostRejected):
                group.post_chain([batch[0], ("a", 2, (invalid,), 10)])
        self.assertEqual(self.lib.test_post_calls(), 0)
        self.assertEqual(group.post_chain(batch), (2, None))
        self.assertEqual(self.lib.test_post_calls(), 1)
        self.assertEqual(group.wait_completions(timeout_s=1), [Completion(2, "a", 1), Completion(1, "a", 5)])
        group.wait_visible(timeout_s=1)
        expected = bytearray([0xfa] * 32)
        expected[2:7] = bytes([1, 2, 3, 103, 104])
        expected[21] = 101
        self.assertEqual(bytes(self.destination), expected)
        group.release()
        reg.release.assert_called_once()

    def test_routed_vector_independent_native_queues_and_suffix_rejection(self):
        for reject in (False, True):
            with self.subTest(reject=reject):
                self.lib.test_reset()
                ctypes.memset(self.destination, 0xfa, 32)
                other = (ctypes.c_uint8 * 32)(*range(100, 132))
                last = (ctypes.c_uint8 * 32)(*range(200, 232))
                views = [memoryview(buf).cast("B")[1:-1].toreadonly() for buf in (self.source, other, last)]
                ptr = self.lib.test_queue_new(7, self.source, self.destination, 32)
                sibling = self.lib.test_sibling_source(ptr, other, 32)
                second = self.lib.test_queue_new(7, last, self.destination, 32)
                reg = OwnerRegistration({"a": (self.wrap(ptr), self.wrap(sibling)), "b": (self.wrap(second),)},
                                        30, Mock(), Mock(return_value=None), Mock(return_value=None))
                route, stats = Mock(return_value=reg), OwnerQueueStats()
                pinned, *_ = self.pinned_source(reg, register_routed_vector=route, post_chain=2, cq_batch=4, stats=stats)
                payload = {"a": tuple(views[:2]), "b": (views[2],)}
                group = pinned.bind("grant", rails=("b", "a"), payload=payload)
                route.assert_called_once_with(payload, "grant", rails=("b", "a"))
                with self.assertRaises(PostRejected):
                    group._backend.post("b", 10, (((1, 0), 1),), 0)
                provider = MultiRailProvider(pinned._endpoint, ("a", "b"), stripe_threshold_bytes=1,
                                             max_wr_bytes=32, max_src_sge=4, queue_depth=4, grouped_post=True)
                writes = [VectorWrite(0, 2*i, (((0, i), 1), ((1, i), 1)), 2) for i in range(4)]
                writes += [VectorWrite(1, 8+i, (((0, i), 1),), 1) for i in range(4)]
                calls = []
                post = group._backend.post_chain

                def traced(batch):
                    calls.append(batch[0][0])
                    if reject and len(calls) == 2:
                        self.lib.test_reject_at(1)
                    return post(batch)

                group._backend.post_chain = traced
                done = _Gather(pinned, provider, group, writes, interleave_width=2)
                done.start()
                self.assertEqual(calls, ["a", "b"] if reject else ["a", "b", "a", "b"])
                self.assertEqual(self.lib.test_post_calls(), len(calls))
                if reject:
                    with self.assertRaises(DrainedWriteError):
                        done.wait_visible()
                else:
                    self.assertEqual(done.wait_visible(), 12)
                self.assertEqual(provider._credits, [4, 4])
                expected = bytearray([0xfa]*32)
                expected[1:5] = bytes([1, 101, 2, 102])
                expected[9] = 201
                if not reject:
                    expected[5:9] = bytes([3, 103, 4, 104])
                    expected[10:13] = bytes([202, 203, 204])
                self.assertEqual(bytes(self.destination), expected)
                group.release()
                pinned.release()
                reg.confirm_drained.assert_called_once()
                reg.release.assert_called_once()
                self.assertEqual(stats.snapshot()["vector_bindings"], 3)
                self.assertEqual(stats.snapshot()["routed_groups"], 1)

    def test_routed_vector_rejects_swapped_sources_extra_grants_and_shared_cq(self):
        other = (ctypes.c_uint8 * 32)(*range(100, 132))
        a = self.capsule(7)
        b = self.wrap(self.lib.test_queue_new(8, other, self.destination, 32))
        v, w = [memoryview(buf).cast("B")[1:-1].toreadonly() for buf in (self.source, other)]
        for bindings, payload in [({"a": (b,), "b": (a,)}, {"a": (v,), "b": (w,)}),
                                  ({"a": (a,), "b": (a,)}, {"a": (v,), "b": (v,)}),
                                  ({"a": (a,), "b": (b,)}, {"a": (v,), "b": (w[:29],)}),
                                  ({"a": (a,), "b": (b, b)}, {"a": (v,), "b": (w,)})]:
            reg = OwnerRegistration(bindings, 30, Mock(), Mock(return_value=None), Mock(return_value=None))
            pinned, *_ = self.pinned_source(reg, register_routed_vector=Mock(return_value=reg))
            with self.assertRaises(BindRejected):
                pinned.bind("grant", rails=("a", "b"), payload=payload)
            pinned.release()
            reg.release.assert_called_once()
        self.assertEqual(self.lib.test_post_calls(), 0)

    def test_vector_rejects_unrelated_capsules_before_post(self):
        reg = OwnerRegistration({"a": (self.capsule(1), self.capsule(2))}, 30, Mock(),
                                Mock(return_value=None), Mock(return_value=None))
        endpoint = open_registered_pool_endpoint(
            {"a": RailLimits(32, 4, 32, True)}, resolve_object=None, register_slices=None, write_library=self.lib,
            register_vector=Mock(return_value=reg), post_chain=4)
        with self.assertRaises(ValueError):
            endpoint._bind_vector((memoryview(bytes(30)),)*2, "grant", rails=("a",))
        self.assertEqual(self.lib.test_post_calls(), 0)
        reg.release.assert_called_once()

    def test_owner_chain_cq_capacity_and_bounded_spin(self):
        for chain, capacity, spins, calls, batches, waits in ((1, 16, 0, 24, 2, 1), (8, 32, 2, 3, 1, 0)):
            with self.subTest(chain=chain):
                self.lib.test_reset()
                self.lib.test_skip_polls(1)
                stats, wake = OwnerQueueStats(), Mock()
                registration = OwnerRegistration({"a": self.capsule(1)}, 30, wake,
                                                 Mock(return_value=None), Mock(return_value=None))
                pinned, *_ = self.pinned_source(registration, post_chain=chain, cq_batch=capacity,
                                                spin_polls=spins, stats=stats)
                group = pinned.bind(b"grant", rails=("a",))
                writes = [("a", i + 1, [(i, 1)], 23 - i) for i in range(24)]
                self.assertEqual(group.post_batch(writes), (24, None))
                self.assertEqual(self.lib.test_post_calls(), calls)
                all_events = []
                for index in range(batches):
                    events, drained = group.finish_completions(timeout_s=1)
                    all_events.extend(events)
                    self.assertEqual(drained, index == batches - 1)
                self.assertEqual(all_events, [Completion(i, "a", 1) for i in range(24, 0, -1)])
                self.assertEqual(list(self.destination[1:25]), list(range(24, 0, -1)))
                group.release()
                pinned.release()
                self.assertEqual(wake.call_count, waits)
                self.assertEqual(stats.snapshot(), dict(
                    groups=1, post_calls=calls, chain_calls=calls if chain > 1 else 0,
                    posted_wrs=24, posted_sges=24, poll_calls=batches + 1, empty_polls=1,
                    completion_batches=batches, completion_events=24, activity_waits=waits))

    def test_rail_grouping_and_partial_rejection_restore_credits(self):
        for grouped, reject_at, calls in ((False, -1, 24), (True, -1, 6), (True, 2, 1)):
            with self.subTest(grouped=grouped, reject_at=reject_at):
                self.lib.test_reset()
                ctypes.memset(self.destination, 0xfa, len(self.destination))
                self.lib.test_reject_at(reject_at)
                registration = OwnerRegistration({"a": self.capsule(1), "b": self.capsule(2)}, 30, Mock(),
                                                 Mock(return_value=None), Mock(return_value=None))
                pinned, *_ = self.pinned_source(registration, post_chain=4, cq_batch=4)
                endpoint = pinned._endpoint
                pinned.release()
                target = SimpleNamespace(descriptor=b"grant", wait_visible=Mock(return_value=None),
                                         release=Mock(return_value=None))
                transport = RegisteredRailTransport(endpoint, Mock(return_value=target))
                provider = MultiRailProvider(transport, ["a", "b"], stripe_threshold_bytes=1,
                                             max_wr_bytes=1, max_src_sge=1, queue_depth=16,
                                             grouped_post=grouped, profile=True)
                lease = provider.acquire_verified_device_read("test-page", 30, "test-digest")
                done = lease.submit_gather(memoryview(self.destination).cast("B")[1:-1],
                                           np.array([[0, 0, 24]], dtype=np.int64))
                if reject_at >= 0:
                    with self.assertRaises(DrainedWriteError):
                        done.wait_visible()
                    self.assertEqual(sum(v != 0xfa for v in self.destination), 2)
                else:
                    self.assertEqual(done.wait_visible(), 24)
                    self.assertEqual(list(self.destination[1:25]), list(range(1, 25)))
                self.assertEqual(self.lib.test_post_calls(), calls)
                self.assertEqual(provider._credits, [16, 16])
                target.wait_visible.assert_called_once()
                lease.release()
                target.release.assert_called_once()

    def test_chain_preflight_and_known_rejection_keep_exact_prefix(self):
        registration = OwnerRegistration({"a": self.capsule(1)}, 30, Mock(),
                                         Mock(return_value=None), Mock(return_value=None))
        pinned, *_ = self.pinned_source(registration, post_chain=4, posted_length_on_zero=True)
        group = pinned.bind(b"grant", rails=("a",))
        writes = [("a", i, [(i, 1), (i + 1, 1)], i * 2) for i in range(4)]
        for invalid in (writes[0], ("a", 5, [(30, 1)], 0), ("a", 5, [], 0), ("a", 5, [(1, 1)], 30)):
            self.assertEqual(group.post_batch(writes[:3] + [invalid])[0], 0)
        self.assertEqual(self.lib.test_post_calls(), 0)
        self.lib.test_zero_completion(1)
        self.lib.test_reject_at(2)
        accepted, rejection = group.post_batch(writes)
        self.assertEqual(accepted, 2)
        self.assertIsInstance(rejection, str)
        self.assertEqual(list(self.destination[1:9]), [1, 2, 2, 3] + [0xfa] * 4)
        with self.assertRaises(BufferError):
            group.release()
        self.assertEqual(group.finish_completions(timeout_s=1),
                         ((Completion(1, "a", 2), Completion(0, "a", 2)), True))
        self.assertEqual(group.zero_length_cqes, 2)
        group.release()
        pinned.release()

    @patch("hisparse_onload.registered_transport._registered_groups", set())
    def test_unknown_chain_acceptance_blocks_unregistration(self):
        registration = OwnerRegistration({"a": self.capsule(1)}, 30, Mock(),
                                         Mock(return_value=None), Mock(return_value=None))
        pinned, _, _, unpin = self.pinned_source(registration, post_chain=4)
        group = pinned.bind(b"grant", rails=("a",))
        self.lib.test_lost_reply(1)
        with self.assertRaises(DrainError):
            group.post_batch([("a", i, [(i, 1)], i) for i in range(4)])
        with self.assertRaises(BufferError):
            group.release()
        with self.assertRaises(BufferError):
            pinned.release()
        self.assertEqual(list(self.destination[1:5]), [1, 2, 3, 4])
        unpin.assert_not_called()
        registration.release.assert_not_called()

    def test_pool_session_binds_real_capsule_abi_before_any_write(self):
        drain, revoke = Mock(return_value=None), Mock(return_value=None)
        registration = OwnerRegistration({"a": self.capsule(1), "b": self.capsule(2)}, 30,
                                         Mock(), drain, revoke)
        pinned, view, register, unpin = self.pinned_source(registration)
        group = pinned.bind(b"scoped grant", rails=("b", "a"))
        register.assert_called_once_with(view, b"scoped grant", rails=("b", "a"))
        self.assertEqual(group.post_batch([("a", 1, [(1, 2), (4, 3)], 2), ("b", 2, [(9, 1)], 10)]),
                         (2, None))
        events, drained = group.finish_completions(timeout_s=1)
        self.assertTrue(drained)
        self.assertEqual(events, (Completion(2, "b", 1), Completion(1, "a", 5)))
        expected = bytearray([0xfa] * 32)
        expected[3:8], expected[11] = bytes([2, 3, 5, 6, 7]), 10
        self.assertEqual(bytes(self.destination), expected)
        drain.assert_called_once()
        with self.assertRaises(BufferError):
            pinned.release()
        group.release()
        pinned.release()
        revoke.assert_called_once()
        unpin.assert_called_once()

    def test_bad_connection_set_shared_cq_or_wrong_slice_revokes_before_post(self):
        cap, other = self.capsule(1), self.capsule(2)
        for bindings, size in (({"a": cap}, 30), ({"a": cap, "b": cap}, 30),
                               ({"a": cap, "b": other}, 31), ({"a": cap, "b": object()}, 30)):
            with self.subTest(size=size):
                revoke = Mock(return_value=None)
                pinned, _, _, unpin = self.pinned_source(OwnerRegistration(bindings, size, Mock(), Mock(), revoke))
                with self.assertRaises(BindRejected):
                    pinned.bind(b"grant", rails=("a", "b"))
                pinned.release()
                revoke.assert_called_once()
                unpin.assert_called_once()
        self.assertEqual(bytes(self.destination), bytes([0xfa] * 32))

    def test_failed_registration_rollback_holds_sdk_pin(self):
        for revoke in [Mock(side_effect=RuntimeError("unconfirmed")), Mock(return_value=-1)]:
            with self.subTest(revoke=revoke):
                registration = OwnerRegistration({}, 30, Mock(), Mock(), revoke)
                pinned, _, _, unpin = self.pinned_source(registration)
                with self.assertRaises(DrainError):
                    pinned.bind(b"grant", rails=("a",))
                with self.assertRaises(BufferError):
                    pinned.release()
                unpin.assert_not_called()
                revoke.assert_called_once_with()

    def test_two_queues_batch_out_of_order_and_gather_into_slice(self):
        left, right = self.queue("left", 101), self.queue("right", 202)
        group = OwnerWriteGroup([left, right], wait_activity=Mock(), confirm_visible=Mock(), release=Mock(return_value=None))
        group.post("left", 1, [(2, 2), (0, 2), (2, 2)], 0)
        group.post("right", 2, [(11, 3)], 10)
        group.post("left", 3, [(17, 1)], 16)
        self.assertEqual(group.wait_completions(timeout_s=0),
                         [Completion(3, "left", 1), Completion(1, "left", 6), Completion(2, "right", 3)])
        expected = bytearray([0xfa] * len(self.destination))
        expected[1:7], expected[11:14], expected[17] = bytes([3, 4, 1, 2, 3, 4]), bytes([12, 13, 14]), 18
        self.assertEqual(bytes(self.destination), expected)
        group.release()

    def test_local_validation_and_uncertain_acceptance(self):
        queue = self.queue("left", 42)
        for invalid in [[(30, 1)], [(1, 0)], [(1, 1)] * 256, [(-1, 1)], [(False, 1)], [(0,)], None]:
            with self.subTest(invalid=invalid), self.assertRaises(PostRejected):
                queue.post(1, invalid, 0)
        self.assertEqual(queue.poll(), [])
        self.assertEqual(bytes(self.destination), bytes([0xfa] * 32))
        self.lib.test_lost_reply(1)
        with self.assertRaises(DrainError):
            queue.post(2, [(2, 3)], 5)
        self.assertEqual(queue.poll(), [Completion(2, "left", 3)])
        self.assertEqual(bytes(self.destination[6:9]), bytes([3, 4, 5]))
