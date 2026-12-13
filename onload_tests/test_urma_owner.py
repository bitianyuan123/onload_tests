import ctypes
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

from hisparse_onload.multirail import Completion, PostRejected
from hisparse_onload.ops import DrainError
from hisparse_onload.registered_transport import BindRejected
from hisparse_onload.urma_owner import (OwnerRegistration, OwnerWriteGroup, RegisteredWriteQueue,
                                      load_write_library, open_registered_pool_endpoint)


ROOT = Path(__file__).resolve().parents[1]
CAPSULE = b"hisparse_onload.urma_binding.v1"


class TestOwnerGroup(unittest.TestCase):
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
        lib.test_queue_free.argtypes = [ctypes.c_void_p]
        lib.test_queue_free.restype = None
        lib.test_reset.argtypes = []
        lib.test_reset.restype = None
        lib.test_lost_reply.argtypes = [ctypes.c_int]
        lib.test_lost_reply.restype = None

    def setUp(self):
        self.lib.test_reset()
        self.source = (ctypes.c_uint8 * 32)(*range(32))
        self.destination = (ctypes.c_uint8 * 32)(*([0xfa] * 32))

    def capsule(self, local_id):
        binding = self.lib.test_queue_new(local_id, self.source, self.destination, len(self.source))
        self.addCleanup(self.lib.test_queue_free, binding)
        new_capsule = ctypes.pythonapi.PyCapsule_New
        new_capsule.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_void_p]
        new_capsule.restype = ctypes.py_object
        return new_capsule(binding, CAPSULE, None)

    def queue(self, rail, local_id):
        return RegisteredWriteQueue(self.lib, rail, self.capsule(local_id))

    def pinned_source(self, registration):
        view = memoryview(self.source).cast("B")[1:-1].toreadonly()
        store = Mock()
        store.acquire_read.return_value.view = view
        store.acquire_read.return_value.release.return_value = None
        ref = SimpleNamespace(key="test-page", size=view.nbytes, digest="test-digest")
        register = Mock(return_value=registration)
        endpoint = open_registered_pool_endpoint(dict.fromkeys(("a", "b")),
                                                 resolve_object=lambda key: (store, ref),
                                                 register_slices=register, write_library=self.lib)
        pinned = endpoint.acquire_verified_source(ref.key, ref.size, ref.digest)
        return pinned, view, register, store.acquire_read.return_value.release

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
