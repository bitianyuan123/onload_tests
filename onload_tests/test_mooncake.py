import ctypes
import os
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import Mock, patch

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout, open_store
from hisparse_onload import mooncake
from hisparse_onload.testing import load_test_sdk
from onload_tests.mooncake_probe import exercise


class _Native:
    def __init__(self):
        self.objects = {}
        self.calls = []
        self.prepared = []
        self.removed = []
        self.closed = False
        self.results = None
        self.register_buffer = Mock(return_value=0)
        self.unregister_buffer = Mock(return_value=0)

    def setup(self, **options):
        return 0

    def put(self, key, data, cfg):
        if not cfg.with_hard_pin:
            raise AssertionError("expected hard pin")
        self.objects.setdefault(key, bytes(data))
        return 0

    def put_batch(self, keys, data, cfg):
        for key, value in zip(keys, data, strict=True):
            self.put(key, value, cfg)
        return 0

    def get_batch(self, keys):
        return [self.objects.get(key, b"") for key in keys]

    def batch_is_exist(self, keys):
        return [int(key in self.objects) for key in keys]

    def batch_get_buffer(self, keys):
        return [self.objects.get(key) for key in keys]

    def batch_get_replica_desc(self, keys):
        result = {}
        for key in keys:
            descriptor = SimpleNamespace(size=len(self.objects[key]), transport_endpoint="owner")
            result[key] = [SimpleNamespace(status=SimpleNamespace(name="COMPLETE"),
                                           is_memory_replica=lambda: True,
                                           get_memory_descriptor=lambda d=descriptor: SimpleNamespace(buffer_descriptor=d))]
        return result

    def batch_remove(self, keys, force):
        if force:
            raise AssertionError("forced removal")
        self.removed.append(list(keys))
        return [0 if self.objects.pop(k, None) is not None else -704 for k in keys]

    def prepare_get_into_ranges_snapshot(self, keys):
        self.prepared.append(tuple(keys))
        return tuple(keys)

    def get_into_ranges_from_snapshot(self, snapshot, ptr, keys, dst, src, lengths):
        if not set(keys[0]).issubset(snapshot):
            raise AssertionError("snapshot key drift")
        return self.get_into_ranges(ptr, keys, dst, src, lengths)

    def get_into_ranges(self, ptr, keys, dst, src, lengths):
        self.calls.append((keys, dst, src, lengths))
        for key, d, s, n in zip(keys[0], dst[0], src[0], lengths[0], strict=True):
            for start, target, size in zip(s, d, n, strict=True):
                view = self.objects[key][start:start + size]
                if len(view) != size:
                    raise AssertionError("out-of-range interval")
                ctypes.memmove(ptr[0] + target, view, size)
        return lengths if self.results is None else self.results

    def close(self):
        self.closed = True
        return 0


class _Pool:
    def __init__(self, native=None, max_bytes=65536):
        self.limit = max_bytes
        self.closed = False

    def acquire(self, size, block=False):
        if block or size > self.limit:
            raise BufferError("unexpected Mooncake reservation")
        data = bytearray(size)
        return SimpleNamespace(buffer=memoryview(data), ptr=ctypes.addressof(ctypes.c_ubyte.from_buffer(data)),
                               release=Mock())

    def close(self):
        self.closed = True


class MooncakeFixture(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        self.native = _Native()
        self.sdk = mooncake._protocol() if os.getenv("HISPARSE_PROTOCOL_FILE") else load_test_sdk()
        self.config = dict(backend="mooncake", mooncake={}, namespace="public", profile=True, window_bytes=65536)
        stack.enter_context(patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="576",
                                     HISPARSE_READ_PROMOTE_RANGES="0", HISPARSE_READ_PROMOTE_BUDGET_BYTES="0",
                                     HISPARSE_CHUNK_INDEX_MAX_BPS="0", HISPARSE_LIVE_MANIFEST_BYTES="65536",
                                     HISPARSE_NATIVE_NX_BATCH="1"))
        stack.enter_context(patch.object(mooncake, "_protocol", return_value=self.sdk))
        self.module = SimpleNamespace(MooncakeDistributedStore=lambda: self.native,
                                      ReplicateConfig=SimpleNamespace, BufferPool=_Pool)
        stack.enter_context(patch.dict(sys.modules, mooncake=SimpleNamespace(store=self.module)))

    def open(self, **options):
        return open_store(dict(self.config, mooncake_options=options), require_prefix_candidate=True)


class TestMooncake(MooncakeFixture):
    def test_write_shared_prefix_and_private_cow(self):
        producer, consumer = self.open(), self.open(snapshot_keys=8)
        result = exercise(producer, consumer)
        self.assertEqual(result["mooncake_snapshot_reuses"], 11)
        self.assertEqual(result["mooncake_snapshot_prepares"], 1)
        self.assertEqual(result["materialized_bytes"], 20736)
        self.assertEqual(result["touched_bytes"], 221184)
        self.assertEqual(result["compact_bytes"], 13824)
        self.assertEqual(result["copy_bytes"], 0)
        self.assertFalse(self.native.objects)
        consumer.close()
        producer.close()

    def test_whole_and_interval_have_identical_bytes(self):
        producer = self.open()
        whole = exercise(producer, self.open(ranges="off"), whole=True)
        partial = exercise(producer, self.open())
        self.assertEqual(whole["output_sha256"], partial["output_sha256"])
        self.assertEqual(whole["materialized_bytes"], whole["touched_bytes"])
        self.assertNotIn("mooncake_snapshot_prepares", partial)

    def test_compact_span_checks_the_actual_bytes_in_source_order(self):
        store = self.open()
        ref = store.put("one", b"a" * 576 + b"b" * 576 + b"c" * 576 + b"d" * 576)
        spans = [(ref, [(0, 576), (1152, 576)])]
        for value in (b"c" * 576 + b"a" * 576, b"a" * 576):
            with patch.object(mooncake._RangeBuffers, "compact_view", return_value=value):
                with self.assertRaisesRegex(ValueError, "checksum|packed"):
                    store.acquire_sparse_reads(spans)
            self.assertEqual(store.window_used, 0)
        leases, stats = store.acquire_sparse_reads(spans)
        with leases[0] as lease:
            self.assertEqual(bytes(lease.view), b"a" * 576 + b"c" * 576)
            self.assertTrue(lease.view.readonly)
        self.assertEqual(stats["sparse_copy_bytes"], 0)
        store.close()

    def test_packed_reader_auto_policy_accounts_for_one_physical_copy(self):
        from hisparse_onload.sparse_reads import choose_ranges

        store = self.open()
        ref = store.put("page", b"p" * (16 * 576))
        spans = ((0, 5 * 576), (8 * 576, 5 * 576))
        self.assertEqual(choose_ranges(store, ref, spans, ReadPolicy("auto")), spans)
        self.assertEqual(choose_ranges(store, ref, spans, ReadPolicy("auto", max_percent=60)), ((0, ref.size),))
        with patch.object(store._reader, "packed_intervals", False):
            self.assertEqual(choose_ranges(store, ref, spans, ReadPolicy("auto")), ((0, ref.size),))
        store.close()

    def test_group_repeated_key_and_preserve_order(self):
        store = self.open()
        self.native.objects.update(a=b"abcdef", b=b"123456")
        records = store._reader.read_intervals([("a", 1, 2), ("b", 2, 1), ("a", 5, 1)])
        self.assertEqual([bytes(r.immutable_data()) for r in records], [b"bc", b"3", b"f"])
        self.assertTrue(all(b.immutable_data().readonly for b in records))
        self.assertEqual(self.native.calls, [([["a", "b"]], [[[0, 3], [2]]], [[[1, 5], [2]]], [[[2, 1], [1]]])])

    def test_snapshots_bounded_and_invalidated_only_for_deleted_keys(self):
        client = self.open(snapshot_keys=2)._reader
        self.native.objects.update(a=b"A", b=b"B", c=b"C")
        for key in ("a", "b", "a", "c", "a"):
            client.read_intervals([(key, 0, 1)])
        self.assertEqual(client.stats()["mooncake_snapshot_keys"], 2)
        client.delete(["c"])
        client.read_intervals([("a", 0, 1)])
        self.assertEqual(self.native.prepared, [("a",), ("b",), ("c",)])
        self.assertEqual(client.stats()["mooncake_snapshot_keys"], 1)
        client.read_intervals([("b", 0, 1)])
        self.assertEqual(self.native.prepared[-1], ("b",))

    def test_permuted_batch_shares_metadata_and_preserves_destination_order(self):
        client = self.open(snapshot_keys=2)._reader
        self.native.objects.update(a=b"A", b=b"B")
        for order in ("ab", "ba"):
            buffers = client.read_intervals([(k, 0, 1) for k in order])
            self.assertEqual(b"".join(b.immutable_data() for b in buffers), order.upper().encode())
        self.assertEqual(self.native.prepared, [("a", "b")])
        self.assertEqual(client.stats()["mooncake_snapshot_reuses"], 1)

    def test_ambiguous_put_or_batch_failure_fences_further_writes(self):
        with patch.object(mooncake, "_quarantine", []) as quarantine:
            first = self.open()._reader
            self.native.put = Mock(side_effect=TimeoutError)
            with self.assertRaises(TimeoutError):
                first.set_immutable("one", b"src", durable=False)
            self.assertEqual(quarantine[-1], (first, b"src"))
            with self.assertRaisesRegex(RuntimeError, "unavailable Mooncake"):
                first.delete(["one"])
            second = self.open()._reader
            self.native.put_batch = Mock(return_value=-1)
            with self.assertRaisesRegex(RuntimeError, "put_batch"):
                second.set_immutable_batch([("a", b"A"), ("b", b"B")], durable=False)
            self.assertEqual(quarantine[-1], (second, (b"A", b"B")))
            with self.assertRaisesRegex(RuntimeError, "unavailable Mooncake"):
                second.set_immutable("wrong", b"C", durable=False)

    def test_short_transfer_fences_session_and_holds_destination(self):
        store = self.open(snapshot_keys=1)
        ref = store.put("page", bytes(range(256))*8)
        self.native.results = [[[575]]]
        tx = PageTransfer(store, read_policy=ReadPolicy("auto"))
        dst = bytearray([0xA5])*2048
        with patch.object(mooncake, "_quarantine", []) as quarantine:
            with self.assertRaisesRegex(RuntimeError, "incomplete Mooncake"):
                tx.gather(ref, dst, RowLayout.linear(16, 128), RowLayout.linear(16, 128), [(0, 0)])
            self.assertEqual(len(quarantine), 1)
            self.assertEqual(len(quarantine[0][1].buffer), 576)
            self.assertEqual(dst, bytearray([0xA5])*2048)
            self.assertEqual(store.window_used, 0)
            with self.assertRaisesRegex(RuntimeError, "unavailable Mooncake"):
                store.acquire_read(ref)
            with self.assertRaisesRegex(RuntimeError, "unavailable Mooncake"):
                store.close()
            self.assertFalse(self.native.closed)

    def test_bad_chunk_does_not_scatter(self):
        store = self.open()
        row = RowLayout.linear(16, 576)
        ref = store.put("data", bytes(9216))
        dst = bytearray([9])*9216
        self.native.objects[ref.key] = bytes([1])*9216
        with self.assertRaisesRegex(ValueError, "checksum"):
            PageTransfer(store, read_policy=ReadPolicy("sparse")).gather(ref, dst, row, row, [(0, 3)])
        self.assertEqual(dst, bytearray([9])*9216)
        self.assertEqual(store.window_used, 0)
        store.close()

    def test_purge_and_close_respect_logical_and_physical_ownership(self):
        store = self.open()
        ref = store.put("op", b"payload")
        store.publish_manifest("p", {"kv": ref}, op_id="pub")
        with store.resolve_snapshot(["p"]).retain("p"):
            with self.assertRaises(BufferError):
                store.purge_offline(["op", "pub"])
            with self.assertRaises(BufferError):
                store.close()
            with self.assertRaises(BufferError):
                store._reader.delete([ref.key])
        with store.acquire_read(ref):
            with self.assertRaises(BufferError):
                store.close()
        store.purge_offline(["op", "pub"])
        store.close()
        store.close()
        self.assertFalse(self.native.objects)

    def test_immutable_conflicts_and_missing_dependency(self):
        store = self.open()
        ref = store.put("op", b"v1")
        with self.assertRaises(self.sdk.CommitConflict):
            store.put("op", b"v2")
        self.assertEqual(self.native.objects[ref.key], b"v1")
        store.publish_manifest("p", {"kv": ref}, op_id="pub")
        snapshot = store.resolve_snapshot(["p"])
        del self.native.objects[ref.key]
        with self.assertRaises(self.sdk.PrefixUnavailableError):
            snapshot.retain("p")
        self.assertFalse(store._reader.stats()["mooncake_logical_holds"])

    def test_cache_guard_requires_open_session_and_correct_namespace(self):
        store = self.open()
        ref = store.put("op", b"data")
        other = open_store(dict(self.config, namespace="other"))
        with self.assertRaises(ValueError):
            other.acquire_cached_read_guard(ref)
        store.close()
        with self.assertRaises(RuntimeError):
            store.acquire_cached_read_guard(ref)

    def test_nonforce_cleanup_retries_only_leased_keys(self):
        store = self.open()
        self.native.batch_remove = Mock(side_effect=[[0, -706, -704], [0]])
        store._reader.delete(["a", "b", "c"])
        self.assertEqual(self.native.batch_remove.call_args.args[0], ["b"])
        self.assertFalse(self.native.batch_remove.call_args.kwargs["force"])
        self.native.batch_remove = Mock(return_value=[-706])
        with self.assertRaises(TimeoutError):
            self.open(remove_timeout_ms=0)._reader.delete(["d"])
        self.native.batch_remove = Mock(return_value=[-1000])
        with self.assertRaises(RuntimeError):
            store._reader.delete(["d"])

    def test_failed_lookup_is_not_a_cache_miss(self):
        store = self.open()
        for result in ([-1], [], [1, 1]):
            self.native.batch_is_exist = Mock(return_value=result)
            with self.assertRaises(RuntimeError):
                store.resolve(["p"])

    def test_unknown_capability_and_invalid_configuration(self):
        for settings in (dict(rh2d_mode="required"), dict(durable=True),
                         dict(expected_owner_id="A"), dict(host_cache={"fill_path": "dualreg"})):
            with self.assertRaises(ValueError):
                open_store({**self.config, **settings})
        self.module.MooncakeDistributedStore = lambda: SimpleNamespace(setup=lambda **kwargs: 0, close=lambda: 0)
        with self.assertRaisesRegex(RuntimeError, "native ranges"):
            self.open(ranges="required")
        with self.assertRaises(ValueError):
            self.open(snapshot_keys=1)
        self.assertFalse(self.open()._reader.supports_read_intervals())

    def test_concurrent_delete_blocks_new_logical_references_and_close(self):
        store = self.open()
        entered = threading.Event()
        resume = threading.Event()

        def remove(keys, force):
            entered.set()
            self.assertTrue(resume.wait(5))
            return [0]

        self.native.batch_remove = remove
        with ThreadPoolExecutor(1) as worker:
            task = worker.submit(store._reader.delete, ["key"])
            try:
                self.assertTrue(entered.wait(5))
                with self.assertRaises(BufferError):
                    store._reader.increase_refs(["key"])
                with self.assertRaises(BufferError):
                    store.close()
            finally:
                resume.set()
            self.assertEqual(task.result(), [])
        store.close()
