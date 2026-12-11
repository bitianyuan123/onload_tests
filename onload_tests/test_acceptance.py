import sys
import unittest
from contextlib import nullcontext
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from hisparse_onload import open_store
from onload_tests.fixture import NativeKVFixture, fixture_store
from onload_tests.local_cluster import probe_store, probe_workers, wait_for_store
from onload_tests.two_host import benchmark, check, page_name, prepare


class PlacementFixture(NativeKVFixture):
    def __init__(self):
        super().__init__()
        self.workers = ["owner"]

    def get_object_locations(self, keys):
        return [(len(record), list(self.workers)) for record in self.get(keys)]


class TestTwoHostAcceptance(unittest.TestCase):
    def test_prefix_capability_is_checked_before_connecting(self):
        sdk = SimpleNamespace(HiSparseStore=type("LegacyStore", (), {}))
        kv = Mock()
        modules = {"yr.datasystem.hisparse": sdk, "yr.datasystem.kv_client": kv}
        with (
            patch.dict(sys.modules, modules),
            self.assertRaisesRegex(RuntimeError, "HiSparseStore.prefix_candidate"),
        ):
            open_store({}, require_prefix_candidate=True)
        kv.KVClient.assert_not_called()

    def test_service_endpoints_and_credentials_file(self):
        sdk, kv = Mock(), Mock()
        modules = {"yr.datasystem.hisparse": sdk, "yr.datasystem.kv_client": kv}
        with TemporaryDirectory() as tmp, patch.dict(sys.modules, modules):
            settings = Path(tmp, "options.json")
            settings.write_text('{"tenant_id":"test-tenant"}')
            config = {
                "local": {"host": "A", "port": 1},
                "owner": {"host": "B", "port": 2},
                "client_options_file": settings,
                "window_bytes": 64,
                "namespace": "test",
            }
            open_store(config)
            reader, writer = [call.kwargs for call in kv.KVClient.call_args_list]
            self.assertEqual((reader["host"], writer["host"]), ("A", "B"))
            self.assertEqual(
                (reader["enable_local_cache"], writer["enable_local_cache"]),
                (True, False),
            )
            self.assertEqual(reader["tenant_id"], writer["tenant_id"])
            self.assertEqual(
                writer["data_placement_policy"],
                kv.DataPlacementPolicy.REQUIRED_SAME_NODE,
            )
            with self.assertRaises(ValueError):
                open_store(dict(config, client_options={}))

    def test_fixed_endpoints_without_placement_policy(self):
        kv = SimpleNamespace(KVClient=Mock())
        modules = {
            "yr.datasystem.hisparse": Mock(),
            "yr.datasystem.kv_client": kv,
        }
        config = {
            "local": {"host": "A", "port": 1},
            "owner": {"host": "B", "port": 2},
            "window_bytes": 64,
            "namespace": "test",
            "client_options": {"tenant_id": "tenant"},
        }
        with patch.dict(sys.modules, modules):
            open_store(config)
            self.assertEqual(
                [c.kwargs for c in kv.KVClient.call_args_list],
                [
                    dict(
                        config[role],
                        tenant_id="tenant",
                        enable_cross_node_connection=False,
                    )
                    for role in ("local", "owner")
                ],
            )
            for endpoint in (
                {"host": "B"},
                {"host": "B", "port": 2, "service_discovery": "auto"},
            ):
                with (
                    self.subTest(endpoint=endpoint),
                    self.assertRaisesRegex(ValueError, "explicit"),
                ):
                    open_store(dict(config, owner=endpoint))
            self.assertEqual(kv.KVClient.call_count, 2)

    def test_multi_page_read_amplification(self):
        args = SimpleNamespace(
            rows=4,
            width=4,
            pages=5,
            pages_per_step=3,
            device="cpu",
            source="pool",
            iterations=4,
            topk=7,
            concurrency=2,
            warmup=1,
            owner_id=None,
            consumer_id=None,
            traffic_counter=None,
        )
        for args.pattern, args.bench_workload in product(
            ("first-read", "repeat"), ("gather", "attention")
        ):
            with self.subTest(pattern=args.pattern, workload=args.bench_workload):
                store = fixture_store(128)
                result = benchmark(store, args, "test")
                planes = 1 if args.bench_workload == "gather" else 2
                self.assertEqual(result["requested_row_bytes"], 4 * 7 * 16 * planes)
                self.assertEqual(result["leased_page_bytes"], 4 * 3 * 64 * planes)
                self.assertEqual(store.window_used, 0)

    def test_separate_sessions_verify_recovery_and_cold_placement(self):
        transport = PlacementFixture()
        producer = fixture_store(64, client=transport)
        consumer = fixture_store(64, client=transport)
        args = SimpleNamespace(
            rows=4,
            width=4,
            pages=3,
            device="cpu",
            owner_id="owner",
            consumer_id="reader",
            verify_all_shards=True,
        )
        written = prepare(producer, args, "scope")
        self.assertEqual(written["verified_placement_objects"], 6)
        transport.workers.append("reader")
        with self.assertRaisesRegex(AssertionError, "already holds a replica"):
            check(consumer, args, "scope")
        transport.workers.remove("reader")
        recovered = check(consumer, args, "scope")
        self.assertEqual(recovered["matched_tokens"], 12)
        self.assertEqual(recovered["verified_full_shards"], 6)
        self.assertEqual(consumer.window_used, 0)
        names = [page_name("scope", i) for i in range(args.pages)]
        producer.purge_offline(
            [op for name in names for op in (name, name + "/key", name + "/value")]
        )
        self.assertEqual(consumer.resolve(names), [None] * args.pages)
        self.assertFalse(transport.objects)

    def test_peer_readback_requires_a_fresh_object_only_at_the_remote_owner(self):
        transport = PlacementFixture()
        store = fixture_store(64, client=transport)
        local = {"host": "127.0.0.1", "port": 4000}
        owner = {"host": "127.0.0.2", "port": 4001}
        config = {"local": local, "durable": True}
        owner_id = "8bf97c0a-55fb-4f6b-b3d5-72cf61bfd6df"
        with (
            patch("hisparse_onload.open_store", return_value=store) as opened,
            patch.object(store, "put", wraps=store.put) as put,
            patch.object(store, "acquire_read", wraps=store.acquire_read) as read,
        ):
            for locations in ([], [""], [" "], ["wrong"], [owner_id, "another"], [owner_id, owner_id]):
                with self.subTest(locations=locations):
                    transport.workers = locations
                    self.assertFalse(probe_store(config, "reader", owner, expected_id=owner_id))
                    self.assertFalse(transport.objects)
            read.assert_not_called()
            transport.workers = [owner_id]
            self.assertEqual(probe_store(config, "reader", owner, expected_id=owner_id), owner_id)
            read.assert_called_once()
            self.assertFalse(transport.objects)
            self.assertFalse(opened.call_args.args[0]["durable"])
            all_ops, all_payloads = zip(*(call.args for call in put.call_args_list))
            self.assertEqual(len(set(all_ops)), put.call_count)
            self.assertEqual(len(set(all_payloads)), put.call_count)

    def test_probe_fails_on_wrong_bytes_and_propagates_cleanup_errors(self):
        transport = PlacementFixture()
        store = fixture_store(64, client=transport)
        endpoint = {"host": "B", "port": 4001}
        with patch("hisparse_onload.open_store", return_value=store):
            with patch.object(store, "acquire_read", return_value=nullcontext(SimpleNamespace(view=b"wrong"))):
                with self.assertRaisesRegex(ValueError, "incorrect bytes"):
                    probe_store({"local": endpoint}, "owner", endpoint)
            self.assertFalse(transport.objects)
            with patch.object(store, "purge_offline", side_effect=RuntimeError("permission denied")):
                with self.assertRaisesRegex(RuntimeError, "permission denied"):
                    probe_store({"local": endpoint}, "owner", endpoint)

    def test_unavailable_purge_expires_with_the_pending_operation_id(self):
        store = fixture_store(64, client=PlacementFixture())
        endpoint = {"host": "B", "port": 4001}
        now = [1.0]

        def advance(seconds):
            now[0] += seconds

        with (
            patch("hisparse_onload.open_store", return_value=store),
            patch.object(store, "put", wraps=store.put) as write,
            patch.object(store, "purge_offline", side_effect=RuntimeError("Not ready")) as purge,
            patch("onload_tests.local_cluster.time.monotonic", side_effect=lambda: now[0]),
            patch("onload_tests.local_cluster.time.sleep", side_effect=advance),
            self.assertRaises(TimeoutError) as error,
        ):
            wait_for_store(None, {"local": endpoint}, "owner", endpoint, "directory ID", timeout=0.5)
        write.assert_called_once()
        op_id = write.call_args.args[0]
        self.assertIn(op_id, str(error.exception))
        self.assertEqual([call.args for call in purge.call_args_list], [([op_id],)] * 2)

    def test_startup_retry_purges_the_uncertain_write_before_the_next_probe(self):
        transport = PlacementFixture()
        store = fixture_store(64, client=transport)
        endpoint = {"host": "B", "port": 4001}
        put, purge = store.put, store.purge_offline
        writes, cleanups = [], []

        def write(op_id, data):
            self.assertFalse(transport.objects)
            writes.append(op_id)
            ref = put(op_id, data)
            if len(writes) == 1:
                raise RuntimeError("Not ready")
            return ref

        def clean(keys):
            cleanups.extend(keys)
            if len(cleanups) == 1:
                raise RuntimeError("no routable workers")
            purge(keys)

        with (
            patch("hisparse_onload.open_store", return_value=store),
            patch.object(store, "put", side_effect=write),
            patch.object(store, "purge_offline", side_effect=clean),
            patch("onload_tests.local_cluster.time.sleep"),
        ):
            result = wait_for_store(None, {"local": endpoint}, "owner", endpoint, "directory ID")
        self.assertEqual(result, "owner")
        self.assertEqual(cleanups, [writes[0], writes[0], writes[1]])
        self.assertNotEqual(*writes)
        self.assertFalse(transport.objects)

    def test_cold_read_retries_cleanup_without_reading_the_warmed_replica(self):
        transport = PlacementFixture()
        store = fixture_store(64, client=transport)
        reader = {"host": "A", "port": 4000}
        owner = {"host": "B", "port": 4001}
        purge = store.purge_offline
        attempts = []

        def clean(keys):
            attempts.extend(keys)
            if len(attempts) == 1:
                transport.workers.append("reader")
                raise RuntimeError("Not ready")
            purge(keys)

        with (
            patch("hisparse_onload.open_store", return_value=store),
            patch.object(store, "acquire_read", wraps=store.acquire_read) as read,
            patch.object(store, "put", wraps=store.put) as write,
            patch.object(store, "purge_offline", side_effect=clean),
            patch("onload_tests.local_cluster.time.sleep"),
        ):
            result = wait_for_store(None, {"local": reader}, "consumer", owner, "cold read", expected_id="owner")
        self.assertEqual(result, "owner")
        read.assert_called_once()
        write.assert_called_once()
        self.assertEqual(attempts, [write.call_args.args[0]] * 2)
        self.assertFalse(transport.objects)

    def test_both_readers_verify_their_peer_using_discovered_ids(self):
        transport = PlacementFixture()
        store = fixture_store(64, client=transport)
        configs = {
            role: {"local": {"host": host, "port": 4000}}
            for role, host in (("owner", "B"), ("consumer", "A"))
        }
        processes = {role: Mock(poll=Mock(return_value=None)) for role in configs}
        ids = {"A": "a8fd09ac-9677-4178-be90-d235f930e26c", "B": "930d9102-5cfe-4eb4-b682-d0e8cbe5f3f8"}
        connections = []

        def open_probe(config):
            reader, owner = config["local"]["host"], config["owner"]["host"]
            connections.append((reader, owner))
            transport.workers = [ids[owner]]
            return store

        with patch("hisparse_onload.open_store", side_effect=open_probe):
            self.assertEqual(probe_workers(configs, processes), {"owner": ids["B"], "consumer": ids["A"]})
            self.assertEqual(connections, [("B", "B"), ("A", "A"), ("B", "A"), ("A", "B")])
            ids["A"] = ids["B"]
            with self.assertRaisesRegex(ValueError, "same directory ID"):
                probe_workers(configs, processes)
            self.assertFalse(transport.objects)
