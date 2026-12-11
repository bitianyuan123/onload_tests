import sys
import unittest
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import Mock, patch

from hisparse_onload import open_store
from onload_tests.fixture import NativeKVFixture, fixture_store
from onload_tests.local_cluster import probe_store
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
        with (
            patch("hisparse_onload.open_store", return_value=store) as opened,
            patch.object(store, "put", wraps=store.put) as put,
        ):
            transport.workers = ["127.0.0.2:4001", "127.0.0.1:4000"]
            self.assertFalse(probe_store(config, "reader", owner))
            self.assertFalse(transport.objects)
            transport.workers.pop()
            self.assertTrue(probe_store(config, "reader", owner))
            self.assertFalse(transport.objects)
            self.assertFalse(opened.call_args.args[0]["durable"])
            first, second = (call.args for call in put.call_args_list)
            self.assertNotEqual(first[0], second[0])
            self.assertNotEqual(first[1], second[1])
