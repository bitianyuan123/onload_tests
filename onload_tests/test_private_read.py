import json
import os
from threading import Event, get_ident
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import DrainError, PageTransfer, ReadPolicy, RowLayout
from hisparse_onload.async_seal import DeferredSeals
from .r9_private_loopback import direct_mock, run, setup
from .read_replay import pull_metrics


class PrivateReadTests(TestCase):
    def setUp(self):
        self.enterContext(patch("hisparse_onload.ops._quarantined", []))
        self.enterContext(patch("hisparse_onload.pull_control._quarantined", []))

    def test_decode_grows_and_recycles_private_grants(self):
        outcomes = set()
        for mode in ("required", "staged"):
            for batch, d1 in ((0, False), (1, True), (4, True)):
                with self.subTest(mode=mode, batch=batch):
                    data, result, link = run(mode, batch=batch, data_receipt=d1)
                    outcomes.add((result["trace_id"], result["batch_schedule_id"], data["selected_onload_bytes"]))
                    self.assertEqual(data["verified_decode_rows"], 96)
                    self.assertEqual(data["verified_attention_outputs"], 96)
                    self.assertEqual(data["created_objects"], 32)
                    self.assertEqual(data["decode_commits"], 48)
                    arm = "pull-gpu" if mode == "required" else "pull-host"
                    stats = pull_metrics(data, arm, {})
                    self.assertEqual(stats["pull_history_prepare_calls"], 4)
                    self.assertEqual(stats["pull_write_prepare_calls"], 48 // (batch or 1))
                    self.assertGreater(stats["pull_write_prepare_ns"], 0)
                    self.assertGreater(stats["pull_retire_rpc_ns"], 0)
                    if batch:
                        self.assertGreater(data["transfer"]["seal_prepare_ns"], 0)
                    self.assertEqual(stats["pull_retired_objects"], 80)
                    self.assertFalse(link.tx._pins or link.tx._scope_refs)
                    owner = link.server.stats()
                    self.assertEqual(owner["authorized_objects"], 80)
                    self.assertEqual(owner["record_get_calls"], stats["pull_prepare_calls"])
                    self.assertEqual(owner["peak_scopes"], 2)
                    pool = owner["pool"]
                    self.assertGreaterEqual(pool["owner_acquire_ns"], pool["owner_location_ns"] + pool["owner_lease_ns"])
                    self.assertEqual(pool["peak_live_bytes"], 640)
                    self.assertEqual(pool["used_bytes"], 0)
                    self.assertEqual(owner["scope_opens"], 4)
                    self.assertEqual(owner["live_scopes"], 0)
                    self.assertEqual(len(link.server._free), 2)
        self.assertEqual(len(outcomes), 1)

    def test_pinned_through_retire_ack_and_no_guard_churn(self):
        link, reader = setup()
        req = reader.private_request()
        store = req.store
        link.peers.add(store._source_scope)
        first, second = req.put("1", b"abcd"), req.put("2", b"efgh")
        tx = PageTransfer(reader, read_policy=ReadPolicy("exact")).for_store(store)
        tx.prepare_reads([first, second], origin="history")
        self.assertNotIn(req.secret, json.dumps(link.messages))
        self.assertEqual(len(link.messages[0]["data"][0]), 5)
        with self.assertRaises(BufferError):
            req.close()
        with self.assertRaises(BufferError):
            req.discard(first)
        layout = RowLayout.linear(2, 2)
        dst = bytearray(4)
        with direct_mock(), patch.object(store, "acquire_cached_read_guard", side_effect=AssertionError):
            tx.gather_batch([(first, dst, layout, layout, [(0, 0)]), (second, dst, layout, layout, [(1, 1)])])
        self.assertEqual(dst, b"abgh")
        retire = link.retire

        def check(tickets):
            retire(tickets)
            with self.assertRaises(BufferError):
                req.discard(first)

        with patch.object(link, "retire", check):
            tx.discard_ref(first, req.discard)
        self.assertEqual(link.server.stats()["live_objects"], 1)
        self.assertNotIn(first.key, link.kv.objects)
        with self.assertRaises(PermissionError):
            tx.gather_batch([(first, dst, layout, layout, [(0, 0)])])
        tx.discard_host_cache()
        req.close()
        tx.close_reads()
        self.assertFalse(link.kv.objects)

    def test_foreign_or_uncommitted_record_and_bad_payload_never_export(self):
        for fault in ("acl", "scope", "missing", "metadata", "payload", "placement"):
            with self.subTest(fault=fault), patch.dict(os.environ, HISPARSE_PRIVATE_DATA_RECEIPT="1"):
                link, reader = setup()
                req = reader.private_request()
                store = req.store
                ref = req.put("page", b"abcd")
                key = store._key("intent", ref.op_id)
                if fault != "acl":
                    link.peers.add(store._source_scope)
                if fault == "scope":
                    store._source_scope = store._source_scope.replace(".private-d1.", ".private.")
                    link.peers.add(store._source_scope)
                elif fault == "missing":
                    del link.kv.objects[key]
                elif fault == "metadata":
                    record = json.loads(link.kv.objects[key])
                    record["ref"]["digest"] = "f" * 64
                    link.kv.objects[key] = json.dumps(record).encode()
                elif fault == "payload":
                    link.kv.objects[ref.key] = b"abce"
                elif fault == "placement":
                    link.kv.get_object_locations = lambda keys: [(4, ["B", "A"]) for _ in keys]
                with self.assertRaises(DrainError):
                    link.tx.prepare(store, [ref], origin="history")
                self.assertTrue(link.tx.poisoned and link.server.failed and link.client.failed)
                self.assertFalse(link.regions or link.tx.by_id or link.store.window_used)
                self.assertFalse(link.tx.stats().get("pull_prepared_objects"))

    def test_incremental_prepare_runs_on_worker_and_tail_stays_readable(self):
        for lost_ack in (False, True):
            with (self.subTest(lost_ack=lost_ack),
                  patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="1024", HISPARSE_ASYNC_SEAL_DEPTH="4",
                             HISPARSE_DIRECT_ASYNC_SEAL="1", HISPARSE_SEAL_BATCH_PAGES="2")):
                link, reader = setup()
                queue, layout = DeferredSeals(), RowLayout.linear(2, 2)
                root = PageTransfer(reader, read_policy=ReadPolicy("exact"), profile=True)
                scope = [reader.private_request() for _ in range(2)]
                link.peers.update(r.store._source_scope for r in scope)
                caller, entered, resume = get_ident(), Event(), Event()
                exchange = link.client._exchange
                installed, tails = [], []

                def pause(request):
                    reply = exchange(request)
                    if request["op"] == "prepare":
                        self.assertNotEqual(get_ident(), caller)
                        entered.set()
                        if not resume.wait(5) or lost_ack:
                            raise TimeoutError()
                    return reply

                with patch.object(link.client, "_exchange", pause):
                    try:
                        for req in scope:
                            tx = root.for_store(req.store)
                            old = tx.write("p", b"ab", layout, layout, [(0, 0)], 4, tail_valid=1)
                            tail = tx.write("seal", b"cd", layout, layout, [(0, 1)], 4, tail_valid=3,
                                            base_ref=old, tail_exclusive=True, defer_seal=True)
                            tails.append(tail)
                            queue.submit(tail, "seal", installed.append)
                        self.assertTrue(entered.wait(5))
                        self.assertFalse(installed or link.tx.by_id)
                        for tail in tails:
                            dst = bytearray(4)
                            tail.gather_batch([(tail, dst, layout, layout, [(0, 0), (1, 1)])])
                            self.assertEqual(dst, b"abcd")
                    finally:
                        resume.set()
                    if lost_ack:
                        with self.assertRaises(DrainError):
                            queue.close()
                        self.assertFalse(installed or link.tx.by_id)
                        self.assertTrue(link.tx.poisoned)
                        for req in scope:
                            with self.assertRaises(BufferError):
                                req.close()
                        continue
                    queue.close()
                self.assertEqual(len(installed), 2)
                self.assertEqual(link.counters["prepare"], 1)
                self.assertEqual(link.server.stats()["record_get_calls"], 1)
                for req in scope:
                    root.for_store(req.store).discard_host_cache()
                    req.close()
                root.close_reads()
                self.assertFalse(link.kv.objects or link.store.window_used)

    def test_site_factories_use_independent_store_roots(self):
        from hisparse_onload.private_read import open_private_owner, open_private_reader

        link, reader = setup()
        link.tx.close()
        limits = dict(max_entries=16, max_bytes=4 << 20, max_registered_bytes=4 << 20, max_segments=4, isolated=True)
        connection = dict(session="synthetic", generation=1, limits=limits)
        link.server = open_private_owner(link.store, link.register, owner_id="B",
                                         authorize_scope=link.peers.__contains__, reserve_bytes=256, **connection)
        reader._hisparse_pull = open_private_reader(link.exchange, link.import_region, link.bind, **connection)
        link.live = True
        req = reader.private_request()
        link.peers.add(req.store._source_scope)
        source = req.put("one", b"abcd")
        link.kv.map_page(source, offset=0, size=4 << 20)
        tx = PageTransfer(reader, read_policy=ReadPolicy("exact")).for_store(req.store)
        tx.prepare_reads([source], origin="history")
        target = bytearray(4)
        layout = RowLayout.linear(2, 2)
        with direct_mock():
            tx.gather_batch([(source, target, layout, layout, [(0, 1)])])
        self.assertEqual(target, b"\0\0ab")
        tx.discard_host_cache()
        tx.close_reads()
        req.close()
        self.assertEqual(link.server.stats()["live_objects"], 0)
