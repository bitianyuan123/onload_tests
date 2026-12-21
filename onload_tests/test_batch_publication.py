"""Check bounded publication and retirement using fixtures or two isolated CPU workers."""

import argparse
import json
import os
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from hisparse_onload import open_store
from hisparse_onload.ops import _quarantined
from onload_tests.fixture import NativeKVFixture, fixture_store
from onload_tests.replay_kv import KVShape, ReplayKV
from onload_tests.replay_workload import ReplaySpec, run_replay


class BatchPublicationTests(unittest.TestCase):
    def test_ordered_split_shards_and_bulk_retirement(self):
        spec = ReplaySpec(requests=2, steps=4, context_rows=32, layers=2, topk=4, hot_rows=8,
                          pattern="controlled", miss_count=2)
        shape = KVShape(4, 1, 2, layout="split-kv")
        signatures = []
        for workers, close_size in [(0, 1), (1, 1), (1, 16), (2, 16)]:
            options = dict(HISPARSE_PUBLISH_WORKERS=str(workers), HISPARSE_CLOSE_BATCH_SIZE=str(close_size),
                           HISPARSE_PROFILE="1")
            with self.subTest(workers=workers, close=close_size), patch.dict(os.environ, options):
                client = NativeKVFixture()
                store = fixture_store(4 * shape.max_object_bytes, client=client)
                kv = ReplayKV(shape, context_rows=32, layers=2, hot_rows=8, store=store)
                try:
                    with patch.object(client, "delete", wraps=client.delete) as delete:
                        replay = run_replay(spec, kv, max_active=2, batch_size=2)
                finally:
                    kv.close()
                stats = kv.stats()
                signatures.append((replay["trace_id"], stats["selected_onload_bytes"], stats["issued_shards"]))
                self.assertEqual(stats["created_objects"], 64)
                self.assertEqual(stats["verified_attention_outputs"], 16)
                self.assertEqual(stats["sdk"].get("write_batch_verify_calls", 0), 32 if workers else 0)
                self.assertEqual(delete.call_count, 8 if close_size > 1 else 128)
                self.assertEqual(stats["publish_workers"], workers)
                self.assertEqual(stats["close_batch_size"], close_size)
                self.assertEqual(store.window_used, 0)
                self.assertLessEqual(store.peak_window_bytes, store.window_bytes)
                self.assertFalse(client.objects)
        self.assertEqual(len(set(signatures)), 1)

    def test_cross_layer_publication_respects_split_order_and_window(self):
        spec = ReplaySpec(requests=2, steps=3, context_rows=12, layers=5, topk=4, hot_rows=8,
                          pattern="controlled", miss_count=2)
        shape = KVShape(4, 1, 2, layout="split-kv")
        signatures = set()
        for layers, window, groups in ((1, 32, 5), (4, 32, 2), (4, 5, 4)):
            options = dict(HISPARSE_PUBLISH_WORKERS="2", HISPARSE_PUBLISH_LAYERS=str(layers),
                           HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_INTEGRITY_MODE="1", HISPARSE_PROFILE="1")
            with self.subTest(layers=layers, window=window), patch.dict(os.environ, options):
                client = NativeKVFixture()
                store = fixture_store(window * shape.page_bytes, client=client)
                kv = ReplayKV(shape, context_rows=12, layers=5, hot_rows=8, store=store)
                try:
                    replay = run_replay(spec, kv, max_active=1, batch_size=1)
                finally:
                    kv.close()
                stats = kv.stats()
                signatures.add((replay["trace_id"], replay["batch_schedule_id"], stats["selected_onload_bytes"]))
                self.assertEqual(stats["created_objects"], 60)
                self.assertEqual(stats["verified_attention_outputs"], 30)
                self.assertEqual(stats["publish_layers"], layers)
                self.assertEqual(stats["sdk"]["write_confirm_calls"], 2 * groups)
                self.assertEqual(stats["sdk"]["write_intent_verify_calls"], 2 * groups)
                self.assertEqual(stats["sdk"]["write_data_receipts"], 60)
                self.assertLessEqual(store.peak_window_bytes, store.window_bytes)
                self.assertFalse(client.objects or store.window_used)
        self.assertEqual(len(signatures), 1)

    def test_origin_history_batch_confirmation_count(self):
        shape = KVShape(16, 2, 32, "float16")
        for layers, workers in ((1, 1), (4, 1), (1, 4), (4, 4)):
            with self.subTest(layers=layers, workers=workers), patch.dict(os.environ,
                    HISPARSE_PROFILE="1", HISPARSE_PUBLISH_WORKERS=str(workers), HISPARSE_PUBLISH_LAYERS=str(layers),
                    HISPARSE_PRIVATE_DATA_RECEIPT="1", HISPARSE_INTEGRITY_MODE="1"):
                client = NativeKVFixture()
                store = fixture_store(1 << 20, client=client)
                kv = ReplayKV(shape, context_rows=512, layers=4, hot_rows=16, store=store)
                try:
                    kv.admit(0)
                    self.assertEqual(len(kv.requests[0].pages), 128)
                finally:
                    kv.close()
                snapshot = store.profile_snapshot()
                for key in ("commits", "write_intent_set_calls", "write_data_set_calls"):
                    self.assertEqual(snapshot[key], 128)
                for key in ("write_intent_verify_calls", "write_confirm_calls"):
                    self.assertEqual(snapshot[key], 4 // layers)
                self.assertEqual(snapshot["write_confirm_bytes"], 524288)
                self.assertEqual(store.peak_window_bytes, layers * 131072)
                self.assertFalse(client.objects or store.window_used)

    def test_invalid_history_grouping(self):
        for layers, workers in ((0, 1), (33, 1), (2, 0)):
            with self.subTest(layers=layers, workers=workers), patch.dict(os.environ,
                    HISPARSE_PUBLISH_LAYERS=str(layers), HISPARSE_PUBLISH_WORKERS=str(workers)):
                with self.assertRaisesRegex(ValueError, "PUBLISH_LAYERS"):
                    ReplayKV(KVShape(2, 1, 2), context_rows=4, layers=1, hot_rows=2, store=fixture_store(128))

    def test_legacy_sdk_and_malformed_batch(self):
        client = NativeKVFixture()
        store = fixture_store(128, client=client)
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("HISPARSE_PUBLISH_WORKERS", None)
            os.environ.pop("HISPARSE_CLOSE_BATCH_SIZE", None)
            with patch.object(store, "put_batch", None):
                kv = ReplayKV(KVShape(2, 1, 2), context_rows=4, layers=1, hot_rows=2, store=store)
                self.assertEqual(kv.publish_workers, 0)
                kv.admit(0)
                kv.close()
            for response in (lambda refs: refs[:-1], lambda refs: list(reversed(refs))):
                scope = store.private_request()
                write = scope.put_batch
                kv = ReplayKV(KVShape(2, 1, 2), context_rows=4, layers=1, hot_rows=2, store=store)
                with (patch.object(store, "private_request", return_value=scope),
                      patch.object(scope, "put_batch", side_effect=lambda items: response(write(items))),
                      self.assertRaisesRegex(RuntimeError, "private KV batch")):
                    kv.admit(0)
                kv.close()
                self.assertFalse(kv.requests)
                self.assertFalse(client.objects)
                self.assertEqual(store.window_used, 0)

    def test_failed_admission_preserves_error_and_quarantines_uncertain_cleanup(self):
        for size in (1, 16):
            with self.subTest(size=size), patch.dict(os.environ, HISPARSE_CLOSE_BATCH_SIZE=str(size),
                                                    HISPARSE_PUBLISH_WORKERS="1"):
                client = NativeKVFixture()
                store = fixture_store(128, client=client)
                scope = store.private_request()
                kv = ReplayKV(KVShape(2, 1, 2), context_rows=4, layers=1, hot_rows=2, store=store)
                with (patch.object(store, "private_request", return_value=scope),
                      patch.object(kv, "_check_placement", side_effect=OSError("admission failed")),
                      patch.object(scope, "close", side_effect=TimeoutError("cleanup failed")) as close,
                      self.assertRaisesRegex(OSError, "admission failed") as error):
                    kv.admit(0)
                close.assert_called_once_with(**({"batch_size": size} if size > 1 else {}))
                self.assertIsInstance(error.exception.__cause__, TimeoutError)
                self.assertFalse(kv.requests)
                kv.close()
                self.assertIs(_quarantined.pop().scope, scope)
                self.assertTrue(client.objects)
                scope.close(batch_size=size)
                self.assertFalse(client.objects)
                self.assertEqual(store.window_used, 0)


def probe(config, owner_id, consumer_id):
    if config.get("host_cache") or config.get("rh2d_mode", "staged") != "staged":
        raise ValueError("supply a staged base configuration without host_cache")
    spec = ReplaySpec(requests=2, steps=4, context_rows=64, layers=2, topk=4, hot_rows=8,
                      pattern="controlled", miss_count=2)
    runs = []
    for workers, close_size in [(0, 1), (1, 1), (1, 256), (2, 256), (4, 256)]:
        store = open_store(dict(config, namespace="batch-probe-" + uuid4().hex, profile=True))
        owner = store._writer
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, HISPARSE_PUBLISH_WORKERS=str(workers),
                                           HISPARSE_CLOSE_BATCH_SIZE=str(close_size)))
            calls = {name: stack.enter_context(patch.object(owner, name, wraps=getattr(owner, name)))
                     for name in ("set_immutable", "get", "delete", "exist", "query_object_sizes")}
            kv = ReplayKV(KVShape(8, 1, 4, "float32", "split-kv"), context_rows=spec.context_rows,
                          layers=spec.layers, hot_rows=spec.hot_rows, store=store,
                          owner_id=owner_id, consumer_id=consumer_id)
            try:
                replay = run_replay(spec, kv, max_active=2, batch_size=2)
            finally:
                kv.close()
            stats = kv.stats()
            counts = {key: call.call_count for key, call in calls.items() if call.call_count}
            keys = {call.args[0] for call in calls["set_immutable"].call_args_list}
        if len(keys) != 192 or any(store._present(owner, list(keys))) or store.window_used:
            raise RuntimeError("unexpected key count, residual owner objects or active window")
        if (stats["owner_only_pages_at_admission"] != 64 or stats["verified_attention_outputs"] != 16
                or stats["selected_onload_bytes"] != 1280 or stats["close_batch_size"] != close_size):
            raise RuntimeError("unexpected workload, placement, retirement policy or verification result")
        runs.append(dict(workers=workers, close=close_size, trace=replay["trace_id"], wall=replay["wall_s"],
                         selected_bytes=stats["selected_onload_bytes"], published=stats["created_objects"],
                         verified=stats["verified_attention_outputs"], owner_only=stats["owner_only_pages_at_admission"],
                         deleted_keys=len(keys), calls=counts, publish_ms=stats["publish_ns"] / 1e6,
                         release_ms=stats["release_pool_ns"] / 1e6, sdk=stats["sdk"]))
    if len({r["trace"] for r in runs}) != 1:
        raise RuntimeError("access sequence changed across publication policies")
    return runs


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--owner-id", required=True)
    parser.add_argument("--consumer-id", required=True)
    args = parser.parse_args()
    print(json.dumps(probe(json.loads(args.config.read_bytes()), args.owner_id, args.consumer_id), indent=2))
