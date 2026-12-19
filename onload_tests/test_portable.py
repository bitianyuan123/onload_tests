import json
import unittest
from dataclasses import replace
from hashlib import sha256
from random import Random
from types import SimpleNamespace

from hisparse_onload import PageTransfer, ReadPolicy, RowLayout, Segment, ShardLayout, gather_rows, write_blocks
from hisparse_onload.portable import PageSchema
from hisparse_onload.testing import fixture_store, load_test_sdk
from onload_tests.sparse_layouts import _IntervalKV


def schema(*shards, compression=1):
    return PageSchema(sha256(b"model-v1").hexdigest(), 0, 2, 7, compression, shards)


def split_kv():
    return schema(*(ShardLayout(role, "u8", (2, 4), RowLayout.linear(4, 8)) for role in ("V", "K")))


class PortablePages(unittest.TestCase):
    def test_canonical_storage_and_prefix_vectors(self):
        storage = split_kv()
        record = json.loads(json.dumps(storage.to_dict()))
        record["shards"].reverse()
        self.assertEqual(PageSchema.from_dict(dict(reversed(list(record.items())))), storage)
        self.assertEqual(storage.fingerprint, "8dbbd00870a8962d2d7d9c21b3277a867061e7e451a6956d71e17c14f4cba2a8")
        key = storage.page_key("prefix:4")
        self.assertEqual(key, "hp1.3d6c590a954e755a117cea5c04cad396675ea8a795a3c2e77fe2a428adeb083e")
        self.assertNotEqual(key, storage.page_key("prefix:8"))
        with self.assertRaises(ValueError):
            storage.page_key("")

    def test_admission_shares_only_verified_immutable_geometry(self):
        src = split_kv()
        refs = {role: SimpleNamespace(size=32) for role in ("K", "V")}
        first, second = src.bind_manifests(src, [refs, refs.copy()])
        self.assertIs(first[1], second[1])
        with self.assertRaises(TypeError):
            first[1]["K"] = None
        for invalid in ({"K": refs["K"]}, dict(refs, V=SimpleNamespace(size=31)), dict(refs, V=None)):
            with self.assertRaises(ValueError):
                list(src.bind_manifests(src, [refs, invalid]))

    def test_strict_wire_format_and_geometry(self):
        storage = split_kv()
        for delta in (dict(version=2), dict(version=True), dict(layer=-1), dict(tp_rank=2), dict(tp_size=0),
                      dict(tp_rank=False), dict(model_digest="v1"), dict(compression=0), dict(compression=1 << 62),
                      dict(shards=[]), dict(address=0)):
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                PageSchema.from_dict({**storage.to_dict(), **delta})
        for delta in (dict(version=True), dict(page_rows=3), dict(role="V"), dict(row_shape=[8, False]),
                      dict(page_bytes=31), dict(row_shape=[2, 5]), dict(segments=[[0, 8, 8], [4, 8, 4]])):
            record = storage.to_dict()
            record["shards"][0].update(delta)
            with self.subTest(delta=delta), self.assertRaises(ValueError):
                PageSchema.from_dict(record)

    def test_same_size_is_not_compatibility(self):
        storage = split_kv()
        k, v = storage.shards
        for delta in (dict(model_digest="a" * 64), dict(tp_rank=1), dict(tp_size=3), dict(layer=8),
                      dict(compression=4), dict(shards=(k,)), dict(shards=(k, replace(v, role="index"))),
                      dict(shards=(k, replace(v, encoding="int8"))), dict(shards=(k, replace(v, row_shape=(8,)))),
                      dict(shards=tuple(replace(s, layout=RowLayout.linear(3, 8, 32)) for s in (k, v)))):
            with self.subTest(delta=delta):
                target = replace(storage, **delta)
                self.assertNotEqual(storage.page_key("p"), target.page_key("p"))
                with self.assertRaises(ValueError):
                    storage.read_layouts(target, "K", 32)
        for role, size in (("Q", 32), ("K", 31), ("V", 33), ("K", 32.0)):
            with self.assertRaises(ValueError):
                storage.read_layouts(storage, role, size)
        ref = SimpleNamespace(size=32)
        for refs in ({"K": ref}, {"K": ref, "V": ref, "Q": ref}, {"K": ref, "V": SimpleNamespace(size=1)}):
            with self.assertRaises(ValueError):
                storage.bind_manifest(storage, refs)

    def test_c8_hma_page_gap_and_layer_offset(self):
        width = 656
        shard = ShardLayout("KV", "ascend-c8-int8-le-v1", (576,), RowLayout.linear(128, width))
        storage = schema(shard)
        hot = schema(replace(shard, layout=RowLayout.linear(128, width, 132 * width)))
        self.assertNotEqual(storage.fingerprint, hot.fingerprint)
        with self.assertRaises(ValueError):
            storage.read_layouts(schema(replace(shard, encoding="ascend-c8-e4m3fn-le-v1")), "KV", 128 * width)
        with self.assertRaises(ValueError):
            schema(replace(shard, layout=RowLayout.linear(128, 655)))
        raw = Random(8).randbytes(128 * width)
        backing = bytearray([0xA5]) * ((1 + 132 + 128 + 1) * width)
        expected = backing.copy()
        src, dst = storage.read_layouts(hot, "KV", len(raw))
        pairs = [(127, 0), (1, 127), (0, 128), (7, 255)]
        result = gather_rows(raw, memoryview(backing)[width:-width], src, dst, pairs)
        result.wait()
        for (row, _), physical in zip(pairs, (0, 127, 132, 259), strict=True):
            pos = (1 + physical) * width
            expected[pos:pos+width] = raw[row*width:(row+1)*width]
        self.assertEqual(result.copied_bytes, 4 * width)
        self.assertEqual(backing, expected)

    def test_c4_verified_sparse_read_and_reverse_write_with_crossed_segment_boundaries(self):
        shard = ShardLayout("KV", "dsv4-e4m3-ue8m0-le-v1", (512,),
                            RowLayout(64, 37440, (Segment(0, 576, 576), Segment(36864, 8, 8))))
        storage = schema(shard, compression=4)
        hot = schema(replace(shard, layout=RowLayout(64, 600 * 64,
                                                     (Segment(0, 600, 448), Segment(449, 600, 136)))), compression=4)
        self.assertEqual(storage.page_tokens, 256)
        raw = Random(4).randbytes(37440)
        store = load_test_sdk().HiSparseStore(_IntervalKV(), 1 << 20, profile=True, sparse_chunk_bytes=576,
                                              sparse_index_max_bps=0)
        ref = store.put("c4", raw)
        src, dst = storage.read_layouts(hot, "KV", ref.size)
        self.assertEqual([s.length for s in src.segments], [448, 128, 8])
        pairs = [(63, 0), (0, 3)]
        output = bytearray([0xA5]) * dst.page_bytes
        expected = output.copy()
        tx = PageTransfer(store, read_policy=ReadPolicy("sparse"), profile=True)
        tx.gather_batch([(ref, output, src, dst, pairs)])
        self.assertEqual(store.window_used, 0)
        self.assertEqual(tx.stats()["read_selected_bytes"], 2 * 584)
        self.assertLess(store.profile_snapshot()["materialized_bytes"], len(raw))
        restored = bytearray([0x7B]) * len(raw)
        original = restored.copy()
        write_blocks(output, restored, dst, src, [(slot, row) for row, slot in pairs]).wait()
        for row, slot in pairs:
            value, scale, target = row*576, 36864 + row*8, slot*600
            expected[target:target+448] = raw[value:value+448]
            expected[target+449:target+585] = raw[value+448:value+576] + raw[scale:scale+8]
            original[value:value+576] = raw[value:value+576]
            original[scale:scale+8] = raw[scale:scale+8]
        self.assertEqual(output, expected)
        self.assertEqual(restored, original)

    def test_manifest_to_interleaved_kv_reuses_store_prefix(self):
        storage = split_kv()
        hot = schema(*(replace(s, layout=RowLayout(4, 64, (Segment(i * 8, 16, 8),)))
                       for i, s in enumerate(storage.shards)))
        key = storage.page_key("prefix:4")
        store = fixture_store(4096)
        raw = {"K": bytes(range(32)), "V": bytes(range(32, 64))}
        refs = dict(zip(raw, store.put_batch(raw.items()), strict=True))
        store.publish_manifest(key, refs, op_id="publish", required_roles=set(raw))
        self.assertEqual(store.resolve([hot.page_key("prefix:4")]), [None])
        tx = PageTransfer(store)
        snapshot = store.resolve_snapshot([key])
        for _ in range(2):
            with snapshot.retain(key) as held:
                bound = storage.bind_manifest(hot, held)
                out = bytearray(64)
                tx.gather_batch([(held[role], out, *bound[role], [(3, 1)]) for role in raw])
                self.assertEqual(out, bytes(16) + raw["K"][24:] + raw["V"][24:] + bytes(32))
        self.assertEqual(store.window_used, 0)
