from dataclasses import replace
import unittest

from .ops import Completion, write_blocks
from .pool import Pool


class PoolTest(unittest.TestCase):
    def setUp(self):
        self.pool = Pool(window_bytes=4)

    def write(self, key, payload, owner=None):
        lease = self.pool.begin_write(key, len(payload), owner)
        fence = write_blocks(self.pool.bind(lease), payload)
        fence.complete()
        return self.pool.commit(lease, fence)

    def test_publish_requires_all_shards_and_committed_versions(self):
        required = ("kv", "indexer")
        lease = self.pool.begin_write("kv-A", 4, "remote")
        fence = write_blocks(self.pool.bind(lease), bytes.fromhex("10111213"))
        with self.assertRaises(RuntimeError):
            self.pool.commit(lease, fence)
        fence.complete()
        kv = self.pool.commit(lease, fence)
        with self.assertRaises(ValueError):
            self.pool.publish_manifest("A", {"kv": kv}, required)
        self.assertIsNone(self.pool.retain("A", required))
        indexer = self.write("aux-A", b"i", "local")
        refs = {"kv": kv, "indexer": indexer}
        with self.assertRaises(KeyError):
            self.pool.publish_manifest("A", dict(refs, kv=replace(kv, version=99)), required)
        self.pool.publish_manifest("A", refs, required)
        self.pool.publish_manifest("A", dict(refs), required)
        other = self.write("other", b"x", "remote")
        with self.assertRaises(ValueError):
            self.pool.publish_manifest("A", dict(refs, kv=other), required)
        self.assertEqual(self.pool.retain("A", required), refs)
        self.pool.drop("A")
        with self.assertRaises(RuntimeError):
            self.pool.drop("A")

    def test_pinned_window_lives_until_all_readers_drain(self):
        ref_a = self.write("A", b"AAAA", "local")
        ref_b = self.write("B", b"BBBB", "remote")
        a1 = self.pool.acquire_read(ref_a)
        a2 = self.pool.acquire_read(ref_a)
        read = Completion(lambda: bytes(self.pool.bind(a1)))
        with self.assertRaises(RuntimeError):
            self.pool.release(a1, read)
        self.assertEqual(read.complete(), b"AAAA")
        self.pool.release(a1, read)
        with self.assertRaises(RuntimeError):
            self.pool.bind(a1)
        with self.assertRaises(BufferError):
            self.pool.prefetch(ref_b).complete()
        self.assertEqual(self.pool.window_used, 4)
        with self.assertRaises(RuntimeError):
            self.pool.acquire_read(ref_b)
        # A failed but terminal gather no longer uses its source.
        failed = Completion(lambda: int("bad"))
        with self.assertRaises(ValueError):
            failed.complete()
        self.pool.release(a2, failed)
        arrival = self.pool.prefetch(ref_b)
        self.assertEqual(self.pool.remote_read_bytes, 0)
        with self.assertRaises(RuntimeError):
            self.pool.acquire_read(ref_b)
        arrival.complete()
        b = self.pool.acquire_read(ref_b)
        read_b = Completion(lambda: bytes(self.pool.bind(b)))
        self.assertEqual(read_b.complete(), b"BBBB")
        self.pool.release(b, read_b)
        self.pool.release(b, read_b)
        self.assertEqual(self.pool.local_read_bytes, 4)
        self.assertEqual(self.pool.remote_read_bytes, 4)
        self.assertEqual(self.pool.peak_window_bytes, 4)
        self.assertEqual(self.pool.window_used, 0)

    def test_abort_revokes_write_binding_and_does_not_publish(self):
        lease = self.pool.begin_write("A", 4, "local")
        with self.assertRaises(RuntimeError):
            self.pool.begin_write("A", 4, "local")
        fence = write_blocks(self.pool.bind(lease), b"late")
        self.pool.abort(lease)
        with self.assertRaises(ValueError):
            fence.complete()
        self.assertEqual(self.pool.window_used, 0)
        ref = self.write("A", b"okay", "local")
        self.assertEqual(self.write("A", b"okay", "local"), ref)

    def test_pool_chooses_owner_once_per_immutable_key(self):
        self.assertEqual(self.write("a", b"0").owner, "local")
        placement = {"a": "remote", "b": "local"}
        self.pool = Pool(window_bytes=4, placement=placement.__getitem__)
        first = self.write("a", b"123")
        self.assertEqual(first.owner, "remote")
        placement["a"] = "local"
        self.assertEqual(self.write("a", b"123"), first)
        self.assertEqual(self.write("a", b"123", "local"), first)
        placement["b"] = "unknown"
        with self.assertRaises(ValueError):
            self.pool.begin_write("b", 1)
        self.assertEqual(self.pool.window_used, 0)
