import hashlib
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import numpy as np

from hisparse_onload.multirail import Completion, MultiRailProvider, PostRejected, RailLimits
from hisparse_onload.ops import DrainedWriteError, DrainError
from hisparse_onload.routing import request_scope


class MemoryTransport:
    def __init__(self):
        self.data = bytes(range(128))
        self.digest = hashlib.sha256(self.data).hexdigest()
        self.capacity = RailLimits(32, 4, 8, True)
        self.sources = []
        self.post_hook = None
        self.cq_hook = None
        self.before_cq = None
        self.visibility_failure = False

    def limits(self, rail):
        return self.capacity

    def acquire_verified_source(self, key, size, digest):
        if (key, size, digest) != ("page", len(self.data), self.digest):
            raise PermissionError("unverified source")
        source = MemorySource(self)
        self.sources.append(source)
        return source


class MemorySource:
    def __init__(self, transport):
        self.transport = transport
        self.group = None
        self.released = False

    def prepare_group(self, destination, *, stream, rails):
        self.group = MemoryWrites(self.transport, destination, rails)
        return self.group

    def release(self):
        self.released = True


class MemoryWrites:
    def __init__(self, transport, destination, rails):
        self.transport = transport
        self.destination = destination
        self.rails = rails
        self.events = []
        self.posted = []
        self.delivered = []
        self.pending = {}
        self.new_bytes = {}
        self.fenced = False
        self.released = False

    def post(self, rail, wr_id, sges, dst_offset):
        assert rail in self.rails
        if self.transport.post_hook:
            self.transport.post_hook(self, rail, wr_id)
        data = b"".join(self.transport.data[start:start + size] for start, size in sges)
        self.events.append(("post", rail, wr_id))
        self.posted.append((rail, wr_id, sges, dst_offset))
        self.pending[wr_id] = Completion(wr_id, rail, len(data))
        self.new_bytes[dst_offset] = data

    def wait_completions(self, *, timeout_s):
        assert timeout_s > 0
        if self.transport.before_cq:
            self.transport.before_cq(self)
        self.events.append(("reap",))
        batch = list(reversed(self.pending.values()))
        if self.transport.cq_hook:
            batch = self.transport.cq_hook(batch)
        for cqe in batch:
            self.pending.pop(cqe.wr_id, None)
        self.delivered.extend(cqe.wr_id for cqe in batch)
        return batch

    def wait_visible(self, *, timeout_s):
        if self.transport.visibility_failure:
            raise TimeoutError("consumer did not see all writes")
        assert not self.pending and timeout_s > 0
        self.fenced = True
        for start, value in self.new_bytes.items():
            self.destination[start:start + len(value)] = value

    def release(self):
        self.released = True


class MultiRailTest(unittest.TestCase):
    def setUp(self):
        self.transport = MemoryTransport()

    def provider(self, rails=("p0", "p1"), **options):
        defaults = dict(stripe_threshold_bytes=8, max_wr_bytes=8, max_src_sge=4,
                        queue_depth=2, completion_timeout_s=5, profile=True)
        return MultiRailProvider(self.transport, rails, **{**defaults, **options})

    def test_field_depth_must_fit_every_device(self):
        self.transport.capacity = replace(self.transport.capacity, queue_depth=1)
        self.provider()
        with self.assertRaisesRegex(NotImplementedError, "queue depth"):
            self.provider(require_queue_depth=True)

    def prepare(self, provider, spans, dst=None):
        lease = provider.acquire_verified_device_read("page", len(self.transport.data), self.transport.digest)
        spans = np.array(spans, dtype=np.int64).reshape(-1, 3)
        dst = bytearray([255] * 80) if dst is None else dst
        lease.prepare_plan(dst, spans)
        return lease, dst, spans, self.transport.sources[-1]

    def test_diagnostic_control_timings_account_once_across_rails(self):
        with self.assertRaises(ValueError):
            self.provider(profile=False, time_control_calls=True)
        provider = self.provider(time_control_calls=True)
        lease, dst, spans, _ = self.prepare(provider, [(8, 0, 16)])
        done = lease.submit_gather(dst, spans)
        self.assertEqual(done.wait_visible(), 16)
        lease.release()
        snapshot = provider.stats()
        for key in ("source_acquire_ns", "export_and_bind_ns", "post_ack_ns",
                    "cq_wait_ns", "visibility_ns", "release_ns"):
            self.assertGreater(sum(counts.get(key, 0) for counts in snapshot.values()), 0, key)
        lease.release()
        self.assertEqual(snapshot, provider.stats())

    def test_two_devices_coalesce_sparse_sges_and_wait_for_all_reversed_cqes(self):
        provider = self.provider()
        slab = bytearray([255] * 32)
        view = memoryview(slab)[4:22]
        lease, dst, spans, source = self.prepare(
            provider, [(7, 1, 3), (24, 4, 2), (7, 10, 3), (54, 13, 2)], view
        )
        done = lease.submit_gather(dst, spans)
        group = source.group
        self.assertEqual(group.posted, [
            ("p0", 1, ((7, 3), (24, 2)), 1),
            ("p1", 2, ((7, 3), (54, 2)), 10),
        ])
        self.assertEqual(slab, bytes([255] * 32))
        with self.assertRaises(BufferError):
            lease.release()
        self.assertEqual(done.wait_visible(), 10)
        self.assertEqual(done.wait_visible(), 10)
        self.assertEqual(group.delivered, [2, 1])
        self.assertTrue(group.fenced)
        expected = bytearray([255] * 32)
        expected[5:10] = bytes([7, 8, 9, 24, 25])
        expected[14:19] = bytes([7, 8, 9, 54, 55])
        self.assertEqual(slab, expected)
        lease.release()
        lease.release()
        for name in ("p0", "p1"):
            self.assertEqual(provider.stats()[name], dict(posted_wrs=1, posted_bytes=5, posted_sges=2,
                                                         completed_wrs=1, completed_bytes=5, cq_errors=0,
                                                         cq_batches=1))

    def test_request_affinity_and_rotation_for_unlabelled_small_reads(self):
        provider = self.provider()
        def read(request=None):
            if request is None:
                lease, dst, spans, source = self.prepare(provider, [(2, 1, 3)])
            else:
                with request_scope(request):
                    lease, dst, spans, source = self.prepare(provider, [(2, 1, 3)])
            self.assertEqual(lease.submit_gather(dst, spans).wait_visible(), 3)
            lease.release()
            self.assertEqual(len(source.group.rails), 1)
            return source.group.rails[0]

        self.assertEqual([read(), read(), read()], ["p0", "p1", "p0"])
        routes = [read(f"request-{i}") for i in range(12)]
        self.assertEqual(routes, [read(f"request-{i}") for i in range(12)])
        self.assertEqual(set(routes), {"p0", "p1"})

    def test_single_connection_and_hardware_limits(self):
        self.transport.capacity = RailLimits(3, 1, 2, True)
        provider = self.provider(("p0",), max_wr_bytes=4, queue_depth=6)
        lease, dst, spans, source = self.prepare(provider, [(33, 16, 16)])
        done = lease.submit_gather(dst, spans)
        self.assertEqual(len(source.group.posted), 2)
        self.assertEqual(done.wait_visible(), 16)
        self.assertEqual(dst[16:32], bytes(range(33, 49)))
        self.assertEqual(provider.stats()["p0"]["posted_wrs"], 6)
        self.assertEqual(provider.stats()["p0"]["cq_batches"], 3)
        lease.release()

    def test_single_rail_error_drains_other_rail_and_preserves_diagnosis(self):
        provider = self.provider(max_wr_bytes=2, queue_depth=1)
        lease, dst, spans, source = self.prepare(provider, [(1, 2, 20)])
        group = source.group
        def fail_one(batch):
            return [replace(item, status=5) if item.rail == "p1" else item for item in batch]
        self.transport.cq_hook = fail_one
        done = lease.submit_gather(dst, spans)
        with self.assertRaisesRegex(DrainedWriteError, "p1 WR .*status 5"):
            done.wait_visible()
        self.assertEqual(len(group.posted), 2)
        self.assertEqual(set(group.delivered), {entry[1] for entry in group.posted})
        self.assertTrue(group.fenced)
        self.assertEqual(provider.stats()["p1"]["cq_errors"], 1)
        lease.release()
        self.assertTrue(source.released and group.released)

    def test_known_refusal_after_partial_submit_drains_without_replaying(self):
        def reject(group, rail, wr_id):
            if rail == "p1":
                raise PostRejected("port unavailable")
        self.transport.post_hook = reject
        lease, dst, spans, source = self.prepare(self.provider(), [(6, 2, 12)])
        done = lease.submit_gather(dst, spans)
        with self.assertRaisesRegex(DrainedWriteError, "port unavailable"):
            done.wait_visible()
        self.assertEqual([entry[0] for entry in source.group.posted], ["p0"])
        self.assertTrue(source.group.fenced)
        lease.release()
        self.assertTrue(source.released)

    def test_ambiguous_submit_keeps_both_bindings_and_lease(self):
        def unknown(group, rail, wr_id):
            if rail == "p1":
                raise OSError("lost reply")
        self.transport.post_hook = unknown
        lease, dst, spans, source = self.prepare(self.provider(), [(10, 0, 16)])
        with self.assertRaises(DrainError):
            lease.submit_gather(dst, spans)
        with self.assertRaises(BufferError):
            lease.release()
        self.assertEqual(len(source.group.pending), 1)
        self.assertFalse(source.released or source.group.released)

    def test_invalid_or_incomplete_cq_never_releases_or_cancels_out_bytes(self):
        def inconsistent(batch):
            return [replace(batch[0], completed_bytes=batch[0].completed_bytes - 1),
                    replace(batch[1], completed_bytes=batch[1].completed_bytes + 1)]
        for fn in (lambda batch: batch + [batch[0]], lambda batch: [],
                   lambda batch: [replace(batch[0], rail="other")],
                   lambda batch: [replace(batch[0], wr_id=99)], inconsistent):
            with self.subTest(fn=fn):
                self.transport.cq_hook = fn
                lease, dst, spans, source = self.prepare(self.provider(), [(10, 0, 16)])
                done = lease.submit_gather(dst, spans)
                with self.assertRaises(DrainError):
                    done.wait_visible()
                with self.assertRaises(DrainError):
                    done.wait_visible()
                with self.assertRaises(BufferError):
                    lease.release()
                self.assertFalse(source.group.fenced)

    def test_preflight_rejects_unaligned_parallel_capability_without_submission(self):
        self.transport.capacity = RailLimits(8, 2, 2, False)
        provider = self.provider()
        with self.assertRaises(NotImplementedError):
            self.prepare(provider, [(0, 0, 8)])
        self.assertIsNone(self.transport.sources[-1].group)

    def test_visibility_failure_and_short_completion(self):
        for short in (True, False):
            with self.subTest(short=short):
                self.transport.visibility_failure = not short
                if short:
                    self.transport.cq_hook = lambda batch: [replace(b, completed_bytes=0) for b in batch]
                else:
                    self.transport.cq_hook = None
                lease, dst, spans, source = self.prepare(self.provider(), [(1, 2, 16)])
                done = lease.submit_gather(dst, spans)
                if short:
                    with self.assertRaises(DrainedWriteError):
                        done.wait_visible()
                    lease.release()
                else:
                    with self.assertRaises(DrainError):
                        done.wait_visible()
                    with self.assertRaises(BufferError):
                        lease.release()

    def test_concurrent_groups_share_connection_credits(self):
        provider = self.provider(("p0",), queue_depth=1)
        first = self.prepare(provider, [(1, 3, 5)])
        second = self.prepare(provider, [(2, 1, 5)])
        entered = threading.Event()
        unblock = threading.Event()
        def before_cq(group):
            if group is first[3].group:
                entered.set()
                if not unblock.wait(2):
                    raise TimeoutError("test latch")
        self.transport.before_cq = before_cq
        def transfer(item):
            lease, dst, spans, source = item
            n = lease.submit_gather(dst, spans).wait_visible()
            lease.release()
            return n
        with ThreadPoolExecutor(max_workers=2) as pool:
            one = pool.submit(transfer, first)
            self.assertTrue(entered.wait(2))
            two = pool.submit(transfer, second)
            self.assertEqual(second[3].group.posted, [])
            unblock.set()
            self.assertEqual((one.result(3), two.result(3)), (5, 5))
        self.assertEqual(provider.stats()["p0"]["completed_wrs"], 2)

    def test_reverse_wait_across_groups_can_harvest_idle_credit(self):
        provider = self.provider(("p0",), queue_depth=1)
        lease1, dst1, spans1, source1 = self.prepare(provider, [(0, 3, 5)])
        done1 = lease1.submit_gather(dst1, spans1)
        lease2, dst2, spans2, source2 = self.prepare(provider, [(10, 0, 5)])
        done2 = lease2.submit_gather(dst2, spans2)
        self.assertFalse(source2.group.posted)
        self.assertEqual(done2.wait_visible(), 5)
        self.assertFalse(source1.group.fenced)
        self.assertEqual(done1.wait_visible(), 5)
        self.assertEqual(dst1[3:8], bytes(range(5)))
        self.assertEqual(dst2[:5], bytes(range(10, 15)))
        self.assertNotEqual(source1.group.posted[0][1], source2.group.posted[0][1])
        lease2.release()
        lease1.release()

    def test_stale_cqe_from_completed_group_rejected_on_new_group(self):
        provider = self.provider(("p0",))
        lease1, dst1, spans1, source1 = self.prepare(provider, [(0, 3, 5)])
        self.assertEqual(lease1.submit_gather(dst1, spans1).wait_visible(), 5)
        stale_id = source1.group.delivered[0]
        lease1.release()
        lease2, dst2, spans2, source2 = self.prepare(provider, [(10, 0, 5)])
        self.transport.cq_hook = lambda batch: [replace(batch[0], wr_id=stale_id)]
        with self.assertRaises(DrainError):
            lease2.submit_gather(dst2, spans2).wait_visible()
        self.assertFalse(source2.group.fenced)
        with self.assertRaises(BufferError):
            lease2.release()

    def test_rebinding_after_prepare_is_rejected_before_post(self):
        lease, dst, spans, source = self.prepare(self.provider(), [(1, 1, 5)])
        with self.assertRaisesRegex(ValueError, "original plan"):
            lease.submit_gather(dst, spans.copy())
        self.assertFalse(source.group.posted)
        lease.release()
        self.assertTrue(source.group.released and source.released)


if __name__ == "__main__":
    unittest.main()
