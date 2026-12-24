from hashlib import sha256
from mmap import PAGESIZE
import os
from threading import Event
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload.append_log import AppendWriter
from hisparse_onload.ops import DrainError
from .r9_append_loopback import LoopbackProvider, Writer, Window, replay
from .r9_private_loopback import setup
from . import residency_matched as matched, residency_matrix as matrix
from .test_residency_breakdown import _capture
from .r9_fusion_grid import grid


class DecodeAppendTests(TestCase):
    def test_matrix_receipts_with_synthetic_device_counters(self):
        args = dict(requests=4, steps=12, context_rows=8, layers=2, page_rows=4, heads=1, head_dim=2,
                    topk=4, hot_rows=4, pattern="window", locality_rows=4, layout="split-kv",
                    cache_warmup_steps=1, max_active=2, batch_size=2, decode_writeback=True)
        policy = grid("smoke", args, write="append-owner", append_chunk_steps=5)["joined"]
        plan = matched.plan("smoke", group="strategy", read_matrix="pull", policies=policy, workload=args)
        self.assertEqual(plan["read_capacity"]["objects"], 16)
        for arm in plan["arms"]:
            route = "staged" if arm == "pull-host" else "required"
            with patch.dict(os.environ, HISPARSE_REPLAY_BATCH_INDEX="1"):
                data, run, _ = replay(route, "owner", queue=False)
            capture, _ = _capture(plan, "check", arm)
            capture.update(mode=route, read_capacity=plan["read_capacity"], layer_trace_enabled=False,
                           decode_writeback=True, data=data, max_active=2, batch_size=2, replay=run,
                           holder_target=False, read_capabilities=dict(backend="datasystem", device="cuda",
                           route=route, intervals="pull", durable=False, host_fill="none"))
            if route == "required":
                target = data["gpu_target"]
                live = dict(pull_bar1_registrations=1, pull_bar1_windows=1, pull_bar1_registered_bytes=target["bytes"])
                target.update(pre_registered=True, prepare_ns=12, admission=live, active=live,
                              after_close=dict(pull_bar1_windows=0, pull_bar1_registered_bytes=0))
            else:
                tx = data["transfer"]
                tx["pull_joined_cuda_kernels"] = tx["pull_joined_tiles"]
                tx["pull_joined_cuda_fallbacks"] = 0
            with self.assertRaisesRegex(ValueError, "hardware append"):
                matrix.validate(capture, plan, "check", arm)
            data["append"].update(hardware=True, d2h_calls=48)
            row = matrix.validate(capture, plan, "check", arm)
            self.assertEqual(row["pull_append_selected_bytes"], 704)
            self.assertEqual(row["pull_retired_objects"], 32)

    def test_prompt_layout_does_not_change_append_bytes(self):
        for layout in ("linear", "padded", "head-major", "plane-major", "split-kv"):
            for route in ("staged", "required"):
                with self.subTest(route=route, layout=layout):
                    data, _, _ = replay(route, "owner", layout=layout)
                    self.assertEqual(data["append"]["verified_bytes"], 768)
                    self.assertEqual(data["verified_attention_outputs"], 96)
                    self.assertEqual(data["transfer"]["pull_append_read_bytes"], 704)

    def test_steady_decode(self):
        for route in ("staged", "required"):
            for policy in ("owner", "private"):
                with self.subTest(route=route, policy=policy), patch.dict(os.environ, HISPARSE_APPEND_WORKERS="2"):
                    events = []
                    data, _, link = replay(route, policy, events=events)
                    stats = data["append"]
                    self.assertEqual(stats["written_bytes"], 768)
                    self.assertEqual(stats["verified_bytes"], 768)
                    self.assertEqual(stats["sealed_bytes"], 768 if policy == "owner" else 0)
                    self.assertEqual(stats["parallel_batches"], 24)
                    self.assertEqual(stats["writes"], stats["wrs"])
                    self.assertEqual(stats["wrs"], stats["completions"])
                    self.assertEqual(stats["reservations"], 4)
                    self.assertEqual(stats["releases"], 4)
                    self.assertEqual(stats["control_calls"], 20 if policy == "owner" else 8)
                    self.assertEqual(sum(link.tx.append_provider.operations.values()), stats["control_calls"])
                    self.assertEqual(stats["step_rpcs"], 0)
                    self.assertEqual(stats["peak_remote_bytes"], 2*PAGESIZE)
                    self.assertEqual(stats["peak_local_bytes"], 32)
                    self.assertEqual(stats["local_live_bytes"] + stats["remote_live_bytes"], 0)
                    self.assertEqual(link.tx.append_provider.arena.stats()["live_leases"], 0)
                    self.assertEqual(data["append_read_rows"], 88)
                    self.assertEqual(data["transfer"]["pull_append_read_bytes"], 88*8)
                    self.assertEqual(data["verified_attention_outputs"], 96)
                    self.assertEqual(data["transfer"].get("pull_write_prepare_calls", 0), 0)
                    self.assertEqual(data.get("decode_commits", 0), 0)
                    self.assertEqual(sum(e.get("append_delta", {}).get("writes", 0) for e in events), 48)

    def test_slow_seal_does_not_block_next_step(self):
        sealed, later = Event(), Event()

        class Slow(LoopbackProvider):
            def seal(self, scope, generation, offset, size):
                if not offset:
                    sealed.set()
                    if not later.wait(5):
                        raise AssertionError("the next step waited for an owner commit")
                return super().seal(scope, generation, offset, size)

        original = Writer.write

        def write(writer, spans, *, generation):
            if writer.written_bytes == 2*16:
                if not sealed.wait(5):
                    raise AssertionError("no background seal")
                later.set()
            return original(writer, spans, generation=generation)

        with patch.object(Writer, "write", write):
            data, _, _ = replay("required", "owner", provider=Slow, chunk=2, depth=1)
        self.assertTrue(later.is_set())
        self.assertEqual(data["append"]["peak_pending"], 1)
        self.assertEqual(data["append"]["sealed_bytes"], 768)

    def test_last_row_corruption(self):
        original = Writer.write

        def corrupt(w, spans, **kw):
            result = original(w, spans, **kw)
            if w.written_bytes == w.view.source_bytes[0]:
                w.view.regions[0].array[w.written_bytes-1] ^= 1
            return result

        with patch.object(Writer, "write", corrupt), self.assertRaisesRegex(AssertionError, "prefix differs"):
            replay("staged", "private")

    def test_partial_batch_has_no_readable_step(self):
        journal = AppendWriter.journal
        admitted = []

        def register(p, writer):
            item = journal(p, writer)
            admitted.append(item)
            if len(admitted) == 2:
                item.binding.writer.write = Mock(side_effect=PermissionError("expired"))
            return item

        with patch.object(AppendWriter, "journal", register), self.assertRaisesRegex(PermissionError, "expired"):
            replay("required", "private")
        self.assertEqual([j.committed for j in admitted], [0, 0])
        self.assertTrue(all(j.closed for j in admitted))

    def test_watermarks_and_identity(self):
        original = AppendWriter.journal
        inspected = []

        def register(p, writer):
            j = original(p, writer)
            with self.assertRaises(IndexError):
                j.items(0, 0, None, 0)
            with self.assertRaises(PermissionError):
                j.read([(0, 0, 0, 1)], None, kind="gpu", stream=None)
            with self.assertRaises(PermissionError):
                j.check_owner(object(), writer.pull)
            inspected.append(j)
            return j

        with patch.object(AppendWriter, "journal", register):
            replay("required", "owner")
        for j in inspected:
            with self.assertRaises(PermissionError):
                j.items(0, 0, None, 0)

    def test_failed_background_commit_aborts(self):
        class Broken(LoopbackProvider):
            def seal(self, *args):
                raise RuntimeError("lost seal")

        with self.assertRaisesRegex(RuntimeError, "lost seal"):
            replay("required", "owner", provider=Broken, chunk=2)

    def test_reject_invalid_config(self):
        with self.assertRaises(ValueError):
            replay("required", "owner", depth=0)
        with self.assertRaises(ValueError):
            replay("required", "owner", chunk=0)
        with patch.dict(os.environ, HISPARSE_DELTA_BYTES="31"), self.assertRaises(ValueError):
            replay("staged", "private")


class ControlTests(TestCase):
    def setUp(self):
        with patch.dict(os.environ, HISPARSE_PRIVATE_DATA_RECEIPT="1"):
            self.channel, root = setup(bound=True)
        self.addCleanup(self.channel.tx.close)
        request = root.private_request()
        self.addCleanup(request.close)
        self.scope = request.store._source_scope
        self.p = LoopbackProvider(self.channel)
        self.channel.peers.add(self.scope)

    def reserve(self, mode="private"):
        return self.p._call(self.scope, "reserve", size=256, mode=mode)["generation"]

    def release(self, g):
        self.p.release(self.scope, g, 0, verify=False, abort=True)

    def test_foreign_scope_duplicate_and_stale_release(self):
        p = self.p
        with self.assertRaises(PermissionError):
            p._call(self.scope[:-2]+"xy", "reserve", size=1, mode="private")
        g = self.reserve()
        with self.assertRaises(PermissionError):
            self.reserve()
        with self.assertRaises(PermissionError):
            p.seal(self.scope, g, 0, 10)
        self.release(g)
        fresh = self.reserve()
        self.assertGreater(fresh, g)
        with self.assertRaises(PermissionError):
            self.release(g)
        self.release(fresh)

    def test_unfenced_disconnect_never_reuses_memory(self):
        g = self.reserve()
        with self.assertRaises(DrainError):
            self.p.server.disconnect(fenced=False)
        self.assertEqual(self.p.arena.stats()["quarantined_slots"], 1)
        with self.assertRaises(PermissionError):
            self.release(g)
        self.p.server.disconnect(fenced=True)
        self.assertEqual(self.p.arena.stats()["live_leases"], 0)

    def test_retry_seal_ack_and_no_holes(self):
        g = self.reserve("owner")
        p = self.p
        with self.assertRaises(PermissionError):
            p.seal(self.scope, g, 1, 1)
        digest = p.seal(self.scope, g, 0, 64)
        self.assertEqual(digest[0], sha256(bytes(64)).hexdigest())
        self.assertEqual(p.seal(self.scope, g, 0, 64), digest)
        with self.assertRaises(PermissionError):
            p.seal(self.scope, g, 0, 63)
        with self.assertRaises(ValueError):
            p.release(self.scope, g, 128, verify=True, abort=False)
        p.release(self.scope, g, 64, verify=True, abort=False)
        self.assertFalse(self.channel.kv.objects)

    def test_failed_grant_rollback_stays_quarantined(self):
        class Bad(Window):
            def __init__(self, *a, **kw):
                super().__init__(*a, **kw)
                self.ticket.to_dict = Mock(side_effect=ValueError("bad descriptor"))
                self.close = Mock(side_effect=[BufferError("unknown drain"), None])

        self.p.server.open_window = Bad
        with self.assertRaises(DrainError):
            self.reserve()
        self.assertEqual(self.p.arena.stats()["quarantined_slots"], 1)
        self.p.server.disconnect(fenced=True)
        self.assertEqual(self.p.arena.stats()["live_leases"], 0)
