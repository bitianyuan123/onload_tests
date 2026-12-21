import json
import os
import random
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np
import torch

from hisparse_onload import DrainError, PageTransfer
from hisparse_onload.lab_direct import COUNTERS, DirectSession, Owner
from hisparse_onload.lab_ranges import C4, DirectGather, plan_c4
from hisparse_onload.ops import _quarantined
from hisparse_onload.testing import load_test_sdk

from . import lab_review, lab_staged as lab
from .staged_c4_probe import _PackedKV
from .staged_c4_sweep import settings


class _CPUConsumer:
    def __init__(self, device=None, mapped=False):
        assert not mapped

    def copy(self, source, destination, plan, stream):
        for offset, out, length in plan.scatter:
            destination[out:out + length].copy_(source[offset:offset + length])
        return {}


class _ResidentKV(_PackedKV):
    def get_object_locations(self, keys):
        return [(len(self.objects[k]), ["owner"]) for k in keys]


def _store(_=None):
    namespace = "lab-" + "a" * 32
    store = load_test_sdk().HiSparseStore(_ResidentKV(), C4.page_bytes * 4, integrity_mode="standard",
                                          namespace=namespace, profile=True)
    store._lab_namespace = namespace
    return store


class _MemoryEndpoint:
    info = "local"

    def __init__(self):
        self.regions = {}

    def register(self, data, kind):
        if isinstance(data, torch.Tensor):
            data = data.numpy()
        key = str(id(data))
        region = SimpleNamespace(wire=key, size=len(data), data=data, close=lambda: None)
        self.regions[key] = region
        return region

    def imported(self, wire, size, kind):
        assert self.regions[wire].size == size
        return self.regions[wire]

    def transfer(self, read, sources, destination, ranges, *, offset=0, capacity=None):
        out = memoryview(destination.data)[offset:][:capacity]
        for i, offset, dst, n in ranges:
            source = sources[i]
            start = source.offset + offset
            out[dst:dst + n] = source.region.data[start:start + n]
        stats = dict.fromkeys(COUNTERS, 0)
        stats.update(bytes=sum(int(r[3]) for r in ranges), wr_count=len(ranges), cqe_count=len(ranges))
        return stats

    def connect(self, peer):
        assert peer == self.info

    def visible(self):
        pass

    def close(self):
        pass


def _local_session(path, store, mode):
    cfg = dict(owner_id="owner", slab_bytes=1 << 20, source="borrow" if mode == "read" else "arena")
    endpoint = _MemoryEndpoint()
    owner_store = type(store)(store._writer, C4.page_bytes * 66, namespace=store._lab_namespace,
                              integrity_mode="standard")
    owner = Owner(cfg, owner_store, endpoint, mode)

    def exchange(payload):
        if payload[:1] != b"W" and "namespace" in json.loads(payload):
            return owner.start(json.loads(payload))
        return owner.dispatch(payload)

    channel = SimpleNamespace(exchange=exchange, close=lambda: None)
    return DirectSession(cfg, store._lab_namespace, mode, channel, endpoint,
                         torch.empty(cfg["slab_bytes"], dtype=torch.uint8))


class DirectRangeTest(unittest.TestCase):
    def setUp(self):
        self.store = _store()
        self.tx = PageTransfer(self.store, profile=True)
        self.session = _local_session(None, self.store, "read")
        self.gather = DirectGather(self.store, self.session, _CPUConsumer(), "exact")
        self.pages = []

    def page(self):
        owner = self.store.private_request()
        data = random.Random(len(self.pages)).randbytes(C4.page_bytes)
        ref = owner.store.put("page", data)
        page = SimpleNamespace(transfer=self.tx.for_store(owner.store), owner=owner, ref=ref, users=1)
        self.pages.append(page)
        return page

    def tearDown(self):
        self.gather.close()
        for page in self.pages:
            page.owner.close()
        self.assertFalse(self.store.window_used)

    def test_compact_offsets_holes_padding_and_aliases(self):
        first, second = self.page(), self.page()
        self.gather.prepare([first, first, second])
        self.assertEqual(len(self.session.table), 2)
        groups = [(first, [(2, 512), (63, 61), (0, 64)]), (second, [(8, 0), (9, 65)]),
                  (first, [(2, 1)])]
        for policy in ("exact", "scale-span"):
            self.gather.policy = policy
            dst = torch.full((9 * C4.page_bytes,), 0xF2, dtype=torch.uint8)
            self.gather.gather([(p.transfer, None, (p.ref, dst, C4, C4, pairs)) for p, pairs in groups], stream=None)
            expected = bytearray([0xF2]) * dst.numel()
            for p, pairs in groups:
                for i, j in pairs:
                    for seg in C4.segments:
                        pos = (j // 64) * C4.page_bytes + seg.offset + seg.length * (j % 64)
                        source = seg.offset + i * seg.length
                        expected[pos:pos + seg.length] = self.store._writer.objects[p.ref.key][source:source + seg.length]
            self.assertEqual(dst.numpy().tobytes(), expected)
            self.assertFalse(self.session.active)
            self.assertEqual(self.tx.stats()["read_direct_ranges"], 7 if policy == "exact" else 12)
        self.assertEqual(self.tx.stats()["read_selected_bytes"], 2 * 6 * 584)
        self.assertEqual(self.session.stats()["direct_bytes"], 2 * 5 * 584 + 61 * 8)

    def test_invalid_and_retired_sources_never_post(self):
        page = self.page()
        self.gather.prepare([page])
        page.users = 2
        self.gather.retire(page)
        self.assertIn(page.ref, self.session.table)
        page.users = 1
        self.gather.retire(page)
        self.assertFalse(page.transfer.store._active)
        replacement = self.page()
        self.gather.prepare([replacement])
        dst = torch.zeros(C4.page_bytes, dtype=torch.uint8)
        with self.assertRaises(ValueError):
            self.gather.gather([(page.transfer, None, (page.ref, dst, C4, C4, [(0, 0)]))], stream=None)
        for pairs in ([(0, 2), (1, 2)], [(64, 0)], [(1, 64)], [(3, 513)], [(0, -1)], []):
            with self.assertRaises(ValueError):
                plan_c4([(replacement.ref, pairs)], len(dst), "exact")
        self.assertEqual(self.session.stats()["direct_transfers"], 0)

    def test_phase_trace_and_slot_separation(self):
        page = self.page()
        self.gather.prepare([page])
        dst = torch.zeros(C4.page_bytes, dtype=torch.uint8)
        reads = [(page.transfer, None, (page.ref, dst, C4, C4, [(0, 1)]))]
        self.assertIsNone(self.gather.trace)
        self.gather.trace = []
        self.gather.gather(reads, stream=None)
        events = self.gather.trace
        self.assertEqual([event[0] for event in events], ["c4_plan", "direct_visible", "scatter_host"])
        times = [t for _, begin, end in events for t in (begin, end)]
        self.assertEqual(times, sorted(times))

    def test_unknown_gpu_retains_registered_destination(self):
        page = self.page()
        self.gather.prepare([page])
        dst = torch.zeros(C4.page_bytes, dtype=torch.uint8)
        with patch.object(self.gather.consumer, "copy", side_effect=DrainError), self.assertRaises(DrainError):
            self.gather.gather([(page.transfer, None, (page.ref, dst, C4, C4, [(1, 0)]))], stream=None)
        self.assertTrue(self.session.active)
        self.assertIs(_quarantined.pop()[0], self.gather)
        self.session.release_buffer()

    def test_route_and_evidence_guards(self):
        flags = ["--lab-root", ".", "--vllm-root", ".", "--out", ".", "--device", "cuda", "--config", "ds",
                 "--owner-id", "b", "--consumer-id", "a", "--placement", "remote", "--direct-config", "config"]
        for arm in lab._DIRECT:
            args = lab.arguments([*flags, "--arm", arm, "--mapped"])
            self.assertEqual(lab._options(args)["HISPARSE_INTEGRITY_MODE"], "standard")
            args.placement = "replica"
            with self.assertRaises(lab.ProbeError):
                lab._options(args)
            args.placement, args.direct_config = "remote", None
            with self.assertRaises(lab.ProbeError):
                lab._options(args)
        with self.assertRaises(lab.ProbeError):
            lab._options(lab.arguments([*flags, "--arm", "page"]))
        counts = dict(direct_transfers=1, read_submits=1, direct_metadata_hits=1, direct_wr_count=2, direct_cqe_count=2,
                      direct_bytes=584, read_direct_planned_bytes=584)
        lab._check_direct("urma-read", counts)
        lab._check_direct("urma-write", dict(counts, direct_write_requests=1, direct_control_calls=1))
        for change in (dict(direct_control_calls=1), dict(direct_cqe_count=1), dict(direct_bytes=100),
                       dict(read_native_calls=1), dict(direct_prepare_calls=1)):
            with self.assertRaises(lab.ProbeError):
                lab._check_direct("urma-read", dict(counts, **change))

    @unittest.skipUnless(os.getenv("HISPARSE_LAB_ROOT") and os.getenv("HISPARSE_VLLM_ROOT"), "requires Lab sources")
    def test_cpu_replay_with_private_owner_replacement(self):
        flags = ["--lab-root", os.environ["HISPARSE_LAB_ROOT"], "--vllm-root", os.environ["HISPARSE_VLLM_ROOT"],
                 "--sequence", "decode", "--steps", "8", "--verify-reclaim", "--out", "."]
        baseline = None
        for arm, policy, size in (("urma-read", "exact", 63072), ("urma-write", "scale-span", 68168)):
            a = lab.arguments([*flags, "--arm", arm, "--direct-policy", policy])
            switches = lab._options(lab.arguments([*flags, "--arm", "exact"]))
            switches.update(HISPARSE_PACKED_INTERVALS="0")
            with (patch("hisparse_onload.lab_direct.open_direct", _local_session), patch.object(lab, "_store", _store),
                  patch("hisparse_onload.lab_ranges.C4Consumer", _CPUConsumer),
                  settings(switches), torch.inference_mode(), lab.source_tree(a.lab_root, a.vllm_root) as source):
                seq, pairs, pins, layer, fixture, _, decode = source
                resolver = lab.Resolver(None, True)
                work = seq.Sequence({"probe": {"fixture": fixture}}, (lab.ops, None, None, layer),
                                    resolver, decode, "cpu", {})
                result, rows, _ = lab._arm(a, seq, work, resolver, pairs, pins)
            lab._check_direct(arm, result["totals"])
            lab._check_direct_lifetime(result)
            review = lab_review._direct_report(rows, result)
            self.assertEqual(review["incremental_totals"]["direct_prepare_calls"], 2)
            self.assertEqual(review["step_timing_ns"]["read_direct_plan_ns"]["samples"], 8)
            self.assertEqual(result["direct_after_close"]["direct_prepare_calls"], 3)
            self.assertEqual([row["step"] for row in rows if row.get("direct_update")], [4, 8])
            self.assertEqual(rows[7]["direct_update"]["direct_retire_calls"], 1)
            self.assertEqual(result["direct_after_close"]["direct_retire_calls"], 1)
            self.assertEqual(result["reclaim"]["remaining"], 0)
            self.assertEqual(rows[1]["metrics"]["direct_bytes"], size)
            self.assertEqual(rows[1]["metrics"]["read_direct_ranges"], 184 if policy == "exact" else 120)
            if baseline is not None:
                self.assertEqual(result["output_sha256"], baseline)
            baseline = result["output_sha256"]

    def test_adaptive_preserves_scatter_and_caps_overread(self):
        rng = random.Random(275)
        page = self.page()
        for _ in range(64):
            rows = rng.sample(range(64), rng.randrange(1, 65))
            items = [(page.ref, list(zip(rows, range(len(rows)))))]
            exact = plan_c4(items, 37440, "exact")
            previous = len(exact.ranges)
            data = self.store._writer.objects[page.ref.key]
            for bps in (0, 50, 500, 1000, 10000):
                plan = plan_c4(items, 37440, "adaptive", overread_bps=bps)
                self.assertLessEqual(len(plan.ranges), previous)
                previous = len(plan.ranges)
                self.assertEqual(plan.useful, exact.payload)
                self.assertLessEqual((plan.payload - plan.useful) * 10000, bps * plan.useful)
                if not bps:
                    np.testing.assert_array_equal(plan.ranges, exact.ranges)
                compact = b"".join(data[s:s+n] for _, s, _, n in plan.ranges)
                for start, target, n in plan.scatter:
                    scale = target >= 36864
                    slot = (target - 36864) // 8 if scale else target // 576
                    src = 36864 + 8 * rows[slot] if scale else 576 * rows[slot]
                    self.assertEqual(compact[start:start+n], data[src:src+n])

    def test_unconfirmed_dma_blocks_retire_close_and_reuse(self):
        page = self.page()
        self.gather.prepare([page])
        with patch.object(self.session.endpoint, "transfer", side_effect=DrainError):
            with self.assertRaises(DrainError):
                self.session.transfer([page.ref], [(0, 0, 0, 8)])
        self.assertIs(_quarantined.pop(), self.session)
        with self.assertRaises(DrainError):
            self.session.retire(page.ref)
        with self.assertRaises(DrainError):
            self.session.transfer([page.ref], [(0, 0, 0, 8)])
        with self.assertRaises(DrainError):
            self.session.close()
        self.assertIn(page.ref, self.session.table)
        self.session.fault = False  # No WR was posted by this failing test double.


class ConsumerSubmitTest(unittest.TestCase):
    def test_fused_split_and_mapped_submission(self):
        from contextlib import nullcontext
        from unittest.mock import Mock
        from hisparse_onload.lab_ranges import C4Consumer

        stream = SimpleNamespace(device=torch.device("cpu"), cuda_stream=9)
        ref = Mock(size=C4.page_bytes)
        plan = plan_c4([(ref, [(2, 3), (10, 7)])], C4.page_bytes, "exact")
        total = plan.payload + 24 * len(plan.scatter)
        slab = torch.full((total * 2,), 171, dtype=torch.uint8)
        window = slab[total:]
        source = window[:plan.payload]
        source.fill_(19)
        dst = torch.zeros(C4.page_bytes, dtype=torch.uint8)
        with (patch.object(torch.Tensor, "is_pinned", return_value=True),
              patch.object(torch.cuda, "device", return_value=nullcontext()),
              patch.object(torch.cuda, "stream", return_value=nullcontext()),
              patch.object(torch.cuda, "is_current_stream_capturing", return_value=False)):
            for mode, calls in (("normal", 2), ("fused", 1), ("mapped", 0)):
                c = C4Consumer.__new__(C4Consumer)
                c.mapped = mode == "mapped"
                c.device = stream.device
                c.plan = torch.empty((32, 3), dtype=torch.int64)
                c.host = c.plan.numpy()
                c.device_plan = torch.empty_like(c.plan)
                c.payload = torch.zeros(total, dtype=torch.uint8)
                c.kernel, c.done, c.timing = Mock(return_value=0), Mock(), (Mock(), Mock())
                c.bind_slot(None)
                if mode == "fused":
                    c.bind_slot(window[:-8])
                    with self.assertRaises(ValueError):
                        c.submit(source, dst, plan, stream)
                    c.bind_slot(window)
                    with self.assertRaises(ValueError):
                        c.submit(slab[:plan.payload], dst, plan, stream)
                    c.kernel.assert_not_called()
                    c.bind_slot(slab)
                stats = c.submit(source, dst, plan, stream)
                self.assertEqual(stats["read_direct_h2d_calls"], calls)
                self.assertEqual(stats.get("read_direct_fused_h2d_calls", 0), int(calls == 1))
                self.assertEqual(stats["read_direct_h2d_bytes"], total if calls else 0)
                self.assertEqual(stats["gather_submit_ns"],
                                 sum(v for k, v in stats.items() if k.startswith("gather_")
                                     and k not in ("gather_submit_ns", "gather_drain_release_ns")))
                data = source if not calls else c.payload[:plan.payload]
                desc = {0: c.plan, 1: c.payload[plan.payload:].view(torch.int64).view(-1, 3),
                        2: c.device_plan}[calls]
                c.kernel.assert_called_once_with(data.data_ptr(), dst.data_ptr(), desc.data_ptr(), len(plan.scatter), 9)
                np.testing.assert_array_equal(desc[:len(plan.scatter)].numpy(), plan.scatter)
                self.assertTrue(data.eq(19).all())
                self.assertTrue(slab[:total].eq(171).all())
                c.bind_slot(None)
