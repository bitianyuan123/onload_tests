from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
import os
import sys
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload import ops
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.testing import load_test_sdk
from . import portable_onload_probe as probe
from .r9_decode_read_audit import audit
from .r9_pull_compare import review
from .r9_pull_loopback import Loopback, PoolKV, _C4, direct_mock, run, setup


class TestPullTransport(TestCase):
    def test_persistent_admission(self):
        staged, direct, hybrid = [run(mode) for mode in ("staged", "required", "hybrid")]
        for report in (staged, direct, hybrid):
            self.assertEqual(report["output_sha256"], staged["output_sha256"])
            self.assertEqual(report["admission_prepare"], 1)
            self.assertEqual(report["steady_owner_calls"], 0)
            self.assertTrue(report["released"])
        self.assertEqual(staged["pull_staged_bytes"], 299008)
        self.assertEqual(direct["pull_gpu_bytes"], 299008)
        self.assertEqual(hybrid["pull_gpu_bytes"], 4672)
        self.assertEqual(hybrid["pull_fill_bytes"], 149760)
        self.assertEqual(hybrid["hits"], 504)

    def test_shared_admission_and_fanout(self):
        for mode in ("required", "staged"):
            link, tx, refs = setup(mode, objects=1)
            dst = bytearray(_C4.page_bytes)
            a, b = [(refs[0], dst, _C4, _C4, [(7, j)]) for j in (1, 3)]
            with direct_mock():
                with self.assertRaises(PermissionError):
                    tx.gather_batch([a])
                first, last = tx.retain_read_cache(refs), tx.retain_read_cache(refs)
                with self.assertRaises(BufferError):
                    tx.close_reads()
                with self.assertRaises(BufferError):
                    tx.discard_host_cache()
                first()
                self.assertEqual(link.counters["retire"], 0)
                with self.assertRaisesRegex(ValueError, "overlapping"):
                    tx.gather_batch([a, a])
                tx.gather_batch([a, b])
                self.assertEqual(dst[576:1152], dst[1728:2304])
                self.assertNotEqual(dst[576:1152], bytes(576))
                self.assertEqual(tx.stats()["pull_unique_bytes"], 584)
                self.assertEqual(tx.stats()["pull_selected_bytes"], 1168)
                lane = "pull_staged_bytes" if mode == "staged" else "pull_gpu_bytes"
                self.assertEqual(tx.stats()[lane], 584 if mode == "staged" else 1168)
                last()
                last()
                self.assertEqual(link.counters["retire"], 1)
                with self.assertRaises(PermissionError):
                    tx.gather_batch([a])
                tx.close_reads()

    def test_region_permutation_subset_and_retirement(self):
        for mode in ("required", "staged"):
            link, tx, refs = setup(mode, objects=4)
            original = link.kv.map_page

            def separate(ref, offset, size):
                original(ref, name=refs.index(ref) % 3, offset=offset, size=1 << 18)

            with patch.object(link.kv, "map_page", side_effect=separate):
                release = tx.retain_read_cache(refs[:3])
                alias = tx.retain_read_cache(refs[3:])
            self.assertEqual(link.counters["imports"], 3)
            target = bytearray(_C4.page_bytes)

            def gather(order):
                target[:] = b"\xff" * len(target)
                expected = target.copy()
                rows = []
                for i in order:
                    ref = refs[i]
                    rows.append((ref, target, _C4, _C4, [(7, i)]))
                    for base, n in ((0, 576), (36864, 8)):
                        j, k = base + i * n, base + 7 * n
                        expected[j:j+n] = link.kv.objects[ref.key][k:k+n].tobytes()
                tx.gather_batch(rows)
                self.assertEqual(target, expected)

            with direct_mock():
                gather((0, 1, 2))
                gather((2, 0, 1))
                gather((1, 2))
                gather((3,))
                self.assertEqual(tx.stats()["pull_binds"], 1)
                self.assertEqual(tx.stats()["pull_bind_remaps"], 3)
                alias()
                self.assertFalse(link.tx.foreground.sessions)
                with self.assertRaises(PermissionError):
                    gather((3,))
                gather((2, 1))
                self.assertEqual(tx.stats()["pull_binds"], 2)
                release()
                self.assertFalse(link.tx.foreground.sessions)
                tx.close_reads()

    def test_bar1_snapshot_does_not_hold_counter_lock(self):
        link, tx, _ = setup("required", objects=1)

        def snapshot():
            self.assertFalse(link.tx._lock.locked())
            return {"pull_bar1_registrations": 2}

        link.tx.bind = SimpleNamespace(bar1_stats=snapshot)
        self.assertEqual(tx.stats()["pull_bar1_registrations"], 2)
        tx.close_reads()

    def test_control_wait_does_not_block_an_existing_source(self):
        link, tx, refs = setup(objects=2)
        tx.prepare_reads(refs[:1])
        target = bytearray(_C4.page_bytes)
        rows = [(refs[0], target, _C4, _C4, [(7, 1)])]
        with ThreadPoolExecutor(2) as pool:
            for name, action, args in [("prepare", tx.prepare_reads, (refs[1:],)),
                                       ("retire", link.tx.discard, (tx.store, refs[1]))]:
                begin, done = Event(), Event()
                send = getattr(link, name)

                def paused(batch):
                    begin.set()
                    if not done.wait(5):
                        raise TimeoutError()
                    return send(batch)

                with patch.object(link, name, side_effect=paused):
                    call = pool.submit(action, *args)
                    try:
                        self.assertTrue(begin.wait(2))
                        pool.submit(tx.gather_batch, rows).result(timeout=2)
                    finally:
                        done.set()
                    call.result(timeout=2)
        tx.close_reads()

    def test_lazy_and_proactive(self):
        link, tx, refs = setup(demand=True, objects=2)
        dst = bytearray(_C4.page_bytes)
        tx.prepare_reads([refs[0]])
        tx.prepare_reads([refs[0]])
        rows = [(r, dst, _C4, _C4, [(4, i)]) for i, r in enumerate(refs)]
        for _ in range(3):
            tx.gather_batch(rows)
        self.assertEqual(tx.stats()["pull_prepare_calls"], 2)
        self.assertEqual(tx.stats()["pull_demand_prepare_calls"], 1)
        link.live = False
        with self.assertRaises(PermissionError):
            tx.gather_batch(rows)
        tx.discard_host_cache()
        self.assertEqual(link.counters["retire"], 1)
        tx.close_reads()

    def test_failed_completion_quarantines_source_and_destination(self):
        with patch.object(ops, "_quarantined", []):
            link, tx, refs = setup(objects=1)
            link.fail = 7
            release = tx.retain_read_cache(refs)
            with self.assertRaises(ops.DrainError):
                tx.gather_batch([(refs[0], bytearray(_C4.page_bytes), _C4, _C4, [(1, 0)])])
            for fn in (release, tx.close_reads):
                with self.assertRaises(ops.DrainError):
                    fn()
            self.assertTrue(link.tx.poisoned)
            self.assertFalse(link.counters["retire"])
            self.assertIn(link.tx, ops._quarantined)

    def test_public_admission_via_plugin(self):
        kv, sdk = PoolKV(), load_test_sdk()
        kv.init = Mock()
        kv_module = SimpleNamespace(KVClient=lambda **kwargs: kv)

        def factory(*, reader, owner, mode, profile, namespace, options):
            self.assertTrue(namespace.startswith("portable-"))
            self.assertEqual(options, {"net": "test"})
            ds = sdk.HiSparseStore(owner, 4 << 20, namespace=namespace, integrity_mode="standard", profile=True)
            return Loopback(kv, ds, staging=bytearray(65536) if mode == "staged" else None).tx

        def cpu_buffer(*args, **kwargs):
            return replace(probe.negotiate(*args, **kwargs), device="cpu")

        dest = probe._destination
        config = dict(window_bytes=4 << 20, local=dict(host="test", port=1), integrity_mode="standard",
                      read_transport=dict(provider="test", options={"net": "test"}))
        results, arms = [], {}
        with patch.dict(sys.modules, {"yr.datasystem.hisparse": sdk, "yr.datasystem.kv_client": kv_module}), \
                patch("hisparse_onload.providers._installed_factory", return_value=factory), \
                patch.dict(os.environ, HISPARSE_READ_POLICY="3", HISPARSE_INTEGRITY_MODE="1"), \
                patch("hisparse_onload.session.negotiate", side_effect=cpu_buffer), \
                patch.object(probe, "_destination", side_effect=lambda _, size: dest("cpu", size)), direct_mock():
            for mode in ("staged", "required"):
                report = probe.run(config, mode=mode, device="cuda", steps=8, warmup=0, pattern="mixed",
                                   seed=917, fanout=2, ranges=3)
                self.assertEqual(report["capabilities"]["intervals"], "pull")
                arms["pull-host" if mode == "staged" else "pull-gpu"] = report
                results.append(audit(mode, report))
                self.assertEqual(results[-1]["decode_resolve"], 0)
                self.assertEqual(results[-1]["reader_native_calls"], 0)
                self.assertFalse(kv.objects)
            cache = dict(fill_path="dualreg", capacity_bytes=2 << 20, admission_hits=2, allow_required_hits=True,
                         group_lookahead=False, background_read=dict(rate_bytes_per_sec=1 << 30, burst_bytes=1 << 20,
                                                                     max_pending_bytes=1 << 20))
            with patch("hisparse_onload.bridge.HostPageCache",
                       side_effect=lambda **kw: HostPageCache(pin_memory=False, **kw)):
                arms["pull-cache"] = probe.run(dict(config, host_cache=cache), mode="required", hybrid=True,
                                               device="cuda", steps=8, warmup=0, pattern="mixed",
                                               seed=917, fanout=2, ranges=3)
        checked = review(arms)
        self.assertGreater(checked["arms"]["pull-cache"]["background_read_bytes"], 0)
        self.assertEqual(checked["arms"]["pull-host"]["combined_read_bytes"], 8 * 9216)
        self.assertEqual(checked["arms"]["pull-gpu"]["combined_read_bytes"], 8 * 13824)
        with self.assertRaisesRegex(ValueError, "output mismatch"):
            review(dict(arms, **{"pull-gpu": dict(report, output_sha256="bad")}))
        with self.assertRaisesRegex(ValueError, "CQ mismatch"):
            report["evidence"]["transfer"]["pull_gpu_completions"] -= 1
            review(arms)
        self.assertEqual(results[0]["output_sha256"], results[1]["output_sha256"])
