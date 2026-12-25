import os
from threading import Event
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import PageTransfer, ReadPolicy
from hisparse_onload.pd import HandoffPending, claim_request, publish_request
from hisparse_onload.testing import NativeKVFixture, fixture_store

from .r9_client_loopback import setup
from .r9_pd_scale import _budget, capacity, run


@patch.dict(os.environ, HISPARSE_PD_PIPELINE="1", HISPARSE_PD_GRANT_KEYS="2", HISPARSE_PD_LAYER_KEYS="2")
class AdmissionTests(TestCase):
    def open_link(self, mode="staged", entries=8):
        link, ds = setup(mode, source="prepared", entries=entries)
        tx = PageTransfer(ds, read_policy=ReadPolicy("exact"))
        owners = [ds.private_request() for _ in range(5)]
        items = [(s.store, s.put("x", bytes([i]) * 16)) for i, s in enumerate(owners)]
        for owner in owners:
            self.addCleanup(owner.close)
        self.addCleanup(tx.close_reads)
        return link, tx, items

    def test_distinct_lifetimes(self):
        for mode in ("staged", "required"):
            link, tx, items = self.open_link(mode)
            a, b, empty = tx.begin_read_groups([items[:3] * 2, items[2:], []]).finish()
            self.assertEqual(link.kv.events, [("grant", 2), ("grant", 2), ("grant", 1)])
            tx.retain_scoped_reads(items)()
            with self.assertRaises(BufferError):
                tx.discard_scoped_reads(items)
            a()
            a()
            empty()
            self.assertEqual(len(link.kv.imported), 3)
            b()
            self.assertFalse(link.kv.regions)
            self.assertEqual(tx.stats()["pull_pd_reused_refs"], 5)

    def test_preflight(self):
        link, tx, items = self.open_link(entries=4)
        with self.assertRaises(BufferError):
            tx.begin_read_groups([items])
        self.assertFalse(link.kv.events)
        _, _, other = self.open_link()
        with self.assertRaises(ValueError):
            tx.retain_read_groups([items, other])
        with self.assertRaises(ValueError):
            tx.retain_read_groups([items, [(items[-1][0], items[0][1])]])
        self.assertFalse(link.kv.events)

    def test_early_close_and_unknown_prepare(self):
        for cancel in (False, True):
            self._cancel_or_fail(cancel)

    def _cancel_or_fail(self, cancel):
        link, tx, items = self.open_link()
        started, resume = Event(), Event()
        original = link.kv.prepare_direct_reads

        def prepare(*args):
            result = original(*args)
            if len(link.kv.events) == 2:
                started.set()
                self.assertTrue(resume.wait(5))
                if not cancel:
                    raise TimeoutError("grant response lost")
            return result

        with patch.object(link.kv, "prepare_direct_reads", prepare):
            admission = tx.begin_read_groups([items])
            self.assertTrue(started.wait(5))
            resume.set()
            if not cancel:
                with self.assertRaises(TimeoutError):
                    admission.finish()
            admission.close()
            admission.close()
        self.assertFalse(link.kv.regions)
        self.assertFalse(link.kv.imported)
        tx.retain_scoped_reads(items)()

    @patch.dict(os.environ, HISPARSE_PD_PIPELINE="0", HISPARSE_PD_GRANT_KEYS="1")
    def test_bounded_serial_import_rollback(self):
        link, tx, items = self.open_link()
        original = link.kv.prepare_direct_reads

        def lost(*args):
            result = original(*args)
            if len(link.kv.events) == 5:
                raise TimeoutError("final serial chunk")
            return result

        with patch.object(link.kv, "prepare_direct_reads", lost), self.assertRaises(TimeoutError):
            tx.begin_read_groups([items])
        self.assertFalse(link.kv.regions)
        self.assertFalse(link.kv.imported)
        tx.retain_scoped_reads(items)()
        self.assertFalse(tx.stats().get("pull_pd_pipeline_requests"))

    def test_grouped_auto_retire(self):
        link, tx, items = self.open_link()
        for scope, ref in items:
            tx.for_store(scope).prepare_reads([ref])
        tx.discard_scoped_reads(items)
        self.assertEqual(link.kv.events[-1], ("release", 5))
        self.assertFalse(link.kv.regions)


@patch.dict(os.environ, HISPARSE_PD_BATCH_SCOPES="1", HISPARSE_PD_SCOPE_KEYS="256")
class BatchLifecycleTests(TestCase):
    def setUp(self):
        self.kv = NativeKVFixture()
        self.p, self.d = [fixture_store(65536, "group", self.kv) for _ in range(2)]
        sources = [self.p.private_request() for _ in range(3)]
        refs = {str(i): (s, s.put("x", bytes([i]) * 32)) for i, s in enumerate(sources)}
        self.sender = publish_request(self.p, "request", metadata={}, public_keys=[], private=refs)

    def tearDown(self):
        self.assertTrue(self.sender.poll())
        self.sender.purge_offline()
        self.assertFalse(self.kv.objects)
        self.assertFalse(any(self.kv.refcounts.values()))

    def lose(self, name):
        method = getattr(self.d, name)

        def lost(*args, **kwargs):
            method(*args, **kwargs)
            raise TimeoutError(name)

        return patch.object(self.d, name, lost)

    def test_retry_same_gate_and_retirement(self):
        with self.lose("claim_handoffs"), self.assertRaises(HandoffPending):
            claim_request(self.d, "request", "D")
        claim = claim_request(self.d, "request", "D")
        with self.lose("adopt_handoffs"), self.assertRaises(TimeoutError):
            claim.ack()
        claim.ack()
        self.assertTrue(self.sender.poll())
        with self.lose("release_adopted_handoffs"), self.assertRaises(TimeoutError):
            claim.release()
        claim.release()

    def test_abort_uncertain_gate(self):
        with self.lose("claim_handoffs"), self.assertRaises(HandoffPending) as exc:
            claim_request(self.d, "request", "D")
        exc.exception.handle.abort()

    def test_abort_uncertain_adoption(self):
        claim = claim_request(self.d, "request", "D")
        with self.lose("adopt_handoffs"), self.assertRaises(TimeoutError):
            claim.ack()
        claim.abort()


class GeometryTests(TestCase):
    def test_registration_rejected_before_produce(self):
        from mmap import PAGESIZE

        limits = {"max_entries": 3, "max_bytes": 1024, "max_registered_bytes": 4 * PAGESIZE}
        config = {"limits": limits, "devices": {"r0": {}, "r1": {}}}
        _budget(config, 2, 8)
        with self.assertRaisesRegex(ValueError, "budget"):
            _budget(config, 3, 8)

    def test_round_up_each_chunk_and_rail(self):
        result = capacity(4097 * 11, 4097, 11, 2, 4096, 4, 5, 5)
        self.assertEqual(result["prepare_calls"], 5)
        self.assertEqual(result["scope_groups"], 3)
        self.assertEqual(result["registered_bytes"], 8192 * 11 * 2)
        with self.assertRaises(ValueError):
            capacity(3, 4, 2, 1, 4096, 128, 256)

    @patch.dict(
        os.environ,
        HISPARSE_PD_BATCH_SCOPES="1",
        HISPARSE_PD_SCOPE_KEYS="256",
        HISPARSE_PD_GRANT_KEYS="256",
        HISPARSE_PD_PIPELINE="0",
        HISPARSE_PRIVATE_DATA_RECEIPT="1",
        HISPARSE_PD_REUSE_COMMIT="1",
    )
    def test_split_last_scope(self):
        result = run(257, 257, 64, "required")
        self.assertEqual(result["phase"]["adopt"]["increase_refs"], 2)
        self.assertEqual(result["phase"]["retire_sources"]["decrease_refs"], 2)
        self.assertEqual(result["reads"]["pull_ds_prepare_calls"], 2)
        self.assertEqual(result["producer"]["handoff_reverified_bytes"], 0)
