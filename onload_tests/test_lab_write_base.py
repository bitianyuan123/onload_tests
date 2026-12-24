"""The C4 append optimization changes only the source of the previous committed bytes."""

from contextlib import nullcontext
import gc
import os
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from weakref import ref as weakref

from hisparse_onload import PageTransfer
from hisparse_onload.lab_ranges import C4
from hisparse_onload.lab_write_base import WriteBase
from hisparse_onload.testing import fixture_store

_SIZE = C4.page_bytes


class WriteBaseTest(unittest.TestCase):
    def setUp(self):
        self.store = fixture_store(_SIZE)
        self.tx = self.transfer(_SIZE)
        self.src = bytes(i % 251 for i in range(_SIZE))

    def transfer(self, budget):
        with patch.dict(os.environ, HISPARSE_PRIVATE_TAIL_BYTES="0"):
            return PageTransfer(self.store, profile=True, write_base=WriteBase(budget) if budget else None)

    def append(self, row, previous=None, *, exclusive=True, owner=None):
        if owner is None:
            owner = self.store.private_request()
            self.addCleanup(owner.close)
        writer = self.tx.for_store(owner.store)
        base = self.tx.write_base
        with base.exclusive(previous) if base and exclusive else nullcontext():
            ref = writer.write("row" + str(row), self.src, C4, C4, [(row, row)], _SIZE,
                               base_ref=previous.ref if previous else None,
                               base_store=previous.transfer.store if previous else None)
        self.assertEqual(self.store.window_used, 0)
        self.assertFalse(owner.store._active)
        return SimpleNamespace(transfer=writer, valid=(1 << (row+1))-1, users=1, binding=None, owner=owner, ref=ref)

    def test_split_layout_survives_scope_replacement_and_full_page_eviction(self):
        old = None
        expected = bytearray(_SIZE)
        for row in range(C4.page_rows):
            page = self.append(row, old)
            if old:
                old.transfer.discard_host_cache()
                old.owner.close()
            old = page
            for offset, width in ((0, 576), (36864, 8)):
                start = offset + width*row
                expected[start:start+width] = self.src[start:start+width]
            with page.owner.store.acquire_read(page.ref) as read:
                self.assertEqual(read.view, expected)
        metrics = self.tx.stats()
        self.assertEqual(metrics["write_base_read_bytes"], 0)
        self.assertEqual(metrics["write_pages"], 64)
        self.assertEqual(metrics["write_base_cache_hits"], 63)
        self.assertEqual(metrics["write_base_cache_hit_bytes"], 63*_SIZE)
        self.assertEqual(metrics["write_base_cache_store_bytes"], 63*_SIZE)
        self.assertGreater(metrics["write_base_cache_ns"], 0)
        self.assertIsNone(self.tx.write_base._entry)

    def test_disabled_shared_unscoped_and_invalidated_bases_use_sdk(self):
        for scenario in ("off", "capacity", "shared", "binding", "unscoped", "discard", "version"):
            with self.subTest(scenario=scenario):
                self.tx = self.transfer({"off": 0, "capacity": _SIZE-1}.get(scenario, _SIZE))
                page = self.append(0)
                if scenario == "shared":
                    page.users = 2
                elif scenario == "binding":
                    page.binding = object()
                elif scenario == "discard":
                    page.transfer.discard_host_cache()
                with patch.object(page.owner.store, "cached_read_version", return_value=object()) \
                        if scenario == "version" else nullcontext():
                    self.append(1, page, exclusive=scenario != "unscoped")
                self.assertEqual(self.tx.stats()["write_base_read_bytes"], _SIZE)
                self.assertEqual(self.tx.stats().get("write_base_cache_hits", 0), 0)

    def test_closed_old_scope_and_reclaimed_object_cannot_hit(self):
        page = self.append(0)
        page.owner.close()
        with self.assertRaisesRegex(ValueError, "closed"):
            self.append(1, page)
        page = self.append(0)
        page.owner.discard(page.ref)
        with self.assertRaises((KeyError, ValueError, RuntimeError)):
            self.append(1, page)
        self.assertEqual(self.store.window_used, 0)

    def test_no_lease_or_owner_retained_after_close(self):
        owner = self.store.private_request()
        page = self.append(0, owner=owner)
        old = weakref(owner.store)
        owner.close()
        del owner, page
        gc.collect()
        self.assertIsNone(old())

    def test_commit_failure_and_mismatched_snapshot_are_never_cached(self):
        owner = self.store.private_request()
        self.addCleanup(owner.close)
        with patch.object(owner.store, "commit", side_effect=OSError("commit failed")), \
                self.assertRaisesRegex(OSError, "commit failed"):
            self.append(0, owner=owner)
        self.assertEqual(self.store.window_used, 0)
        self.assertIsNone(self.tx.write_base._entry)
        for invalid in (b"short", bytes(_SIZE)):
            with patch.object(self.tx.write_base, "freeze", return_value=invalid):
                page = self.append(0)
            self.assertIsNone(self.tx.write_base._entry)
            self.append(1, page)
        self.assertEqual(self.tx.stats()["write_base_read_bytes"], 2*_SIZE)

    def test_commit_with_lost_ack_still_requires_a_confirmed_receipt(self):
        owner = self.store.private_request()
        self.addCleanup(owner.close)
        commit = owner.store.commit

        def lost(write):
            commit(write)
            raise TimeoutError("lost commit ack")

        with patch.object(owner.store, "commit", side_effect=lost):
            page = self.append(0, owner=owner)
        self.append(1, page)
        self.assertEqual(self.tx.stats()["write_base_cache_hits"], 1)
        self.assertEqual(self.store.window_used, 0)

    def test_store_identity_even_for_equal_ref(self):
        page = self.append(0)
        other = self.store.private_request(page.owner.secret)
        self.addCleanup(other.close)
        page.transfer, page.owner = self.tx.for_store(other.store), other
        self.append(1, page)
        self.assertEqual(self.tx.stats()["write_base_read_bytes"], _SIZE)


@unittest.skipUnless(os.getenv("HISPARSE_LAB_ROOT") and os.getenv("HISPARSE_VLLM_ROOT"), "requires Lab checkout")
class WorkerWriteBaseTest(unittest.TestCase):
    def test_worker_two_private_commits_one_cache_hit(self):
        from . import lab_staged

        output = set()
        for enabled in (False, True):
            with patch.dict(os.environ, HISPARSE_LAB_WRITE_BASE_BYTES=str(_SIZE if enabled else 0)):
                args = lab_staged.arguments(["--lab-root", os.environ["HISPARSE_LAB_ROOT"], "--vllm-root",
                                             os.environ["HISPARSE_VLLM_ROOT"], "--worker", "--arm", "local-direct",
                                             "--verify-reclaim", "--window-bytes", str(66*_SIZE),
                                             "--sequence", "decode", "--steps", "8", "--out", "."])
                summary, _, _ = lab_staged.run(args)
            output.add(summary["output_sha256"])
            counts = summary["write_profile"]
            self.assertEqual(counts.get("write_base_cache_hits", 0), int(enabled))
            self.assertEqual(counts.get("write_base_read_bytes", 0), 0 if enabled else _SIZE)
            self.assertEqual(counts["write_pages"], 2)
            self.assertEqual(summary["reclaim"]["remaining"], 0)
        self.assertEqual(len(output), 1)
