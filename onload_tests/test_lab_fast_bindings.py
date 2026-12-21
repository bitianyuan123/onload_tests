"""Compact READ compatibility, immutable plans, and lease retirement against mock liburma."""

from contextlib import contextmanager
from dataclasses import replace
import os
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch
from uuid import uuid4

import numpy as np

from hisparse_onload import DrainError
from hisparse_onload.lab_direct import PITCH
from hisparse_onload.lab_fabric import _immutable_rows
from .test_lab_direct import KV, connected, mock_endpoint, setup_mock, store

_FLAG = "HISPARSE_LAB_FAST_BINDINGS"


def _frozen(rows):
    return np.frombuffer(np.asarray(rows, np.uint32).tobytes(), np.uint32).reshape(-1, 4)


class ImmutablePlans(unittest.TestCase):
    def test_borrow_only_the_entire_immutable_allocation(self):
        rows = _frozen([[0, 0, 0, 1], [1, 5, 1, 2]])
        self.assertIs(_immutable_rows(rows), rows.base.base)
        mutable = rows.copy()
        readonly = mutable.view()
        readonly.flags.writeable = False
        for other in (rows[1:], rows[:1], rows[:, ::-1], rows.ravel(), rows.view(np.int32),
                      rows.tolist(), mutable, readonly, np.frombuffer(bytearray(rows), np.uint32).reshape(-1, 4)):
            self.assertIsNone(_immutable_rows(other))


@unittest.skipUnless(os.getenv("HISPARSE_UMDK_INCLUDE_DIR") and shutil.which("openssl"), "UMDK headers + openssl")
class FastBindings(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        cls.cfg = setup_mock(Path(tmp.name), os.environ["HISPARSE_UMDK_INCLUDE_DIR"])

    @contextmanager
    def session(self, *, mode="read", fast="1", **cfg):
        ns = "lab-" + uuid4().hex
        kv = KV()
        reader, owner = store(kv, ns), store(kv, ns)
        req = reader.private_request()
        try:
            refs = [req.put(str(i), bytes([i]) * PITCH) for i in (3, 7)]
            scope = req.store._source_scope
            with patch.dict(os.environ, {_FLAG: fast}):
                with connected(dict(self.cfg, **cfg), ns, lambda _: owner, mode) as s:
                    s.prepare([(scope, ref) for ref in refs])
                    yield s, refs, scope
            self.assertFalse(s.batches.by_identity)
            self.assertFalse(s.batches.entries)
        finally:
            req.close()
        self.assertEqual((owner.window_used, kv.objects), (0, {}))

    def test_compact_read_only(self):
        with patch.dict(os.environ, {_FLAG: "yes"}):
            self.assertRaisesRegex(ValueError, _FLAG, mock_endpoint, self.cfg)
        for options in (dict(fast="0"), dict(compact_io=False), dict(mode="write")):
            with self.subTest(options=options), self.session(**options) as (s, refs, _):
                self.assertEqual(s.transfer(refs, _frozen([[0, 0, 0, 1]])), b"\x03")
                s.release_buffer()
                for name in ("fast_bindings", "fast_read_calls", "borrowed_plan_calls", "identity_batches"):
                    self.assertEqual(s.stats()["direct_" + name], 0)

    def test_retire_equal_ref_and_rebind(self):
        for limit in (0, 2):
            for source in ("borrow", "arena"):
                with self.subTest(source=source, limit=limit), self.session(
                        source=source, binding_cache_entries=limit) as (s, refs, scope):
                    plan = _frozen([[0, 0, 0, 1], [1, 5, 1, 1]])
                    x, y = refs
                    self.assertIsInstance(s.table[x].native, bytes)
                    with patch.object(s.endpoint, "_submit", wraps=s.endpoint._submit) as submit:
                        self.assertEqual(s.transfer(refs, plan), b"\x03\x07")
                        self.assertIs(submit.call_args.args[5], plan.base.base)
                    self.assertRaises(DrainError, s.retire, replace(x))
                    s.release_buffer()
                    self.assertEqual(s.transfer([y, replace(x)], plan), b"\x07\x03")
                    s.release_buffer()
                    self.assertEqual(s.stats()["direct_identity_batches"], 1)
                    self.assertEqual(s.stats()["direct_borrowed_plan_calls"], 2)
                    s.retire(replace(x))
                    self.assertNotIn(id(x), s.batches.by_identity)
                    self.assertFalse(s.batches.entries)
                    self.assertRaises(KeyError, s.transfer, refs, plan)
                    new = replace(x)
                    s.prepare([(scope, new)])
                    self.assertEqual(s.transfer([new, y], plan), b"\x03\x07")
                    s.release_buffer()
                    self.assertEqual(s.stats()["direct_identity_batches"], 2)
                    self.assertEqual(s.stats()["direct_fast_read_calls"], 3)

    def test_snapshot_mutable_and_validate_frozen_before_first_post(self):
        with self.session(binding_cache_entries=2) as (s, refs, _):
            bad = _frozen([[0, 0, 0, 8], [1, PITCH, 8, 8]])
            self.assertRaises(OSError, s.transfer, refs, bad)
            self.assertEqual(s.slab[:16], bytes(16))
            self.assertFalse(s.active)
            mutable = np.array([[0, 0, 0, 1]], dtype=np.uint32)
            plan = mutable.view()
            plan.flags.writeable = False
            submit = s.endpoint._submit

            def mutate(*args):
                mutable[0, 0] = 1
                return submit(*args)

            with patch.object(s.endpoint, "_submit", side_effect=mutate):
                self.assertEqual(s.transfer(refs, plan), b"\x03")
            s.release_buffer()
            self.assertEqual(s.transfer(refs, plan), b"\x07")
            s.release_buffer()
            self.assertEqual(s.stats()["direct_fast_read_calls"], 2)
            self.assertEqual(s.stats()["direct_borrowed_plan_calls"], 0)
