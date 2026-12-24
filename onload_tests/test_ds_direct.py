from mmap import PAGESIZE
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import PageTransfer, ReadPolicy
from hisparse_onload.ops import DrainError
from hisparse_onload.providers import open_pull_transport
from hisparse_onload.registered_transport import BindRejected
from hisparse_onload.session import negotiate
from .r9_client_loopback import run, setup
from .r9_pull_loopback import direct_mock, _C4
from .read_replay import validate_client_stats


class DirectTests(TestCase):
    def test_prefix_128_both_destinations(self):
        for mode in ("staged", "required"):
            link, store = setup(mode)
            tx = PageTransfer(store, read_policy=ReadPolicy("exact"), profile=True)
            caps = negotiate(tx, "cuda", require_client_read=True, require_direct=mode == "required")
            self.assertEqual(caps.read_authority, "datasystem-client")
            self.assertTrue(caps.preauthorize)
            refs = [store.put(str(i), bytes([i + 1]) * _C4.page_bytes) for i in range(4)]
            a, b = tx.retain_read_cache(refs), tx.retain_read_cache(refs[:1])
            kv = link.kv
            before = list(kv.gets), list(kv.lookups)
            with direct_mock():
                for step in range(128):
                    dst = bytearray(_C4.page_bytes)
                    tx.gather_batch([(r, dst, _C4, _C4, [((step + i) % 64, i)]) for i, r in enumerate(refs)])
                    for i in range(4):
                        self.assertEqual(dst[576*i:576*(i+1)], bytes([i+1]) * 576)
                        self.assertEqual(dst[36864+i*8:36872+i*8], bytes([i+1]) * 8)
            self.assertEqual((kv.gets, kv.lookups), before)
            self.assertEqual(kv.events, [("grant", 4)])
            with self.assertRaises(BufferError):
                tx.close_reads()
            a()
            self.assertEqual(len(kv.imported), 1)
            self.assertEqual(link.tx.imports.stats()["segments"], 1)
            b()
            tx.close_reads()
            counts = tx.stats()
            self.assertEqual(counts["pull_unique_bytes"], 4 * 584 * 128)
            self.assertEqual(counts["pull_ds_live_registered_bytes"], 0)
            self.assertEqual(kv.events, [("grant", 4), ("release", 3), ("release", 1)])

    def test_partition_source_and_receipts(self):
        for source in ("partition", "prepared"):
            for mode in ("staged", "required"):
                data, _, _ = run(mode, 12, source=source)
                tx = data["transfer"]
                validate_client_stats(tx, True)
                self.assertEqual(tx["pull_ds_snapshot_bytes"], 0)
                self.assertEqual(tx["pull_ds_partition_bytes"], tx["pull_ds_logical_bytes"])
                self.assertEqual(tx["pull_ds_partition_grants"], tx["pull_ds_granted"])
                self.assertEqual(tx["pull_ds_preregistered"], tx["pull_ds_granted"] if source == "prepared" else 0)
                for key in ("logical_bytes", "partition_bytes", "partition_grants", "snapshot_bytes", "preregistered"):
                    with self.assertRaises(ValueError):
                        validate_client_stats(dict(tx, **{"pull_ds_" + key: 1 << 52}), True)

    def test_wrong_source_revokes_before_import(self):
        for wanted, other in (("partition", "snapshot"), ("snapshot", "prepared")):
            link, store = setup("staged", source=wanted)
            link.kv.source = other
            with self.assertRaisesRegex(PermissionError, "memory source"):
                link.tx.prepare(store, [store.put("wrong", b"bad")])
            self.assertFalse(link.kv.regions or link.kv.imported)
            self.assertEqual(link.kv.events, [("grant", 1), ("release", 1)])
            link.tx.close()

    def test_scoped_decode_and_receipts(self):
        for mode in ("staged", "required"):
            data, _, _ = run(mode, 12)
            tx = data["transfer"]
            self.assertGreater(tx["pull_write_prepared_objects"], 0)
            self.assertEqual(tx["pull_history_prepare_calls"], 4)
            self.assertGreater(tx["pull_joined_scopes"], 0)
            validate_client_stats(tx, True)
            for name in ("pull_ds_pending", "pull_ds_live", "pull_ds_granted", "pull_ds_live_registered_bytes",
                         "pull_ds_released", "pull_ds_prepare_errors", "pull_demand_prepare_calls"):
                with self.subTest(name=name), self.assertRaises(ValueError):
                    validate_client_stats(dict(tx, **{name: 1}), True)
            with self.assertRaises(ValueError):
                validate_client_stats(tx, False)

    def test_budget_and_recycling(self):
        link, store = setup("staged", entries=2, batch=1)
        a, b, c = [store.put(k, k.encode()) for k in ("x", "y", "z")]
        link.tx.prepare(store, [a, b])
        with self.assertRaises(BufferError):
            link.tx.prepare(store, [c])
        self.assertEqual(link.kv.events, [("grant", 1)] * 2)
        for _ in range(5):
            link.tx.discard(store, b)
            link.tx.prepare(store, [b])
            self.assertEqual(link.tx.imports.stats()["registered_bytes"], 4 * PAGESIZE)
        with link.tx.imports.window([a]) as view:
            with self.assertRaises(ValueError):
                view.spans([(a, 0, 0, 2)])
            with self.assertRaises(BufferError):
                link.tx.imports.retire([a])
        link.tx.close()
        self.assertEqual(link.tx.imports.stats()["registered_bytes"], 0)

    def test_changed_authority_and_short_batch(self):
        link, store = setup("staged", batch=1)
        a, b = [store.put(k, k.encode()) for k in ("x", "y")]
        link.tx.prepare(store, [a])
        link.kv.epoch = "new-epoch"
        with self.assertRaises(PermissionError):
            link.tx.prepare(store, [b])
        self.assertEqual(len(link.kv.regions), 1)
        with patch.object(link.kv, "prepare_direct_reads", return_value=[]), self.assertRaises(ValueError):
            link.tx.prepare(store, [b])
        link.tx.close()

    def test_partial_import_rollback(self):
        link, store = setup("staged")
        refs = [store.put(k, k.encode()) for k in ("x", "y")]
        ok = link.tx.imports._import

        def fail_second(wire, size):
            if link.kv.imported:
                raise BindRejected("second import failed")
            return ok(wire, size)

        with patch.object(link.tx.imports, "_import", fail_second), self.assertRaises(BindRejected):
            link.tx.prepare(store, refs)
        self.assertEqual(link.kv.events, [("grant", 2), ("release", 2)])
        link.tx.prepare(store, refs)
        link.tx.close()

    def test_unknown_unimport_or_remote_ack_never_reused(self):
        for failed_import in (True, False):
            link, store = setup("required")
            a = store.put("a", b"a")
            link.tx.prepare(store, [a])
            failure = (patch.object(link.tx.imports.regions[0], "revoke_and_drain", side_effect=OSError)
                       if failed_import else patch.object(link.kv, "release_direct_reads", side_effect=TimeoutError))
            with failure, self.assertRaises(DrainError):
                link.tx.discard(store)
            self.assertTrue(link.tx.poisoned)
            self.assertTrue(link.kv.regions)
            self.assertEqual(bool(link.kv.imported), failed_import)
            with self.assertRaises(DrainError):
                link.tx.close()

    def test_provider_is_builtin_and_fails_closed(self):
        opts = dict(library="unused", devices={"a": {}}, limits=dict(max_entries=10,
                    max_registered_bytes=64 << 20, max_bytes=4 << 20), gpu=dict(bar1_max_bytes=65536))
        config = dict(provider="datasystem", options=opts)
        link, _ = setup("required")
        with patch("hisparse_onload.providers._installed_factory", side_effect=AssertionError):
            def prepare(reader):
                return open_pull_transport(config, reader, object(), mode="required", profile=False, namespace="test")

            with self.assertRaises(NotImplementedError):
                prepare(object())
            prepare(link.kv).close()
        link.tx.close()

    def test_portable_probe_and_tampered_receipt(self):
        import os
        import sys
        from types import SimpleNamespace
        from unittest.mock import Mock
        from hisparse_onload.testing import load_test_sdk
        from . import portable_onload_probe as probe
        from .r9_client_probe import receipt

        link, _ = setup("staged")
        link.kv.init = Mock()
        modules = {"yr.datasystem.hisparse": load_test_sdk(),
                   "yr.datasystem.kv_client": SimpleNamespace(KVClient=lambda **kwargs: link.kv)}
        cfg = dict(window_bytes=4 << 20, local=dict(host="test", port=1), integrity_mode="standard",
                   read_transport=dict(provider="datasystem"))
        with patch.dict(sys.modules, modules), patch.dict(os.environ, HISPARSE_READ_POLICY="3"), \
                patch("hisparse_onload.ds_direct.open_direct", return_value=link.tx):
            report = probe.run(cfg, mode="staged", device="cpu", layout="c4", row_bytes=584,
                               objects=8, ranges=4, fanout=2, steps=8, warmup=1)
        row = receipt(report, 2, require_native=False)
        self.assertEqual(row["posted_bytes"], row["unique_bytes"])
        self.assertFalse(link.kv.objects)
        with self.assertRaises(ValueError):
            receipt(report, 2)
        report["evidence"]["client_after_close"]["pull_ds_live"] = 1
        with self.assertRaises(ValueError):
            receipt(report, 2, require_native=False)

    def test_lost_retirement_reply_retries_same_session(self):
        link, store = setup("staged")
        link.tx.prepare(store, [store.put("x", b"x")])
        release = link.kv.release_direct_reads
        calls = []

        def unreliable(keys, session, *, rails):
            calls.append((tuple(keys), session, rails))
            release(keys, session, rails=rails)
            if len(calls) == 1:
                raise TimeoutError("reply lost")

        with patch.object(link.kv, "release_direct_reads", unreliable):
            link.tx.close()
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], calls[1])
        self.assertEqual(link.tx.stats()["pull_ds_release_retries"], 1)

    def test_child_cannot_read_or_unimport_parent_segment(self):
        link, store = setup("staged")
        ref = store.put("a", b"a")
        link.tx.prepare(store, [ref])
        with patch("hisparse_onload.client_process.epoch", object()):
            with self.assertRaises(DrainError):
                with link.tx.imports.window([ref]):
                    self.fail("inherited window became visible")
            with self.assertRaises(DrainError):
                link.tx.imports.retire([ref])
        self.assertEqual(link.kv.events, [("grant", 1)])
        link.tx.close()

    def test_one_release_per_session_and_no_reopening_after_subset(self):
        link, store = setup("staged", batch=1)
        refs = [store.put(k, k.encode()) for k in ("a", "b", "c", "d")]
        link.tx.prepare(store, refs[:2])
        link.tx.prepare(store, refs[2:3])
        groups = set(key[0] for key in link.kv.regions)
        self.assertEqual(len(groups), 1)
        link.tx.discard(store, refs[0])
        link.tx.prepare(store, refs[3:])
        self.assertEqual(len(set(key[0] for key in link.kv.regions)), 2)
        link.tx.close()
        self.assertCountEqual([n for op, n in link.kv.events if op == "release"], [1, 2, 1])
        self.assertEqual(link.tx.stats()["pull_ds_sessions"], 2)

    def test_worker_vs_two_client_modes_without_external_owner(self):
        from .r9_fusion_grid import grid
        from .residency_matched import plan
        for control in ("packed", "demand", "prepare"):
            policies = grid("screen", {}, routes="client", worker_control=control)["native"]
            p = plan("screen", read_matrix="client", group="strategy", policies=policies, rounds=1)
            self.assertEqual(tuple(p["arms"]), ("packed", "pull-host", "pull-gpu"))
            worker = p["policies"]["packed"]["env"]
            self.assertEqual(worker.get("HISPARSE_WORKER_READ", 0), int(control != "packed"))
            self.assertEqual(worker.get("HISPARSE_WORKER_PREPARE", 0), int(control == "prepare"))
