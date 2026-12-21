import os
from threading import get_ident
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload import PageTransfer, RowLayout
from hisparse_onload.async_seal import DeferredSeals
from hisparse_onload.pull_transport import PullTransport
from hisparse_onload.testing import NativeKVFixture, fixture_store
from .r9_seal_grid import grid
from .r9_seal_probe import run
from .residency_matrix import plan


class Owner(NativeKVFixture):
    supports_immutable_group = True

    def __init__(self):
        super().__init__()
        self.groups = []

    def set_immutable_group(self, entries, *, durable):
        self.groups.append(len(entries))
        for key, data in entries:
            self.set_immutable(key, data, durable=durable)


class GroupTests(TestCase):
    def start(self, **opts):
        env = dict(HISPARSE_PROFILE="1", HISPARSE_PRIVATE_TAIL_BYTES="128", HISPARSE_TAIL_ARENA="1",
                   HISPARSE_ASYNC_SEAL_DEPTH="4", HISPARSE_SEAL_BATCH_PAGES="4", HISPARSE_SEAL_BORROW="1")
        with patch.dict(os.environ, {**env, **opts}):
            self.client = Owner()
            self.root = fixture_store(1024, client=self.client)
            self.queue = DeferredSeals()
            self.tx = PageTransfer(self.root, profile=True)
            self.scopes = [self.root.private_request() for _ in range(4)]
            self.writers = [self.tx.for_store(scope.store) for scope in self.scopes]
            for scope in self.scopes:
                self.addCleanup(scope.close)
        self.receipts = []
        self.caller = get_ident()

    def submit(self, pos):
        tx = self.writers[pos]
        layout = RowLayout.linear(2, 2)
        base = tx.write("partial", b"ab", layout, layout, [(0, 0)], 4, tail_valid=1)
        tail = tx.write("same", bytes([pos, 7]), layout, layout, [(0, 1)], 4, tail_valid=3,
                        base_ref=base, tail_exclusive=True, defer_seal=True)

        def install(ref):
            self.assertEqual(get_ident(), self.caller)
            self.receipts.append((tx, ref))

        self.queue.submit(tail, "same", install)

    def check(self, count):
        self.assertEqual(len(self.receipts), count)
        self.assertFalse(self.root.window_used or self.queue.held or self.tx.tail_pool.used)
        for tx, ref in self.receipts:
            with tx.store.acquire_read(ref) as lease:
                self.assertEqual(bytes(lease.view), b"ab" + bytes([self.writers.index(tx), 7]))

    def test_real_group_and_single_grant_across_private_scopes(self):
        self.start(HISPARSE_SEAL_MULTI_PUBLISH="1", HISPARSE_PRIVATE_DATA_RECEIPT="1")
        control, imports = Mock(), Mock()
        pull = PullTransport(control, imports, Mock())
        for pos, writer in enumerate(self.writers):
            writer.pull = pull
            self.submit(pos)
        self.queue.close()
        self.check(4)
        self.assertEqual(self.client.groups, [4, 4])
        sdk, tx = self.root.profile_snapshot(), self.tx.stats()
        self.assertEqual(sdk["write_multi_publish_calls"], 2)
        self.assertEqual(sdk["write_intent_verify_calls"], 1)
        self.assertFalse(sdk.get("write_receipt_set_keys"))
        self.assertEqual(tx["seal_batch_groups"], 1)
        self.assertEqual(tx["seal_batch_pages"], 4)
        self.assertEqual(tx["seal_borrowed_bytes"], 16)
        control.prepare.assert_called_once()
        refs = [r for _, r in self.receipts]
        self.assertEqual(control.prepare.call_args.args[0], refs)
        with self.assertRaises((ValueError, PermissionError)):
            pull.prepare_scoped([(self.writers[1].store, refs[0])])
        pull.prepare_scoped([(tx.store, ref) for tx, ref in self.receipts])
        control.prepare.assert_called_once()
        for pos, tx in enumerate(self.writers):
            imports.retire.return_value = [pos + 1]
            pull.discard(tx.store)
            self.assertEqual(len(pull._versions), 3 - pos)
        pull.close()

    def test_delayed_group_flushes_on_poll_and_drain(self):
        self.start(HISPARSE_SEAL_BATCH_POLLS="2", HISPARSE_SEAL_NX_WORKERS="2")
        self.submit(0)
        self.queue.poll()
        self.assertFalse(self.client.objects)
        self.submit(1)
        self.queue.poll()
        self.assertEqual(len(self.queue.jobs), 2)
        self.submit(2)
        self.queue.drain(transfer=self.writers[2])
        self.queue.close()
        self.check(3)
        sdk = self.root.profile_snapshot()
        self.assertEqual(sdk["write_data_set_calls"], 3)
        self.assertEqual(sdk["write_receipt_verify_calls"], 2)
        self.assertEqual(sdk["write_intent_verify_calls"], 2)
        self.assertFalse(self.queue.nx_pool)

    def test_lost_group_reply_checks_each_request(self):
        self.start()
        writer = self.writers[0].store
        commit = writer.commit_sealed_batch

        def lost(*args, **kwargs):
            commit(*args, **kwargs)
            raise OSError("reply lost")

        with patch.object(writer, "commit_sealed_batch", lost):
            for i in range(4):
                self.submit(i)
            self.queue.close()
        self.check(4)

    def test_partial_commit_publishes_no_adapter_entries(self):
        self.start()

        def partial(leases, **_):
            leases[0].store.commit(leases[0])
            raise RuntimeError("incomplete")

        with patch.object(self.writers[0].store, "commit_sealed_batch", partial):
            for i in range(4):
                self.submit(i)
            with self.assertRaisesRegex(RuntimeError, "seal failed"):
                self.queue.close()
        self.assertFalse(self.receipts or self.queue.held or self.root.window_used)
        for scope in self.scopes:
            scope.close()
        self.assertFalse(self.client.objects)

    def test_dispatch_failure_rolls_back_group(self):
        self.start()
        self.submit(0)
        self.submit(1)
        with patch("hisparse_onload.async_seal.ThreadPoolExecutor.submit", side_effect=OSError):
            with self.assertRaises(OSError):
                self.queue.poll()
        self.assertFalse(self.queue.held or self.root.window_used or self.client.objects)
        with self.assertRaisesRegex(RuntimeError, "seal failed"):
            self.queue.close()

    def test_wrong_scope_reply_never_installs(self):
        self.start()
        writer = self.writers[0].store
        commit = writer.commit_sealed_batch
        with patch.object(writer, "commit_sealed_batch", lambda *a, **kw: commit(*a, **kw)[::-1]):
            for i in range(4):
                self.submit(i)
            with self.assertRaisesRegex(RuntimeError, "seal failed"):
                self.queue.close()
        self.assertFalse(self.queue.held or self.root.window_used or self.receipts)

    def test_standalone_probe_measures_only_drained_commits(self):
        def open_fixture(options, *, host_only):
            return fixture_store(4096, client=client)

        for receipt, multi, workers in ((False, False, 1), (True, False, 2), (True, True, 1), (False, True, 1)):
            client = Owner()
            with patch("onload_tests.r9_seal_probe.open_store", open_fixture), patch.dict(os.environ, HISPARSE_PROFILE="1"):
                results = list(run({}, pages=4, group=2, workers=workers, rounds=2, page_bytes=64,
                                   receipt=receipt, multi=multi))
            self.assertEqual(len(results), 2)
            self.assertEqual(results[0]["verified"], 4)
            self.assertEqual(results[0]["write_data_set_calls"], 2 if multi else 4)
            self.assertFalse(client.objects)

    def test_window_pressure_flushes_partial_group(self):
        self.start()
        with patch.object(type(self.writers[0].store), "window_bytes", 32):
            for pos in range(4):
                self.submit(pos)
            self.queue.close()
        self.check(4)
        self.assertEqual(self.tx.stats()["seal_batch_groups"], 2)
        self.assertLessEqual(self.tx.stats()["seal_peak"], 2)

    def test_pending_on_foreign_domain_is_flushed_separately(self):
        self.start()
        other = fixture_store(1024, namespace="other").private_request()
        self.addCleanup(other.close)
        self.writers[1] = self.tx.for_store(other.store)
        self.submit(0)
        self.submit(1)
        self.queue.close()
        self.check(2)
        self.assertFalse(self.tx.stats().get("seal_batch_groups"))

    def test_config(self):
        for case in ("screen", "origin", "split"):
            cases = grid(case, {}, {}, extended=True)
            for arm in ("staged", "required"):
                self.assertEqual(cases["g16nx"][arm]["env"]["HISPARSE_SEAL_BATCH_POLLS"], 4)
                self.assertEqual(cases["g4multipin"][arm]["env"]["HISPARSE_TAIL_ARENA"], 2)
        traces = grid("screen", {}, {}, extended=True, trace_limit=12)
        self.assertEqual(traces["g16nx"]["required"]["env"]["HISPARSE_SEAL_TRACE_LIMIT"], 12)
        with self.assertRaises(ValueError):
            plan("screen", arms=["staged", "required"], policies=traces["g16nx"])
        for change in (dict(SEAL_BATCH_PAGES=5), dict(SEAL_BATCH_POLLS=0), dict(SEAL_NX_WORKERS=3),
                       dict(SEAL_NX_WORKERS=2, SEAL_MULTI_PUBLISH=1), dict(SEAL_BATCH_PAGES=1, SEAL_MULTI_PUBLISH=1)):
            env = {"HISPARSE_ASYNC_SEAL_DEPTH": 4, "HISPARSE_SEAL_BATCH_PAGES": 4,
                   **{"HISPARSE_" + k: v for k, v in change.items()}}
            with patch.dict(os.environ, {k: str(v) for k, v in env.items()}), self.assertRaises(ValueError):
                DeferredSeals()
            with self.assertRaises(ValueError):
                plan("screen", arms=["staged"], policies={"staged": dict(env=env)})
