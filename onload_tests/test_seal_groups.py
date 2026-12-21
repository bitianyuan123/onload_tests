import os
from threading import Event, get_ident
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload import PageTransfer, RowLayout
from hisparse_onload.async_seal import DeferredSeals
from hisparse_onload.pull_transport import PullTransport
from hisparse_onload.testing import NativeKVFixture, fixture_store, load_test_sdk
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
        self.assertEqual(self.queue.inflight + len(self.receipts), 2)
        self.assertFalse(self.queue.pending)
        self.submit(2)
        self.queue.drain(transfer=self.writers[2])
        self.queue.close()
        self.check(3)
        sdk = self.root.profile_snapshot()
        self.assertEqual(sdk["write_data_set_calls"], 3)
        self.assertEqual(sdk["write_receipt_verify_calls"], 2)
        self.assertEqual(sdk["write_intent_verify_calls"], 2)
        self.assertFalse(self.queue.nx_pool)

    def test_one_poll_and_one_completion_per_group_keep_per_page_budget(self):
        self.start(HISPARSE_SEAL_TRACE_LIMIT="4")
        writer = self.writers[0].store
        ready, release = Event(), Event()
        commit = writer.commit_sealed_batch

        def blocked(*args, **kwargs):
            ready.set()
            if not release.wait(5):
                raise TimeoutError
            return commit(*args, **kwargs)

        with patch.object(writer, "commit_sealed_batch", blocked):
            try:
                for i in range(4):
                    self.submit(i)
                self.assertTrue(ready.wait(2))
                self.assertEqual((len(self.queue.jobs), self.queue.inflight, self.queue.held), (1, 4, 16))
                future = self.queue.jobs[0][0]
                with patch.object(future, "done", wraps=future.done) as done, \
                        patch.object(future, "result", wraps=future.result) as result:
                    self.queue.poll()
                    done.assert_called_once()
                    result.assert_not_called()
                    release.set()
                    self.queue.drain(transfer=self.writers[-1])
                    result.assert_called_once()
            finally:
                release.set()
                self.queue.close()
        self.assertEqual(self.queue.inflight, 0)
        self.assertEqual(self.tx.stats()["seal_peak"], 4)
        self.assertTrue(all(p["installed_ns"] for p in self.queue.trace[0]["pages"]))
        self.check(4)

    def test_backpressure_waits_for_one_full_group_and_drain_skips_unrelated_group(self):
        self.start(HISPARSE_SEAL_BATCH_PAGES="2", HISPARSE_ASYNC_SEAL_DEPTH="2")
        writer = self.writers[0].store
        ready, release = Event(), Event()
        commit = writer.commit_sealed_batch

        def blocked(*args, **kwargs):
            ready.set()
            if not release.wait(5):
                raise TimeoutError
            return commit(*args, **kwargs)

        from concurrent.futures import wait

        def unblock(futures, **kwargs):
            submitted = list(futures)
            self.assertEqual(len(submitted), 1)
            release.set()
            return wait(submitted, **kwargs)

        with patch.object(writer, "commit_sealed_batch", blocked), patch("hisparse_onload.async_seal.wait", unblock):
            try:
                self.submit(0)
                self.submit(1)
                self.assertTrue(ready.wait(2))
                self.queue.drain(transfer=self.writers[2])
                self.assertFalse(self.receipts)
                self.assertEqual(self.queue.inflight, 2)
                self.submit(2)
                self.assertEqual(len(self.receipts), 2)
                self.submit(3)
            finally:
                release.set()
                self.queue.close()
        self.check(4)
        self.assertEqual(self.tx.stats()["seal_backpressure_events"], 1)
        self.assertEqual(self.tx.stats()["seal_peak"], 2)

    def test_failed_install_reports_failure_and_releases_group(self):
        self.start()
        self.receipts = Mock()
        self.receipts.append.side_effect = [None, ValueError(), None, None]
        for i in range(4):
            self.submit(i)
        with self.assertRaisesRegex(RuntimeError, "seal failed"):
            self.queue.close()
        self.assertEqual(self.receipts.append.call_count, 4)
        self.assertEqual(self.tx.stats()["seal_confirmed"], 3)
        self.assertEqual(self.queue.inflight, 0)
        self.assertFalse(self.queue.held or self.root.window_used)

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
            if multi:
                self.assertEqual(results[0]["timed_sdk_calls"], 6 if receipt else 10)
            self.assertFalse(client.objects)

    def test_probe_integrity_override_and_timed_logical_calls(self):
        def open_fixture(options, *, host_only):
            self.assertTrue(host_only)
            return load_test_sdk().HiSparseStore(client, 131072, namespace=options["namespace"],
                                                 profile=options["profile"], integrity_mode=options["integrity_mode"])

        schedules = [(1, 1, False), (1, 1, True), (4, 1, True), (4, 4, True), (16, 4, True)]
        for mode, totals in (("strict", (80, 48, 36, 36, 33)), ("standard", (96, 64, 40, 40, 34))):
            previous = "standard" if mode == "strict" else "strict"
            config = dict(integrity_mode=previous)
            for (group, workers, receipt), total in zip(schedules, totals, strict=True):
                client = Owner()
                with self.subTest(mode=mode, group=group, workers=workers, receipt=receipt), \
                        patch("onload_tests.r9_seal_probe.open_store", open_fixture):
                    row, = run(config, pages=16, group=group, workers=workers, rounds=1, page_bytes=4096,
                               receipt=receipt, multi=False, integrity_mode=mode)
                    self.assertEqual(row["integrity_mode"], mode)
                    self.assertEqual(row["timed_sdk_calls"], total)
                    self.assertEqual(row["write_confirm_calls"], 16 // group if mode == "standard" else 0)
                    self.assertEqual(row["write_confirm_bytes"], 65536 if mode == "standard" else 0)
                    self.assertEqual(row["write_confirm_ns"] > 0, mode == "standard")
                    self.assertFalse(client.objects)
                    self.assertEqual(config["integrity_mode"], previous)
        with patch("onload_tests.r9_seal_probe.open_store", open_fixture):
            row, = run({"integrity_mode": "standard"}, pages=1, group=1, workers=1, rounds=1, page_bytes=64,
                       receipt=False, multi=False)
        self.assertEqual((row["integrity_mode"], row["timed_sdk_calls"]), ("standard", 6))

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
                self.assertEqual(cases["g4d1layers4"][arm]["env"],
                                 {**cases["g4d1"][arm]["env"], "HISPARSE_PUBLISH_LAYERS": 4})
                self.assertEqual(cases["g4d1pub4layers4"][arm]["env"],
                                 {**cases["g4d1layers4"][arm]["env"], "HISPARSE_PUBLISH_WORKERS": 4})
                self.assertEqual(cases["g4d1fence"][arm]["env"],
                                 {**cases["g4d1"][arm]["env"], "HISPARSE_REPLAY_SEAL_FENCE": 1})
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
