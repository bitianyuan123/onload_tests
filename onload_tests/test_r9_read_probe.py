"""CPU-only provider for the standalone READ probe, including the real session scheduler."""

from contextlib import redirect_stdout
from dataclasses import replace
from io import StringIO
import json
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from hisparse_onload.multirail import Completion
from hisparse_onload.urma_pull import RegisteredReadSession
from .r9_read_probe import ProbeError, main, run


class _Fake:
    read_rails = ("private-link-A", "private-link-B")
    generation = 17

    def __init__(self, *, target, source, destination_bytes):
        self.target = target
        self.source = source
        self.buf = bytearray(destination_bytes)
        self.events = []
        self.closed = self.rounds = 0
        self.poison = []
        self.session = RegisteredReadSession(
            self, rails=self.read_rails, source_bytes=len(source), destination_bytes=destination_bytes,
            generation=self.generation, is_live=lambda g: g == 17, wait_reusable=lambda **kw: None,
            max_wr_bytes=4096, queue_depth=8, max_dst_sge=4, post_chain=8)

    def post_chain(self, batch):
        for rail, number, local, offset in batch:
            start = offset
            for dst, n in local:
                self.buf[dst:dst+n] = self.source[offset:offset+n]
                offset += n
            self.events.append(Completion(number, rail, offset-start))
        return len(batch), None

    def wait_completions(self, *, timeout_s):
        result, self.events = self.events[::-1], []
        return result

    def wait_visible(self, *, timeout_s):
        self.rounds += 1

    def reset(self, poison):
        self.poison.append(poison)
        self.buf[:] = bytes([poison]) * len(self.buf)

    def snapshot(self):
        return bytes(self.buf)

    def control_counts(self):
        return dict(owner_rpc=4, worker_get=3, query_meta=2, secret="private-field")

    def release(self):
        self.closed += 1


class ReadProbeTests(unittest.TestCase):
    def factory(self, **kw):
        self.probe = _Fake(**kw)
        return self.probe

    def test_scatter_and_reversed_cqes(self):
        digests = []
        for target in ("host", "gpu"):
            factory = Mock(side_effect=self.factory)
            row = run(factory, target=target, iterations=29)
            factory.assert_called_once()
            self.assertEqual((self.probe.closed, self.probe.rounds), (1, 29))
            self.assertEqual(self.probe.poison[:2], [0xA5, 0x5A])
            self.assertEqual(row["session_read_ns"]["samples"], 29)
            self.assertEqual(row["rail_bytes"], [2336 * 29] * 2)
            self.assertEqual(row["totals"]["nbytes"], 8 * 584 * 29)
            self.assertTrue(row["multi_sge_observed"])
            self.assertGreater(row["wrs_per_post"], 1)
            self.assertTrue(row["control_complete"])
            self.assertFalse(any(row["control_delta"].values()))
            self.assertFalse(row["physical_path_verified"])
            digests.append(row["output_sha256"])
        self.assertEqual(*digests)

    def bar1_factory(self, **kwargs):
        p = self.factory(**kwargs)
        def verify():
            self.assertFalse(p.closed)
            self.assertEqual(p.rounds, 5)
            return dict(destination="local_non_pin", same_context=True, read_cqe_errors=0,
                        bar1_snapshot=p.snapshot(), source_snapshot=p.source, private="ignored")
        p.verify_bar1 = verify
        return p

    def test_bar1_read_verifies_both_ends_before_release(self):
        result = run(self.bar1_factory, target="gpu", iterations=3, warmup=2, verify_bar1=True)
        self.assertEqual(self.probe.closed, 1)
        self.assertEqual(result["bar1"]["final_window_checked_bytes"], 5696)
        self.assertEqual(result["bar1"]["owner_source_checked_bytes"], 37440)
        self.assertFalse(result["physical_path_verified"])
        self.assertNotIn("private", json.dumps(result))
        for target, route in (("host", "read"), ("gpu", "write")):
            factory = Mock()
            with self.assertRaisesRegex(ProbeError, "requires_gpu_read"):
                run(factory, target=target, route=route, iterations=1, verify_bar1=True)
            factory.assert_not_called()

    def test_bar1_read_rejects_wrong_registration_corruption_and_unknown_controls(self):
        for change in (dict(destination="self_import"), dict(same_context=1), dict(read_cqe_errors=4),
                       dict(read_cqe_errors=False), dict(bar1_snapshot=b""), dict(source_snapshot=b"")):
            def factory(**kwargs):
                p = self.bar1_factory(**kwargs)
                verify = p.verify_bar1
                p.verify_bar1 = lambda: dict(verify(), **change)
                return p
            with self.subTest(change=change), self.assertRaises(ProbeError):
                run(factory, target="gpu", iterations=5, verify_bar1=True)
            self.assertEqual(self.probe.closed, 1)
        for counters in (lambda p: dict(worker_get=1),
                         lambda p: dict(worker_get=1, owner_rpc=p.rounds, query_meta=1)):
            with patch.object(_Fake, "control_counts", counters), self.assertRaisesRegex(ProbeError, "controls"):
                run(self.bar1_factory, target="gpu", iterations=5, verify_bar1=True)
            self.assertEqual(self.probe.closed, 1)

    def test_bar1_cli_blocks_if_provider_cannot_check(self):
        with redirect_stdout(StringIO()) as out:
            rc = main(["--factory", __name__ + ":_Fake", "--target", "gpu", "--verify-bar1"])
        self.assertEqual((rc, json.loads(out.getvalue())["status"]), (77, "BLOCKED"))

    def test_source_fragmentation_fixed_payload(self):
        for pattern, wrs in (("linear", 4), ("clustered", 4), ("isolated", 16)):
            with self.subTest(pattern=pattern):
                row = run(self.factory, target="host", iterations=29, pattern=pattern)
                self.assertEqual(row["totals"]["wrs"], wrs * 29)
                self.assertEqual(row["totals"]["nbytes"], 4672 * 29)
                self.assertEqual(row["rail_bytes"], [2336 * 29] * 2)

    def test_one_rail_wr_counts_depend_on_both_layouts(self):
        from hisparse_onload.rail_plan import plan_writes
        from hisparse_onload.urma_pull import _plan
        from .r9_read_probe import _spans
        for pattern, guarded, compact in (("linear", (4, 16), (2, 2)), ("clustered", (4, 16), (4, 2)),
                                          ("isolated", (16, 16), (16, 4))):
            for layout, expected in (("guarded", guarded), ("compact", compact)):
                spans = _spans(0, pattern, layout)
                r = _plan(spans, 37440, 5696, ("a",), 8192, 4, 1)
                w = plan_writes(spans, source_bytes=37440, destination_bytes=5696, rails=(0,),
                                max_wr_bytes=8192, max_src_sge=4)
                self.assertEqual((len(r), len(w)), expected)
                self.assertEqual((sum(wr.nbytes for wr in r), sum(wr.nbytes for wr in w)), (4672, 4672))

    def test_owner_control_is_separate_and_warmup_not_counted(self):
        with self.assertRaises(NotImplementedError):
            run(self.factory, target="host", iterations=5, route="write")
        def control(**kw):
            p = self.factory(**kw)
            p.session.write = p.session.read
            p.session.read = Mock(side_effect=AssertionError("automatic READ fallback"))
            p.control_counts = lambda: dict(owner_rpc=p.rounds)
            return p
        baseline = run(self.factory, target="host", iterations=10)
        trial = run(control, target="host", iterations=10, warmup=7, route="write")
        self.assertEqual(trial["output_sha256"], baseline["output_sha256"])
        self.assertEqual(trial["control_delta"]["owner_rpc"], 10)
        self.assertEqual(trial["session_write_ns"]["samples"], 10)
        self.assertEqual(self.probe.rounds, 17)

    def test_read_does_not_repeat_first_plan(self):
        def factory(**kw):
            probe = self.factory(**kw)
            original, first = probe.session.read, []
            def replay(spans, **kwargs):
                if not first:
                    first.extend(spans)
                return original(first, **kwargs)
            probe.session.read = replay
            return probe

        with self.assertRaisesRegex(ProbeError, "guard_mismatch"):
            run(factory, target="host", iterations=3)
        self.assertEqual((self.probe.closed, self.probe.rounds), (1, 2))

    def test_padding_damage_is_fatal(self):
        with patch.object(_Fake, "snapshot", lambda p: bytes(p.buf[:640] + b"x" + p.buf[641:])):
            with self.assertRaisesRegex(ProbeError, "guard_mismatch"):
                run(self.factory, target="gpu", iterations=3)
        self.assertEqual((self.probe.closed, self.probe.rounds), (1, 1))

    def test_missing_or_changing_counters(self):
        with patch.object(_Fake, "control_counts", None):
            row = run(self.factory, target="host", iterations=1)
            self.assertFalse(row["control_complete"])
            self.assertEqual(list(row["control_delta"].values()), [None] * 3)
        with patch.object(_Fake, "control_counts", lambda p: dict(worker_get=p.rounds)):
            row = run(self.factory, target="host", iterations=3)
            self.assertFalse(row["control_complete"])
            self.assertEqual(row["control_delta"], dict(owner_rpc=None, worker_get=3, query_meta=None))
        with patch.object(_Fake, "control_counts", lambda p: dict(query_meta=9-p.rounds)):
            with self.assertRaisesRegex(ProbeError, "counter_reset"):
                run(self.factory, target="host", iterations=3)
            self.assertEqual(self.probe.closed, 1)

    def test_bad_accounting_rejected(self):
        for change in (dict(by_rail={"oops": 4}), dict(completions=0), dict(posts=True), dict(nbytes=123)):
            def factory(**kw):
                probe = self.factory(**kw)
                read = probe.session.read
                probe.session.read = lambda *a, **k: replace(read(*a, **k), **change)
                return probe
            with self.subTest(change=change), self.assertRaisesRegex(ProbeError, "invalid_read_accounting"):
                run(factory, target="host", iterations=2)
            self.assertEqual((self.probe.closed, self.probe.rounds), (1, 1))

    def test_wrong_target_and_generation(self):
        for change in (dict(target="gpu"), dict(generation=True), dict(generation=0)):
            def factory(**kw):
                probe = self.factory(**kw)
                vars(probe).update(change)
                return probe
            with self.subTest(change=change), self.assertRaisesRegex(ProbeError, "invalid_probe_binding"):
                run(factory, target="host", iterations=1)
            self.assertEqual((self.probe.closed, self.probe.rounds), (1, 0))

    def cli(self):
        with redirect_stdout(StringIO()) as out:
            rc = main(["--factory", __name__ + ":_Fake", "--target", "gpu", "--iterations", "3"])
        self.assertNotIn("private", out.getvalue())
        return rc, json.loads(out.getvalue())

    def test_cli_redaction_and_fail_closed(self):
        rc, row = self.cli()
        self.assertEqual((rc, row["status"]), (0, "VERIFIED"))
        with patch(__name__ + "._Fake", return_value=SimpleNamespace(session=None)) as factory:
            rc, row = self.cli()
            self.assertEqual((rc, row["status"]), (77, "BLOCKED"))
            factory.assert_called_once()
        with patch.object(_Fake, "snapshot", side_effect=RuntimeError("private-host")) as snap:
            rc, row = self.cli()
            self.assertEqual((rc, row["status"]), (1, "FAILED"))
            snap.assert_called_once()

    def test_cqe_status_survives_quarantined_close_without_exposing_provider_details(self):
        def failed(probe, **kwargs):
            return [replace(probe.events.pop(), status=4)]

        with patch.object(_Fake, "wait_completions", failed), patch("hisparse_onload.urma_pull._quarantined", []) as held:
            rc, row = self.cli()
            self.assertTrue(held)
        self.assertEqual((rc, row["status"], row["read_cqe_status"]), (1, "FAILED", 4))
        self.assertTrue(row["drain_unconfirmed"])
