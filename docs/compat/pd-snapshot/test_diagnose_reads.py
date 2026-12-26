import unittest

from diagnose_reads import validate_trace, verify_conditions
from row_tails import check_events, slow_windows, tail


class Diagnostics(unittest.TestCase):
    def test_trace_completeness(self):
        trace = dict(trace_batches=2, batches=2, posts=4, trace_chains=4, trace_wait_ready=1, trace_wait_pending=3,
                     wait_ns=19, trace_pending_ns=15, trace_notify_to_return_ns=4, trace_windows=3,
                     trace_overlap_batches=1, trace_overlap_ns=9)
        validate_trace(trace, True, False)
        validate_trace({}, False, True)
        for key in ("trace_batches", "trace_chains", "trace_wait_ready", "wait_ns", "trace_overlap_ns"):
            with self.assertRaises(RuntimeError):
                validate_trace({**trace, key: 0}, True, False)
        with self.assertRaises(RuntimeError):
            validate_trace(trace, True, True)
        with self.assertRaises(RuntimeError):
            validate_trace(trace, False, False)

    def test_event_modes_on_complete_chains(self):
        base = dict(wrs=256, posts=16, completion_groups=16, trace_event_entries=256, trace_wr_metric_samples=256)
        check_events(base, 0, 1, True)
        grouped = dict(base, trace_event_blocks=16)
        check_events(grouped, 1, 1, True)
        with self.assertRaisesRegex(RuntimeError, "direct event"):
            check_events(grouped, 2, 1, True)
        with self.assertRaisesRegex(RuntimeError, "per-WR"):
            check_events(grouped, 1, 0, True)
        check_events(dict(grouped, trace_event_entries=16, trace_wr_metric_samples=0), 2, 0, True)
        check_events(dict(wrs=1, posts=1, trace_event_entries=1), 2, 0)

    def test_matched_step_tail_is_not_delta_of_quantiles(self):
        def sample(step, drift=0):
            return dict(step=step, wall_ns=80 + drift, cpu_ns=19, release_ns=step, release_cpu_ns=3, plan_ns=0,
                        native=dict(wrs=2, posts=1, credit_stalls=int(bool(drift)), wait_ns=5, post_ns=8),
                        sdk=dict(read_native_ns=40 + drift, read_index_plan_ns=17))

        rows = [sample(i, 40 if i in (100, 101) else 0) for i in range(512)]
        peers = [sample(i, 17 if i == 100 else 0) for i in range(512)]
        selected = tail(rows, peers)
        top = selected["at_or_above_p99"][0]
        self.assertEqual((top["step"], top["peer"]["step"], top["minus_peer_ns"]), (100, 100, 23))
        self.assertEqual(top["other_ns"], 23)
        self.assertEqual(selected["cost"]["post_ns_per_wr"], 4)
        self.assertNotIn("trace_post_call_ns_per_wrs", selected["cost"])
        self.assertEqual(selected["slowest_release"]["step"], 511)
        rows = [sample(i, 100 if i in (3, 4) else 0) for i in range(120)]
        self.assertEqual(slow_windows(rows, ["x", "y"])[0], dict(start=3, end=4, count=2, wall_ns=360))
        self.assertEqual(tail(rows[::2], peers)["mean_delta_vs_rest"]["native_ns"], 100)

    def test_layout_plane_and_issuer_axes(self):
        a = dict(mode="worker", profile=False, digest="kv", inputs="rows", warmup=12, steps=3072,
                 pages=128, requests=4, compact_plan=True, chain=16, depth=4, issuer_trace=False,
                 layout="c4", planes=False, dst_sge=1, events=0, metrics=1, gc_policy=dict(enabled=True, frozen=False, override=False,
                                                                     thresholds=[700, 10, 10], python="3.11", trace=False))
        b = dict(a, layout="interleaved")
        verify_conditions(b, "layout", True, a)
        verify_conditions(dict(b, chain=32), "chain", True, b)
        verify_conditions(dict(b, depth=1), "depth", True, b)
        verify_conditions(dict(b, events=2), "events", True, b)
        verify_conditions(dict(b, metrics=0), "metrics", True, b)
        with self.assertRaisesRegex(RuntimeError, "unpaired metrics"):
            verify_conditions(dict(b, events=2, metrics=0), "events", True, b)
        verify_conditions(dict(b, planes=True, dst_sge=2), "planes", True, dict(b, dst_sge=2))
        for axis, changes in (("layout", {"planes": True}), ("layout", {"chain": 8}),
                              ("depth", {"depth": 2}), ("chain", {"chain": 32}), ("planes", {"planes": True})):
            with self.assertRaises(RuntimeError):
                verify_conditions(dict(b, **changes), axis, True, a)
        with self.assertRaisesRegex(RuntimeError, "wrong chain"):
            verify_conditions(a, "chain", True, a)

    def test_one_variable_per_experiment(self):
        base = dict(mode="client", profile=False, digest="kv", inputs="rows", steps=512, warmup=12,
                    pages=128, requests=4, compact_plan=True, gc_policy=dict(
                        trace=True, enabled=True, python="3.11", frozen=False, override=False, thresholds=[700, 10, 10]))
        candidate = dict(base, gc_policy=dict(base["gc_policy"], override=True, thresholds=[1000000, 1000, 1000]))
        verify_conditions(candidate, "gc", True, base)
        verify_conditions(base, "compact", True, dict(base, compact_plan=False))
        for reason in (dict(inputs="extra"), dict(compact_plan=False), dict(gc_policy=base["gc_policy"])):
            with self.assertRaises(RuntimeError):
                verify_conditions(dict(candidate, **reason), "gc", True, base)
