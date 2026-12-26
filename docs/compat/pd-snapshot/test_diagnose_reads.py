import unittest

from diagnose_reads import validate_trace, verify_conditions
from row_tails import access_summary, amortization, check_event_mode, check_events, slow_windows, tail


class Diagnostics(unittest.TestCase):
    def test_runtime_mode_and_routes(self):
        data = dict(wrs=32, posts=2, completion_groups=2, trace_event_blocks=2, trace_event_routes=1,
                    trace_event_entries=16, trace_wr_metric_samples=32, event_mode_3_batches=1)
        check_event_mode(data, 3, "worker")
        check_events(data, 3, 1, True)
        for altered in ({}, dict(event_mode_2_batches=1), dict(event_mode_mixed_batches=1)):
            with self.assertRaisesRegex(RuntimeError, "A Worker reported"):
                check_event_mode(altered, 3, "worker")
        with self.assertRaisesRegex(RuntimeError, "wrong event route"):
            check_events(data, 2, 1)
        with self.assertRaisesRegex(RuntimeError, "route/TBB"):
            check_events(dict(data, trace_event_entries=32), 3, 1)
        with self.assertRaisesRegex(RuntimeError, "direct event"):
            check_events(dict(data, trace_event_routes=0, trace_event_entries=32), 3, 1, True)

    def test_setup_costs_and_paired_amortization(self):
        def run(write):
            return dict(lifecycle=dict(write_ns=write, handoff_ns=3, retire_ns=101), materialize_ns=5,
                        index_build_ns=7, index_clear_ns=31)

        def sample(ns, size):
            return dict(wall_plus_release_ns=ns, requests=4, rows=size, native={},
                        access=dict(requested_rows=8, unique_rows=2))

        data = dict(a=[sample(31, 64), sample(20, 8)], b=[sample(21, 64), sample(18, 8)])
        result = amortization(dict(a=run(20), b=run(37)), data, "a", "b")
        self.assertEqual((result["setup_delta_ns"], result["measured_net_saving_ns"]), (17, -5))
        self.assertEqual(result["measured_mix"]["estimated_break_even_steps"], 3)
        self.assertEqual(result["estimated_4x64"]["estimated_break_even_steps"], 2)
        self.assertEqual(result["arms"]["a"]["with_cleanup_ns"], 218)
        slower = amortization(dict(a=run(20), b=run(37)), data, "b", "a")
        self.assertIsNone(slower["measured_mix"]["estimated_break_even_steps"])
        self.assertEqual(access_summary(data["a"], True)["dedup_fraction"], 0.75)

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
