import unittest

from diagnose_reads import validate_trace, verify_conditions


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
