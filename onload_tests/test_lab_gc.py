import gc
import unittest
from types import SimpleNamespace

from . import lab_campaign as campaign
from .lab_gc import CollectionTrace, analyze


def step(i):
    start = 100 + 100 * i
    return dict(ordinal=i, warmup=False, write_begin_ns=start - 10, start_ns=start, end_ns=start + 50,
                resolve_submit_ns=5, plan_export_ns=10, onload_ns=20, attention_and_drain_ns=15,
                wall_ns=50, thread_cpu_ns=40)


class GCTests(unittest.TestCase):
    def test_clip_at_phase_and_step_boundaries(self):
        rows = [step(i) for i in range(3)]
        trace = CollectionTrace()
        trace.events = [(80, 92, 2, 42, 9), (111, 145, 0, 43, 0), (150, 190, 1, 44, 3)]
        self.assertEqual(trace.join(rows)["overlaps"], {2: 1, 0: 1})
        first, second = rows[0]["gc_overlap"]
        self.assertEqual(first["phases_ns"], {"pre_step": 2})
        self.assertEqual(second["phases_ns"], {"export": 4, "onload": 20, "attention_drain": 10})
        report = analyze(rows, threshold_ns=49, lag=2)
        self.assertEqual(report["counts"], dict(slow=3, measured=3, gc_in_interval=1, slow_gc_in_interval=1, slow_at_lag=1))
        self.assertEqual(report["top"][0]["gc_ns"], 34)
        self.assertEqual(analyze(rows, threshold_ns=19, lag=2, metric="onload")["top"][0]["gc_ns"], 20)
        with self.assertRaises(ValueError):
            analyze(rows[::2], threshold_ns=1, lag=1)

    def test_cleanup_after_error_and_bounded_events(self):
        callbacks = gc.callbacks[:]
        with self.assertRaises(RuntimeError), CollectionTrace(limit=1) as trace:
            gc.collect(0)
            gc.collect(0)
            raise RuntimeError
        self.assertEqual(callbacks, gc.callbacks)
        self.assertEqual(len(trace.events), 1)
        self.assertGreater(trace.dropped, 0)


class BindingCampaignTests(unittest.TestCase):
    def test_verified_control_and_candidate(self):
        args = SimpleNamespace(ablate="fast-bindings", cases=["pool-read"], fixture=False)
        for label, (_, flags) in campaign._variants(args).items():
            enabled = int(label == "candidate")
            final = dict(direct_fast_bindings=enabled, direct_fast_read_calls=enabled * 3, direct_transfers=3)
            run = dict(runtime=dict(flags=flags), direct_final=final, direct_options=dict(compact_io=True))
            campaign._confirm_variant(run, flags)
            final["direct_fast_read_calls"] += 1
            with self.assertRaises(ValueError):
                campaign._confirm_variant(run, flags)
        for name in ("write", "local"):
            args.cases = [name]
            with self.assertRaises(ValueError):
                campaign._variants(args)

class PolicyTest(unittest.TestCase):
    def test_isolated_boundary(self):
        import subprocess
        import sys

        subprocess.run([sys.executable, "-B", "-c", """
import gc, os
from onload_tests.lab_gc import SequenceCollections
for policy in ('normal', 'collect', 'freeze'):
    os.environ['HISPARSE_LAB_GC_POLICY'] = policy
    report = {}
    scope = SequenceCollections(report)
    try:
        scope.start()
        assert gc.isenabled()
        assert bool(gc.get_freeze_count()) == (policy == 'freeze')
    finally:
        scope.close()
        scope.close()
    assert not gc.get_freeze_count()
    assert report['gc_policy'] == policy and report['peak_rss_kib'] > 0
    assert bool(report['gc_end_ns']) == (policy != 'normal')
gc.freeze()
try:
    SequenceCollections({})
except ValueError:
    pass
else:
    raise AssertionError('pre-frozen runtime accepted')
assert gc.get_freeze_count()
gc.unfreeze()
"""], check=True, timeout=15)
