import gc
import json
import os
from pathlib import Path
import subprocess
import sys
from unittest import TestCase
from unittest.mock import patch

from . import r9_gc as probe
from .test_replay_diagnose import timeline


def example():
    report, events = timeline()
    origin = report["replay"]["run_start_ns"]
    for row in events[1::2]:
        row.update(onload_start_ns=row["start_ns"] + 100_000, onload_end_ns=row["start_ns"] + 400_000)
    report["replay_gc"] = dict(policy=0, trace=True, clock="monotonic_ns", dropped=0, start_ns=origin-1,
                               end_ns=origin+12_000_000, setup_ns=1, restore_ns=1, frozen=0, events=[
        (origin + 900_000, origin + 1_200_000, 2, 1),
        (origin + 1_300_000, origin + 1_350_000, 1, 0),
        (origin + 3_100_000, origin + 4_500_000, 0, 0),
    ])
    return report, events


class ReplayGC(TestCase):
    def test_default_and_invalid_settings(self):
        state = {}
        with patch.dict(os.environ, HISPARSE_REPLAY_GC_POLICY="0", HISPARSE_REPLAY_GC_TRACE="0"):
            with probe.replay_gc(state):
                self.assertFalse(probe._active.locked())
            self.assertFalse(state)
            for key in ("HISPARSE_REPLAY_GC_POLICY", "HISPARSE_REPLAY_GC_TRACE"):
                with patch.dict(os.environ, {key: "3"}), self.assertRaises(ValueError):
                    probe.replay_gc(state)

    def test_bounded_trace_and_callback_cleanup(self):
        callbacks = list(gc.callbacks)
        with patch.dict(os.environ, HISPARSE_REPLAY_GC_POLICY="0", HISPARSE_REPLAY_GC_TRACE="1"), \
                patch.object(probe, "_LIMIT", 1):
            state = {}
            with probe.replay_gc(state):
                gc.collect(0)
                gc.collect(0)
                with self.assertRaises(RuntimeError), probe.replay_gc({}):
                    pass
            record = state["replay_gc"]
            self.assertEqual(len(record["events"]), 1)
            self.assertGreaterEqual(record["dropped"], 1)
            self.assertEqual(gc.callbacks, callbacks)
            with self.assertRaises(ValueError):
                probe._validate(record)
            with self.assertRaises(OSError), probe.replay_gc({}):
                raise OSError("cancelled")
            self.assertEqual(gc.callbacks, callbacks)
            self.assertFalse(probe._active.locked())

    def test_freeze_is_restored_on_failure_and_rejects_prior_freeze(self):
        script = """
import gc, os
from onload_tests.r9_gc import replay_gc
callbacks, threshold = list(gc.callbacks), gc.get_threshold()
for mode in ('1', '2'):
    os.environ['HISPARSE_REPLAY_GC_POLICY'] = mode
    result = {}
    with replay_gc(result):
        assert gc.isenabled()
        assert bool(gc.get_freeze_count()) == (mode == '2')
        gc.collect(0)
    assert not gc.get_freeze_count() and gc.isenabled() and gc.get_threshold() == threshold
    assert result['replay_gc']['policy'] == int(mode) and result['replay_gc']['events']
    try:
        with replay_gc({}):
            raise KeyboardInterrupt
    except KeyboardInterrupt:
        pass
    assert not gc.get_freeze_count() and gc.callbacks == callbacks
gc.freeze()
try:
    with replay_gc({}):
        raise AssertionError
except RuntimeError:
    assert gc.get_freeze_count()
"""
        subprocess.run([sys.executable, "-BS", "-c", script], check=True, cwd=Path(__file__).resolve().parents[1],
                       env=dict(os.environ, HISPARSE_REPLAY_GC_TRACE="1"))

    def test_scope_clipping_and_non_dispatch_thread_overlap(self):
        report, events = example()
        out = probe.analyze(report, iter(events), slow_us=250)
        self.assertEqual(out["counts_by_generation"], [1, 1, 1])
        self.assertEqual(out["layer_wall"]["gc_overlap_ns"], 250_000)
        self.assertEqual(out["onload"]["gc_overlap_ns"], 150_000)
        self.assertEqual(out["onload"]["main_gc_overlap_ns"], 100_000)
        self.assertEqual(out["onload"]["slow"], 4)
        self.assertEqual(out["onload"]["slow_with_gen2"], 1)
        self.assertEqual(out["onload"]["slow_with_gc"], 1)
        self.assertNotIn("run_id", json.dumps(out))

    def test_real_cpu_replay_onload_bounds_and_cleanup(self):
        from .replay_kv import KVShape, ReplayKV
        from .replay_workload import ReplaySpec, run_replay

        spec = ReplaySpec(requests=2, context_rows=8, steps=4, layers=2, hot_rows=3, topk=2)
        kv = ReplayKV(KVShape(4, 1, 2), context_rows=8, layers=2, hot_rows=3)
        self.addCleanup(kv.close)
        events = []
        report = dict(workload=dict(layers=2), layer_trace_enabled=True, status="OK", run_id="test")
        read = kv._read_selection

        def fill(*args):
            gc.collect(0)
            return read(*args)

        with patch.dict(os.environ, HISPARSE_REPLAY_GC_TRACE="1", HISPARSE_REPLAY_GC_POLICY="0"), \
                patch.object(kv, "_read_selection", side_effect=fill), probe.replay_gc(report):
            report["replay"] = run_replay(spec, kv, max_active=2, batch_size=2,
                                           layer_trace=lambda row: events.append(dict(row, run_id="test")))
        result = probe.analyze(report, events)
        self.assertEqual(result["onload"]["samples"], 8)
        self.assertGreater(result["onload"]["main_gc_overlap_ns"], 0)

    def test_reject_mismatched_or_truncated_input(self):
        report, events = example()
        for key, value in (("dropped", 1), ("clock", "other"), ("end_ns", 0), ("trace", False), ("frozen", "path"),
                           ("events", report["replay_gc"]["events"][::-1])):
            with self.subTest(key=key), self.assertRaises(ValueError):
                probe.analyze(dict(report, replay_gc=dict(report["replay_gc"], **{key: value})), events)
        for wrong in (events[:-1], [dict(row, run_id="other") for row in events],
                      [dict(row, onload_end_ns=row["start_ns"]) for row in events]):
            with self.assertRaises(ValueError):
                probe.analyze(report, wrong)
