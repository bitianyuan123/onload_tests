import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from uuid import uuid4

from . import r9_pair_trials as pairs, residency_matched as matched
from .test_residency_breakdown import _capture


def _write_trial(path, *, workers=1, seed=7, trial_id=None, runtime="a", speed=1):
    path.mkdir(exist_ok=True)
    work = dict(requests=1, layers=1, steps=1002, batch_size=1, max_active=1, cache_warmup_steps=1,
                topk=1, pattern="controlled", miss_count=1, decode_writeback=False, seed=seed)
    plan = matched.plan("origin", workload=work, rounds=1, group="strategy",
                        shared_policy=dict(env={"HISPARSE_PUBLISH_WORKERS": workers}))
    plan["trial_id"] = trial_id or uuid4().hex
    (path / "plan.json").write_text(json.dumps(plan))
    span = dict(samples=1000, tokens=1000, elapsed_ns=1_000_000_000, tokens_per_s=1000,
                p50_ms=1, p95_ms=1, p99_ms=1)
    empty = dict(samples=0, tokens=0, elapsed_ns=0)
    for phase, arm in plan["jobs"]:
        capture, _ = _capture(plan, phase, arm)
        capture.update(layer_trace_enabled=False, session_wall_ns=5_000_000_000,
                       run_id=uuid4().hex)
        capture["provenance"]["client_id"] = runtime * 64
        data = capture["data"]
        data["residency_timings"]["samples"] = 1001
        data["cache_phases"]["later"].update(batch_layers=1001, read_rh2d_pages=3 if arm == "required" else 0)
        data["verified_attention_outputs"] = 1002 if phase == "check" else 0
        replay = capture["replay"]
        replay.update(generated_tokens=1002, batches_by_size={"1": 1002}, decode_active_s=2,
                      decode_active_tokens_per_s=501, wall_s=4/speed)
        replay["per_request"][0]["token_ms"] = list(range(1, 1003))
        replay["steady_decode"] = dict(schema=1, warmup_steps=1, batches=1001, tokens=1001,
                                      batch_layers=1001, active_ns=1_001_000_000, active_tokens_per_s=1000,
                                      active_batch_ms=dict(p50=1, p95=1, p99=1),
                                      intervals=dict(stable=span, same_batch=span, rotated=empty, admit_or_release=empty))
        (path / f"{phase}-{arm}.json").write_text(json.dumps(capture))
    return plan


class PairTests(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folders = [Path(tmp.name) / str(i) for i in range(10)]
        self.before, self.after = self.folders[:5], self.folders[5:]
        self.plans = [_write_trial(path) for path in self.folders]

    def check(self):
        return pairs.compare(self.before, self.after)

    def test_independent_aa_preserves_plan_ids(self):
        r = self.check()
        self.assertEqual(r["original_exclusions"], {"insufficient_repeats": 20})
        self.assertEqual(len(set(r["plan_ids"]["A"] + r["plan_ids"]["B"])), 10)
        self.assertEqual(r["policy_ids"]["A"], r["policy_ids"]["B"])
        self.assertEqual(r["arms"]["staged"]["tokens_per_s"]["bootstrap_pct"], [0, 0])
        self.assertNotIn("/private/", json.dumps(r))

    def test_independent_ab_allows_policy_and_runtime_changes_between_sides(self):
        for folder in self.after:
            _write_trial(folder, workers=2, runtime="b", speed=2)
        r = self.check()
        self.assertNotEqual(r["policy_ids"]["A"], r["policy_ids"]["B"])
        self.assertFalse(any(r["matching_runtime"].values()))
        self.assertEqual(r["arms"]["required"]["tokens_per_s"]["bootstrap_pct"], [100, 100])

    def test_drift(self):
        for kwargs, message in ((dict(workers=2), "policy drift"), (dict(runtime="b"), "runtime drift"),
                                (dict(trial_id=self.plans[0]["trial_id"]), "reused trial id")):
            _write_trial(self.after[-1], **kwargs)
            with self.assertRaisesRegex(ValueError, message):
                self.check()
        for folder in self.after:
            _write_trial(folder, seed=8)
        with self.assertRaisesRegex(ValueError, "workload"):
            self.check()

    def test_reused_or_foreign_capture(self):
        with self.assertRaises(ValueError):
            pairs.compare(self.before, self.before)
        filename = "r1-required.json"
        old = json.loads((self.before[0] / filename).read_bytes())
        path = self.after[-1] / filename
        last = json.loads(path.read_bytes())
        for field, message in (("run_id", "reused run id"), ("capture_id", "foreign capture")):
            path.write_text(json.dumps({**last, field: old[field]}))
            with self.assertRaisesRegex(ValueError, message):
                self.check()
