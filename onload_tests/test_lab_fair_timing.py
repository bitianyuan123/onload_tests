import json
from pathlib import Path
import tempfile
import unittest

import numpy as np

from . import lab_campaign, lab_fair_timing as fair, lab_staged
from .test_lab_v3_audit import _run, _save


class FairTimingTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        names = ["hbm", "pinned"]
        orders = lab_campaign.plan(names, 2)
        config = dict(orders=orders, fixture=True, sequence="decode", steps=128,
                      tile_pages=8, diagnose=False, fence=False, ablate=None, policy="exact",
                      flags={name: lab_campaign.cases()[name] for name in names},
                      variants={name: [name, {}] for name in names})
        _save(self.root / "schedule.json", config)
        for i, order in enumerate(orders):
            for name in order:
                _run(self.root / f"r{i:03d}" / name, name, i)
        _save(self.root / "paired.json", lab_campaign.report(self.root, orders))

    def test_stage_table_only_reports_recomputed_fields(self):
        from . import lab_stage_table
        target = self.root / "stage.md"
        lab_stage_table.main([str(self.root), "--out", str(target), "--baseline", "pinned"])
        lines = target.read_text()
        self.assertIn("|hbm|254|", lines)
        self.assertIn("|pinned|254|", lines)
        self.assertNotIn("SENSITIVE", lines)
        self.assertNotIn(str(self.root), lines)
        with self.assertRaises(FileExistsError):
            lab_stage_table.main([str(self.root), "--out", str(target)])

    def test_change_baseline_use_per_step_sum_and_exclude_first(self):
        output = self.root / "result.json"
        fair.main([str(self.root), "--out", str(output), "--baseline", "pinned", "--cases", "hbm", "pinned"])
        data = json.loads(output.read_bytes())
        self.assertNotIn("SENSITIVE", output.read_text())
        self.assertNotIn(str(self.root), output.read_text())
        self.assertFalse(data["preattention_completion_boundary"])
        self.assertTrue(data["p99_exploratory"])
        pinned = data["cases"]["pinned"]
        self.assertEqual(pinned["active_steps"], 254)
        self.assertEqual(pinned["active_ns"]["pre_attention_ns"]["p95"], 700)
        self.assertEqual(pinned["active_ns"]["wall_ns"]["maximum"], 840000)
        self.assertEqual(pinned["active_ns"]["with_write_ns"]["p99"], 1700000)
        delta = data["candidate_minus_baseline"]["hbm"]["effects"]["with_write_ns"]
        self.assertEqual(delta["pooled_delta_ns"], [0, -852000, -852000])
        self.assertNotIn("pooled_ci95_ns", delta)
        self.assertNotIn("mean_run_ci95_ns", delta)

    def test_synthetic_native_keeps_submit_separate_from_fenced_completion(self):
        schedule = json.loads((self.root / "schedule.json").read_bytes())
        names = ["hbm", "native"]
        orders = lab_campaign.plan(names, 2)
        schedule.update(fixture=False, fence=True, orders=orders,
                        flags={k: lab_campaign.cases()[k] for k in names},
                        variants={k: [k, {}] for k in names})
        _save(self.root / "schedule.json", schedule)
        for i, order in enumerate(orders):
            root = self.root / f"r{i:03d}"
            (root / "pinned").rename(root / "native")
            for name in order:
                run = root / name
                rows = [json.loads(line) for line in (run / "steps.jsonl").read_bytes().splitlines()]
                s = json.loads((run / "summary.json").read_bytes())
                s.update(arm=name, device="cuda", timing="fenced", resolver="lab_cuda", attention="lab_sm89",
                         native_libraries={"resolve": "0"*64, "attention": "1"*64})
                s["worker"].update(attention="flashinfer_sm89_cuda", resolver="lab_dsv4")
                if name == "native":
                    for row in rows:
                        row["metrics"]["native_copy_submit_ns"] = 77
                    (run / "steps.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
                    s.update(lab_staged._summarize(rows), later_steps=lab_staged._summarize(rows[1:]))
                _save(run / "summary.json", s)
        _save(self.root / "paired.json", lab_campaign.report(self.root, orders))
        result = fair.report(self.root, baseline="native")
        self.assertTrue(result["preattention_completion_boundary"])
        self.assertTrue(result["instrumented"])
        timings = result["cases"]["native"]["active_ns"]
        self.assertEqual([timings[k]["p50"] for k in ("native_copy_submit_ns", "onload_ns", "pre_attention_ns")],
                         [77, 500, 700])

    def test_check_schedule_and_steps(self):
        cfg = self.root / "schedule.json"
        original = json.loads(cfg.read_bytes())
        _save(cfg, dict(original, fence=True))
        with self.assertRaisesRegex(ValueError, "instrumentation"):
            fair.report(self.root)
        _save(cfg, original)
        source, target = [self.root / d / "pinned" / "steps.jsonl" for d in ("r000", "r001")]
        target.write_bytes(source.read_bytes())
        with self.assertRaisesRegex(ValueError, "repeated steps"):
            fair.report(self.root)

    def test_reject_wrong_run(self):
        path = self.root / "paired.json"
        data = json.loads(path.read_bytes())
        data["cases"]["pinned"]["rounds"][0]["wall_p99"] += 1
        _save(path, data)
        with self.assertRaisesRegex(ValueError, "per-run"):
            fair.report(self.root)

    def test_candidate_cohorts_match_identical_ordinals(self):
        values = np.array([[100, 20, 500]])
        fields = ["pre_attention_ns", "wall_ns", "with_write_ns", "onload_ns", "thread_cpu_ns"]
        base = dict.fromkeys(fields, values)
        base["newest"] = np.array([[True, False, False]])
        other = dict(base, wall_ns=np.array([[30, 10, 600]]),
                     gpu_hit_rows=np.array([[8, 9, 5]]), gpu_miss_rows=np.array([[0, 0, 1]]))
        settings = dict(tail_mode="commit", seal_every=0)
        groups = fair._compare(base, other, settings, settings, None)["candidate_cohorts"]
        self.assertEqual(groups["gpu_all_hit"]["steps"], 2)
        self.assertEqual(groups["gpu_miss"]["mean_paired_delta_ns"]["wall_ns"], 100)
        self.assertEqual(groups["gpu_all_hit"]["mean_paired_delta_ns"]["wall_ns"], -40)
        self.assertEqual([x["p99"] for x in groups["newest"]["wall_ns"]], [100, 30])

    def test_mixed_matching_checks_counts_and_never_pairs_async_submission(self):
        values = np.arange(8*127).reshape(8, 127) + 9000
        base = dict.fromkeys(("wall_ns", "with_write_ns", "onload_ns", "thread_cpu_ns", "pre_attention_ns"), values)
        base.update(newest=np.zeros_like(values, dtype=bool), gpu_hit_rows=np.ones_like(values),
                    gpu_miss_rows=np.ones_like(values))
        base["gpu_hit_rows"][:, 0] = 0
        candidate = dict(base, wall_ns=values-110)
        candidate["wall_ns"][:, 0] += 100000
        meta = dict(tail_mode="commit", seal_every=0, timing="end_sync")
        result = fair._compare(base, candidate, meta, meta, fair._weights(8))
        self.assertNotIn("onload_ns", result["effects"])
        self.assertNotIn("pre_attention_ns", result["effects"])
        self.assertNotIn("pre_attention_ns", result["candidate_cohorts"]["history"]["mean_paired_delta_ns"])
        matched = result["matched_mixed"]
        self.assertTrue(matched["eligible"])
        self.assertFalse(matched["exploratory"])
        self.assertEqual(matched["steps"], 1008)
        self.assertEqual(matched["pooled_delta_ns"][-1], -110)
        self.assertEqual(matched["pooled_ci95_ns"][-1], [-110, -110])
        self.assertGreater(result["effects"]["wall_ns"]["pooled_delta_ns"][-1], -110)
        candidate["gpu_miss_rows"] = base["gpu_miss_rows"].copy()
        candidate["gpu_miss_rows"][0, 1] += 1
        bad = fair._matched_mixed(base, candidate, None)
        self.assertFalse(bad["eligible"])
        self.assertEqual(bad["unmatched_steps"], 1)
        self.assertNotIn("pooled_delta_ns", bad)
        self.assertFalse(fair._matched_mixed({}, candidate, None)["eligible"])

    def test_cold_service_is_sparse_and_write_base_comes_from_direct_update(self):
        rows = [dict(dict.fromkeys(fair._DURATION, 100), newest=0, metrics=dict(gpu_hit_rows=h, gpu_miss_rows=m))
                for h, m in ((0, 4), (2, 3), (1, 0), (0, 0))]
        rows[1]["metrics"].update(gpu_queue_wait_ns=35, gpu_copy_window_ns=11, gpu_exposed_wait_ns=24,
                                  gpu_credit_wait_ns=5, gpu_credit_bytes=4, direct_issuer_batches=1,
                                  direct_poll_ns=9, direct_post_ns=2, gpu_refill_ns=3,
                                  read_direct_plan_ns=7, read_direct_visible_ns=15)
        rows[1]["direct_update"] = dict(write_base_cache_ns=900, write_base_cache_hits=1, commit_ns=222)
        rows[1]["gc_overlap"] = [dict(phases_ns=dict(pre_step=110, onload=20, attention_drain=7))]
        columns = fair._columns(rows, set().union(*(r["metrics"] for r in rows)), gc_trace=True)
        arrays = {k: v[None, :] for k, v in columns.items()}
        groups = fair._gpu_cohorts(arrays)
        self.assertEqual({k: v["count"] for k, v in groups.items()}, dict(cold_only=1, mixed=1, hot=1, empty=1))
        entry = groups["mixed"]
        self.assertEqual(entry["step_counts"]["gpu_credit_bytes"]["p99"], 4)
        self.assertEqual(entry["counts"]["direct_issuer_batches"], 1)
        self.assertEqual(entry["timings_ns"]["gpu_exposed_wait_ns"]["p99"], 24)
        self.assertEqual(entry["timings_ns"]["read_direct_plan_ns"]["p50"], 7)
        self.assertEqual(entry["timings_ns"]["gc_wall_ns"]["p50"], 27)
        self.assertEqual(entry["timings_ns"]["gc_onload_ns"]["p50"], 20)
        self.assertEqual(groups["hot"]["timings_ns"]["direct_post_ns"]["p50"], 0)
        writes = fair._cohort(arrays, arrays["update"])
        self.assertEqual(writes["counts"]["write_base_cache_hits"], 1)
        self.assertEqual(writes["counts"]["write_base_cache_misses"], 0)
        self.assertEqual(writes["timings_ns"]["write_base_cache_ns"]["p50"], 900)
        rows[1]["direct_update"]["write_base_cache_hits"] = -1
        with self.assertRaisesRegex(ValueError, "invalid metric"):
            fair._columns(rows, set())

    def test_lifecycle_and_gc_observations_are_per_run(self):
        for i in range(2):
            control = self.root / f"r{i:03d}" / "pinned" / "summary.json"
            _save(control, dict(json.loads(control.read_bytes()), process_cpu_ns=700, sequence_wall_ns=1500))
            path = self.root / f"r{i:03d}" / "hbm" / "summary.json"
            data = json.loads(path.read_bytes())
            data.update(process_cpu_ns=900 + i*10, sequence_wall_ns=1100 + i*100,
                        runtime=dict(flags={"HISPARSE_PRIVATE_DATA_RECEIPT": "1"}),
                        gc_policy="freeze", gc_frozen=81, gc_start_ns=80, gc_end_ns=20, peak_rss_kib=101+i)
            _save(path, data)
        report = fair.report(self.root)
        result = report["cases"]["hbm"]
        self.assertEqual(result["lifecycle_mean_ns"]["process_cpu_ns"], 905)
        self.assertEqual(result["lifecycle_mean_ns"]["sequence_wall_ns"], 1150)
        self.assertEqual(result["resources"]["peak_rss_kib"]["maximum"], 102)
        self.assertEqual(result["gc_policy"], "freeze")
        self.assertTrue(result["data_receipt"])
        compared = report["candidate_minus_baseline"]["pinned"]
        self.assertFalse(compared["same_receipt"])
        self.assertEqual(compared["paired_sequence"]["process_cpu_ns"]["mean_delta_ns"], -205)
        data["gc_policy"] = "normal"
        _save(path, data)
        with self.assertRaisesRegex(ValueError, "runtime path changed"):
            fair.report(self.root)

    def test_bootstrap_matches_explicit_round_sampling_and_campaign_p99(self):
        rng = np.random.default_rng(3)
        first = rng.integers(500, size=(8, 127))
        second = rng.integers(500, size=first.shape)
        weights = fair._weights(8)
        draws = fair._pooled_draws(first, weights[:80])
        for w, selected in zip(weights, draws):
            explicit = np.repeat(first, w, axis=0)
            np.testing.assert_array_equal(selected, fair._quantiles(explicit.ravel()))
        interval = fair._paired(first, second, weights)["pooled_ci95_ns"][-1]
        combined = np.stack((first, second, second), axis=2)
        existing = lab_campaign.pooled(combined, combined[:, :, ::-1])
        self.assertEqual(interval, existing["onload"]["paired_ci95_ns"])


if __name__ == "__main__":
    unittest.main()
