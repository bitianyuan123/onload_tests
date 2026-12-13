import csv
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

from . import performance_curves as curves, route_matrix
from .test_capacity_sweep import ARGS, invoke
from .test_route_matrix import observed


def save_capture(folder, cell, phase, mode, *, variant=None, modify=None):
    rec = observed(cell, phase, mode)
    run, data = rec["run"], rec["run"]["data"]
    name = variant or mode
    seq = route_matrix.PHASES.index(phase)
    tag = f"{folder.name}-{phase}-{name}"
    rec.update(capture_id=tag, cgroup_inode=1 + seq * 8 + (curves.VARIANTS.index(name) if variant else
                                                           route_matrix.MODES.index(mode)))
    run.update(capture_id=tag, run_id="run-" + tag)
    if modify:
        modify(rec)
    data["batch_layer_onload_ns"] = dict(with_misses=dict(samples=data["attention_batches"],
                                                          quantiles=dict(p50=100, p95=150, p99=300)),
                                         all_hits=dict(samples=0, quantiles=None))
    path = folder / f"{phase}-{name}.json"
    path.write_text(json.dumps(rec))
    return path


class TestFieldCurves(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def routes(self, cells):
        base = self.root / "routes"
        for cell in cells:
            folder = base / cell
            folder.mkdir(parents=True)
            for phase in route_matrix.PHASES:
                for mode in route_matrix.MODES:
                    save_capture(folder, cell, phase, mode)
        return base

    def test_only_single_variable_and_matched_points_are_drawn(self):
        base = self.routes(("split", "one-miss", "fp32", "batch-one"))
        out = self.root / "out"
        result = curves.build(base, None, out, "off")
        self.assertEqual(result["status"], "QUALIFIED")
        self.assertEqual(result["qualified_round_rows"], 24)
        self.assertIn(["one-miss", "split"], [p["cells"] for p in result["curves"] if p["axis_field"] == "configured_misses"])
        self.assertFalse(any("batch-one" in p["cells"] for p in result["curves"]))
        with (out / "rounds.csv").open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 24)
        self.assertTrue(all(float(row["miss_batch_p99_ms"]) == 0.0003 for row in rows))
        with self.assertRaises(ValueError):
            curves.build(base, None, out)
        path = base / "one-miss" / "r1-required.json"
        rec = json.loads(path.read_text())
        rec["run"]["data"]["transfer"]["read_rh2d_fallback_pages"] = 1
        path.write_text(json.dumps(rec))
        result = curves.build(base, None, self.root / "other", "off")
        self.assertEqual(result["status"], "INVALID")
        self.assertFalse(any("one-miss" in p["cells"] for p in result["curves"]))
        path.unlink()
        result = curves.build(base, None, self.root / "partial", "off")
        self.assertEqual(result["status"], "PARTIAL")

    def test_residency_groups_preserve_legacy_and_gate_p99_by_own_samples(self):
        self.assertTrue(all(v is None for v in curves._residency_metrics(None, 256).values()))
        groups = dict(unchanged=dict(samples=255, quantiles_ms=dict(p50=1, p95=2, p99=3)),
                      admit_or_release=dict(samples=1, quantiles_ms=dict(p50=5, p95=5, p99=5)))
        result = curves._residency_metrics(groups, 256)
        self.assertEqual((result["itl_unchanged_samples"], result["itl_admit_or_release_samples"],
                          result["steady_itl_p50_ms"], result["steady_itl_p99_ms"]), (255, 1, 1, None))
        groups["unchanged"]["samples"] += 1
        self.assertEqual(curves._residency_metrics(groups, 257)["steady_itl_p99_ms"], 3)
        with self.assertRaisesRegex(ValueError, "cover"):
            curves._residency_metrics(groups, 256)

    def test_campaign_needs_confirmed_scopes_and_completed_comparison(self):
        root = self.routes(("split",))
        (root / "campaign.json").write_text("{}")
        status = lambda name: curves.build(root, None, self.root / name, "off")["points"][0]["status"]
        self.assertEqual(status("missing"), "INCOMPLETE")
        for path in (root / "split").glob("*.json"):
            path.with_suffix(".scope-ok").write_text(hashlib.sha256(path.read_bytes()).hexdigest())
        self.assertEqual(status("unfinished"), "INCOMPLETE")
        summary = route_matrix.summarize(root, "split")
        (root / "split" / "comparison.json").write_text(json.dumps(summary))
        self.assertEqual(status("ready"), "QUALIFIED")
        (root / "split" / "r1-staged.scope-ok").write_text("mismatch")
        self.assertEqual(status("changed"), "INVALID")

    def test_different_releases_do_not_share_a_curve(self):
        base = self.routes(("split", "one-miss"))
        for capture in (base / "split").glob("*.json"):
            rec = json.loads(capture.read_text())
            rec["run"]["provenance"]["software_id"] = "other"
            capture.write_text(json.dumps(rec))
        result = curves.build(base, None, self.root / "out")
        self.assertEqual(result["status"], "QUALIFIED")
        self.assertEqual(result["plot_status"], "NO_CONTROLLED_SWEEP")

    def capacity(self, *, requests, high):
        rc, msg = invoke("plan", *ARGS[:-2], "--requests", str(requests), "--active-high", str(high))
        self.assertEqual(rc, 0, msg)
        point = next(p for p in json.loads(msg)["points"] if p["requested_high_active"] == high)
        d = self.root / "capacity" / point["cell"]
        d.mkdir(parents=True)
        (d / "point.json").write_text(json.dumps(point))
        work = point["workload"]
        for phase in route_matrix.PHASES:
            for variant, design in point["variants"].items():
                local = variant.startswith("local")
                mode = "required" if design["mode"] == "required" else "staged"

                def configure(rec):
                    run, per = rec["run"], point["request_kv_bytes"]
                    n, steps, layers = (work[k] for k in ("requests", "steps", "layers"))
                    peak = design["max_active"]
                    count = n * point["objects_per_request"]
                    rec["arm"] = design["arm"]
                    for state in (rec["before"], rec["after"]):
                        state["limit_bytes"] = point["host_limit_bytes"]
                    if local:
                        rec["after"]["lifetime_peak_bytes"] = per * peak + 16
                    run.update(verify=phase == "check", mode=design["mode"], window_bytes=None if local else point["pool_window_bytes"],
                               local_memory="pinned" if local else None, backend="local" if local else "datasystem",
                               local_copy=design["local_copy"], max_active=peak, batch_size=design["batch_size"],
                               io_workers=design["io_workers"], shape=point["shape"], workload=work, request_kv_bytes=per)
                    batch = min(peak, run["batch_size"])
                    run["replay"].update(per_request=[dict(request_id=i, arrival_ms=0,
                                                           token_ms=list(range(1, steps + 1))) for i in range(n)],
                                         batches_by_size={str(batch): n * steps // batch},
                                         queue_ms=dict(p50=0, p95=0, p99=0), ttft_proxy_ms=dict(p99=1),
                                         itl_ms=dict(p99=1), tpot_ms=dict(p99=1))
                    run["capacity"].update(completed_requests=n, generated_tokens=n * steps, observed_peak_active=peak,
                                           initial_kv_bytes_per_request=per, owner_checked_pages=count,
                                           owner_only_pages_at_admission=count)
                    selected = point["selected_row_bytes"] * n
                    data = run["data"]
                    data.update(created_objects=count, created_object_bytes=n * per, max_live_requests=peak,
                                peak_local_source_bytes=per * peak if local else 0, live_local_source_bytes=0,
                                peak_pool_source_bytes=0 if local else per * peak, selected_onload_bytes=selected,
                                miss_rows=n, attention_batches=n * steps // batch * layers,
                                verified_attention_outputs=n * steps * layers if phase == "check" else 0)
                    data["transfer"]["read_selected_bytes"] = selected
                    data["sdk"]["commits"] = count

                save_capture(d, "split", phase, mode, variant=variant, modify=configure)
        return d

    def test_staged_only_explicitly_requires_four_independent_arms(self):
        d = self.capacity(requests=8, high=4)
        for path in d.glob("*-required-*.json"):
            path.unlink()
        both = curves.build(None, d.parent, self.root / "new-both", "off")
        self.assertEqual((both["status"], both["qualified_round_rows"]), ("PARTIAL", 0))
        staged = curves.build(None, d.parent, self.root / "new-staged", "off", "staged")
        self.assertEqual((staged["status"], staged["capacity_modes"], staged["qualified_round_rows"]),
                         ("QUALIFIED", "STAGED_ONLY", 12))
        self.assertEqual(set(staged["points"][0]["phase_profile"]), {"local-low", "local-serial", "staged-low", "staged-high"})
        path = d / "r1-staged-high.json"
        rec = json.loads(path.read_text())
        rec["run"]["provenance"]["software_id"] = "changed"
        path.write_text(json.dumps(rec))
        staged = curves.build(None, d.parent, self.root / "bad-staged", "off", "staged")
        self.assertEqual((staged["status"], staged["qualified_round_rows"]), ("INVALID", 0))

    def test_capacity_campaign_scope_receipts_apply_to_selected_arms(self):
        folder = self.capacity(requests=8, high=4)
        marker = folder.parent / "capacity-campaign.json"
        marker.write_text("{}")
        with self.assertRaises(FileNotFoundError):
            curves.capacity_point(folder, "staged")
        for capture in folder.glob("*.json"):
            if capture.name != "point.json" and "-required-" not in capture.name:
                capture.with_suffix(".scope-ok").write_text(hashlib.sha256(capture.read_bytes()).hexdigest())
        _, rows, gaps = curves.capacity_point(folder, "staged")
        self.assertFalse(gaps)
        self.assertEqual(len(rows), 12)
        with self.assertRaises(FileNotFoundError):
            curves.capacity_point(folder)
        capture = folder / "r3-local-serial.json"
        pending = capture.with_suffix(".pending")
        pending.touch()
        with self.assertRaises(ValueError):
            curves.capacity_point(folder, "staged")
        pending.unlink()
        capture.with_suffix(".scope-ok").write_text("different")
        with self.assertRaises(ValueError):
            curves.capacity_point(folder, "staged")
        marker.unlink()
        with self.assertRaisesRegex(ValueError, "without their campaign metadata"):
            curves.capacity_point(folder, "staged")

    def test_capacity_uses_actual_peak_and_keeps_underpowered_throughput(self):
        d = self.capacity(requests=8, high=4)
        controls, rows, gaps = curves.capacity_point(d)
        self.assertEqual(gaps, [])
        self.assertEqual(controls["offered"], 4)
        self.assertEqual(len(rows), 18)
        local = next(r for r in rows if r["variant"] == "local-serial")
        self.assertEqual(local["observed_peak_history_bytes"], 10 * curves.GIB)
        self.assertEqual(local["offered_history_bytes"], 40 * curves.GIB)
        self.assertIsNone(local["ttft_proxy_p99_ms"])
        self.assertIsNotNone(local["tokens_per_s"])
        self.assertTrue(local["high_exceeds_hard_limit_this_round"])
        d = self.capacity(requests=8, high=2)
        _, rows, gaps = curves.capacity_point(d)
        self.assertFalse(gaps)
        self.assertFalse(rows[0]["high_exceeds_hard_limit_this_round"])
        path = d / "r2-local-low.json"
        record = json.loads(path.read_text())
        record["after"]["lifetime_peak_bytes"] = record["run"]["data"]["peak_local_source_bytes"] - 1
        path.write_text(json.dumps(record))
        _, rows, gaps = curves.capacity_point(d)
        self.assertEqual(rows, [])
        self.assertTrue(any("cgroup peak does not cover" in gap for gap in gaps))


if __name__ == "__main__":
    unittest.main()
