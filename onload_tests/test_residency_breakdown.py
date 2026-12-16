"""Synthetic monotonic traces for the standard-library-only field analysis command."""
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import asdict
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest

from . import field_archive
from . import residency_breakdown as b
from . import residency_matrix as m


def _capture(p, phase, arm):
    run_id = "/private/secret-" + phase + arm
    check = phase == "check"
    local = arm in m.ARMS[:2]
    hbm = arm == "hbm"
    misses = 0 if hbm else 4
    selected = misses * p["row_bytes"]
    args = p["workload"]
    def q(n):
        return dict(p50=n, p95=n, p99=n)

    timing = dict(samples=3, shadow_miss_rows=3, onload_ns=q(0 if hbm else 80), attention_ns=q(20), layer_ns=q(200))
    later = dict(batch_layers=3, hbm_miss_rows=0 if hbm else 3, main_thread_onload_cpu_ns=100,
                 process_onload_cpu_ns=300)
    data = dict(residency_timings=timing, cache_phases=dict(later=later), verified_attention_outputs=4 if check else 0,
                miss_rows=misses, issued_shards=misses, selected_onload_bytes=selected,
                peak_hot_slot_bytes=0 if hbm else p["hot_bytes"], peak_device_history_bytes=p["history_bytes"] if hbm else 0,
                peak_local_source_bytes=p["history_bytes"] if arm == "pinned" else 0,
                owner_checked_pages=4, owner_only_pages_at_admission=4, created_objects=4, post_read_checked_pages=1,
                consumer_replica_pages_after_read=int(arm == "ds-local"), sdk_current_window_bytes=0, sdk={},
                transfer=dict(read_pages=misses, read_selected_bytes=selected, read_rh2d_pages=4 if arm == "required" else 0))
    replay = dict(run_start_ns=50, batches_by_size={"1": 4}, generated_tokens=4, completed_requests=1,
                  trace_id="f"*64, batch_schedule_id="c"*64, wall_s=.0045,
                  per_request=[dict(request_id=0, arrival_ms=0, token_ms=[1, 2, 3, 4.5])])
    proof = dict.fromkeys(("software_id", "common_config_id", "route_config_id", "residency_environment_id",
                           "placement_id"), "a"*64)
    if arm == "pinned":
        data.update(local_copy="packed", local_backing="pinned")
    run = dict(source_layouts=[{"role": "KV"}], run_id=run_id, residency_arm=arm, status="OK",
               verify=check, device="cuda", layer_trace_enabled=True,
               workload=asdict(m.spec(args)), max_active=1, batch_size=1, request_kv_bytes=p["request_kv_bytes"],
               shape={k: args[k] for k in ("heads", "head_dim", "layout", "dtype", "page_rows")},
               host_cache_policy=dict(warmup_steps=1, capacity_bytes=0, admission_hits=2, hint="none", group_lookahead=False),
               backend="local" if local else "datasystem", mode="local" if local else "required" if arm == "required" else "staged",
               local_memory=arm if local else None, local_copy=data.get("local_copy"), host_cache_fill=None, io_workers=1,
               gpu="/private/secret-device", torch="mock", provenance=dict(proof, evidence_gaps=[]),
               replay_cpu=dict(process_ns=1000), cuda_peak_allocated_bytes=32, process_maxrss_bytes=64, window_bytes=4096,
               capture_id=m._hash([p, f"{phase}-{arm}"]), data=data, replay=replay)
    events = []
    for step, duration in enumerate((900, 300, 500, 400)):
        origin = 50 + step * 1_000_000 + 100
        event = dict(clock="monotonic_ns", run_id=run_id, run_start_ns=50, layer=0, start_ns=origin,
                     requests=[dict(request_id=0, step=step, miss_rows=1)])
        events.append(dict(event, event="layer_start"))
        counts = {} if local else {"host_cache_lookup_ns": 9, "/private/secret-counter": 1}
        if arm == "required" and step == 2:
            counts.update(cq_wait_ns=900, post_ack_ns=70, posted_wrs=2)
        events.append(dict(event, event="layer_end", status="ok", end_ns=origin + duration,
                           issued_shards=misses // 4, selected_onload_bytes=selected // 4,
                           planning_ns=10, attention_ns=20, verification_ns=10 if check else 0,
                           onload_ns=0 if hbm else 80, transfer_deltas=counts))
    return run, events


class TestBreakdown(unittest.TestCase):
    def setUp(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        self.dir = Path(td.name)
        p = dict(m.plan("smoke", diagnostic=True, pinned_copy="packed", rounds=1,
                        workload=dict(requests=1, layers=1, steps=4, max_active=1, batch_size=1,
                                      topk=1, pattern="controlled", miss_count=1)), trial_id="f"*32)
        (self.dir / "plan.json").write_text(json.dumps(p))
        for phase, arm in p["jobs"]:
            run, events = _capture(p, phase, arm)
            root = self.dir / f"{phase}-{arm}"
            root.with_suffix(".json").write_text(json.dumps(run))
            root.with_suffix(".jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))

    def test_five_arms_sparse_metrics_warmup_and_no_raw_identifiers(self):
        with redirect_stdout(StringIO()) as output:
            self.assertEqual(b.main(["--out", str(self.dir)]), 0)
        self.assertNotIn("/private/", output.getvalue())
        result = json.loads(output.getvalue())
        self.assertEqual(tuple(result["arms"]), m.ARMS)
        arm = result["arms"]["required"]
        self.assertEqual(arm["steady"]["slowest_end_lines"], [6])
        measurements = arm["steady"]["paired"]
        self.assertEqual(measurements["traced_layer_ns"], [350, 500, 0, 0])
        self.assertEqual(measurements["cq_wait_ns"], [None, 900, 2, 0])
        self.assertEqual(measurements["unattributed_layer_ns"], [240, 390, 0, 0])
        self.assertEqual(arm["steady_cpu"]["wall_minus_main_cpu_ns"], 140)
        self.assertEqual(arm["longest_itls"][0]["itl_ns"], 1_500_000)
        self.assertTrue(arm["longest_itls"][0]["steady_interval"])
        hbm = result["arms"]["hbm"]["steady"]["paired"]
        self.assertEqual(hbm["planned_miss_rows"], [1, 1, 0, 0])
        self.assertEqual(hbm["selected_onload_bytes"], [0, 0, 0, 0])

    def test_compare_validates_check_phase_before_first_round(self):
        (self.dir / "check-pinned.jsonl").unlink()
        with redirect_stdout(StringIO()) as out, redirect_stderr(StringIO()) as err:
            self.assertEqual(b.main(["--out", str(self.dir)]), 1)
        self.assertFalse(out.getvalue())
        self.assertNotIn(str(self.dir), err.getvalue())

    def test_planned_scheduler_series_must_match_in_compare_and_archive(self):
        folder = self.dir / "observed"
        folder.mkdir()
        p = dict(m.plan("smoke", arms=["hbm"], diagnostic=True, rounds=1, system_interval_ms=20,
                        workload=dict(requests=1, layers=1, steps=4, max_active=1, batch_size=1,
                                      topk=1, pattern="controlled", miss_count=1)), trial_id="b"*32)
        (folder / "plan.json").write_text(json.dumps(p))
        for phase, arm in p["jobs"]:
            run, events = _capture(p, phase, arm)
            root = folder / f"{phase}-{arm}"
            root.with_suffix(".json").write_text(json.dumps(run))
            root.with_suffix(".jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
            rows = [dict(event="system_interval", start_ns=0, end_ns=20_000_000, layers_ended=4),
                    dict(event="system_summary", status="DIAGNOSTIC", clock="monotonic_ns", samples=1,
                         interval_ms=20, start_ns=0, end_ns=20_000_000, replay_returncode=0,
                         trace=dict(run_id=run["run_id"], run_start_ns=50, layers_seen=4,
                                    layers_overlapping=4, partial_tail=False))]
            sidecar = root.with_suffix(".system.jsonl")
            sidecar.write_text("".join(json.dumps(e) + "\n" for e in rows))
        self.assertEqual(m.compare(folder)["status"], "LOGICAL_CHECKS_PASSED")
        for fault in ("wrong", "missing"):
            if fault == "wrong":
                rows[-1]["interval_ms"] = 50
                sidecar.write_text("".join(json.dumps(e) + "\n" for e in rows))
            else:
                sidecar.unlink()
            with self.assertRaises(ValueError if fault == "wrong" else FileNotFoundError):
                m.compare(folder)
            control = self.dir / f"{fault}.json"
            field_archive.make_plan(control, ["observed"])
            with self.assertRaisesRegex(ValueError, "system"):
                field_archive.build(control, self.dir / fault)

    def test_private_archive_rebuilds_all_five_diagnostic_arms(self):
        matrix = self.dir / "matrix"
        matrix.mkdir(mode=0o700)
        for path in self.dir.glob("*.json*"):
            path.rename(matrix / path.name)
        plan, review = self.dir / "retain.json", self.dir / "review"
        self.assertEqual(field_archive.make_plan(plan, ["matrix"], 38), 10)
        field_archive.build(plan, review)
        checked = field_archive.verify(review, plan)
        self.assertEqual((checked["runs"], checked["samples"]), (10, 50))
        self.assertLessEqual(len(checked["files"]) + 1, 38)
        for path in review.iterdir():
            self.assertNotIn("/private/", path.read_text())

    def test_reject_inconsistent_bytes_even_with_valid_timestamps(self):
        path = self.dir / "r1-staged.jsonl"
        rows = list(map(json.loads, path.read_text().splitlines()))
        rows[-1]["selected_onload_bytes"] = 0
        path.write_text("".join(json.dumps(e) + "\n" for e in rows))
        with self.assertRaisesRegex(ValueError, "payload"):
            b.breakdown(self.dir)

    def test_tied_layer_durations_and_unmeasured_phase(self):
        groups = b._groups([(4, {"traced_layer_ns": 7}), (2, {"traced_layer_ns": 7, "planning_ns": 3})])
        self.assertTrue(groups["tied_at_cutoff"])
        self.assertEqual(groups["slowest_end_lines"], [2])
        self.assertEqual(groups["paired"]["planning_ns"], [None, 3, 1, 0])

    def test_report_and_trace_timing_must_match(self):
        path = self.dir / "r1-required.jsonl"
        rows = list(map(json.loads, path.read_text().splitlines()))
        rows[-1]["onload_ns"] += 1
        path.write_text("".join(json.dumps(e) + "\n" for e in rows))
        with self.assertRaisesRegex(ValueError, "timing"):
            b.breakdown(self.dir)
