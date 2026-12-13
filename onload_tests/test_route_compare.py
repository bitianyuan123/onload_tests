import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from onload_tests.route_compare import compare, main
from onload_tests.test_replay_pressure import memory_snapshot


def capture(mode, *, rep, verified=False, requests=256):
    steps, layers = 3, 2
    tokens, shards, nbytes = requests * steps, requests * 2, requests * 64
    spacing = 2 if mode == "staged" else 1
    rows = [{"request_id": i, "arrival_ms": 0.0, "token_ms": [spacing * j for j in (1, 2, 3)]}
            for i in range(requests)]
    xfer = {"read_pages": shards, "read_selected_bytes": nbytes}
    xfer["read_staging_pages" if mode == "staged" else "read_rh2d_pages"] = shards
    sdk = {"commits": shards}
    if mode == "staged":
        sdk.update(materializations=shards, materialized_bytes=nbytes * 4)
    run = {
        "status": "OK", "run_id": f"run-{mode}-{rep}", "capture_id": f"{mode}-{rep}",
        "device": "cuda", "gpu": "gpu", "torch": "torch", "verify": verified,
        "mode": mode, "backend": "datasystem", "max_active": 2, "batch_size": 2, "io_workers": 1,
        "shape": {"layout": "linear", "dtype": "float32"}, "request_kv_bytes": 256,
        "workload": {"requests": requests, "steps": steps, "layers": layers},
        "window_bytes": 64, "peak_window_bytes": 32,
        "capacity": {"trace_id": "trace", "completed_requests": requests, "generated_tokens": tokens,
                     "observed_peak_active": 2, "owner_checked_pages": shards, "owner_only_pages_at_admission": shards,
                     "post_read_checked_pages": 16, "consumer_replica_pages_after_read": 8 if mode == "staged" else 0},
        "replay": {"trace_id": "trace", "batch_schedule_id": "same-batches", "per_request": rows, "tokens_per_s": 20 / spacing,
                   "requests_per_s": 20 / (spacing * steps), "decode_active_tokens_per_s": 24 / spacing,
                   "batches_by_size": {"2": tokens // 2}},
        "data": {"transfer": xfer, "sdk": sdk, "issued_shards": shards, "miss_rows": shards,
                 "attention_batches": tokens // 2 * layers,
                 "selected_onload_bytes": nbytes, "attention_input_bytes": nbytes * 3,
                 "referenced_shard_bytes": nbytes * 4, "created_objects": shards,
                 "created_object_bytes": requests * 256, "sdk_current_window_bytes": 0,
                 "verified_attention_outputs": tokens * layers if verified else 0, "max_live_requests": 2},
        "provenance": {"software_id": "release", "common_config_id": "common", "placement_id": "pair",
                       "route_config_id": mode}, "layer_trace_enabled": False,
    }
    return {"capture_id": f"{mode}-{rep}", "cgroup_inode": 10 + 2 * (99 if rep == "check" else int(rep)) + int(mode == "required"),
            "arm": "pool-low", "worker_count": 1,
            "environment_id": "b089", "before": memory_snapshot(1024), "after": memory_snapshot(1024),
            "event_deltas": {"oom": 0, "oom_kill": 0},
            "returncode": 0, "evidence_gaps": [], "run": run}


def pair(rep, verified=False, requests=256):
    return tuple(capture(mode, rep=rep, verified=verified, requests=requests) for mode in ("staged", "required"))


class TestRouteComparison(unittest.TestCase):
    def test_actual_batch_membership_and_miss_latency_evidence(self):
        p = pair(0)
        for timing_ns, record in zip((200_000, 180_000), p):
            data = record["run"]["data"]
            data["batch_layer_onload_ns"] = {
                "with_misses": {"samples": data["attention_batches"],
                                "quantiles": {"p50": 100_000, "p95": 150_000, "p99": timing_ns}},
                "all_hits": {"samples": 0, "quantiles": None},
            }
        result = compare([p])["rounds"][0]
        self.assertAlmostEqual(result["required_minus_staged_miss_batch_p99_ms"], -0.02)
        self.assertEqual(result["staged"]["materialized_bytes_per_selected_byte"], 4)
        p[1]["run"]["replay"]["batch_schedule_id"] = "different-members"
        result = compare([p])
        self.assertTrue(any("schedule" in reason for reason in result["evidence_gaps"]))
        self.assertIsNone(result["rounds"][0]["required_minus_staged_miss_batch_p99_ms"])
        p[1]["run"]["data"]["batch_layer_onload_ns"]["with_misses"]["samples"] -= 1
        with self.assertRaisesRegex(ValueError, "latency counts"):
            compare([p])

    def test_multirail_conservation_allows_an_idle_member(self):
        p = pair(0)
        for record in p:
            record["run"]["data"]["configured_rail_count"] = 2
        direct = p[1]["run"]["data"]
        size = direct["selected_onload_bytes"]
        counts = dict(posted_wrs=2, posted_sges=3, posted_bytes=size, completed_bytes=size, completed_wrs=2, cq_errors=0)
        direct["rail_profile"] = {"rail_0": counts, "rail_1": {}}
        self.assertFalse(any("rail" in msg for msg in compare([p])["evidence_gaps"]))
        for key, wrong in (("completed_wrs", 1), ("posted_sges", 1), ("completed_bytes", 1), ("cq_errors", 1)):
            with self.subTest(key=key), patch.dict(counts, {key: wrong}), self.assertRaisesRegex(ValueError, "rail"):
                compare([p])
        with patch.dict(counts, {"posted_bytes": size - 1, "completed_bytes": size - 1}):
            with self.assertRaisesRegex(ValueError, "sparse payload"):
                compare([p])
        del direct["rail_profile"]["rail_1"]
        self.assertTrue(any("rail counters" in msg for msg in compare([p])["evidence_gaps"]))

    def test_reports_independent_rounds_with_observed_samples(self):
        result = compare([pair(rep) for rep in range(3)], pair("check", True))
        self.assertEqual(result["status"], "MATCHED_ROUTE_REPLAY")
        self.assertEqual(len(result["rounds"]), 3)
        rnd = result["rounds"][0]
        self.assertEqual(rnd["required"]["samples"], {"tpot_ms": 256, "ttft_proxy_ms": 256, "itl_ms": 512, "request_latency_ms": 256})
        self.assertEqual(rnd["required_minus_staged_p99_ms"]["tpot_ms"], -1.0)
        self.assertEqual(rnd["required_over_staged_tokens_per_s"], 2.0)

    def test_rejects_unequal_inputs_reused_captures_and_mixed_validation(self):
        cases = [
            (("workload", "layers"), 1), (("shape", "dtype"), "bf16"),
            (("provenance", "common_config_id"), "other"), (("provenance", "software_id"), "old"),
            (("provenance", "placement_id"), "other"), (("capacity", "trace_id"), "other"),
            (("data", "miss_rows"), 3), (("data", "attention_batches"), 1),
            (("mode",), "auto"), (("verify",), True), (("layer_trace_enabled",), True),
        ]
        for path, value in cases:
            with self.subTest(path=path), self.assertRaises(ValueError):
                a, b = pair(0)
                slot = b["run"]
                for key in path[:-1]:
                    slot = slot[key]
                slot[path[-1]] = value
                compare([(a, b)])
        a, b = pair(0)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            compare([(a, b), (a, b)])
        with self.assertRaises(ValueError):
            compare([pair(0)], pair("check", False))
        with self.assertRaisesRegex(ValueError, "route settings changed"):
            extra = pair(1)
            extra[1]["run"]["provenance"]["route_config_id"] = "second-rail"
            compare([pair(0), extra])

    def test_rejects_fallback_unknown_delivery_and_undeclared_work(self):
        for key, value in (("read_pages", 1), ("read_rh2d_pages", 1), ("read_mapped_pages", 1),
                           ("read_selected_bytes", 2), ("read_rh2d_fallback_pages", 1)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                a, b = pair(0)
                b["run"]["data"]["transfer"][key] = value
                compare([(a, b)])
        for side, path, key, value in ((0, "sdk", "materializations", 0),
                                      (1, "sdk", "materialized_bytes", 1),
                                      (0, "transfer", "read_rh2d_pages", 1)):
            with self.subTest(mode=side, key=key), self.assertRaises(ValueError):
                p = pair(0)
                p[side]["run"]["data"][path][key] = value
                compare([p])
        with self.assertRaisesRegex(ValueError, "replica"):
            a, b = pair(0)
            b["run"]["capacity"]["consumer_replica_pages_after_read"] = 1
            compare([(a, b)])
        with self.assertRaisesRegex(ValueError, "token samples"):
            a, b = pair(0)
            b["run"]["replay"]["per_request"][0]["token_ms"].pop()
            compare([(a, b)])

    def test_small_unqualified_runs_report_gaps_and_do_not_claim_performance(self):
        a, b = pair(0, requests=16)
        b["evidence_gaps"].append("no A worker membership")
        del a["run"]["provenance"]["placement_id"]
        b["run"]["replay"]["batches_by_size"] = {"1": 4, "2": 22}
        b["run"]["data"]["attention_batches"] = 26 * b["run"]["workload"]["layers"]
        result = compare([(a, b)])
        self.assertEqual(result["status"], "FUNCTIONAL_ONLY")
        for word in ("256", "three", "independent", "distribution", "membership", "placement"):
            self.assertIn(word, " ".join(result["evidence_gaps"]))
        with tempfile.TemporaryDirectory() as root:
            files = [Path(root) / f"{n}.json" for n in range(2)]
            for f, rec in zip(files, (a, b)):
                f.write_text(json.dumps(rec))
            with patch("builtins.print"):
                self.assertEqual(main(["--pair", *(str(f) for f in files), "--require-measured"]), 77)

    def test_raw_scope_and_child_binding_required_for_matched_status(self):
        for kind in ("no-ack", "empty-boundaries", "reused-scope", "missing-deltas", "oom", "swap"):
            pairs = [pair(rep) for rep in range(3)]
            r = pairs[0][1]
            if kind == "no-ack":
                del r["run"]["capture_id"]
            elif kind == "empty-boundaries":
                r["before"] = r["after"] = {"limit_bytes": 1024}
            elif kind == "reused-scope":
                r["cgroup_inode"] = pairs[0][0]["cgroup_inode"]
            elif kind == "missing-deltas":
                del r["event_deltas"]
            elif kind == "oom":
                r["event_deltas"]["oom"] = r["after"]["events"]["oom"] = 1
            else:
                r["before"]["swap_bytes"] = 1
            with self.subTest(kind=kind):
                self.assertEqual(compare(pairs, pair("check", True))["status"], "FUNCTIONAL_ONLY")
        p = pair(0)
        p[0]["run"]["capture_id"] = "another"
        with self.assertRaisesRegex(ValueError, "different capture"):
            compare([p])
