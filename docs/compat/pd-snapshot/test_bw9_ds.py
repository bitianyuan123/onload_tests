"""Host-only regression tests for the BW9 indexed READ replay and comparisons."""

import copy
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import numpy as np

from bw5_ladder import layer
from bw6_abba import analyze
from compare_bandwidth import match_rails, replay_input, summarize
from indexed_bandwidth import (HARNESS_TIMES, ROW, check, check_issuer, oracle, plans, run_rank, totals, workload)
from hisparse_onload.testing import load_test_sdk
from test_extent_decode import LocalEndpoint
from test_indexed_bandwidth import settings


def capture(chain=32, rails=1, tick=0, mode="client"):
    cfg = settings(transport="read", mode=mode, burst=1, submitters=1, schedule="batches", verify_compact=True,
                   seed=2026, gap=0, extra_pct=0, plan_trace=0, exact_rails=rails, chain=chain,
                   evidence_version=2, require_issuer_config=True, cycle_windows=0, windows=2, warmup=4)
    state = dict(issuer_wr_budget=1024, issuer_submitters=1, issuer_rail_parallel=0, rails=rails,
                 peak_outstanding_wrs=256, chain_limit=chain, pipeline_cap=cfg.depth)
    digest = hashlib.sha256()
    samples = []
    for i in range(cfg.windows):
        spec = oracle(plans(cfg, i, digest)[0])
        size = spec["unique_bytes"]
        native = dict(bytes=size, intervals=256, wrs=256, completed=256, batches=1, posts=256 // chain,
                      rpc_calls=int(mode == "worker"), **{f"rail_{r}_bytes": size // rails for r in range(rails)})
        samples.append(dict(start_ns=tick + 10 + i * 200, elapsed_ns=100, oracle=spec, sdk_ns={},
                            process_cpu_ns=80, logical_bytes=size, call_step=[0], call_start_ns=[0], call_ns=[100],
                            batch_ns=[100], ports={}, native=native,
                            **{k: 8 if k == "verify_release_ns" else 2 for k in HARNESS_TIMES}))
    return dict(status="pass", config=vars(cfg), samples=samples, lifetime_peaks=state, trace_sha256=digest.hexdigest(),
                client_settings=dict(WR_BUDGET=1024, SUBMITTERS=1, RAIL_PARALLEL=0),
                clock=dict(begin_monotonic_ns=tick, end_monotonic_ns=tick+400, timed_series_cpu_ns=300),
                workload=workload(samples, 1, 1), **totals(samples))


class IndexedBW9(unittest.TestCase):
    def test_fast_scatter_preserves_trace_spans_payload_oracle_and_splits(self):
        for requests, rows, pages in [(4,64,128), (1,8192,2048), (2,253,64), (1,260,64), (2,66,128), (1,1,64)]:
            cfg = settings(schedule="batches", burst=2, submitters=2, plan_rows=8192, requests=requests,
                           rows=rows, pages=pages, verify_compact=True)
            d1, d2 = hashlib.sha256(), hashlib.sha256()
            fast = plans(cfg, 123, d1)
            slow = plans(cfg, 123, d2, vectorized=False)
            self.assertEqual(d1.digest(), d2.digest())
            for a, b in zip(fast, slow, strict=True):
                for actual, expected in zip(a, b, strict=True):
                    self.assertEqual((actual.step, actual.spec), (expected.step, expected.spec))
                    for name in ("rows", "expected", "expected_spans"):
                        self.assertTrue(np.array_equal(getattr(actual, name), getattr(expected, name)), name)

    def test_long_chain_budget_and_a_worker_snapshot(self):
        cfg = settings(mode="worker", burst=1, submitters=1, schedule="batches", chain=128, require_issuer_config=True,
                       posters=2, parallel_rails=1, wr_budget=1024, transport="read", jetties=1)
        jobs = plans(cfg, 0, hashlib.sha256())[0]
        size = 256 * ROW
        native = dict(bytes=size, intervals=256, batches=1, posts=2, parallel_posts=2, wrs=256, completed=256,
                      event_mode_3_batches=1, selected_jetty_sum=1, observed_jetty_sum=1, rpc_calls=1,
                      rail_0_bytes=size//2, rail_1_bytes=size//2)
        sdk = dict(read_index_batches=1, read_native_calls=1, read_index_misses=256, read_index_bytes=size,
                   read_native_worker_bytes=size, read_index_intervals=256, read_index_keys=8, read_index_pages=256)
        state = dict(issuer_wr_budget=1024, issuer_submitters=2, issuer_rail_parallel=1, jetty_limit=1,
                     concurrency_limit=4, chain_limit=128, pipeline_cap=8, peak_inflight=1, peak_outstanding_wrs=256)
        check(cfg, jobs, native, sdk, state)
        for change in (dict(issuer_wr_budget=512), dict(issuer_submitters=1), dict(issuer_rail_parallel=0),
                       dict(peak_outstanding_wrs=1025), dict(chain_limit=32)):
            with self.assertRaises(RuntimeError):
                check(cfg, jobs, native, sdk, state | change)
        for change in (dict(posts=1), dict(completed=255), dict(rpc_calls=0)):
            with self.assertRaises(RuntimeError):
                check(cfg, jobs, native | change, sdk, state)
        check_issuer({}, 0, 1, 0)
        with self.assertRaisesRegex(RuntimeError, "issuer setting mismatch"):
            check_issuer({}, 0, 1, 0, True)

    def test_replay_rechecks_issuer_and_chain_and_separates_clocks(self):
        record = capture(chain=128)
        replay_input(record)
        summary = summarize(record, {})
        self.assertEqual(summary["sdk_union_ns"], 200)
        self.assertEqual(summary["sdk_union_fraction"], 0.5)
        self.assertEqual(summary["sdk_union_useful_GBps"], 512 * ROW / 200)
        self.assertEqual(summary["timed_series_useful_GBps"], 512 * ROW / 400)
        self.assertEqual(summary["per_window_summed_rank_ns"]["prepare_ns"]["p99"], 2)
        for field, value in (("issuer_submitters", 2), ("issuer_wr_budget", 512), ("chain_limit", 32)):
            bad = copy.deepcopy(record)
            bad["lifetime_peaks"][field] = value
            with self.assertRaises(RuntimeError):
                summarize(bad, {})
        record["samples"][0]["native"]["posts"] = 1
        with self.assertRaisesRegex(RuntimeError, "impossible WR chain"):
            summarize(record, {})

    def test_chain_abba_and_logical_rail_scaling(self):
        runs = [capture(chain=32 if arm == "A" else 128, tick=i*1000) for i, arm in enumerate("ABBAABBA")]
        self.assertEqual(analyze(runs, "CHAIN", 1000)["arms"]["B"]["wrs_per_post"], [128]*4)
        runs[1]["samples"][0]["native"]["posts"] = 9
        runs[1]["samples"][1]["native"]["posts"] = 9
        runs[1].update(totals(runs[1]["samples"]))
        with self.assertRaisesRegex(RuntimeError, "no evidence"):
            analyze(runs, "CHAIN", 1000)
        one, two = capture(), capture(rails=2)
        match_rails([one, two])
        for change in (dict(mode="worker"), dict(chain=128), dict(rails=1)):
            with self.assertRaises(RuntimeError):
                match_rails([one, capture(**(dict(rails=2) | change))])
        two["samples"][0]["native"]["rail_1_bytes"] = 0
        with self.assertRaisesRegex(RuntimeError, "per-process rail"):
            match_rails([one, two])

    def test_precomputed_changing_trace_matches_raw_only_for_complete_cycle(self):
        data = capture()
        raw = dict(flows=1, config=dict(tool="sparse", op="read", split=0, group=1, pattern="sorted", rows=256,
                   requests=4, pages=128, bytes=ROW, steps=2, burst=1, chain=32, gap=0, reuse=0, replay=0, perf="off",
                   trace=0, provider_perf=False, route="ctp", depth=512, jettys=1),
                   aggregate=dict(totals=dict(useful_bytes=512*ROW, bytes=512*ROW, wrs=512, posts=16),
                                  window_p99_ns=10, all_active_fraction=1, useful_GBps=1, million_wrs_per_second=1,
                                  verified_GBps=1))
        cfg = data["config"]
        cfg["cycle_windows"] = cfg["windows"]
        digest = hashlib.sha256(b"cycle=2,windows=2")
        for i in range(cfg["windows"]):
            plans(SimpleNamespace(**cfg), i, digest)
        data["trace_sha256"] = digest.hexdigest()
        self.assertEqual(layer(raw, data)["ds_posts"], 16)
        cfg["cycle_windows"] = 1
        with self.assertRaisesRegex(ValueError, "unmatched trace"):
            layer(raw, data)

    def test_real_sdk_admission_index_read_and_retirement(self):
        from indexed_bandwidth import run

        for mode in ("client", "worker"):
            objects, table = {}, {}
            endpoint, backend = LocalEndpoint(objects), Mock()
            endpoint.supports_native_rows = lambda: True
            endpoint.native_row_backend = lambda: backend
            endpoint.stats.update(issuer_wr_budget=512, issuer_submitters=1, issuer_rail_parallel=0, rails=1,
                                  peak_outstanding_wrs=64, chain_limit=128, pipeline_cap=8, concurrency_limit=1,
                                  peak_inflight=1, posts=0, event_mode_3_batches=0, rail_0_bytes=0)
            domain = backend.NewRowDomain.return_value
            domain.scope.return_value.parent.side_effect = lambda key, *_: key
            entry = domain.table.return_value
            entry.storage_bytes = 1024
            entry.set.side_effect = lambda page,key,offset,mask: table.update({page: (key, offset)})
            entry.clear.side_effect = table.clear

            def plan_rows(space, rows, layers, source, target, bounds, capacity):
                self.assertEqual(layers, [{0: entry}])
                self.assertIs(space, domain)
                intervals, spans = [], np.empty((capacity, 2, 3), np.int64)
                for i, (_, pos, dst) in enumerate(sorted(rows.tolist(), key=lambda r:r[1])):
                    page, row = divmod(pos, 64)
                    key, offset = table[page]
                    intervals.append((key, offset + row * ROW, ROW))
                    spans[dst] = [(i*ROW, dst*ROW, 576), (i*ROW+576, dst*ROW+576, 8)]
                plan = SimpleNamespace(size=ROW*capacity, intervals=capacity, spans=spans, copied=0)
                return SimpleNamespace(plan=plan, tails=(), release=Mock(), count=capacity, scopes=1, keys=1,
                                       pages=capacity, intervals=intervals)

            def read(mode, batch):
                raw = endpoint.native_read_intervals(mode, batch.intervals, trusted=mode == "client")
                endpoint.stats["posts"] += 1
                endpoint.stats["event_mode_3_batches"] += 1
                endpoint.stats["rail_0_bytes"] += batch.plan.size
                return SimpleNamespace(is_error=lambda: False), raw.compact_view(0, batch.count)

            backend.PlanIndexedRows.side_effect = plan_rows
            backend.ReadIndexedRows.side_effect = read
            options = dict(integrity_mode="standard", native_read_mode=mode, native_read_trusted=mode == "client",
                           extent_pages=64, request_index_format="compact", profile=True)
            cfg = settings(mode=mode, requests=1, pages=64, rows=64, burst=1, submitters=1, schedule="batches",
                           verify_compact=True, seed=2026, gap=0, extra_pct=0, cycle_windows=2, warmup=1, windows=4,
                           plan_trace=0, chain=128, posters=1, wr_budget=512, limit=1, require_rails=1, exact_rails=1,
                           require_issuer_config=True, require_overlap=False, require_parallel=False,
                           rx_bytes=[], tx_bytes=[], inline=True, transport="read", write_chain=20)
            store = load_test_sdk().HiSparseStore
            with patch.dict(os.environ, {"DS_NATIVE_READ_SPAN_VIEW":"0", "DS_NATIVE_READ_WR_BUDGET":"512",
                                         "DS_NATIVE_READ_SUBMITTERS":"1", "DS_NATIVE_READ_RAIL_PARALLEL":"0",
                                         "HISPARSE_NATIVE_READ_SHARD_BYTES":"0", "DS_NATIVE_READ_PLAN_TRACE":"0"}):
                p = store(LocalEndpoint(objects), 8 << 20, **options)
                d = store(endpoint, 8 << 20, native_read_prebind="all", **options)
                result = run(p, d, cfg, lambda *_: None)
            replay_input(result)
            self.assertEqual(summarize(result, {})["sdk_calls"], 4)
            self.assertEqual(backend.ReadIndexedRows.call_count, 5)
            self.assertEqual(result["admission"]["calls"]["prebind"], 1)
            self.assertEqual(result["totals"].get("rpc_calls", 0), 4 * int(mode == "worker"))
            self.assertFalse(table or objects or endpoint.bound or d.window_used)

            cfg.plan_abba, cfg.cycle_windows, cfg.processes, cfg.trusted_client = True, 1, 1, mode == "client"
            with patch.dict(os.environ, {"DS_NATIVE_READ_SPAN_VIEW":"0", "DS_NATIVE_READ_WR_BUDGET":"512",
                                         "DS_NATIVE_READ_SUBMITTERS":"1", "DS_NATIVE_READ_RAIL_PARALLEL":"0",
                                         "HISPARSE_NATIVE_READ_SHARD_BYTES":"0", "DS_NATIVE_READ_PLAN_TRACE":"0"}):
                backend.reset_mock()
                p = store(LocalEndpoint(objects), 8 << 20, **options)
                d = store(endpoint, 8 << 20, native_read_prebind="all", **options)
                blocks = run(p, d, cfg, lambda *_: None)
            from bw14_ladder import abba
            summary = abba(blocks)
            self.assertEqual(len(summary["blocks"]), 4)
            cpu = [sum(s["process_cpu_ns"] for s in b["samples"])/len(b["samples"])/1000 for b in blocks["blocks"]]
            self.assertEqual(summary["indexed_minus_prepared_d_cpu_us"], [cpu[1]-cpu[0],cpu[2]-cpu[3]])
            self.assertEqual([r["d_process"]["dispatch_to_join"]["mean_us"] for r in summary["blocks"]],cpu)
            self.assertEqual(blocks["admission"]["calls"]["prebind"], 1)
            self.assertEqual([b["config"].get("prepared", False) for b in blocks["blocks"]], [True, False, False, True])
            for b in blocks["blocks"]:
                replay_input(b)
                self.assertEqual(summarize(b, {})["sdk_calls"], 4)
            self.assertEqual(backend.PlanIndexedRows.call_count, 12)
            self.assertEqual(backend.ReadIndexedRows.call_count, 20)
            self.assertFalse(table or objects or endpoint.bound or d.window_used)

            with patch.dict(os.environ, {"DS_NATIVE_READ_SPAN_VIEW":"0", "DS_NATIVE_READ_PLAN_TRACE":"0"}):
                backend.ReadIndexedRows.side_effect = RuntimeError("failed prepared read")
                p = store(LocalEndpoint(objects), 8 << 20, **options)
                d = store(endpoint, 8 << 20, native_read_prebind="all", **options)
                with self.assertRaisesRegex(RuntimeError, "failed prepared read"):
                    run(p, d, cfg, lambda *_: None)
            self.assertFalse(table or objects or endpoint.bound or d.window_used or cfg.prepared)

    def test_private_failure_not_exported(self):
        seen = io.StringIO()
        with patch("indexed_bandwidth.run_config", side_effect=RuntimeError("private-sdk-details")), \
             patch("sys.stderr", seen), self.assertRaises(RuntimeError):
            run_rank(settings(), 3)
        self.assertNotIn("private-sdk-details", seen.getvalue())
        record = json.loads(seen.getvalue().split(" ", 1)[1])
        self.assertEqual((record["rank"],record["stage"]), (3, "open_store"))

    def test_cli_dry_runs(self):
        here = Path(__file__).parent
        with TemporaryDirectory() as folder:
            cfg = Path(folder) / "cfg.json"
            cfg.write_text('{"window_bytes": 8388608}')
            for i, (shape, chain, budget, ok) in enumerate([
                    ("ready",128,512,True), ("large",128,32768,True), ("streams",64,1024,True),
                    ("small",129,512,False), ("small",32,32769,False), ("small",128,128,False)]):
                cmd = ['bash','-c','source ./bw5_env.sh; export DS_NATIVE_READ_CHAIN=$1 DS_NATIVE_READ_WR_BUDGET=$2; '
                       'bash ./bw5_ds.sh "$3" "$4" worker "$5"', 'test', str(chain), str(budget), str(cfg),
                       str(Path(folder)/str(i)), shape]
                env = dict(os.environ, BW6_PYTHON=sys.executable, PLAN_ONLY="1", EXACT_RAILS="2", P_COUNT="2",
                           INLINE="1", REQUIRE_ISSUER_CONFIG="1", WIN="4", CYCLE_WINDOWS="4")
                proc = subprocess.run(cmd, cwd=here, env=env, capture_output=True, text=True, timeout=20)
                self.assertEqual(proc.returncode == 0, ok, proc.stderr)
                if ok:
                    report = json.loads(proc.stdout)
                    self.assertEqual((report["chain"], report["per_call_wr_budget"]), (chain, budget))


if __name__ == "__main__":
    unittest.main()
