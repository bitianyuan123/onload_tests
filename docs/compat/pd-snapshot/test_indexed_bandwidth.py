"""CPU-only checks for the B089 indexed bandwidth replay."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import numpy as np

from compare_bandwidth import export_evidence, replay_input, summarize
from indexed_bandwidth import ROW, check, check_burst, counters, inputs, measure, plans, run, snapshot, totals, traffic
from indexed_bandwidth import active_processes, gap_oracle, memory_floor, oracle, preview, run_streams, stream_worker
from indexed_bandwidth import synchronized_totals, workload
from shared_decode import marker


def settings(**overrides):
    return SimpleNamespace(**(dict(requests=4, rows=64, pages=128, pattern="scatter", layout="interleaved",
                                   schedule="split", burst=4, submitters=4, plan_rows=4096, limit=4, events=3,
                                   chain=16, depth=8, mode="client", require_rails=2, traced=0, adaptive=0) | overrides))


class CompactPayloadTest(unittest.TestCase):
    def test_original_target_order_duplicate_and_gap_bytes(self):
        from indexed_bandwidth import Task, prepare_compact_check, verify_payload
        rows = np.array([[0, 2, 0], [0, 0, 1], [0, 2, 2]], np.int64)
        blocks = [marker(0, 0, i) * 72 + marker(0, 0, i + 64) for i in range(3)]
        task = Task(1, rows, blocks[2] + blocks[0] + blocks[2], {"holes": [(584, 0, 1)]})
        prepare_compact_check(task)
        spans = np.array([[[src * 584, i * 584, 576], [src * 584 + 576, i * 584 + 576, 8]]
                          for i, src in enumerate([2, 0, 2])], np.int64)
        payload = bytearray(b"".join(blocks))
        task.lease = SimpleNamespace(view=memoryview(payload), spans=spans)
        verify_payload(task)
        for k in (0, 583, 584, 1167, 1751):
            payload[k] ^= 1
            with self.assertRaisesRegex(Exception, "wire data mismatch"):
                verify_payload(task)
            payload[k] ^= 1
        spans[0, 0, 0] += 1
        with self.assertRaisesRegex(Exception, "compact source"):
            verify_payload(task)


class Store:
    def __init__(self, submitters, fault=None):
        self.ready = Barrier(submitters)
        self.fault = fault
        self.leases = []

    def acquire_indexed_rows(self, rows, indexes, source, target, bounds, capacity):
        self.ready.wait(timeout=3)
        bad = rows[0, 0] == 0
        if bad and self.fault == "timeout":
            raise TimeoutError("read failed")
        data = bytearray()
        for slot, pos, dst in rows.tolist():
            page, row = divmod(pos, 64)
            data += marker(slot, page, row) * 72 + marker(slot, page, row + 64)
        if bad and self.fault == "wrong":
            data[-1] ^= 1
        spans = np.array([[0, 0, len(data)]], np.int64)
        lease = SimpleNamespace(spans=spans, view=memoryview(data), release=Mock())
        self.leases.append(lease)
        return lease


def mock_stream(args, rank, barrier, path):
    def run_mock(cfg, execute):
        digest = hashlib.sha256()
        jobs = plans(cfg, 0, digest)
        with ThreadPoolExecutor(cfg.submitters) as pool:
            sample = measure(pool, Store(cfg.submitters), None, jobs, counters(cfg), cfg.layout, cfg.sync)
        sample["native"] = dict(bytes=sample["logical_bytes"], wrs=2, completed=2, posts=1, batches=1)
        fields = ("requests", "pages", "rows", "pattern", "windows", "burst", "warmup", "traced", "mode")
        result = dict(status="pass", samples=[sample], config={k: getattr(cfg, k) for k in fields},
                      trace_sha256=digest.hexdigest(), lifetime_peaks={}, client_settings={}, **totals([sample]))
        cfg.output.write_text(json.dumps(result))

    with patch("indexed_bandwidth.run_config", run_mock):
        stream_worker(args, rank, barrier, path)


class IndexedBandwidth(unittest.TestCase):
    def test_two_processes_use_one_clock_and_one_port_observer(self):
        with TemporaryDirectory() as tmp:
            port = Path(tmp) / "port"
            port.write_text("654")
            cfg = settings(processes=2, output=Path(tmp) / "duo.json", submitters=1, rows=2, requests=1,
                           burst=1, windows=1, warmup=1, rx_bytes=["a=" + str(port)], tx_bytes=[])
            with patch("indexed_bandwidth.stream_worker", mock_stream):
                result = run_streams(cfg)
            streams = [json.loads(cfg.output.with_suffix(f".s{i}.json").read_text()) for i in range(2)]
            self.assertEqual(list(streams[0]["ports"]), ["rx_a"])
            self.assertFalse(streams[1]["ports"])
            summary = summarize(result, {})
            self.assertEqual(summary["per_batch"]["bytes"], 2 * ROW)
            self.assertEqual(summary["processes"], 2)
            for s, start in zip(streams, (1000, 2000)):
                s["samples"][0].update(start_ns=start, elapsed_ns=3000)
            group = synchronized_totals(streams)
            self.assertEqual(group["elapsed_ns"], 4000)
            self.assertEqual(group["samples"][0]["common_ns"], 2000)
            self.assertEqual(group["GBps"], 4 * ROW / 4000)
            streams[1]["samples"][0]["ports"] = streams[0]["samples"][0]["ports"]
            with self.assertRaisesRegex(RuntimeError, "duplicated physical"):
                synchronized_totals(streams)
            with self.assertRaisesRegex(RuntimeError, "already exists"):
                run_streams(cfg)

    def test_equal_logical_inputs_and_payloads(self):
        signatures = set()
        for schedule in ("batches", "split"):
            for submitters in (1, 2, 4, 8):
                args = settings(schedule=schedule, submitters=submitters, burst=8, rows=4)
                digest = hashlib.sha256()
                jobs = plans(args, 1, digest)
                signatures.add(digest.hexdigest())
                d = Store(submitters)
                with ThreadPoolExecutor(submitters) as pool:
                    sample = measure(pool, d, None, jobs, {}, args.layout)
                self.assertEqual(len(sample["batch_ns"]), 8)
                self.assertEqual(len(sample["call_ns"]), 8 if schedule == "batches" else 8 * submitters)
                self.assertGreaterEqual(sample["elapsed_ns"], max(sample["batch_ns"]))
                for lease in d.leases:
                    lease.release.assert_called_once()
        self.assertEqual(len(signatures), 1)

    def test_large_single_request_and_parent_limits(self):
        args = settings(pages=1024, requests=1, rows=65536, burst=1)
        rows, _ = inputs(args, 9)
        self.assertEqual(len(np.unique(rows[:, 1])), 65536)
        tasks = [task for lane in plans(args, 9, hashlib.sha256()) for task in lane]
        self.assertEqual(sum(t.spec["intervals"] for t in tasks), 65536)
        self.assertEqual(sum(t.spec["unique_bytes"] for t in tasks), 65536 * ROW)
        for layout in ("interleaved", "c4"):
            args = settings(pages=64, requests=1, rows=4096, submitters=1, burst=1, layout=layout)
            tasks = plans(args, 1, hashlib.sha256())[0]
            self.assertEqual(sum(t.spec["unique_rows"] for t in tasks), 4096)
            self.assertLessEqual(max(t.spec["intervals"] for t in tasks), 256)
            self.assertTrue(all(t.rows[0, 2] == 0 and t.rows[-1, 2] == len(t.rows) - 1 for t in tasks))

    def test_hot_and_contiguous_plans_keep_parent_limits(self):
        for layout in ("c4", "interleaved"):
            for pattern in ("contiguous", "hot", "mixed"):
                args = settings(pages=64, requests=1, rows=4096, submitters=1, burst=1,
                                layout=layout, pattern=pattern)
                tasks = plans(args, 3, hashlib.sha256())[0]
                self.assertEqual(sum(len(t.rows) for t in tasks), 4096)
                self.assertLessEqual(max(t.spec["intervals"] for t in tasks), 256)
                if pattern == "contiguous":
                    self.assertEqual(len(tasks), 1)
                    self.assertEqual(tasks[0].spec["intervals"], 1 if layout == "interleaved" else 64)

    def test_retire_completed_requests_on_admission_or_replay_failure(self):
        args = settings(rx_bytes=[], tx_bytes=[])
        p, d = Mock(), Mock(window_bytes=8 << 20)
        for failure in ("prepare", "replay"):
            def prepare(*unused, sources, **kwargs):
                sources.append("completed")
                if failure == "prepare":
                    raise RuntimeError(failure)
            with patch("indexed_bandwidth.prepare", prepare), patch("indexed_bandwidth.retire") as retire, \
                 patch("indexed_bandwidth.replay", side_effect=RuntimeError("replay")), \
                 self.assertRaisesRegex(RuntimeError, failure):
                run(p, d, args, None)
            retire.assert_called_once_with(p, d, ["completed"])

    def test_all_leases_released_after_corruption_or_partial_failure(self):
        args = settings(rows=8, burst=1)
        for fault, error in (("timeout", TimeoutError), ("wrong", RuntimeError)):
            d = Store(4, fault)
            jobs = plans(args, 2, hashlib.sha256())
            with ThreadPoolExecutor(4) as pool, self.assertRaises(error):
                measure(pool, d, None, jobs, {}, args.layout)
            self.assertEqual(len(d.leases), 3 if fault == "timeout" else 4)
            for lease in d.leases:
                lease.release.assert_called_once()

    def test_accounting_and_rail_evidence(self):
        args = settings(burst=1)
        tasks = [t for lane in plans(args, 0, hashlib.sha256()) for t in lane]
        size = 256 * ROW
        sdk = dict(read_index_batches=4, read_native_calls=4, read_index_misses=256, read_index_bytes=size,
                   read_native_client_bytes=size, read_index_intervals=256, read_index_keys=8, read_index_pages=256)
        native = dict(bytes=size, batches=4, posts=16, wrs=256, completed=256, intervals=256,
                      event_mode_3_batches=4, rail_0_bytes=size // 2, rail_1_bytes=size // 2)
        state = dict(concurrency_limit=4, chain_limit=16, pipeline_cap=8, peak_inflight=4)
        check(args, tasks, native, sdk, state)
        for mutation in (dict(binds=1), dict(rail_0_bytes=size, rail_1_bytes=0), dict(rail_1_bytes=1),
                         dict(bytes=size + 1), dict(completed=255), dict(rpc_calls=1), dict(event_mode_3_batches=0)):
            with self.assertRaises(RuntimeError):
                check(args, tasks, native | mutation, sdk, state)

    def test_post_burst_requires_observed_amortization(self):
        native = dict(parallel_post_groups=4, posts=32, parallel_posts=17)
        check_burst(native, 4)
        for change in (dict(parallel_post_groups=0), dict(parallel_posts=16), dict(parallel_posts=33)):
            with self.assertRaisesRegex(RuntimeError, "multiple posts"):
                check_burst(native | change, 4)

    def test_indexed_8192_misses_one_sdk_call_and_queue_evidence(self):
        args = settings(mode="client", requests=1, rows=8192, pages=2048, plan_rows=8192, submitters=1, burst=1,
                        require_rails=1, require_jetties=3, jetties=4, posters=2)
        tasks = plans(args, 0, hashlib.sha256())[0]
        self.assertEqual(len(tasks), 1)
        size = 8192 * ROW
        sdk = dict(read_index_batches=1, read_native_calls=1, read_index_misses=8192, read_index_bytes=size,
                   read_native_client_bytes=size, read_index_intervals=8192, read_index_keys=32, read_index_pages=2048)
        native = dict(bytes=size, batches=1, posts=512, wrs=8192, completed=8192, intervals=8192,
                      event_mode_3_batches=1, rail_0_bytes=size, selected_jetty_sum=4, observed_jetty_sum=3,
                      parallel_posts=512, parallel_overlap_groups=1)
        state = dict(concurrency_limit=4, chain_limit=16, pipeline_cap=8, peak_inflight=1, jetty_limit=4)
        args.wr_budget = 512
        with self.assertRaisesRegex(RuntimeError, "WR budget"):
            check(args, tasks, native, sdk, state | {"peak_outstanding_wrs": 513})
        state["peak_outstanding_wrs"] = 512
        check(args, tasks, native, sdk, state)
        with self.assertRaisesRegex(RuntimeError, "insufficient mean"):
            check(args, tasks, dict(native, observed_jetty_sum=1), sdk, state)
        with self.assertRaisesRegex(RuntimeError, "Jetty setting mismatch"):
            check(args, tasks, native, sdk, dict(state, jetty_limit=2))

    def test_remote_write_ack_and_no_silent_path_change(self):
        args = settings(mode="worker", transport="write", write_chain=20, burst=1)
        tasks = [t for lane in plans(args, 0, hashlib.sha256()) for t in lane]
        size = 256 * ROW
        sdk = dict(read_index_batches=4, read_native_calls=4, read_index_misses=256, read_index_bytes=size,
                   read_native_worker_bytes=size, read_index_intervals=256, read_index_keys=8, read_index_pages=256)
        native = dict(bytes=size, batches=4, posts=8, wrs=24, completed=24, intervals=256, rpc_calls=4,
                      rpc_write_batches=4, rpc_write_spans=256, rpc_write_ns=2400,
                      rail_0_bytes=size // 2, rail_1_bytes=size // 2)
        state = dict(concurrency_limit=4, chain_limit=20, pipeline_cap=1, peak_inflight=4)
        check(args, tasks, native, sdk, state)
        for mutation in (dict(rpc_write_batches=3), dict(rpc_write_ns=0), dict(event_mode_3_batches=1)):
            with self.assertRaises(RuntimeError):
                check(args, tasks, native | mutation, sdk, state)
        args.transport = "read"
        with self.assertRaisesRegex(RuntimeError, "wrong transfer"):
            check(args, tasks, native, sdk, state)

    def test_port_counters_and_aggregate_not_sum_of_overlapping_calls(self):
        with TemporaryDirectory() as tmp:
            source = Path(tmp) / "rx"
            source.write_text("123")
            ports = counters(settings(rx_bytes=["p0=" + str(source)], tx_bytes=[]))
            before = snapshot(ports)
            source.write_text("523")
            after = snapshot(ports)
            self.assertEqual(traffic(before, after)["rx_p0"]["bytes"], 400)
            with self.assertRaises(RuntimeError):
                traffic(after, before)
        sample = dict(elapsed_ns=200, logical_bytes=800, process_cpu_ns=350, call_ns=[180, 185], batch_ns=[200],
                      ports={"rx_a": dict(bytes=450, ns=300), "tx_b": dict(bytes=450, ns=300)},
                      native=dict(bytes=400, wrs=2, posts=2))
        out = totals([sample, sample])
        self.assertEqual(out["GBps"], 2)
        self.assertEqual(out["logical_GBps"], 4)
        self.assertEqual(out["ports"]["rx_a"]["GBps"], 1.5)
        self.assertEqual(out["call_ns"]["p99"], 185)
        self.assertEqual(out["million_wrs_per_second"], 10)

    def test_compare_recomputes_and_rejects_unpaired_work(self):
        config = dict(requests=1, pages=128, rows=2, pattern="scatter", windows=1, burst=1,
                      warmup=2, traced=0, mode="client")
        sample = dict(elapsed_ns=200, logical_bytes=2 * ROW, process_cpu_ns=300, call_ns=[180, 185],
                      call_start_ns=[0, 15], call_step=[0, 0],
                      batch_ns=[200], ports={}, native=dict(bytes=2 * ROW, batches=2, wrs=2, completed=2, posts=2))
        result = dict(status="pass", trace_sha256="trace", config=config, client_settings={}, lifetime_peaks={},
                      samples=[sample], **totals([sample]))
        reference = {}
        self.assertEqual(summarize(result, reference)["p99_ratio"], 1)
        sample["start_ns"] = 123
        self.assertEqual(summarize(result, reference)["duty_cycle"], 1)
        with self.assertRaisesRegex(RuntimeError, "stored summary"):
            summarize(dict(result, config=dict(config, cycle_windows=0)), reference)
        result.update(totals([sample]))
        with self.assertRaisesRegex(RuntimeError, "different logical"):
            summarize(dict(result, trace_sha256="other"), reference)
        with self.assertRaisesRegex(RuntimeError, "stored summary"):
            summarize(dict(result, GBps=0), reference)
        sample["call_start_ns"][1] -= 1
        with self.assertRaisesRegex(RuntimeError, "logical latency"):
            summarize(result, reference)


class CapturedWindows(unittest.TestCase):
    def test_series_counts_wall_gaps_once(self):
        a = dict(start_ns=100, elapsed_ns=100, logical_bytes=100, process_cpu_ns=105, call_ns=[100],
                 batch_ns=[100], native=dict(wrs=1, posts=1, bytes=100), ports={})
        r = totals([a, dict(a, start_ns=400)])
        self.assertEqual((r["series_ns"], r["GBps"], r["series_GBps"], r["duty_cycle"]), (400, 1., .5, .5))
        with self.assertRaisesRegex(RuntimeError, "overlapping"):
            totals([a, dict(a, start_ns=199)])

    def test_capture_excludes_requests_generated_during_warmup(self):
        from indexed_bandwidth import wait_for_capture
        with patch("indexed_bandwidth.time.time", return_value=4), patch("indexed_bandwidth.time.sleep") as sleep:
            with self.assertRaisesRegex(RuntimeError, "missed capture"):
                wait_for_capture(5, 1.25, 300)
            wait_for_capture(8, 1.25, 300)
            sleep.assert_called_once_with(4)

    def test_bounded_trace_reuses_only_released_windows(self):
        from indexed_bandwidth import templates
        cfg = settings(cycle_windows=2, windows=8, burst=1, submitters=1, schedule="batches")
        digest = hashlib.sha256()
        jobs = templates(cfg, digest)
        self.assertEqual(len(jobs), 2)
        self.assertNotEqual(jobs[0][0][0].expected, jobs[1][0][0].expected)
        d = Store(1)
        with ThreadPoolExecutor(1) as pool:
            for step in range(4):
                tasks = jobs[step % 2]
                measure(pool, d, None, tasks, {}, cfg.layout)
                self.assertTrue(all(t.lease is None for lane in tasks for t in lane))
        self.assertEqual(len(d.leases), 4)
        cfg.cycle_windows = 65
        with self.assertRaisesRegex(RuntimeError, "template memory"):
            templates(cfg, digest)

    def test_single_call_rejects_plan_amplification(self):
        cfg = settings(require_single_call=True, burst=1, submitters=1, plan_rows=32)
        with self.assertRaisesRegex(RuntimeError, "split"):
            check(cfg, plans(cfg, 0, hashlib.sha256())[0], {}, {}, {})



class BandwidthEvidence(unittest.TestCase):
    def test_uniform_trace_is_stable_unique_and_seeded(self):
        cfg = settings(seed=1234, pattern="random", requests=2, rows=128, pages=128)
        rows, payload = inputs(cfg, 2)
        self.assertEqual(inputs(cfg, 2)[1], payload)
        self.assertNotEqual(inputs(cfg, 3)[1], payload)
        cfg.seed += 1
        self.assertNotEqual(inputs(cfg, 2)[1], payload)
        self.assertEqual(len(set(map(tuple, rows[:, :2].tolist()))), 256)
        self.assertLess(len(set((i, p // 64) for i, p, _ in rows.tolist())), 256)
        for i, pos, dst in rows.tolist():
            page, r = divmod(pos, 64)
            self.assertEqual(payload[dst*ROW:(dst+1)*ROW], marker(i, page, r) * 72 + marker(i, page, r + 64))

    def test_gap_priority_cap_page_boundary_and_duplicates(self):
        # The two-row gap sorts first, but wins only when both later one-row gaps fit.
        selected = np.array([[0, v, i] for i, v in enumerate((0, 3, 5, 7, 62, 64, 64, 65, 66))])
        self.assertEqual(gap_oracle(selected, 2 * ROW, 50),
                         dict(holes=[(ROW, 0, 1), (2*ROW, 0, 2), (4*ROW, 0, 4), (6*ROW, 0, 6)],
                              gap1=2, gap2=1, saved_intervals=3))
        for percent, count in ((1, 0), (13, 1), (37, 2)):
            self.assertEqual(gap_oracle(selected, 2 * ROW, percent)["holes"],
                             [(2*ROW, 0, 4), (4*ROW, 0, 6)][:count])
        self.assertEqual(gap_oracle(selected, ROW, 50)["saved_intervals"], 2)
        self.assertEqual(gap_oracle(selected, 0, 0)["holes"], [])

    def test_bw2_stride_is_not_uniform_scatter(self):
        cfg = settings(requests=1, rows=8192, pages=2048, submitters=1, burst=1, schedule="batches",
                       plan_rows=8192, extra_pct=50, seed=2026, posters=1, require_single_call=False, memory_floor={})
        for gap in (584, 1168):
            cfg.gap = gap
            data = preview(cfg, 8 << 20)
            self.assertEqual(data["first_process_calls"], 1)
            spec = data["first_process_window"]
            self.assertEqual((spec["gap1"], spec["gap2"], spec["saved_intervals"]), (3968, 0, 3968))
            self.assertEqual(spec["extra_bytes"], 3968 * ROW)
            self.assertEqual((spec["intervals"] - spec["saved_intervals"]) * 4 * 8 * 8 * 1024, 1107296256)
        cfg.pattern = "random"
        data = preview(cfg, 8 << 20)
        self.assertGreater(data["first_process_window"]["gap2"], 0)
        self.assertLess(data["first_process_window"]["extra_bytes"], spec["extra_bytes"])
        self.assertGreater(data["first_process_calls"], 1)
        cfg.require_single_call = True
        with self.assertRaisesRegex(RuntimeError, "multiple indexed"):
            preview(cfg, 8 << 20)

    def test_budget_on_each_call_and_native_counters(self):
        cfg = settings(requests=1, rows=2, submitters=1, burst=1, require_rails=1, gap=ROW, extra_pct=50)
        task = plans(cfg, 0, hashlib.sha256())[0][0]
        task.spec.update(holes=[(ROW, 0, 1)], extra_bytes=ROW, saved_intervals=1, unique_pages=1,
                         parent_keys=1, gap1=1, gap2=0)
        sdk = dict(read_index_misses=2, read_index_batches=1, read_native_calls=1, read_index_bytes=3*ROW,
                   read_index_unique_bytes=2*ROW, read_index_extra_bytes=ROW, read_index_saved_intervals=1,
                   read_native_client_bytes=3*ROW, read_index_intervals=1, read_index_keys=1, read_index_pages=1)
        state = dict(peak_inflight=1, chain_limit=16, pipeline_cap=8, concurrency_limit=4)
        native = dict(bytes=3*ROW, batches=1, posts=1, wrs=1, completed=1, intervals=1,
                      event_mode_3_batches=1, rail_0_bytes=3*ROW)
        self.assertEqual(check(cfg, [task], native, sdk, state)["saved_intervals"], 1)
        for name in ("unique_bytes", "extra_bytes", "saved_intervals", "intervals"):
            with self.assertRaisesRegex(RuntimeError, "wrong indexed"):
                check(cfg, [task], native, sdk | {"read_index_" + name: 0}, state)

    def test_disjoint_calls_cannot_prove_simultaneous_processes(self):
        # Two ranks have intersecting envelopes but one idles while the other issues its calls.
        sample = dict(call_step=[0, 1, 2, 3], call_start_ns=[0, 90, 20, 50],
                      call_ns=[10, 10, 20, 20], elapsed_ns=100)
        self.assertEqual(active_processes(sample, 2, 2), [40, 60, 0])
        sample.update(call_start_ns=[0, 90, 4, 7], call_ns=[10, 10, 20, 20])
        self.assertEqual(active_processes(sample, 2, 2), [63, 31, 6])

    def test_many_processes_need_a_combined_memory_budget(self):
        cfg = settings(requests=4, rows=8192, pages=2048, burst=8, processes=16, memory_budget_mib=0,
                       cycle_windows=1)
        with self.assertRaisesRegex(RuntimeError, "explicit"):
            memory_floor(cfg, 256 << 20)
        cfg.memory_budget_mib = 8192
        with self.assertRaisesRegex(RuntimeError, "below"):
            memory_floor(cfg, 256 << 20)
        cfg.memory_budget_mib = 16384
        self.assertEqual(memory_floor(cfg, 256 << 20)["remote_kv_bytes"], 16*4*2048*64*ROW)
        with self.assertRaisesRegex(RuntimeError, "window too small"):
            memory_floor(cfg, 128 << 20)

    def test_replay_summary_and_evidence_reject_tampering(self):
        cfg = settings(requests=1, burst=1, rows=128, submitters=1, pages=64, gap=1168, extra_pct=25,
                       pattern="random", seed=91, windows=2, warmup=1, cycle_windows=0, evidence_version=2,
                       transport="read", plan_trace=0)
        samples = []
        digest = hashlib.sha256()
        for i in range(cfg.windows):
            tasks = plans(cfg, i, digest)[0]
            expected = oracle(tasks)
            size = expected["unique_bytes"] + expected["extra_bytes"]
            wrs = expected["intervals"] - expected["saved_intervals"]
            sample = dict(start_ns=1000 + i*200, elapsed_ns=100, oracle=expected, sdk_ns={},
                          prepare_ns=1, verify_release_ns=1, process_cpu_ns=10, logical_bytes=128*ROW,
                          call_step=[0], call_start_ns=[0], call_ns=[100], batch_ns=[100], ports={},
                          native=dict(bytes=size, intervals=wrs, wrs=wrs, rail_0_bytes=size, completed=wrs,
                                      posts=(wrs+15)//16, batches=1))
            samples.append(sample)
        data = dict(status="pass", samples=samples, config=vars(cfg), lifetime_peaks={},
                    client_settings={"COALESCE_GAP": 1168, "MAX_EXTRA_PCT": 25}, trace_sha256=digest.hexdigest(),
                    clock=dict(begin_monotonic_ns=995, end_monotonic_ns=1305, timed_series_cpu_ns=26),
                    workload=workload(samples, 1, 1), **totals(samples))
        replay_input(data)
        ref = {}
        summary = summarize(data, ref, strict_pair=True)
        self.assertGreater(summary["GBps"], summary["workload"]["useful_GBps"])
        self.assertEqual(summary["workload"]["useful_series_GBps"], 256 * ROW / 300)
        out = io.StringIO()
        export_evidence(out, 1, data, summary)
        self.assertEqual(len(out.getvalue().splitlines()), 3)
        self.assertEqual(json.loads(out.getvalue().splitlines()[1])["sdk_process_ns"], [0, 100])
        with self.assertRaisesRegex(RuntimeError, "unpaired"):
            summarize(dict(data, processes=2), ref, strict_pair=True)
        with self.assertRaisesRegex(RuntimeError, "payload"):
            summarize(dict(data, workload={}), ref)
        samples[0]["oracle"]["extra_bytes"] += ROW
        with self.assertRaisesRegex(RuntimeError, "regenerated plan"):
            replay_input(data)
        with self.assertRaisesRegex(RuntimeError, "wrong oracle"):
            summarize(data, ref)


if __name__ == "__main__":
    unittest.main()
