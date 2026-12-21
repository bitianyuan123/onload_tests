import unittest

if __package__:
    from .r9_seal_evidence import OPS, _tail_bounds, analyze
else:
    from r9_seal_evidence import OPS, _tail_bounds, analyze


def fixture():
    source = dict(requests=2, steps=4, context_rows=2, layers=2, seed=1)
    rows = [dict(request_id=i, token_ms=[1, 10, 11, 20]) for i in range(2)]
    spans = dict(same_batch=dict(samples=3, tokens=6, elapsed_ns=19_000_000),
                 rotated=dict(samples=0), admit_or_release=dict(samples=0))
    replay = dict(generated_tokens=8, per_request=rows, steady_decode=dict(warmup_steps=0, intervals=spans))
    tx = dict(write_staging_pages=8, write_ns=17_000_000, commit_ns=16_000_000)
    data = dict(created_objects=4, sdk=dict(commits=12), transfer=tx,
                residency_timings=dict(writeback_boundary_samples=4),
                decode_written_rows=16, decode_tail_updates=8, decode_commits=8,
                decode_writeback_ns=17_500_000, decode_write_receipts_ns=17_200_000,
                decode_write_task_ns=9_000_000, decode_write_metadata_ns=12_200_000,
                decode_write_owner_ns=3_200_000, decode_write_checksum_ns=300_000,
                decode_write_metadata_prepare_ns=100_000, onload_ns=700_000)
    for op in OPS:
        data["decode_write_" + op + "_ns"] = 3_000_000
        data["decode_write_" + op + "_calls"] = 8
    return dict(data=data, status="OK", decode_writeback=True, verify=False, layer_trace_enabled=False,
                residency_arm="staged", replay=replay, batch_size=2, workload=source,
                shape=dict(page_rows=2, layout="linear"))


class TestSealEvidence(unittest.TestCase):
    def test_serial_counts_and_clocks(self):
        row = analyze(fixture())
        self.assertEqual(row["counts"]["boundary_batches"], 2)
        self.assertEqual(row["page_mean_ms"]["commit"], 2)
        self.assertEqual(row["page_mean_ms"]["other_metadata"], .0125)
        self.assertEqual(row["batch_commit_mean_ms"], 8)
        self.assertEqual(row["remaining_delta_ms"], 0)
        self.assertEqual(row["writeback_ms_per_generated_token"], 17.5 / 8)

    def test_bounds_include_ties(self):
        row = _tail_bounds([(10_000_000, True), (10_000_000, False)], 7_000_000)
        self.assertEqual(row, dict(samples=1, lower_mean_ms=0, upper_mean_ms=7))
        row = _tail_bounds([(10_000_000, True), (4_000_000, True), (1, False)], 9_000_000)
        self.assertEqual(row, dict(samples=1, lower_mean_ms=5, upper_mean_ms=9))

    def test_reject_unsuitable_counters(self):
        for name, value in (("seal_submitted", 1), ("write_pipeline_pages", 8), ("commit_ns", 12_000_000)):
            with self.subTest(name=name), self.assertRaises(ValueError):
                run = fixture()
                run["data"]["transfer"][name] = value
                analyze(run)
        for name in ("decode_commits", "decode_write_data_set_calls", "decode_write_task_ns"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                run = fixture()
                run["data"][name] -= 1
                analyze(run)

    def test_local_control(self):
        run = fixture()
        run["residency_arm"] = "pinned"
        del run["data"]["transfer"]
        result = analyze(run)
        self.assertEqual(result["protocol"], "local_control")
        self.assertNotIn("commit_s", result)

    def test_unsealed_tail(self):
        run = fixture()
        run["shape"]["page_rows"] = run["workload"]["context_rows"] = 8
        data = run["data"]
        data["residency_timings"]["writeback_boundary_samples"] = 0
        data["sdk"]["commits"] = 4
        data["transfer"] = dict(write_ns=10)
        for key in data.keys():
            if key.startswith("decode_write_") or key == "decode_commits":
                data[key] = 0
        data.update(decode_tail_updates=16, decode_write_receipts_ns=11, decode_unsealed_shards=4)
        row = analyze(run)
        self.assertEqual(row["protocol"], "no_page_completed")
        self.assertEqual(row["counts"]["unsealed_shards"], 4)
        self.assertNotIn("delta_mean_ms", row)
