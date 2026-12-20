import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from hisparse_onload.testing import load_test_sdk
from . import r9_lease_probe as driver


class LeaseProbeTests(unittest.TestCase):
    def test_mixed_scope_coalescing_and_reclamation(self):
        signatures = set()
        for side in ("staged", "owner"):
            for policy in ("page", "exact"):
                for budget in (0, 4):
                    with self.subTest(side=side, policy=policy, budget=budget):
                        args = dict(side=side, policy=policy, cache_pages=budget)
                        split = driver.probe(**args, coalesce_scopes=False)
                        merged = driver.probe(**args)
                        for row in (split, merged):
                            signatures.add((row["workload_sha256"], row["output_sha256"]))
                            self.assertEqual(row["window_used"], 0)
                            self.assertEqual(row["reclaimed_keys"], 18)
                            self.assertEqual(row["cache_hits"] + row["cache_misses"], 48)
                            unit = 584 if policy == "exact" else 37440
                            self.assertEqual(row["materialized_bytes"], row["cache_misses"] * unit)
                            self.assertLessEqual(row["cache_peak_bytes"], row["cache_bytes"])
                            self.assertEqual(row["full_hit_batches"] + row["cold_batches"], 12)
                            self.assertEqual(row["read_native_keys"], row["cache_misses"])
                            self.assertEqual(row["cache_hits"] > 0, bool(budget))
                        self.assertEqual(split["single_call_multi_scope_batches"], 0)
                        self.assertEqual(split["read_native_calls"], split["cache_misses"])
                        self.assertEqual(merged["read_native_calls"], merged["cold_batches"])
                        self.assertGreater(merged["single_call_multi_scope_batches"], 0)
                        self.assertLess(merged["read_native_calls"], split["read_native_calls"])
                        self.assertEqual(split["materialized_bytes"], merged["materialized_bytes"])
                        if budget and policy == "exact":
                            self.assertEqual(merged["full_hit_batches"], 9)
                            self.assertEqual(merged["materialized_bytes"], 8 * 584)
                            self.assertEqual(merged["before_retire_bytes"], 8 * 584 if side == "owner" else 0)
        self.assertEqual(len(signatures), 1)

    def test_selected_ranges_shift_and_page_identity_is_stable(self):
        for side in ("staged", "owner"):
            with self.subTest(side=side):
                page = driver.probe(side=side, pattern="shift", cache_pages=4)
                exact = driver.probe(side=side, policy="exact", pattern="shift", cache_pages=4)
                self.assertEqual(page["full_hit_batches"], 11)
                self.assertEqual(exact["full_hit_batches"], 0)
                self.assertEqual(exact["selected_bytes"], exact["materialized_bytes"])
                self.assertEqual(page["output_sha256"], exact["output_sha256"])
                self.assertEqual(page["before_retire_bytes"], 4 * 37440)
                repeated = driver.probe(side=side, policy="exact", pattern="repeat", cache_pages=4,
                                        admission_hits=2)
                self.assertEqual(repeated["full_hit_batches"], 10)
                self.assertNotEqual(repeated["workload_sha256"], exact["workload_sha256"])

    def test_sliding_c4_partial_hits_charge_only_new_rows(self):
        args = dict(rows=2, steps=12, policy="exact", cache_pages=4, pattern="shift")
        full = driver.probe(**args)
        direct = driver.probe(**args, side="owner")
        union = driver.probe(**args, range_union=True)
        self.assertEqual(len({r["output_sha256"] for r in (full, direct, union)}), 1)
        self.assertEqual(full["materialized_bytes"], 24 * 4 * 584)
        self.assertEqual(direct["materialized_bytes"], full["materialized_bytes"])
        self.assertEqual(union["materialized_bytes"], 13 * 4 * 584)
        self.assertEqual(union["partial_hits"], 11 * 4)
        self.assertEqual(union["full_hit_batches"], 0)
        self.assertGreater(union["fill_bytes"], union["materialized_bytes"])
        self.assertEqual(union["read_native_calls"], 12)
        for kwargs in ({"rows": 17}, {"range_union": True}, {"range_union": True, "side": "owner", "policy": "exact"}):
            with self.assertRaises(driver.ProbeError):
                driver.probe(**kwargs)

    def test_invalid_arguments_and_corrupt_response(self):
        for bad in ({"steps": 0}, {"width": 65}, {"width": 3}, {"cache_pages": 9},
                    {"policy": "auto"}, {"pattern": "unknown"}, {"admission_hits": 0}):
            with self.assertRaises(driver.ProbeError):
                driver.probe(**bad)
        client = driver._PackedKV()
        with patch.object(driver, "_PackedKV", return_value=client), patch.object(
                driver, "_expected", return_value=b"corrupt"):
            with self.assertRaisesRegex(driver.ProbeError, "guard mismatch"):
                driver.probe(cache_pages=4)
        self.assertEqual(len(client.objects), 0)
        sizes = client.query_object_sizes
        with patch.object(driver, "_PackedKV", return_value=client), patch.object(
                client, "query_object_sizes", side_effect=lambda keys: [0] * 18 if len(keys) == 18 else sizes(keys)):
            with self.assertRaisesRegex(driver.ProbeError, "visibility"):
                driver.probe(cache_pages=4)
        self.assertEqual(len(client.objects), 0)

    def test_config_sets_fixed_owner_protects_input_and_has_no_endpoint_in_output(self):
        def connect(config, *, host_only):
            self.assertTrue(host_only)
            self.assertEqual(config["owner"], config["local"])
            self.assertEqual(config["local"]["host"], "private-b")
            client = driver._PackedKV()
            return load_test_sdk().HiSparseStore(client, config["window_bytes"], profile=True,
                                                integrity_mode=config["integrity_mode"],
                                                packed_intervals=config["packed_intervals"])

        with TemporaryDirectory() as directory, patch.object(driver, "open_store", side_effect=connect):
            path = Path(directory) / "probe.jsonl"
            config = Path(directory) / "config.json"
            config.write_text(json.dumps(dict(local=dict(host="private-a"), owner=dict(host="private-b"))))
            with patch.dict(os.environ, HISPARSE_STAGED_LEASE_BYTES="8192"):
                before = os.environ.copy()
                rc = driver.main(["--side", "owner", "--config", str(config), "--output", str(path)])
                self.assertEqual(dict(os.environ), before)
            self.assertEqual(rc, 0)
            self.assertNotIn("private-", path.read_text())
            self.assertEqual(len(path.read_text().splitlines()), 4)
            self.assertEqual(json.loads(config.read_text())["local"]["host"], "private-a")
