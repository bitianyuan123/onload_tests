import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from . import residency_matched as matched, sparse_compare
from .test_residency_breakdown import _capture


class CompareIndexedTrials(unittest.TestCase):
    def setUp(self):
        root = TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.paths = [Path(root.name, name) for name in sparse_compare.MODES]
        for mode in range(3):
            self.write(mode)

    def write(self, mode, *, chunk=256, trace="f", reuse=False, integrity=0):
        out = self.paths[mode]
        out.mkdir(exist_ok=True)
        p = matched.plan("smoke", workload=dict(decode_writeback=False, requests=1, steps=4, layers=1,
                         max_active=1, batch_size=1, topk=1, pattern="controlled", miss_count=1), rounds=1,
                         shared_policy=dict(env=dict(HISPARSE_SPARSE_CHUNK_BYTES=chunk, HISPARSE_READ_POLICY=mode,
                                                     HISPARSE_INTEGRITY_MODE=integrity)))
        p["trial_id"] = str(mode) * 32
        (out / "plan.json").write_text(json.dumps(p))
        for phase, arm in p["jobs"]:
            run, _ = _capture(p, phase, arm)
            run["layer_trace_enabled"] = False
            run["run_id"] += str(0 if reuse else mode)
            run["provenance"]["client_id"] = "d" * 64
            run["replay"]["trace_id"] = trace * 64
            data = run["data"]
            data["sdk"].update(write_indexed_objects=4, write_chunk_base64_bytes=2736, write_indexed_bytes=16384)
            tx, later = data["transfer"], data["cache_phases"]["later"]
            record, prefix = tx, "read_sparse_"
            if arm == "required":
                tx.update(read_owner_batches=2, read_owner_batch_pages=4)
                later["read_rh2d_pages"] = 3
                record = dict(device_gather_calls=2, device_gather_objects=4, owner_logical_bytes=16384,
                              owner_resolve_keys=4, owner_resolve_calls=4)
                data.update(device_gather_limit=2, rail_profile=dict(rail_0=record))
                prefix = "owner_sparse_"
            if integrity:
                data["sdk"].update(write_indexed_objects=0, write_chunk_base64_bytes=0,
                                   write_indexed_bytes=0, write_confirm_bytes=16384)
                if mode:
                    if arm == "required":
                        record.update(owner_raw_cold_bytes=1024, owner_planned_bytes=1024, owner_exact_bytes=1024)
                    else:
                        data["sdk"]["read_exact_bytes"] = 1024
                        tx.update(read_sparse_raw_cold_bytes=1024, read_sparse_planned_bytes=1024)
            if mode:
                record.update({prefix + k: v for k, v in dict(policy_pages=4, auto_pages=4 if mode == 2 else 0,
                              capable_pages=4, pages=4, ranges=4, bytes=1024, saved_bytes=15360, logical_bytes=16384).items()})
                later[prefix + "pages"] = 3
            (out / f"{phase}-{arm}.json").write_text(json.dumps(run))

    def test_summary_is_sanitized_and_insufficient_samples_stay_exploratory(self):
        result = sparse_compare.compare(*self.paths)
        self.assertEqual(result["captures"], 12)
        self.assertEqual(result["status"], "EXPLORATORY_ONLY")
        self.assertNotIn("no_verified_sparse_read", result["exclusions"])
        self.assertNotIn("secret", json.dumps(result))
        self.assertEqual(result["reports"]["auto"]["arms"]["required"]["owner_sparse_bytes"], 1024)

    def test_individually_consistent_matrices_still_need_cross_policy_identity(self):
        for changes, reason in ((dict(chunk=512), "chunk"), (dict(trace="a"), "trace"), (dict(reuse=True), "reused")):
            self.write(2, **changes)
            with self.assertRaisesRegex(ValueError, reason):
                sparse_compare.compare(*self.paths)

    def test_memory_trials_require_measured_exact_bytes(self):
        self.paths.append(self.paths[0].parent / "exact")
        for mode in range(4):
            self.write(mode, chunk=0, integrity=1)
        result = sparse_compare.compare(*self.paths)
        self.assertEqual(result["captures"], 16)
        self.assertEqual(result["reports"]["exact"]["arms"]["required"]["owner_exact_bytes"], 1024)
        path = next(self.paths[-1].glob("*-staged.json"))
        run = json.loads(path.read_text())
        run["data"]["sdk"]["read_exact_bytes"] = 0
        path.write_text(json.dumps(run))
        with self.assertRaisesRegex(ValueError, "exact byte evidence"):
            sparse_compare.compare(*self.paths)
