from unittest import TestCase

from .r9_decode_read_audit import audit, simulate


class DecodeReadAuditTests(TestCase):
    def test_same_trace_and_no_steady_resolve(self):
        runs = simulate()
        self.assertEqual(len({r["output_sha256"] for r in runs}), 1)
        self.assertEqual([r["reader_native_calls"] for r in runs], [128, 128, 256, 256, 61])
        self.assertEqual([r["materialized"] for r in runs], [18874368, 1179648, 1179648, 1179648, 304128])
        self.assertEqual(runs[3]["pipeline_submitted"], 128)
        self.assertEqual(runs[3]["pipeline_retries"], 0)
        self.assertTrue(all(r["directory_queries"] is None for r in runs))

    def test_rejects_repeated_manifest_lookup(self):
        with self.assertRaisesRegex(ValueError, "manifest"):
            audit("bad", dict(evidence=dict(sdk=dict(resolve_calls=1), transfer={}),
                              admission=dict(sdk=dict(resolve_calls=1)), trace=dict(steps=1),
                              status="verified", cleanup="purged", all_hit_unchanged=True,
                              steps={"all": {"wall_ns": {"n": 1}}}))
