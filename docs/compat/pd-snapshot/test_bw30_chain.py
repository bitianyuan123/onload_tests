"""Reject incomplete windows, unverified routing and inconsistent index hits."""

import unittest

from bw30_chain import summarize, TIMERS


class TraceTest(unittest.TestCase):
    def test_core_accounting(self):
        base = dict.fromkeys(TIMERS, 200)
        base.update(
            step=0,
            start=0,
            parents=4,
            hits=2,
            identities=1,
            wrs=64,
            posts=1,
            grant_checks=4,
            minflt=2,
            voluntary=0,
            preempted=0,
        )

        def trace(**updates):
            data = {**base, **updates}
            return ",".join(data) + "\n" + ",".join(map(str, data.values())) + "\n"

        self.assertEqual(summarize(trace(), 1, 64, 1, 0)["minflt"], 2)
        for bad in (
            dict(step=1),
            dict(hits=5),
            dict(identities=3),
            dict(wrs=63),
            dict(posts=0),
            dict(grant_checks=3),
        ):
            with self.assertRaises(RuntimeError):
                summarize(trace(**bad), 1, 64, 1, 0)
        with self.assertRaises(RuntimeError):
            summarize(trace(), 1, 64, 2, 0)


class EvidenceTest(unittest.TestCase):
    def test_count_live_calls_and_reject_fallback(self):
        import bw20_sources as source
        from bw30_evidence import validate
        from unittest.mock import patch

        info = dict(
            local_requests=0,
            remote_requests=2,
            remote_admit_counts={"history_batches": 4},
            pd_profile={s: dict(pd_lookup_calls=2, pd_get_calls=2) for s in ("producer", "consumer")},
            retire_ns=500,
            remote_admit_ns=800,
        )
        report = dict(
            info=info,
            settings=dict(DS_NATIVE_PD_PROFILE="1", DS_NATIVE_READ_INSTALL_SLICES="1"),
            case=dict(batch=2, context=8192),
            observed=True,
        )
        with patch.object(source, "_STAGES", True):
            source._stage("journal_sync", lambda: None)
            source._take_stages("open", info, "open")
            source._stage("journal_sync", lambda: None)
            for _ in range(2):
                for name in (
                    "journal_sync journal_sync private_request history_put_extent make_roles publish_request owner_close claim_request "
                    "claim_adopt expand_pages prepare_native_reads claim_ack finish_request install_pages "
                    "put_extent generate_history put_extent generate_history"
                ).split():
                    source._stage(name, lambda: None)
                source._take_stages("admit", info, "remote")
            for name in (
                "reader_close reader_close primary_close far_release_native_reads purge_requests_offline "
                "p_release_native_reads"
            ).split():
                source._stage(name, lambda: None)
            source._take_stages("retire", info, "retire")
        self.assertEqual(validate(report)["history_batches"], 4)
        info["source_cost"]["remote"]["journal_sync"]["calls"] -= 1
        with self.assertRaises(RuntimeError):
            validate(report)
        info["source_cost"]["remote"]["journal_sync"]["calls"] += 1
        info["remote_admit_counts"]["history_batches"] -= 1
        with self.assertRaises(RuntimeError):
            validate(report)
        info["remote_admit_counts"]["history_batches"] += 1
        info["source_cost"]["retire"]["reader_close"]["calls"] = 1
        with self.assertRaises(RuntimeError):
            validate(report)
