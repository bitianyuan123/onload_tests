"""Only SDK objects and framework boundaries are real in this CPU fixture."""

import threading
import unittest
from collections import Counter

from hisparse_onload.testing import load_test_sdk

from cold_decode import PAGE, observe, publish
from run_cold import summarize, variants
from test_probe_pd import Fixture


class GrantEndpoint(Fixture):
    def __init__(self, storage):
        super().__init__(storage, threading.RLock())
        self.groups = {}
        self.stats.update(
            read_ns=0, commit_bind_installed=0, commit_bind_verified_bytes=0
        )

    def prepare_native_reads(self, mode, grant_set, keys, *, trusted):
        if trusted != (mode == "client") or not all(self.exist(keys)):
            raise RuntimeError("incorrect grant")
        self.groups.setdefault(grant_set, set()).update(keys)
        self.bound.update(keys)

    def set_immutable_and_bind(self, key, value, *, grant_set, trusted):
        self.set_immutable(key, value, durable=False)
        self.prepare_native_reads("client", grant_set, [key], trusted=trusted)
        self.stats["commit_bind_installed"] += 1
        self.stats["commit_bind_verified_bytes"] += len(value)
        return True

    def release_native_grants(self, grant_set, keys=None):
        if keys:
            self.groups[grant_set].difference_update(keys)
        else:
            keys = self.groups.pop(grant_set, ())
        self.release_native_keys(keys)

    def release_native_keys(self, keys):
        held = set().union(*self.groups.values())
        targets = self.bound.intersection(keys) - held
        self.stats["dropped_keys"] = self.stats.get("dropped_keys", 0) + len(targets)
        self.bound.difference_update(targets)

    def release_native_reads(self):
        super().release_native_reads()
        self.stats["close_rpc_calls"] = self.stats.get("close_rpc_calls", 0) + 1

    def native_read_stats(self):
        return dict(
            super().native_read_stats(),
            grant_sets=len(self.groups),
            held_keys=len(set().union(*self.groups.values())),
        )

    def native_read_intervals(self, mode, intervals, *, trusted):
        calls = self.stats["rpc_calls"]
        fresh = any(k not in self.bound for k, _, _ in intervals)
        result = super().native_read_intervals(mode, intervals, trusted=trusted)
        self.stats["rpc_calls"] = calls + int(mode == "worker" or fresh)
        return result


class Cold(unittest.TestCase):
    def test_cold_and_seal(self):
        digests = set()
        for mode in ("worker", "client"):
            for policy in ("lazy", "prefetch", "all"):
                for combined in (False, True) if mode == "client" else (False,):
                    objects = {}
                    a, b = GrantEndpoint(objects), GrantEndpoint(objects)
                    args = {
                        "owner_client": b,
                        "integrity_mode": "standard",
                        "native_read_mode": mode,
                        "profile": True,
                        "native_read_trusted": mode == "client",
                    }
                    store = load_test_sdk().HiSparseStore
                    p = store(a, 8 << 20, **args)
                    d = store(
                        a,
                        8 << 20,
                        **args,
                        native_read_prebind=policy,
                        native_read_prebind_bytes=32 * PAGE
                        if policy == "prefetch"
                        else 0,
                        native_commit_bind=combined,
                    )
                    pub = publish(p, "x", 128)
                    res = observe(d, "x", 128, lambda p=p: p.finish_request("x"))
                    digests.add(res["digest"])
                    case = mode, policy, combined, "compact"
                    metrics = dict(
                        **pub,
                        **res,
                        mode=mode,
                        policy=policy,
                        commit_bind=combined,
                        index_format="compact",
                        steps=128,
                        status="pass",
                    )
                    summary = summarize(metrics, case, 128)
                    self.assertEqual(summary["seal_read_ns"]["n"], 2)
                    self.assertEqual(summary["ordinary_ns"]["n"], 126)
                    self.assertEqual(summary["bytes"], 150672)
                    with self.assertRaises(ValueError):
                        summarize(dict(metrics, status="incomplete"), case, 128)
                    self.assertEqual(
                        [x["step"] for x in res["samples"] if x["seal"]], [64, 128]
                    )
                    counts = Counter()
                    for row in res["samples"]:
                        counts.update(row)
                    self.assertEqual(counts["bytes"], 258 * 584)
                    expected = 129 - res["prepared"] + (0 if combined else 2)
                    self.assertEqual(counts["binds"], expected)
                    self.assertFalse((a if mode == "client" else b).stats["batches"])
                    p.purge_requests_offline(["x"])
                    self.assertFalse(objects)
        self.assertEqual(len(digests), 1)
        self.assertEqual(len(variants(True)), 7)
        self.assertEqual({c[0] for c in variants(False)}, {"worker"})


if __name__ == "__main__":
    unittest.main()
