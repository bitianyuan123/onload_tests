"""Run the three publication policies through the SDK with a CPU-only KV transport."""

import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from compare_writes import compare, VARIANTS
from extent_decode import publish, decode, PAGE
from hisparse_onload.testing import ConfirmedKVFixture, load_test_sdk
from test_cold_decode import GrantEndpoint
from probe_creation import probe


class Endpoint(GrantEndpoint, ConfirmedKVFixture):
    def set_immutable_and_bind(self, key, value, *, grant_set, trusted, durable=None):
        installed = super().set_immutable_and_bind(key, value, grant_set=grant_set, trusted=trusted)
        if durable is False:
            self.stats["commit_bind_verified_bytes"] -= len(value)
            self.stats["commit_bind_created_bytes"] = self.stats.get("commit_bind_created_bytes", 0) + len(value)
        return installed


def run(mode, bind, fast, identity):
    client = Endpoint({})
    settings = dict(native_read_mode=mode, native_read_trusted=mode == "client",
                    native_read_prebind="all", profile=True, integrity_mode="standard", extent_pages=64)
    sdk = load_test_sdk().HiSparseStore
    p = sdk(client, 8 << 20, **settings)
    d = sdk(client, 8 << 20, native_commit_bind=bind, **settings)
    args = SimpleNamespace(mode=mode, policy="all", commit_bind=bind, steps=128, pages=257,
                           pattern="mixed", extent_pages=64, concurrency=1, budget_mib=0,
                           index_format="hsp4", parallel_publish=False)
    write = publish(p, "ticket", 0, args.pages, 64)
    read = decode(d, "ticket", 0, args, lambda: p.finish_request("ticket"))
    p.purge_requests_offline(["ticket"])
    assert not client.objects
    return dict(vars(args), status="pass", live_bytes=259 * PAGE, publish=[write], decode=[read],
                cohort_ns=10, handoff_cohort_ns=5, purge_ns=[1], retire_ns=[1],
                confirm_created=fast, decode_identity=identity)


class CompareWriteTest(unittest.TestCase):
    @patch.dict(os.environ, HISPARSE_CONFIRM_CREATED="1", HISPARSE_PRIVATE_DATA_RECEIPT="0")
    def test_preflight(self):
        client = Endpoint({})
        store = load_test_sdk().HiSparseStore(client, 8 << 20, native_read_mode="worker",
                                               profile=True, integrity_mode="standard")
        self.assertEqual(probe(store)["duplicate_bytes"], PAGE)
        self.assertFalse(client.objects)

    def test_matrix(self):
        for mode, bind in (("worker", False), ("client", False), ("client", True)):
            records = {}
            for name, (fast, identity) in VARIANTS.items():
                with patch.dict(os.environ, HISPARSE_CONFIRM_CREATED=str(int(fast)),
                                HISPARSE_DECODE_IDENTITY=str(int(identity)), HISPARSE_PRIVATE_DATA_RECEIPT="0"):
                    records[name] = run(mode, bind, fast, identity)
            rows = compare(records)
            self.assertEqual(rows["identity"]["decode_write_decode_identity_keys"], 2)
            self.assertEqual(rows["created"]["write_confirm_bytes"]["p50"], 0)
            after = records["created"]
            after["publish"][0]["profile"]["write_confirm_calls"] = 1
            with self.assertRaisesRegex(RuntimeError, "unexpected readback"):
                compare(records)
            after["publish"][0]["profile"]["write_confirm_calls"] = 0
            after["extent_pages"] = 32
            with self.assertRaisesRegex(RuntimeError, "unpaired"):
                compare(records)


if __name__ == "__main__":
    unittest.main()
