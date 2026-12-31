from concurrent.futures import Future
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch
import subprocess
import unittest

import numpy as np
from hisparse_onload import row_batch
from hisparse_onload.layout import RowLayout

import bw25_accept
import bw26_closeout


class BoundedReads(unittest.TestCase):
    def test_partial_stripe_does_not_create_an_extra_read(self):
        for n in (257, 4095, 4096, 4097, 8193, 24577, 32768):
            rows = np.arange(n * 2, dtype=np.int32).reshape(-1, 2)
            reordered, width = row_batch._stripe(rows, 4096, 32)
            self.assertEqual((n - 1) // width, (n - 1) // 4096)
            np.testing.assert_array_equal(reordered[np.argsort(reordered[:, 0])], rows)

    def test_refill_before_consumer_and_failure_cleanup(self):
        layout = RowLayout.linear(64, 1)
        rows = np.arange(8, dtype=np.int32).reshape(4, 2)
        for fail in (False, True):
            events, pending, released = [], [], []

            def native(part, *args):
                slot = int(part[0, 0])
                events.append(("issue", slot))
                if fail and slot == 4:
                    raise TimeoutError()
                ticket = Future()
                ticket.set_result(slot)
                ticket.close = lambda: released.append(slot)
                return ticket

            def consume(part, ready):
                events.append(("consume", ready[0]))
                pending.append(ready[0])
                return True

            tx = SimpleNamespace(profile=False, store=SimpleNamespace(submit_indexed_rows=native,
                                 async_indexed_rows=True), indexed_pairs=True, index_workers=2,
                                 index_lookahead=1, _release_read=released.append)
            args = (tx, rows, 1, 3, [(bytearray(64), layout)], layout, [{}], consume, released.append, pending)
            if fail:
                with self.assertRaises(TimeoutError):
                    row_batch._pipeline(*args)
                self.assertCountEqual(released, [0, 2])
            else:
                self.assertTrue(row_batch._pipeline(*args))
                self.assertLess(events.index(("issue", 4)), events.index(("consume", 0)))
                self.assertCountEqual(released + pending, [0, 2, 4, 6])

    def test_small_paths_are_distinct_from_missing_async_jobs(self):
        table = dict(storage_bytes=64, chunks=1, client_ranges=1)
        tx = dict(read_row_single_windows=1, read_row_small_pipeline=1, read_row_small_windows=2,
                  read_row_prefetch_calls=6, read_row_prefetch_native=4)
        sdk = dict(read_index_async_retired=4, read_index_async_calls=4, read_index_async_owner=4)
        info = dict(index_before=table, index_after=table, drain_cpu_ns=1, drain_stages=dict(seal=1),
                    remote_tx=tx, sdk=sdk)
        doc = dict(case=dict(mode="remote", batch=4, pattern="scatter"), info=info, drain_ns=1,
                   settings=dict(DS_NATIVE_READ_ASYNC_THREADS="4", HISPARSE_INDEX_ADAPTIVE="1",
                                 HISPARSE_INDEX_NATIVE_MIN_WINDOWS="4", DS_NATIVE_READ_CLIENT_RANGES="1"))
        self.assertEqual(bw25_accept.activation(doc)["inactive"], [])
        tx["read_row_prefetch_calls"] += 1
        self.assertIn("inactive or partial native pipeline", bw25_accept.activation(doc)["inactive"])
        sdk["read_index_async_retired"] -= 1
        with self.assertRaises(RuntimeError):
            bw25_accept.activation(doc)

    def test_profile_isolation(self):
        path = Path(__file__).parent
        subprocess.run(["bash", "-euc", """
            source "$1/bw25-env.sh"
            bw25_profile "$1" fusion
            [[ $DS_NATIVE_READ_SPARSE_TAIL$HISPARSE_DS_MAP_DIRECT$HISPARSE_DECODE_DATA_RECEIPT == 111 ]]
            [[ $HISPARSE_INDEX_LOOKAHEAD == 2 && $HISPARSE_INDEX_NATIVE_MIN_WINDOWS == 4 ]]
            bw25_profile "$1" bw23
            [[ $DS_NATIVE_READ_SPARSE_TAIL$HISPARSE_DS_MAP_DIRECT$HISPARSE_DECODE_DATA_RECEIPT == 000 ]]
            [[ $DS_NATIVE_READ_ASYNC_THREADS == 0 && $HISPARSE_INDEX_LOOKAHEAD == 0 ]]
        """, "test", str(path)], check=True)

    def test_missing_site_sections_fail(self):
        with self.assertRaises(ValueError):
            bw26_closeout.td.audit([], "runtime", 2511, ["cpu"])


    def test_holdout_does_not_accept_a_changed_winner(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "pair.json").write_text('{"group":"pressure","index":5,"variant":"stream"}')
            self.assertFalse(bw26_closeout.extra_runtime(root, False)["required"])
            hold = dict(policy={"A":"0","B":"1"}, runs=[dict(stop=2)])
            extra = dict(policy=hold["policy"], runs=[dict(start=3)], seed=4109, active=True, ratios={})
            with patch.object(bw25_accept, "round_report", side_effect=[hold, extra]):
                self.assertEqual(bw26_closeout.extra_runtime(root, True)["seed"], 4109)
            with patch.object(bw25_accept, "round_report", side_effect=[hold, dict(extra, policy={})]):
                with self.assertRaisesRegex(RuntimeError, "frozen"):
                    bw26_closeout.extra_runtime(root, True)
            with patch.object(bw25_accept, "round_report", side_effect=[hold, dict(extra, runs=[dict(start=1)])]):
                with self.assertRaisesRegex(RuntimeError, "frozen"):
                    bw26_closeout.extra_runtime(root, True)
