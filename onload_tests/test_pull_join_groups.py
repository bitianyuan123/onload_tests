"""Bound joined READ by active requests without splitting one request's KV shards."""

from collections import Counter
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload import DrainError
from .r9_private_loopback import run
from .replay_kv import ReplayKV, _join_request_limit


class JoinedReadGroupTests(TestCase):
    def test_configuration(self):
        for raw, expected in (("0", 0), ("1", 1), ("2147483647", 2147483647)):
            with patch.dict("os.environ", HISPARSE_PULL_JOIN_REQUESTS=raw):
                self.assertEqual(_join_request_limit(True), expected)
                if expected:
                    with self.assertRaises(ValueError):
                        _join_request_limit(False)
                else:
                    self.assertEqual(_join_request_limit(False), 0)
        for raw in ("", "1.0", "-1", "2147483648", "9" * 10000, " 3", "３"):
            with patch.dict("os.environ", HISPARSE_PULL_JOIN_REQUESTS=raw):
                with self.assertRaisesRegex(ValueError, "HISPARSE_PULL_JOIN_REQUESTS"):
                    _join_request_limit(True)

    def _backend(self, limit):
        backend = ReplayKV.__new__(ReplayKV)
        backend.join_gpu_read = True
        backend.join_request_limit = limit
        backend.counts = Counter()
        backend.requests = {i: SimpleNamespace(quarantined=False) for i in range(7)}
        backend.gpu_targets = SimpleNamespace(slab=object(), slot=lambda i: i)
        backend.transfer = SimpleNamespace(pull=Mock())

        def fill(state, layer, selection, stream, reads):
            if selection.request_id == 1:  # The mutable tail was satisfied without a remote READ.
                return 1
            for shard in (0, 1):
                reads.append((state, selection.request_id, shard))
            return 2

        backend._fill = fill
        selections = [SimpleNamespace(request_id=i, misses=i != 3) for i in backend.requests]
        return backend, selections

    def test_empty_tail_and_hbm_hits_do_not_consume_group_budget(self):
        for limit, groups in ((0, [[0, 2, 4, 5, 6]]), (2, [[0, 2], [4, 5], [6]]),
                              (3, [[0, 2, 4], [5, 6]]), (2147483647, [[0, 2, 4, 5, 6]])):
            backend, selections = self._backend(limit)
            self.assertEqual(backend._fill_scoped(0, selections, None), 11)
            calls = backend.transfer.pull.gather_scoped.call_args_list
            self.assertEqual(len(calls), len(groups))
            for call, group in zip(calls, groups):
                transfer, reads, slab, stream = call.args
                self.assertIs(transfer, backend.transfer)
                self.assertIs(slab, backend.gpu_targets.slab)
                self.assertIsNone(stream)
                self.assertEqual([(r, k) for _, r, k in reads], [(r, k) for r in group for k in (0, 1)])
            self.assertEqual(backend.counts["pull_join_requests"], 5)
            self.assertEqual(backend.counts["pull_join_groups"], len(groups))
            self.assertEqual(backend.counts["pull_join_peak_requests"], max(map(len, groups)))
            self.assertEqual(backend._fill_scoped(0, selections[1:2], None), 1)
            self.assertEqual(len(calls), len(groups))

    def test_duplicate_slot_is_rejected_before_first_subgroup(self):
        backend, selections = self._backend(2)
        backend.gpu_targets.slot = lambda i: i % 4
        with self.assertRaisesRegex(ValueError, "disjoint"):
            backend._fill_scoped(0, selections, None)
        backend.transfer.pull.gather_scoped.assert_not_called()

    def test_unknown_completion_quarantines_layer_and_stops_later_groups(self):
        backend, selections = self._backend(2)
        gather = backend.transfer.pull.gather_scoped
        gather.side_effect = [None, DrainError("late CQE")]
        with self.assertRaisesRegex(DrainError, "late CQE"):
            backend._fill_scoped(0, selections, None)
        self.assertEqual(gather.call_count, 2)
        self.assertEqual(backend.counts["pull_join_groups"], 1)
        self.assertEqual(backend.counts["pull_join_requests"], 2)
        self.assertTrue(all(state.quarantined for state in backend.requests.values()))

    def test_error_syncs_prior_work_before_propagation(self):
        backend, selections = self._backend(2)
        stream = Mock()
        gather = backend.transfer.pull.gather_scoped
        gather.side_effect = [None, ValueError("invalid grant")]
        with self.assertRaisesRegex(ValueError, "invalid grant"):
            backend._fill_scoped(0, selections, stream)
        stream.synchronize.assert_called_once_with()
        self.assertEqual(gather.call_count, 2)
        self.assertFalse(any(state.quarantined for state in backend.requests.values()))

    def test_loopback_split_and_full_have_identical_useful_bytes_and_outputs(self):
        records = []
        for limit in (0, 1, 2):
            # The CPU fixture installs mock GPU targets and enables join after constructing the replay.
            with patch("onload_tests.replay_kv._join_request_limit", return_value=limit):
                data, result, _ = run("required", pooled=True, join=True, batch=0)
            tx = data["transfer"]
            self.assertEqual(data["pull_join_request_limit"], limit)
            self.assertEqual(data["pull_join_groups"], tx["pull_joined_calls"])
            self.assertEqual(data["pull_join_requests"], tx["pull_joined_scopes"])
            self.assertEqual(data["pull_join_peak_requests"], 1 if limit == 1 else 2)
            self.assertEqual(tx["pull_calls"], tx["pull_joined_calls"])
            self.assertEqual(tx["pull_selected_bytes"], tx["pull_gpu_bytes"])
            records.append((tx["pull_calls"], result["trace_id"], data["verified_attention_outputs"],
                            data["verified_decode_rows"], data["selected_onload_bytes"]))
        self.assertGreater(records[0][0], 0)
        self.assertEqual(records[0], records[2])
        self.assertEqual(records[1][0], 2 * records[0][0])
        self.assertEqual(records[0][1:], records[1][1:])
