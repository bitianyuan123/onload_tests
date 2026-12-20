import os
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import torch

from hisparse_onload import PageTransfer, RowLayout
from hisparse_onload.host_cache import HostPageCache
from hisparse_onload.ops import DrainError, _quarantined, gather_cached_batch
from .test_host_cache import Ref, Scope


class CacheGroups(unittest.TestCase):
    def test_observe_version_admission_and_aging(self):
        cache = HostPageCache(16, pin_memory=False, reuse_window_bytes=4)
        self.addCleanup(cache.close)
        scope, a, b = Scope(), Ref("a"), Ref("b")
        scope.cached_read_version = Mock(return_value=0)
        self.assertEqual(cache.observe(scope, a, 2), (None, False))
        self.assertEqual(cache.observe(scope, a, 2), (None, True))
        self.assertEqual(scope.cached_read_version.call_count, 2)
        scope.cached_read_version.return_value = 1
        self.assertEqual(cache.observe(scope, a, 2), (None, False))
        cache.try_acquire(scope, b)
        self.assertEqual(cache.observe(scope, a, 2), (None, False))
        self.assertTrue(cache.admit(scope, a, b"abcd"))
        loan, admit = cache.observe(scope, a, 2)
        self.assertFalse(admit)
        self.assertEqual(loan.view, b"abcd")
        loan.release()
        cache.discard_scope(scope)
        self.assertEqual(cache.observe(scope, a, 1), (None, False))

    def setup_group(self, n):
        source = Scope()
        source.window_bytes = 64
        source.acquire_cached_read_guard = Mock()
        source.cached_read_version = Mock(return_value=0)
        cache = HostPageCache(32, pin_memory=False)
        self.addCleanup(cache.close)
        with patch.dict(os.environ, HISPARSE_CACHE_BATCH="1"):
            transfer = PageTransfer(source, host_cache=cache, profile=True, group_lookahead=False)
        loans = [Mock(release=Mock(return_value=None)) for _ in range(n)]
        layout = RowLayout.linear(4, 1)
        items = [(Ref(str(i)), SimpleNamespace(is_cuda=True), layout, layout, [(0, 0)]) for i in range(n)]
        return transfer, loans, items

    def test_hot_runs_do_not_cross_cold_writes(self):
        transfer, loans, items = self.setup_group(5)
        transfer._observe_cache = Mock(side_effect=[(loan if i != 2 else None, False) for i, loan in enumerate(loans)])
        transfer._cached_read = Mock(return_value=None)
        timeline = []
        transfer._gather_source = lambda *args: timeline.append("cold")

        def gather(group, stream):
            self.assertEqual(len(list(group)), 2)
            timeline.append("submit")
            return SimpleNamespace(wait=lambda: timeline.append("wait"), copied_bytes=2)

        with patch("hisparse_onload.bridge._tensor", return_value=True), patch(
                "hisparse_onload.bridge.gather_cached_batch", gather):
            transfer.gather_batch(items)
        self.assertEqual(timeline, ["submit", "wait", "cold", "submit", "wait"])
        for i, loan in enumerate(loans):
            self.assertEqual(loan.release.call_count, int(i != 2))
        profile = transfer.stats()
        self.assertEqual(profile["read_pages"], 4)
        self.assertEqual(profile["read_selected_bytes"], 4)
        self.assertEqual(profile["read_object_bytes"], 16)
        self.assertEqual(profile["host_cache_batch_fences"], 2)

    def test_known_error_releases_unknown_completion_retains_group(self):
        for error in (ValueError(), DrainError()):
            transfer, loans, items = self.setup_group(2)
            ticket = Mock()
            ticket.wait.side_effect = error
            with patch("hisparse_onload.bridge.gather_cached_batch", return_value=ticket):
                with self.assertRaises(type(error)):
                    transfer._copy_cached_batch(loans, items, None)
            if isinstance(error, DrainError):
                self.assertIs(_quarantined.pop(), loans)
            for loan in loans:
                self.assertEqual(loan.release.call_count, int(isinstance(error, ValueError)))

    @unittest.skipUnless(torch.cuda.is_available(), "requires CUDA")
    def test_cuda_batch_last_writer_and_validation_before_issue(self):
        a, b = (torch.full((4,), value, dtype=torch.uint8, pin_memory=True) for value in (3, 7))
        dst = torch.zeros(4, dtype=torch.uint8, device="cuda")
        layout = RowLayout.linear(4, 1)
        items = [(src, dst, layout, layout, [(0, 0)]) for src in (a, b)]
        with self.assertRaises(ValueError):
            gather_cached_batch(items + [(a, dst, layout, layout, [(0, 4)])])
        self.assertEqual(dst[0].item(), 0)
        done = gather_cached_batch(items)
        done.wait()
        self.assertEqual(done.copied_bytes, 2)
        self.assertEqual(dst.tolist(), [7, 0, 0, 0])
