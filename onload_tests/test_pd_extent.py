import os
from unittest import TestCase
from unittest.mock import patch

from hisparse_onload import PageTransfer, ReadPolicy
from hisparse_onload.extents import extent_pages, page_layout, public_pages
from hisparse_onload.layout import compile_spans

from .r9_pd_extent import _fill, _stores, plan, run
from .r9_pull_loopback import direct_mock
from .staged_c4_probe import _C4
from .test_row_cache import settings


class ExtentTest(TestCase):
    def test_offsets_bounds_and_budget(self):
        self.assertIs(page_layout(_C4, 0, 1), _C4)
        src = page_layout(_C4, 2, 4)
        spans = compile_spans(src, _C4, [(63, 0)], src.page_bytes, _C4.page_bytes)
        self.assertEqual(
            spans.tolist(),
            [[2 * _C4.page_bytes + 63 * 576, 0, 576], [2 * _C4.page_bytes + 36864 + 63 * 8, 36864, 8]],
        )
        with self.assertRaises(ValueError):
            compile_spans(src, _C4, [(64, 0)], src.page_bytes, _C4.page_bytes)
        for slot, count in ((0, 257), (-1, 2), (2, 2), (True, 2), (1, 1.0)):
            with self.assertRaises(ValueError):
                page_layout(_C4, slot, count)
        for width in ("0", "257", "-1"):
            with patch.dict(os.environ, HISPARSE_PD_EXTENT_PAGES=width, HISPARSE_PD_PUBLIC_PAGES="-1"):
                with self.assertRaises(ValueError):
                    extent_pages()
                with self.assertRaises(ValueError):
                    public_pages()
        spec = plan(2, 5, 4, "c4", 2, alignment=4096)
        self.assertEqual(spec["planned_imports"], 8)
        self.assertEqual(spec["planned_registered_bytes"], 4 * (37 + 10) * 4096)

    def test_private_extent_read_and_retirement(self):
        for layout in ("c4", "linear"):
            digest = None
            for mode in ("required", "staged"):
                for width, scope in ((1, "extent"), (3, "extent"), (3, "layer"), (8, "layer")):
                    with self.subTest(mode=mode, layout=layout, width=width, scope=scope):
                        with patch.dict(
                            os.environ,
                            HISPARSE_PD_JOIN_READS="1",
                            HISPARSE_PD_PIPELINE="1",
                            HISPARSE_PD_GRANT_KEYS="2",
                            HISPARSE_PD_LAYER_KEYS="2",
                        ):
                            record = run(
                                mode, layout=layout, width=width, scope=scope, pages=5, steps=3, miss=7
                            )
                        reads = record["reads"]
                        self.assertEqual(digest or record["digest"], record["digest"])
                        digest = record["digest"]
                        self.assertEqual(record["physical_objects"], reads["pull_ds_preregistered"])
                        self.assertEqual(reads["pull_unique_bytes"], record["payload"])
                        self.assertEqual(
                            reads["pull_ds_registered_bytes"], record["planned_registered_bytes"]
                        )
                        self.assertFalse(reads["pull_ds_snapshot_bytes"])

    def test_same_row_different_pages_never_alias(self):
        p, d, fixture = _stores("staged", None, None, 1, 2 * _C4.page_bytes)
        owner = p.private_request()
        ref = _fill(owner, "kv", 0, 2, _C4.page_bytes)
        d._hisparse_pull.control.check_live = fixture.check_live
        tx = PageTransfer(d, read_policy=ReadPolicy("exact"), row_cache=settings(False))
        reader = tx.for_store(owner.store)
        release = reader.retain_read_cache([ref])
        try:
            with direct_mock():
                for a, b in ((0, 1), (1, 0), (0, 1)):
                    dst = bytearray(_C4.page_bytes)
                    reader.gather_batch(
                        [(ref, dst, page_layout(_C4, k, 2), _C4, [(0, j)]) for j, k in enumerate((a, b))]
                    )
                    self.assertEqual((dst[0], dst[576]), (a, b))
                    self.assertEqual((dst[36864], dst[36872]), (a, b))
        finally:
            release()
            tx.close_reads()
            owner.close()
        self.assertFalse(fixture.regions)

    def test_failed_replay_cannot_leave_live_extents(self):
        from . import r9_pd_extent as probe

        stores = _stores("staged", None, None, 4, 4 * _C4.page_bytes)
        fixture = stores[-1]
        with (
            patch.object(probe, "_stores", return_value=stores),
            patch.object(probe, "_replay", side_effect=ValueError("bad sentinel")),
            self.assertRaisesRegex(ValueError, "bad sentinel"),
        ):
            run("staged")
        self.assertFalse(fixture.imported or fixture.regions or fixture.objects)
        self.assertFalse(any(fixture.refcounts.values()))

    def test_undrained_replay_quarantines_the_original_grants(self):
        from hisparse_onload import DrainError
        from hisparse_onload.ops import _quarantined

        from . import r9_pd_extent as probe

        stores = _stores("required", None, None, 4, 4 * _C4.page_bytes)
        fixture = stores[-1]
        count = len(_quarantined)
        try:
            with (
                patch.object(probe, "_stores", return_value=stores),
                patch.object(probe, "_replay", side_effect=DrainError("unknown completion")),
                self.assertRaises(DrainError),
            ):
                run("required")
            self.assertGreater(len(_quarantined), count)
            self.assertEqual(len(fixture.imported), 4)
            self.assertEqual(len(fixture.regions), 4)
        finally:
            del _quarantined[count:]
