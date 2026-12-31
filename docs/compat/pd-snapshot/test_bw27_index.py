import unittest
from types import SimpleNamespace

from bw27_index import IndexTiming


class SDK:
    def set_local(self, page, mask):
        if mask < 0:
            raise ValueError("bad mask")
        return page, mask

    def set(self, page, mask):
        return False

    def erase(self, page):
        return None


class Index:
    def __init__(self):
        self.sdk = SDK()

    def set(self, page, mask):
        if mask == 3:
            return self.sdk.set(page, mask)
        return self.sdk.set_local(page, mask)

    def erase(self, page):
        return self.sdk.erase(page)


class Layer:
    def __init__(self, native=True):
        self._row_index = Index() if native else None
        self.pages = {}

    def install_page(self, page, mask):
        self.pages[page] = mask
        if self._row_index is not None:
            if not mask:
                return self._row_index.erase(page)
            return self._row_index.set(page, mask)


class IndexTimingTests(unittest.TestCase):
    def test_instance_scope_and_nested_timings(self):
        a, b = Layer(), Layer()
        with IndexTiming(SimpleNamespace(primary=a, local=a), "sdk") as timing:
            before = timing.snapshot()
            self.assertEqual(a.install_page(1, 1), (1, 1))
            self.assertEqual(b.install_page(1, 1), (1, 1))
            self.assertFalse(a.install_page(1, mask=3))
            self.assertIsNone(a.install_page(1, 0))
            during = timing.snapshot()
        self.assertEqual(during["meta_layers"], 1)
        self.assertEqual(during["meta_indexes"], 1)
        self.assertEqual(during["meta_indexes_changed"], 0)
        self.assertEqual(before["meta_install_page_calls"], 0)
        self.assertEqual(during["meta_install_page_calls"], 3)
        self.assertEqual(during["meta_row_set_calls"], 2)
        self.assertEqual(during["meta_row_set_declines"], 1)
        for key in ("sdk_set_local", "sdk_set", "row_erase", "sdk_erase"):
            self.assertEqual(during[f"meta_{key}_calls"], 1)
            self.assertGreaterEqual(during[f"meta_{key}_cpu_ns"], 0)
        self.assertGreaterEqual(during["meta_install_page_ns"], during["meta_row_set_ns"])
        self.assertGreaterEqual(during["meta_row_set_ns"], during["meta_sdk_set_local_ns"])
        for obj, method in ((a, "install_page"), (a._row_index, "set"), (a._row_index.sdk, "set_local")):
            self.assertNotIn(method, vars(obj))
        a.install_page(2, 1)
        self.assertEqual(timing.snapshot(), during)

    def test_restore_custom_method_after_failure(self):
        a = Layer()
        custom = a.install_page
        a.install_page = custom
        with self.assertRaisesRegex(ValueError, "bad mask"), IndexTiming(a, "sdk") as timing:
            a.install_page(1, -1)
        self.assertIs(a.install_page, custom)
        for level in ("install_page", "row_set", "sdk_set_local"):
            self.assertEqual(timing.snapshot()[f"meta_{level}_failures"], 1)
        timing.close()

    def test_mixed_with_no_index_and_derived_table_drop(self):
        a, b = Layer(), Layer(native=False)
        with IndexTiming(SimpleNamespace(primary=a, local=b)) as timing:
            a.install_page(1, 1)
            b.install_page(1, 1)
            a._row_index = None
            a.install_page(2, 1)
        stats = timing.snapshot()
        self.assertEqual(stats["meta_install_page_calls"], 3)
        self.assertEqual(stats["meta_indexes"], 1)
        self.assertEqual(stats["meta_indexes_changed"], 1)
        self.assertEqual(stats["meta_row_set_calls"], 1)
        self.assertNotIn("meta_sdk_set_calls", stats)

    def test_partial_construction_rolls_back_and_preserves_other_wrapper(self):
        a, b = Layer(), Layer()
        with IndexTiming(b, "install") as first:
            with self.assertRaisesRegex(ValueError, "already instrumented"):
                IndexTiming(SimpleNamespace(primary=a, local=b))
            self.assertNotIn("install_page", vars(a))
            self.assertNotIn("set", vars(a._row_index))
            b.install_page(2, 1)
            self.assertEqual(first.snapshot()["meta_install_page_calls"], 1)
            self.assertNotIn("meta_row_set_calls", first.snapshot())

    def test_invalid(self):
        with self.assertRaises(ValueError):
            IndexTiming(None)
        with self.assertRaises(ValueError):
            IndexTiming(Layer(), "bad")
