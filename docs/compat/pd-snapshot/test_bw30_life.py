"""CPU fixture checks. Run with the selected DS SDK on PYTHONPATH."""

import unittest

from hisparse_onload.testing import load_test_sdk
from bw30_life import measure


class LifecycleReplay(unittest.TestCase):
    def test_all_routes_and_factors(self):
        sdk = load_test_sdk()
        if not hasattr(getattr(sdk, "_RequestOffer", None), "_inventory"):
            self.skipTest("BW30 DS SDK required")
        for mode in ("worker", "client"):
            rows = {arm: measure(sdk, arm, 4, 64, "run", 2, mode)
                    for arm in ("base", "confirm", "batch", "bitmap", "index", "all")}
            base = rows["base"]["totals"]
            for arm, row in rows.items():
                totals = row["totals"]
                batch = arm in ("batch", "all")
                confirmed = arm in ("confirm", "all")
                self.assertEqual(base["lookup"] - totals["lookup"], 2 * batch)
                self.assertEqual(base["get"] - totals["get"], 2 * batch + 8 * confirmed)
                self.assertEqual(base["deleted_keys"], totals["deleted_keys"])
                self.assertEqual(row["sdk"]["pd_index_bytes"], rows["base"]["sdk"]["pd_index_bytes"])
            self.assertEqual(rows["all"]["sdk"]["pd_inventory_batches"], 2)
            self.assertEqual(rows["all"]["sdk"]["pd_control_created"], 8)
            self.assertEqual(measure(sdk, "bitmap", 2, 64, "fragmented", 7, mode)["checks"], 896)
