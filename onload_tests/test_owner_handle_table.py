import unittest

from hisparse_onload.owner_handles import OwnerHandleTable


class HandleTableTests(unittest.TestCase):
    first, second = (1, "a", 16, "x"), (2, "b", 16, "y")

    def setUp(self):
        self.table = OwnerHandleTable(max_entries=1, max_scopes=2, max_request_ids=2)
        self.scope = self.table.install("id", 3, [self.first])

    def test_delta_order_version_and_budget(self):
        old = self.table.snapshot("id")
        with self.assertRaises(ValueError):
            self.table.update("id", self.scope, 2, add=[self.second])
        with self.assertRaises(BufferError):
            self.table.update("id", self.scope, 1, add=[self.second])
        with self.assertRaises(PermissionError):
            self.table.update("id", self.scope, 1, remove=[(2, "a", 16, "x")])
        with self.assertRaises(PermissionError):
            self.table.lookup("id", [("a", 16, "y")])
        self.assertEqual(self.table.lookup("id", [self.first[1:]], snapshot=old), [1])
        self.table.update("id", self.scope, 1, add=[self.second], remove=[self.first])
        with self.assertRaises(PermissionError):
            self.table.lookup("id", [self.second[1:]], snapshot=old)
        self.assertEqual(self.table.lookup("id", [self.second[1:]]), [2])

    def test_revoke_generation_and_queued_snapshot(self):
        old = self.table.snapshot("id")
        self.table.revoke("id", self.scope)
        for g in (2, 3):
            with self.assertRaises(PermissionError):
                self.table.install("id", g, [self.first])
        self.table.install("id", 4, [(4, "a", 16, "x")])
        with self.assertRaises(PermissionError):
            self.table.lookup("id", [self.first[1:]], snapshot=old)
        with self.assertRaises(PermissionError):
            self.table.revoke("id", self.scope)
        self.assertEqual(self.table.lookup("id", [self.first[1:]]), [4])
        self.table.close()
        with self.assertRaises(PermissionError):
            self.table.install("id", 5, [self.first])

    def test_rotation_and_duplicates(self):
        for bad in ([self.first]*2, [self.first, (1, "b", 16, "x")], [(True, "x", 4, "v")]):
            with self.assertRaises(ValueError):
                self.table.install("other", 1, bad)
        self.table.revoke("other", self.table.install("other", 1, []))
        with self.assertRaises(BufferError):
            self.table.install("third", 1, [])
