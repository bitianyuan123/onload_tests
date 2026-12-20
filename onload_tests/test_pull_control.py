import json
from unittest import TestCase
from unittest.mock import Mock, patch

from hisparse_onload.ops import DrainError
from hisparse_onload.pull_control import ReadControl, OwnerReadControl
from .test_read_segments import _Store


def wire(msg):
    return json.loads(json.dumps(msg, allow_nan=False))


class PullControlTests(TestCase):
    def setUp(self):
        self.enterContext(patch("hisparse_onload.pull_control._quarantined", []))
        self.pool = p = _Store(3)
        self.addCleanup(p.close)
        self.options = dict(session="peer-42", generation=7)
        self.allowed = {}
        for i, r in enumerate(p.refs):
            p.kv.map_page(r, offset=i * 90)
            self.allowed[(r.key, r.size, r.digest)] = p.scope, r, p.handles[i]
        self.authorize = Mock(side_effect=lambda rows: [self.allowed[r] for r in rows])
        self.b = OwnerReadControl(p.owner, self.authorize, **self.options)
        self.exchange = Mock(side_effect=lambda req: wire(self.b(wire(req))))
        self.a = ReadControl(self.exchange, **self.options)

    def test_json_peer_reuses_owner_segment_and_imports(self):
        p = self.pool
        r0, r1, r2 = p.refs
        first = self.a.prepare([r0, r1])
        p.peer.install(first, [r0, r1])
        extra = self.a.prepare([r2])
        self.assertEqual(extra["segments"], [])
        p.peer.install(extra, [r2])
        self.assertEqual(p.register.call_count, 1)
        self.assertEqual(p.importer.call_count, 1)
        self.assertEqual(self.exchange.call_count, 2)
        for _ in range(128):
            with p.peer.window(p.refs) as view:
                self.assertEqual(view.spans([(r2, 3, 1, 10)]), [(0, 183, 1, 10)])
        self.assertEqual(self.exchange.call_count, 2)
        self.assertEqual(self.exchange.call_args_list[0].args[0]["data"],
                         [[ref.key, ref.size, ref.digest] for ref in (r0, r1)])
        with self.assertRaises(BufferError):
            self.a.close()
        tickets = p.peer.retire([r0])
        self.a.retire(tickets)
        with self.assertRaises(PermissionError):
            self.a.retire(tickets)
        self.a.retire(p.peer.retire([r1, r2]))
        p.peer.close()
        self.a.close()
        self.assertTrue(self.a.closed and self.b.closed)
        self.assertEqual(self.exchange.call_count, 5)
        self.assertEqual(p.store.window_used, 0)
        with self.assertRaises(PermissionError):
            self.a.prepare([r0])

    def test_bounded_live_set_fits_one_final_retirement(self):
        self.a = ReadControl(self.exchange, max_items=2, **self.options)
        tickets = [self.a.prepare([ref])["bindings"][0][0] for ref in self.pool.refs[:2]]
        with self.assertRaises(BufferError):
            self.a.prepare(self.pool.refs[2:])
        self.assertEqual(self.exchange.call_count, 2)
        self.a.retire(tickets)
        self.a.close()
        self.assertEqual(self.pool.store.window_used, 0)

    def test_wrong_session_generation_sequence_and_forged_authority(self):
        for field, value in (("session", "other"), ("generation", 6), ("seq", 2), ("seq", True),
                             ("version", True), ("direction", "reply"), ("scope", "forged"),
                             ("data", [["x", 1, "y", 11]])):
            with self.subTest(field=field):
                peer = OwnerReadControl(self.pool.owner, self.authorize, **self.options)
                request = self.a._envelope("prepare", [list(next(iter(self.allowed)))], "request")
                request[field] = value
                with self.assertRaises((PermissionError, ValueError)):
                    peer(request)
                self.assertTrue(peer.failed)
        self.authorize.assert_not_called()
        self.assertEqual(self.pool.owner.stats()["objects"], 0)

    def test_misdirected_owner_authorization_is_rejected(self):
        self.authorize.side_effect = lambda ids: [list(self.allowed.values())[1]]
        with self.assertRaises(DrainError):
            self.a.prepare(self.pool.refs[:1])
        self.assertEqual(self.pool.owner.stats()["objects"], 0)
        self.assertTrue(self.a.failed and self.b.failed)

    def test_duplicate_request_does_not_release_or_repeat(self):
        self.a.prepare(self.pool.refs)
        with self.assertRaises(PermissionError):
            self.b(self.exchange.call_args.args[0])
        self.assertEqual(self.authorize.call_count, 1)
        self.assertEqual(self.pool.owner.stats()["objects"], 3)
        with self.assertRaises(DrainError):
            self.b(self.a._envelope("close", [], "request"))
        self.assertEqual(self.pool.owner.stats()["objects"], 3)

    def test_lost_prepare_reply_does_not_retry_or_guess_retirement(self):
        def lost(req):
            self.b(wire(req))
            raise TimeoutError("lost reply")

        self.exchange.side_effect = lost
        with self.assertRaises(DrainError):
            self.a.prepare(self.pool.refs)
        for op in (lambda: self.a.prepare(self.pool.refs), lambda: self.a.retire([1]), self.a.close):
            with self.assertRaises(DrainError):
                op()
        self.assertEqual(self.exchange.call_count, 1)
        self.assertEqual(self.pool.owner.stats()["objects"], 3)
        self.assertTrue(self.pool.store.window_used)

    def test_lost_retirement_ack_never_retries(self):
        manifest = self.a.prepare(self.pool.refs)
        tickets = [row[0] for row in manifest["bindings"]]

        def corrupt(req):
            reply = wire(self.b(req))
            reply["data"] = list(reversed(reply["data"]))
            return reply

        self.exchange.side_effect = corrupt
        with self.assertRaises(DrainError):
            self.a.retire(tickets)
        with self.assertRaises(DrainError):
            self.a.close()
        self.assertEqual(self.exchange.call_count, 2)
        self.assertEqual(self.pool.owner.stats()["objects"], 0)
        self.assertEqual(self.pool.owner.stats()["segments"], 1)

    def test_stale_generation_in_second_manifest(self):
        first = self.a.prepare(self.pool.refs[:1])

        def repeat(req):
            reply = wire(self.b(req))
            reply["data"]["bindings"][0][0] = first["bindings"][0][0]
            return reply

        self.exchange.side_effect = repeat
        with self.assertRaises(DrainError):
            self.a.prepare(self.pool.refs[1:])
        self.assertEqual(self.pool.owner.stats()["objects"], 3)

    def test_wrong_reply_session_blocks_install(self):
        def wrong(req):
            reply = wire(self.b(req))
            reply["session"] = "unrelated"
            return reply

        self.exchange.side_effect = wrong
        with self.assertRaises(DrainError):
            self.a.prepare(self.pool.refs)
        self.assertTrue(self.a.failed)
        self.pool.importer.assert_not_called()
