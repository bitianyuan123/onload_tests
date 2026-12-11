import unittest

from phase1_mock.demo import example_page, run_demo
from phase1_mock.framework import CacheFormat, DecodeStep, PADDING, PageData, Request, SHARDS, store_shard
from phase1_mock.pool import Pool


class FlowTests(unittest.TestCase):
    def setUp(self):
        self.layout = CacheFormat("team-a", "model-v1")
        self.tokens = (0x10, 0x12, 0x20, 0x22, 0x30, 0x32)
        local_key_prefix = self.layout.page_keys(self.tokens)[0] + "."
        self.pool = Pool(window_bytes=4, placement=lambda key: (
            "local" if key.startswith(local_key_prefix) else "remote"
        ))

    def request(self, name, tokens=None, layout=None):
        req = Request(self.pool, name, self.tokens if tokens is None else tokens,
                      self.layout if layout is None else layout)
        self.addCleanup(req.close)
        return req

    def test_two_requests_write_reuse_and_onload(self):
        report = run_demo()
        self.assertEqual(report["prefill_pages_written"], 3)
        self.assertEqual(report["second_request_reused_tokens"], 4)
        self.assertEqual(report["second_request_prefill_pages_written"], 1)
        self.assertEqual(report["attention_indices"], [7, 2, 7, -1])
        self.assertEqual(report["selected_kv_bytes"], ["22 23", "10 11", "22 23", None])
        self.assertEqual(report["decode_gathered_row_bytes"], 4)
        self.assertEqual(report["decode_remote_page_bytes"], 4)
        self.assertEqual(report["peak_window_bytes"], 4)
        self.assertEqual(report["final_window_bytes"], 0)

    def test_failed_prefill_shard_can_retry_without_exposing_partial_page(self):
        first = self.request("writer", self.tokens[:2])
        second = self.request("reader", self.tokens[:2])
        # The KV shard fits, but the second write cannot reserve this window.
        with self.assertRaises(BufferError):
            first.prefill_remaining(lambda *_: PageData(b"abcd", b"xxxxx"))
        self.assertEqual(second.match_prefix(), 0)
        self.assertEqual(self.pool.window_used, 0)
        first.prefill_remaining(lambda *_: PageData(b"abcd", b"x"))
        self.assertEqual(second.match_prefix(), 2)
        self.assertEqual(second.pages[0].indexer, b"x")

    def test_partial_page_hidden_and_later_hit_does_not_extend_prefix(self):
        first = self.request("first", self.tokens[:2])
        first.prefill_remaining(example_page)
        probe = self.request("probe")
        refs = {"kv": store_shard(self.pool, "middle.kv", b"abcd")}
        with self.assertRaises(ValueError):
            self.pool.publish_manifest(probe.page_keys[1], refs, SHARDS)
        # A complete manifest physically exists *after* the hole.
        later = {"kv": store_shard(self.pool, "last.kv", b"efgh"),
                 "indexer": store_shard(self.pool, "last.aux", b"x")}
        self.pool.publish_manifest(probe.page_keys[2], later, SHARDS)
        self.assertEqual(probe.match_prefix(), 2)
        self.assertEqual([page.indexer for page in probe.pages], [bytes(self.tokens[:2])])
        refs["indexer"] = store_shard(self.pool, "middle.aux", b"y")
        self.pool.publish_manifest(probe.page_keys[1], refs, SHARDS)
        self.assertEqual(probe.match_prefix(), 6)
        self.assertEqual([page.indexer for page in probe.pages[1:]], [b"y", b"x"])

    def test_identity_binds_parent_tenant_model_and_mask(self):
        self.request("first").prefill_remaining(example_page)
        for layout in (CacheFormat("team-b", "model-v1"), CacheFormat("team-a", "model-v2"),
                       CacheFormat("team-a", "model-v1", mask="custom")):
            with self.subTest(layout=layout):
                self.assertEqual(self.request("other", layout=layout).match_prefix(), 0)
        changed = self.request("changed", (0x14, *self.tokens[1:]))
        self.assertNotEqual(changed.page_keys[1], self.layout.page_keys(self.tokens)[1])
        self.assertEqual(changed.match_prefix(), 0)
        tail = self.request("partial", self.tokens[:3])
        self.assertEqual(tail.match_prefix(), 2)

    def test_attention_waits_for_both_waves_and_preserves_padding(self):
        self.request("first").prefill_remaining(example_page)
        req = self.request("second", self.tokens[:4])
        self.assertEqual(req.match_prefix(), 4)
        step = DecodeStep(req, [3, 0, 3, PADDING], {3: 7, 0: 2}, 8)
        history = []

        def observe(stage, page):
            with self.assertRaises(RuntimeError):
                step.attention_indices()
            history.append((stage, page, self.pool.window_used))
            if page == 1 and stage == "source_ready":
                self.assertEqual(step.hot[4:6], b"\x10\x11")
                self.assertEqual(step.hot[14:16], b"\xcc\xcc")

        step.run(observe)
        self.assertEqual(history, [("source_ready", 0, 4), ("wave_done", 0, 0),
                                   ("source_ready", 1, 4), ("wave_done", 1, 0)])
        expected = bytearray([0xCC] * 16)
        expected[4:6], expected[14:16] = b"\x10\x11", b"\x22\x23"
        self.assertEqual(step.hot, expected)
        self.assertEqual(step.attention_rows(), (b"\x22\x23", b"\x10\x11", b"\x22\x23", None))

    def test_cancel_late_wave_is_unreadable_and_a_new_step_can_retry(self):
        req = self.request("request")
        req.prefill_remaining(example_page)
        step = DecodeStep(req, [3, 0], {3: 7, 0: 2}, 8)

        def cancel(stage, page):
            if page == 1 and stage == "source_ready":
                raise RuntimeError("cancel during remote wave")

        with self.assertRaisesRegex(RuntimeError, "cancel during remote wave"):
            step.run(cancel)
        self.assertEqual(self.pool.window_used, 0)
        self.assertEqual(step.state, "failed")
        with self.assertRaises(RuntimeError):
            step.attention_rows()
        retry = DecodeStep(req, [3, 0], {3: 7, 0: 2}, 8)
        retry.run()
        self.assertEqual(retry.attention_rows(), (b"\x22\x23", b"\x10\x11"))
