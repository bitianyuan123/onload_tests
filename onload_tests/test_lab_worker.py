"""CPU replay through pinned Lab Worker definitions, SDK and a test-only URMA provider."""

from contextlib import ExitStack, nullcontext
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import torch

from . import lab_staged as lab
from .lab_worker import _Attention, _Replay, _worker_source, bridge, check_worker
from .test_lab_ranges import _CPUConsumer, _local_session, _store


class WorkerTest(unittest.TestCase):
    def test_reserved_page_and_slot_limit(self):
        class Layer:
            def gather(self, view, pairs, **options):
                self.seen = view, pairs, options

        layer = _worker_source(Layer)()
        for dst in (0, 63, 577):
            with self.assertRaises(lab.ProbeError):
                layer.gather([0, 1], [(64, dst)])
        layer.gather([0, 1], [(64, 64), (65, 576)])
        self.assertEqual(layer.seen[:2], ([1], [(64, 0), (65, 512)]))

    def test_cuda_needs_both_native_libraries(self):
        for libs in ((None, "attention"), ("resolver", None)):
            args = SimpleNamespace(device="cuda", resolver_lib=libs[0], attention_lib=libs[1])
            with self.assertRaises(lab.Unsupported), bridge(args, None, None, None):
                self.fail("the CUDA path was not checked")


@unittest.skipUnless(os.getenv("HISPARSE_LAB_ROOT") and os.getenv("HISPARSE_VLLM_ROOT"), "requires Lab checkout")
class WorkerIntegration(unittest.TestCase):
    def args(self, arm, *flags):
        return lab.arguments(["--lab-root", os.environ["HISPARSE_LAB_ROOT"], "--vllm-root",
                              os.environ["HISPARSE_VLLM_ROOT"], "--worker", "--arm", arm, "--out", ".",
                              "--verify-reclaim", "--window-bytes", "2471040", "--sequence", "decode",
                              "--steps", "8", *flags])

    def test_workspace_uses_lab_validation_and_launcher_abi(self):
        args = self.args("page")
        stream = SimpleNamespace(cuda_stream=71)
        query = torch.zeros((1, 64, 512), dtype=torch.bfloat16)
        sinks = torch.zeros(64)
        launch = Mock(return_value=True)
        work = SimpleNamespace(hot=query, decode=SimpleNamespace(launch=launch), queries=query, args={"sinks": sinks})

        def cache(pages, rows, pitch):
            raw = torch.zeros(pages * pitch, dtype=torch.uint8)
            return raw.as_strided((pages, rows, 1, 584), (pitch, 584, 584, 1))

        tensors = dict(query=query, swa_kv_cache=cache(1, 256, 149760), compressed_kv_cache=cache(10, 64, 37440),
                       sparse_indices=torch.arange(128, dtype=torch.int32).view(1, 1, 128),
                       extra_sparse_indices=torch.arange(64, 576, dtype=torch.int32).view(1, 1, 512),
                       swa_topk_lens=torch.tensor([128], dtype=torch.int32), sinks=sinks, out=torch.empty_like(query),
                       extra_sparse_topk_lens=torch.tensor([512], dtype=torch.int32), kv_layout="NHD",
                       bmm1_scale=512 ** -0.5, workspace_buffer=None)
        with (lab.source_tree(args.lab_root, args.vllm_root),
              patch.object(torch.cuda, "get_device_capability", return_value=(8, 9)),
              patch.object(torch.cuda, "current_stream", return_value=stream),
              patch.object(torch.cuda, "device", return_value=nullcontext())):
            call = _Attention(work)
            for _ in range(2):
                self.assertGreater(call(**tensors)["attention_validate_ns"], 0)
            self.assertEqual(launch.call_args_list[0], launch.call_args_list[1])
            self.assertEqual(launch.call_args.args[10:13], tuple(t.data_ptr() for t in call.scratch))
            self.assertEqual(launch.call_args.args[-4:], (149760, 37440, 512 ** -0.5, 71))
            tensors["extra_sparse_indices"][0, 0, 1] = 0
            with self.assertRaisesRegex(ValueError, "invalid Worker C4 slot"):
                call(**tensors)
            self.assertEqual(launch.call_count, 2)

    def test_gather_failure_suppresses_attention_and_releases_worker(self):
        consume, evidence = _Replay.consume, []

        def observe(worker, **values):
            evidence.append(worker.evidence)
            consume(worker, **values)

        with (patch.object(_Replay, "consume", observe),
              patch("hisparse_onload.lab_ranges.DirectGather.gather", side_effect=RuntimeError("injected miss")),
              self.assertRaisesRegex(RuntimeError, "injected miss")):
            lab.run(self.args("local-direct", "--steps", "2"))
        self.assertEqual(len(evidence), 2)
        self.assertEqual(evidence[0]["hot_calls"], 0)
        self.assertTrue(evidence[0]["closed"])

    def test_wrong_physical_attention_index_fails_numeric_comparison(self):
        consume = _Replay.consume

        def swapped(worker, **values):
            if not worker.full:
                ids = values["extra_sparse_indices"].clone()
                ids[0, 0, 0] = ids[0, 0, 1]
                values["extra_sparse_indices"] = ids
            consume(worker, **values)

        with patch.object(_Replay, "consume", swapped), self.assertRaisesRegex(lab.ProbeError, "attention output"):
            lab.run(self.args("page", "--steps", "1"))

    def test_worker_controls_and_private_tail(self):
        hashes = set()
        consume = _Replay.consume

        def validate(worker, **values):
            from v4_sm89 import validate_inputs

            validate_inputs(*(values[k] for k in ("query", "swa_kv_cache", "sparse_indices", "swa_topk_lens",
                                                  "compressed_kv_cache", "extra_sparse_indices",
                                                  "extra_sparse_topk_lens", "sinks", "out")))
            consume(worker, **values)
        for arm, extra in (("hbm", ()), ("pinned", ()), ("page", ()), ("local-direct", ()),
                           ("local-direct", ("--tail", "private", "--seal-every", "1"))):
            with patch.object(_Replay, "consume", validate):
                summary, rows, _ = lab.run(self.args(arm, *extra))
            check_worker(summary, rows)
            hashes.add(summary["output_sha256"])
            if arm in lab._DS:
                self.assertEqual(summary["reclaim"]["remaining"], 0)
                self.assertEqual(summary["worker"]["mirror_calls"], 10)
                self.assertEqual(summary["worker"]["swap_calls"], 11)
                summary["worker"]["swap_calls"] -= 1
                with self.assertRaises(ValueError):
                    check_worker(summary, rows)
        self.assertEqual(len(hashes), 1)

    def test_join_newest_is_one_swap_not_two(self):
        results = []
        for enabled in ("0", "1"):
            with patch.dict(os.environ, HISPARSE_LAB_JOIN_NEWEST=enabled):
                summary, rows, _ = lab.run(self.args("local-direct", "--row-cache-bytes", "262144"))
            check_worker(summary, rows)
            self.assertEqual(summary["worker"]["swap_calls"], 8 if int(enabled) else 11)
            self.assertEqual(summary["totals"].get("read_joined_calls", 0), 3 * int(enabled))
            counts = summary["totals"]
            self.assertEqual(counts["direct_bytes"], 584 * counts["row_cache_misses"])
            results.append((summary["output_sha256"], counts["row_cache_hits"] + counts["row_cache_misses"]))
        self.assertEqual(results[0], results[1])
        rows[3]["metrics"].pop("read_joined_calls")
        with self.assertRaisesRegex(ValueError, "joint"):
            check_worker(summary, rows)

    def test_read_write_and_reclaim(self):
        hashes = set()
        with TemporaryDirectory() as tmp, ExitStack() as stack:
            if os.getenv("HISPARSE_UMDK_INCLUDE_DIR"):
                from .test_lab_direct import connected, setup_mock

                cfg = setup_mock(Path(tmp), os.environ["HISPARSE_UMDK_INCLUDE_DIR"])
                cfg.update(max_pages=96, depth=64, chain=16, cq_batch=16, owner_id="owner",
                           source="arena", max_sge=6, tp_type="ctp")

                def session(path, store, mode):
                    ns = store._lab_namespace
                    owner = type(store)(store._writer, 66 * 37440, namespace=ns, integrity_mode="standard")
                    s = stack.enter_context(connected(cfg, ns, lambda _: owner, mode))
                    s.slab = torch.frombuffer(s.slab, dtype=torch.uint8)
                    return s
            else:
                session = _local_session
            for arm in lab._DIRECT:
                opts = lab._options(self.args("local-direct"))
                with (patch.object(lab, "_options", return_value=opts), patch.object(lab, "_store", _store),
                      patch("hisparse_onload.lab_direct.open_direct", session),
                      patch("hisparse_onload.lab_ranges.C4Consumer", _CPUConsumer)):
                    summary, rows, _ = lab.run(self.args(arm))
                check_worker(summary, rows)
                self.assertEqual(rows[1]["metrics"]["direct_bytes"], 63072)
                self.assertEqual(summary["reclaim"]["remaining"], 0)
                self.assertEqual(summary["direct_after_close"]["direct_entries"], 0)
                self.assertEqual(summary["totals"].get("direct_control_calls", 0), 0 if arm == "urma-read" else 11)
                hashes.add(summary["output_sha256"])
        self.assertEqual(len(hashes), 1)
