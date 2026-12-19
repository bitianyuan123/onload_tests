"""CPU contract and optional real vLLM-Ascend worker entrypoint with a simulated AIV copy."""

import importlib.util
import os
import runpy
import sys
import unittest
from contextlib import contextmanager
from dataclasses import replace
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import torch

from hisparse_onload import RowLayout, ShardLayout, mooncake, open_store
from hisparse_onload.ascend import AscendPageSource, admit_ascend_layers
from hisparse_onload.ascend_lmcache import publish_lmcache_group, restore_lmcache_group
from hisparse_onload.portable import PageSchema
from hisparse_onload.testing import load_test_sdk
from onload_tests.ascend_probe import exercise
from onload_tests.sparse_layouts import _IntervalKV
from onload_tests.test_mooncake import _Native, _Pool

_RESEARCH = Path(__file__).resolve().parents[1] / "research_src"
_ASCEND = Path(os.getenv("VLLM_ASCEND_SRC", _RESEARCH / "vllm-ascend")) / "vllm_ascend/hisparse"
_LMC = Path(os.getenv("LMCACHE_ASCEND_SRC", _RESEARCH / "LMCache-Ascend")) / "lmcache_ascend/integration/vllm"


def _schema(rows=4, *, dtype="u8", width=8, compression=1):
    shape = (576,) if dtype.startswith("ascend-c8") else (width,)
    return PageSchema(
        "d" * 64, 0, 1, 7, compression, (ShardLayout("KV", dtype, shape, RowLayout.linear(rows, width)),)
    )


def _store(chunk=8):
    return load_test_sdk().HiSparseStore(
        _IntervalKV(), 1 << 20, profile=True, sparse_chunk_bytes=chunk, sparse_index_max_bps=0
    )


def _cpu_submit(staging, hot, slots):
    for i, slot in enumerate(slots):
        hot.view(torch.uint8)[divmod(slot, hot.shape[1])] = staging[i]


def _ids(data):
    return torch.tensor(data, dtype=torch.int32)


def _gather(source, host, hot, ids, dst, counts=None, mask=None, state=None, attention=None, stride=0):
    window = torch.empty(source.staging_rows, source.row_bytes, dtype=torch.uint8)
    source.gather(host, hot, ids, dst, counts, mask, state, attention, stride, staging=window, submit=_cpu_submit)


class AscendPages(unittest.TestCase):
    def test_grouped_layer_admission_and_failed_second_binding_rollback(self):
        store = _store()
        layers = [AscendPageSource(store, replace(_schema(), layer=i)) for i in (0, 1)]
        data = torch.arange(32, dtype=torch.uint8).reshape(4, 8)
        for source in layers:
            source.publish("A", data, valid_rows=4)
        with patch.object(store, "resolve_snapshot", wraps=store.resolve_snapshot) as resolve:
            with admit_ascend_layers(layers, {1: "A"}, local_blocks=[2]):
                self.assertEqual([s.stats()["active_blocks"] for s in layers], [2, 2])
                self.assertEqual(resolve.call_count, 1)
        with layers[1].admit({}, local_blocks=[1]):
            with self.assertRaisesRegex(ValueError, "rebound"), admit_ascend_layers(layers, {1: "A"}):
                self.fail()
            self.assertEqual([s.stats()["active_blocks"] for s in layers], [0, 1])
        self.assertEqual([s.stats()["active_blocks"] for s in layers], [0, 0])
        with self.assertRaises(ValueError), admit_ascend_layers(layers + [AscendPageSource(_store(), _schema())], {}):
            self.fail()
        self.assertEqual(store.window_used, 0)

    def _exercise(self, store):
        source = AscendPageSource(store, _schema(), staging_rows=2, profile=True)
        rows = torch.arange(64, dtype=torch.uint8).reshape(8, 8)
        host = torch.full((16, 8), 99, dtype=torch.uint8)
        out = torch.full((2, 4, 8), 61, dtype=torch.uint8)
        for prefix, page in zip(("A", "B"), rows.chunk(2)):
            source.publish(prefix, page, valid_rows=4)
        with source.admit({1: "A", 2: "B"}, local_blocks=[3]):
            with source.admit({1: "A"}):
                with self.assertRaisesRegex(ValueError, "rebound"), source.admit({1: "B"}):
                    self.fail("conflicting active block")
                _gather(
                    source,
                    host,
                    out,
                    _ids([[7, 10, 12, -100], [7, 4, -1, -1]]),
                    _ids([[0, 6, 7, 999], [0, 2, -1, -1]]),
                    _ids([3, 2]),
                )
            expected = torch.full_like(out, 61)
            expected[0, 0], expected[1, 2], expected[1, 3], expected[0, 2] = rows[3], rows[6], host[12], rows[0]
            self.assertTrue(torch.equal(out, expected))
            _gather(source, host, out, _ids([[-99]]), _ids([[888]]), _ids([0]))
            self.assertEqual(source.stats()["store_rows"], 3)
            self.assertEqual(source.stats()["staging_batches"], 2)
            self.assertEqual(source.stats()["local_rows"], 1)
            self.assertEqual(source.stats()["staging_bytes"], 16)
            self.assertEqual(source.transfer.stats()["read_selected_bytes"], 24)
        self.assertEqual(source.stats()["active_blocks"], 0)
        self.assertEqual(store.window_used, 0)

    def test_c8_page_and_interval_match(self):
        page, sparse = _store(656), _store(656)
        full = exercise(page, page, read_policy="page")
        selected = exercise(sparse, sparse, read_policy="sparse")
        self.assertEqual(full["output_sha256"], selected["output_sha256"])
        self.assertEqual(full["materialized_bytes"], 2 * 128 * 656)
        self.assertEqual(selected["materialized_bytes"], 3 * 656)

    def test_datasystem_duplicate_and_local_tail(self):
        self._exercise(_store())

    def test_mooncake_partial_reads(self):
        native = _Native()
        module = SimpleNamespace(
            MooncakeDistributedStore=lambda: native, BufferPool=_Pool, ReplicateConfig=SimpleNamespace
        )
        with (
            patch.dict(sys.modules, mooncake=SimpleNamespace(store=module)),
            patch.object(mooncake, "_protocol", return_value=load_test_sdk()),
            patch.dict(os.environ, HISPARSE_SPARSE_CHUNK_BYTES="8", HISPARSE_CHUNK_INDEX_MAX_BPS="0"),
        ):
            store = open_store(
                {
                    "backend": "mooncake",
                    "mooncake": {},
                    "namespace": "ascend-probe",
                    "profile": True,
                    "window_bytes": 65536,
                    "mooncake_options": {"ranges": "required"},
                }
            )
            try:
                self._exercise(store)
                self.assertEqual(store.profile_snapshot()["mooncake_range_bytes"], 24)
            finally:
                store.close()

    def test_partial_publish_conflict_and_rollback(self):
        store = _store()
        source = AscendPageSource(store, _schema())
        page = torch.zeros(4, 8, dtype=torch.uint8)
        with self.assertRaises(ValueError):
            source.publish("prefix", page, valid_rows=3)
        key = source.publish("prefix", page, valid_rows=4)
        with self.assertRaisesRegex(ValueError, "different KV"):
            source.publish("prefix", page + 1, valid_rows=4)
        with self.assertRaises(load_test_sdk().PrefixUnavailableError), source.admit({1: "prefix", 2: "unknown"}):
            self.fail("partial admission")
        self.assertEqual(source.stats()["active_blocks"], 0)
        with store.retain(key) as refs, store.acquire_read(refs["KV"]) as lease:
            self.assertEqual(bytes(lease.view), bytes(32))

    def test_unbound_conflicting_and_corrupt_reads_fail_closed(self):
        for failure in ("unbound", "conflict", "corrupt", "count"):
            with self.subTest(failure=failure):
                store = _store()
                source = AscendPageSource(store, _schema())
                host = torch.zeros(12, 8, dtype=torch.uint8)
                hot = torch.full((2, 4, 8), 77, dtype=torch.uint8)
                key = source.publish("p", host[4:8], valid_rows=4)
                with source.admit({1: "p"}):
                    if failure == "corrupt":
                        ref = store.resolve([key])[0]["KV"]
                        store._reader.objects[ref.key] = bytes([3]) * ref.size
                    a = 8 if failure == "unbound" else 4
                    b = 0 if failure == "conflict" else 1
                    with self.assertRaises((ValueError, RuntimeError)):
                        _gather(
                            source, host, hot, _ids([[a, 5]]), _ids([[0, b]]), _ids([3 if failure == "count" else 2])
                        )
                    with self.assertRaisesRegex(RuntimeError, "reset"):
                        _gather(source, host, hot, _ids([[4]]), _ids([[0]]), _ids([1]))
                    self.assertTrue((hot == 77).all())
                    self.assertEqual(store.window_used, 0)

    @unittest.skipUnless((_LMC / "logical_block_size.py").exists(), "LMCache-Ascend source checkout required")
    def test_lmcache_materialized_layer_and_legacy_logical_geometry(self):
        legacy = runpy.run_path(str(_LMC / "logical_block_size.py"))["tokens_per_block_id"]
        spec = type("AscendMLAAttentionSpec", (), {"block_size": 4, "compress_ratio": 4})()
        store = _store()
        source = AscendPageSource(store, _schema(compression=4))
        group = torch.arange(128, dtype=torch.uint8).reshape(2, 8, 8)
        obj = Mock()
        obj.get_tensor.return_value = group
        publish = partial(
            publish_lmcache_group,
            source,
            obj,
            group_index=0,
            spec=spec,
            layer_ids=[2, 7],
            prefixes=["A", "B"],
            get_tokens_per_block=lambda spec, _: legacy(spec),
        )
        keys = publish()
        for key, page in zip(keys, group[1].chunk(2)):
            with store.retain(key) as held, store.acquire_read(held["KV"]) as lease:
                self.assertEqual(bytes(lease.view), page.numpy().tobytes())
        output = torch.zeros_like(group)
        obj.get_tensor.return_value = output
        restore_lmcache_group(source, obj, **publish.keywords)
        self.assertTrue(torch.equal(output[1], group[1]))
        self.assertFalse(output[0].any())
        spec.block_size = 16
        with self.assertRaisesRegex(ValueError, "logical block"):
            publish()
        obj.get_tensor.return_value = None
        with self.assertRaisesRegex(ValueError, "complete"):
            publish(get_tokens_per_block=lambda spec, _: spec.block_size)
        self.assertEqual(obj.ref_count_up.call_count, 3)
        self.assertEqual(obj.ref_count_down.call_count, 3)


def _module(stem):
    name = "vllm_ascend.hisparse." + stem
    spec = importlib.util.spec_from_file_location(name, _ASCEND / (stem + ".py"))
    result = importlib.util.module_from_spec(spec)
    sys.modules[name] = result
    spec.loader.exec_module(result)
    return result


class _Aiv:
    def __getitem__(self, grid):
        def scatter(host, hot, source, target, counts, *_args, **_kw):
            for i in range(int(counts[0])):
                hot[divmod(int(target[0, i]), hot.shape[1])] = host[int(source[0, i])]

        return scatter


@contextmanager
def _ascend_worker(host, hot, block_size):
    registration = Mock(device=host.device, address_of=lambda tensor: tensor)

    def allocate(shape, dtype):
        result = torch.empty(shape, dtype=dtype)
        result._hisparse_registration = registration
        return result

    npu = Mock()
    npu.is_current_stream_capturing.return_value = False
    modules = {
        "vllm.triton_utils": SimpleNamespace(
            triton=SimpleNamespace(next_power_of_2=lambda n: 1 << (n - 1).bit_length())
        ),
        "vllm_ascend.device.device_config": Mock(),
        "vllm_ascend.hisparse.host_pool": Mock(allocate_mapped_host=allocate),
        "vllm_ascend.hisparse.backend": Mock(),
        "vllm_ascend.ops.triton.hisparse": Mock(gather_rows_kernel=_Aiv()),
        "vllm.distributed.kv_transfer.kv_connector.v1.hisparse": SimpleNamespace(
            worker=SimpleNamespace(HiSparseConnectorWorker=object)
        ),
    }
    with patch.dict(sys.modules, modules), patch.object(torch, "npu", npu, create=True):
        cache = _module("cache_ops")
        cache._check_packed_cache = lambda tensor: None
        _module("external_pages")
        worker = _module("worker").AscendHiSparseConnectorWorker()
        worker.shared_host_region = None
        worker.is_host_writer = True
        worker._in_step = False
        worker._post_forward_transfers = []
        worker._draft_mirror_pending = False
        worker.dma_stream = Mock()
        worker.vllm_config = SimpleNamespace(model_config=SimpleNamespace(enforce_eager=True))
        worker.cache_layer_names = ("layer.7",)
        worker.host_num_blocks = len(host) // block_size
        runtime = SimpleNamespace(
            host_cache=host,
            hot=SimpleNamespace(cache=hot),
            cache_ops=cache.HiSparseNPUOps(registration),
            reset_hot_state=Mock(),
        )
        worker.cache_handles = [SimpleNamespace(runtime=runtime, draft_layer=False)]
        yield worker, runtime, registration, npu


@unittest.skipUnless((_ASCEND / "external_pages.py").exists(), "R7 vLLM-Ascend source checkout required")
class AscendWorkerEntry(unittest.TestCase):
    def test_real_worker_compact_and_masked_c8_hma(self):
        source = AscendPageSource(_store(), _schema(128, dtype="ascend-c8-int8-le-v1", width=656), staging_rows=2)
        rows = torch.arange(128 * 656, dtype=torch.int32).to(torch.int8).reshape(128, 656)
        host = torch.zeros(256, 656, dtype=torch.int8)
        host[128:].copy_(rows)
        backing = torch.full((262, 656), 37, dtype=torch.int8)
        hot = torch.as_strided(backing, (2, 128, 656), (132 * 656, 656, 1), storage_offset=656)
        with _ascend_worker(host, hot, 128) as (worker, runtime, registration, npu):
            ops = runtime.cache_ops
            publish = partial(
                worker.publish_external_page, "layer.7", source, 1, "p", valid_rows=128, expected_schema=source.schema
            )
            worker._in_step = True
            with self.assertRaisesRegex(RuntimeError, "deferred"):
                publish()
            worker._in_step = False
            publish()
            worker.dma_stream.synchronize.assert_called_once()
            host.zero_()
            with worker.bind_external_pages("layer.7", source, expected_schema=source.schema), source.admit({1: "p"}):
                ops.hisparse_gather_compact(
                    host, hot, _ids([[128, 253, 255, -1]]), _ids([[0, 127, 255, -1]]), _ids([3])
                )
                attention = _ids([[0, 0], [0, 0]])
                ops.hisparse_gather_plan(
                    host,
                    hot,
                    _ids([[129, -1], [999, 999]]),
                    _ids([[128, 127], [555, 555]]),
                    _ids([[1, 0], [1, 1]]),
                    _ids([0, -1]),
                    attention,
                    132,
                )
                self.assertEqual(attention.tolist(), [[132, 127], [-1, -1]])
                expected = torch.full_like(backing, 37)
                expected[[1, 128, 260, 133]] = rows[[0, 125, 127, 1]]
                self.assertTrue(torch.equal(backing, expected))
                self.assertEqual(source.stats()["staging_batches"], 3)
                self.assertEqual(npu.current_stream.return_value.synchronize.call_count, 3)
                self.assertEqual(source.stats()["staging_bytes"], 1312)
            self.assertIsNone(ops.page_source)
            self.assertEqual(runtime.reset_hot_state.call_count, 2)
            registration.close.assert_called_once()

    def test_eager_guard_and_uncertain_completion(self):
        host = torch.zeros(12, 8, dtype=torch.uint8)
        hot = torch.zeros(2, 4, 8, dtype=torch.uint8)
        source = AscendPageSource(_store(), _schema(), staging_rows=2)
        with _ascend_worker(host, hot, 4) as (worker, runtime, registration, npu):
            bind = partial(worker.bind_external_pages, "layer.7", source)
            with self.assertRaisesRegex(ValueError, "incompatible"), bind(expected_schema=_schema(compression=2)):
                self.fail("incorrect compression accepted")
            npu.is_current_stream_capturing.return_value = True
            with self.assertRaisesRegex(RuntimeError, "eager"), bind(expected_schema=source.schema):
                self.fail("graph binding accepted")
            npu.is_current_stream_capturing.return_value = False
            npu.current_stream.return_value.synchronize.side_effect = RuntimeError("drain")
            with (
                self.assertRaisesRegex(RuntimeError, "drain"),
                bind(expected_schema=source.schema),
                source.admit({}, local_blocks=[1]),
            ):
                runtime.cache_ops.hisparse_gather_compact(host, hot, _ids([[4]]), _ids([[0]]), _ids([1]))
            registration.close.assert_not_called()
            self.assertIsNotNone(runtime.cache_ops.page_source.pending)
            self.assertTrue(source.stats()["failed"])
