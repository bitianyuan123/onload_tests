# vLLM 上游快照的 HiSparse 外部页移植

2026-12-19 将原 fork 的 `b940971320..baa782ca6c` 合并成独立分支 `codex/hisparse-r8-vllm-9d96fcd` 上的单个提交 `61f82a792bb21af7b25db19c86c6a5368440c650`。父提交为官方 [9d96fcd576](https://github.com/vllm-project/vllm/tree/9d96fcd5760a4a0074caddcc058838662ade2de9)。原 fork 不变。该分支保留精确缺行的 HiSparseConnector 路径，整页外置插件则见[框架接入说明](r8-framework-upstream.md)。

## 合并与接口变更

原补丁直接套用在设计文档、Connector 测试、worker 和 runtime 四处失败。三方合并保留了上游文档及行镜像代码的新增内容，测试保留上游线程依赖和旧版的外部页用例。另有一处只有运行测试才发现的接口变化。

| 位置 | 处理及验证 |
|---|---|
| `runtime.py` | 沿用上游按 microbatch 独立的 swap 步号、就绪标志和事件。外部计划按 microbatch 和共享行区间分开缓存，组长只清理本批计划。预取和按层载入都按 `forward.request_offset` 切分请求状态表。 |
| `test_hisparse_external_source.py` | 在原有请求重排用例中增加非零请求偏移、不同 microbatch 的计划和就绪事件隔离。验证稳定请求槽 31 和 7，排除偏移前的槽 99。 |
| `block_pool.py` | 上游已移除 `BlockPool.free_blocks(evict_first)` 的第二个参数。原补丁文本合并成功后仍在运行时报 TypeError。适配新签名后保留跨物理池同编号隔离、引用归零及未发布块的回收条件。 |

两处兼容逻辑仅供现场较旧的 PyTorch 使用。`tests/conftest.py` 在缺少 `clear_compile_context_weakrefs` 时跳过对应测试清理，`vllm/distributed/parallel_state.py` 仅在存在 `torch.accelerator.empty_host_cache` 时调用。**向社区投稿前须独立拆出两处改动**，按上游支持的 PyTorch 版本单独验证，避免扩展 HiSparse 功能补丁的范围。本次 CPU 测试关闭全局 conftest，未覆盖该清理逻辑。

## CPU 回归

在移植后的 vLLM 目录运行，`ONLOAD_ROOT` 指向共享库仓库。使用 Python 3.13、CPU torch、上游测试所需 Python 依赖和 pytest。未安装可识别设备的 vLLM wheel，因此仅在这个测试进程显式选择 CPU 并禁用 pinned staging。跳过全局 conftest 和插件自动加载，KV 使用进程内替身。

```bash
export PYTHONPATH="$PWD:$ONLOAD_ROOT:${PYTHONPATH:-}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 HISPARSE_TEST_DEVICE=cpu
unset HISPARSE_DS_CONFIG VLLM_TARGET_DEVICE
nice -n 15 python3 -B -c 'import pytest, sys
from vllm.platforms import current_platform
from vllm.utils import torch_utils
current_platform.device_type = "cpu"
torch_utils.PIN_MEMORY = False
sys.exit(pytest.main(sys.argv[1:]))' \
  -q -rx --noconftest -c /dev/null -p no:cacheprovider \
  tests/v1/kv_connector/unit/test_hisparse_connector.py \
  tests/v1/kv_connector/unit/test_hisparse_external_source.py \
  tests/v1/core/test_prefix_caching.py -k hisparse
```

结果为 **131 passed、2 xfailed、225 deselected、11 个子测试通过**。两项预期失败是上游 `test_draft_layer_rows_mirrored_after_drafter` 的 FULL 和 NONE 参数，原测试已标记 strict xfail。禁用全局 pytest 配置后有两条未注册 mark 警告。另用父提交初始化独立临时 Git 索引，执行差异正向检查和套用，复核生成的树与目标提交完全相同。反向检查也通过。

此次没有编译 CUDA 扩展、启动模型或验证真实 DBO、图捕获、投机解码、多卡以及 RH2D。运行时继续遵循原有的单 rank、eager、MLA、禁用投机限制。上述 CPU 路由回归不扩大这些支持范围。
