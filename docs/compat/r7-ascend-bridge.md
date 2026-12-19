# R7 · vLLM-Ascend 按层外部页与 LMCache 交换

## 当前能运行到哪一步

此次在 `bitianyuan123/vllm-ascend` 的 `codex/rh2d-multirail` 分支（基线 `b8a915851ee4`）增加了两个显式 worker 入口。框架完成 Host 镜像后可按层发布完整页，原生 resolver 给出缺行后可在本次 attention 前按需从 DataSystem 或 Mooncake 补齐。未绑定时继续走原生 AIV 内核。共享库新增 [AscendPageSource](../../hisparse_onload/ascend.py) 和 [LMCache 交换函数](../../hisparse_onload/ascend_lmcache.py)，不要求框架导入 DataSystem 或 Mooncake。

**有界的是每层新增加的映射窗口和 SDK 取数窗口。** 此版本的 vLLM Core 仍按完整 Host pool 生成物理行号，并向原池写镜像和 CoW。现有框架内存占用还不能据此下调。接口需由持有调度页身份的集成方显式调用，普通 `vllm serve` 不会自动生成外部前缀、发布或回收。CPU 回放和真实 Mooncake TCP 验证已完成，NPU 硬件和真实模型尚待验收。

| 组件 | 实现与边界 |
|---|---|
| vLLM-Ascend worker | `vllm_ascend/hisparse/worker.py` 的 `publish_external_page`、`bind_external_pages` 只接受 eager、目标层、私有 Host 池、同步恢复。拒绝草稿层、共享 MemFabric 池和图捕获 |
| 驻留判定 | 原生 `hisparse_resolve_residency` 仍负责命中、LRU、union 和目标槽选择。桥接读取 `cache_ops.py::HiSparseNPUOps._gather` 的 compact counts 或 prefill mask，不会再次选择 top-k |
| 本机与远端取数 | `AscendPageSource.admit` 绑定 Host 块号到完整前缀，另显式列出可读本机块。未知行失败。存储侧使用 `PageTransfer.gather_batch`，支持已校验的区间读及整页回退。只接受 staged |
| NPU 搬移 | `vllm_ascend/hisparse/external_pages.py` 复用 `allocate_mapped_host`、`MappedHostTensor` 和原生 `hisparse_gather_compact`，每批在当前流确认 AIV 已读完窗口。本次没有 NPU UDMA 直写、跨设备指针共享或零拷贝保证 |
| LMCache | 仅在持有读锁或写预留的、已物化的单平面 CPU kernel group 上交换完整页。没有改 LMCache MP 服务、设备 IPC 或注册新的 L2Adapter |

## 一次执行与所有权

```mermaid
sequenceDiagram
    participant S as 调度与集成方
    participant W as Ascend worker
    participant P as 每层 PageSource
    participant K as DS 或 Mooncake
    participant N as 原生 resolver 与 AIV
    S->>W: 完整累计前缀、层、有效行、被持有的 Host 块
    W->>W: 检查无待提交镜像，等待 DMA stream
    W->>P: publish(完整 CPU 行)
    P->>K: prefix_candidate → write → publish
    S->>P: admit(Host 块到前缀、本机尾页块)
    P->>K: resolve_snapshot 一次，逐页 retain
    loop 该批次的每一步和每一层
        N->>W: 本层 counts 或 mask、Host 行和 hot 槽
        W->>P: 批量导出计划
        P->>P: 忽略 padding、去重、冲突和越界检查
        loop 每个有界窗口
            P->>K: 仅外部缺行，按对象分组取数
            P->>P: 合并显式本机行到已注册窗口
            P->>N: 原生 compact gather
            N-->>P: 当前流已排空，允许复用
        end
        W-->>N: 所有批次成功后才可继续 attention
    end
    S->>P: 退出 admit，释放 LogicalRef
    S->>W: 静止后解绑、释放注册并重置热槽
```

- `page_rows` 计物理存储行。resolver 的 `src` 已是 Host 物理行号，按 `divmod(src, page_rows)` 查块与页内偏移。禁止再次按压缩率除。目标槽由原生算子按 hot block 和真实 stride 寻址。需要回填 attention 物理索引时按独立的 attention stride 换算。
- 布局使用 [PageSchema v1](portable-page-schema.md)。当前每层只接一个打包角色，支持明确标注的 C8 INT8、C8 E4M3FN、BF16、FP16 与测试用 `u8`。不同角色、层、模型、TP、压缩率或编码不匹配时拒绝绑定。模型端的 `expected_schema` 应从真实运行配置独立生成。Indexer、独立 scale、跨层组、C4 重映射及多平面暂不交由本桥管理。
- `admit` 在所有页留存成功后一起安装。并发请求可持有同一块、同一前缀的独立逻辑引用。冲突映射、缺失前缀、同槽不同源和校验失败均报错。已执行的部分窗口可能写入目标，异常必须中止本次 forward，禁止继续 attention。失败的 source 停用，调用方应排空、重置热槽并重新构造。排空失败会保留窗口、描述符和目标引用，禁止继续使用或注销，隔离该 worker。
- 一层一个 source，一次在途 gather。绑定与解绑必须在该组没有在途 forward 时执行。调度方需在整个准入期固定块的归属，退出后按原生失效协议回收。复用相同物理 ID 前先使旧热槽失效。不要在同一 admission 内原地改变前缀或把私有尾页变成公共页。

## 集成调用

以下片段在已经初始化的 `AscendHiSparseConnectorWorker` 所在进程执行。模型层名和 Host 块号来自本次调度。示例将块 1 和 2 作为公共历史，块 3 为镜像已就绪的私有尾页。仅在调度确认整页可发布、CoW 和 DMA 已全部提交、对应块仍被独占持有时执行发布。不要对每个 decode 步重新发布历史。

```python
from hisparse_onload import ReadPolicy, open_store
from hisparse_onload.ascend import AscendPageSource
from hisparse_onload.portable import PageSchema

store = open_store(config, require_prefix_candidate=True)
storage = PageSchema.from_dict(producer_record)
expected = PageSchema.from_dict(runtime_record)
source = AscendPageSource(store, storage, staging_rows=128, read_policy=ReadPolicy("auto"), profile=True)
for block, prefix in completed_pages.items():
    worker.publish_external_page(layer_name, source, block, prefix,
                                 valid_rows=storage.shards[0].layout.page_rows,
                                 expected_schema=expected)

with worker.bind_external_pages(layer_name, source, expected_schema=expected):
    with source.admit({1: prefix_a, 2: prefix_b}, local_blocks=[3]):
        run_admitted_steps()
print(source.stats(), source.transfer.stats())
```

`run_admitted_steps` 表示调用方原有的推理循环。多个层可用 `ExitStack` 绑定，在所有必需层成功后放行。页发布使用候选竞选。相同前缀已存在但内容不同会明确失败。服务进程负责管理 store 的关闭、逻辑引用和命名空间回收，不能在其他请求持有时清理共享对象。

### LMCache-Ascend 的接入位置

本次对照 LMCache `877684453725` 的 `lmcache/v1/platform/devices/npu/cache_context.py::_TempNpuBuffer._get_shape_for_kernel_group` 和 `lmcache/v1/memory_management.py::TensorMemoryObj.get_tensor`。前者区分 `[layers, slots, hidden]` 与多平面格式，后者以对象内的 group 偏移返回 tensor。只有调用方确认二者对应同一已物化分组、全局层映射及编码时才可使用。LMCache-Ascend `c5eb685edf9e` 的 `integration/vllm/logical_block_size.py` 可能已把旧 spec 的物理槽换算为逻辑 token。交换函数比较装配后的 `get_tokens_per_block(spec, 1)` 与 `schema.page_tokens`，避免再次乘压缩率。

```python
from hisparse_onload.ascend_lmcache import publish_lmcache_group, restore_lmcache_group

geometry = dict(group_index=0, layer_ids=[2, 7], prefixes=[prefix_a, prefix_b], spec=spec)
keys = publish_lmcache_group(source, locked_memory_obj, **geometry)
restore_lmcache_group(source, reserved_memory_obj, **geometry)
```

导入前由 LMCache 持有读锁，返回后再 `finish_read`。导出到 LMCache 只能写本调用方的 `reserve_write` 结果，所有层、所有组都成功后才 `finish_write`，任一失败应 `abort_write`。函数内部的 `ref_count_up/down` 仅保护本地对象生命周期。多页导入按页生效，后续页失败时已发布的独立完整页可复用。未物化的 proxy、DCP、滑窗中缺失历史、跨层异构编码以及多平面拼接都不能直接使用。服务端尚未自动传递这些参数，详见[栈能力对照](hisparse-ascend-survey.md)。

## 复现与实测

在仓库根目录运行。设置 `VLLM_ASCEND_SRC` 指向本次分支、`LMCACHE_ASCEND_SRC` 指向 LMCache-Ascend 主干检出。默认分别查找 `research_src/vllm-ascend` 和 `research_src/LMCache-Ascend`。没有对应代码时相关用例会跳过，验收应检查跳过数量。

```bash
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
python -B -m unittest -v onload_tests.test_ascend onload_tests.test_portable onload_tests.test_mooncake
export HISPARSE_PROTOCOL_FILE="$DS_TREE/python/yr/datasystem/hisparse.py"
for p in page sparse auto; do
  python -B -m onload_tests.ascend_probe --master-bin "$MOONCAKE_MASTER" --device cpu --read-policy "$p"
done
```

CPU 模拟设备测试加载了分支中的真实 worker、cache ops 和 mapped window 入口。模拟了 vLLM Core、ACL 注册、设备流、Triton 内核和 LMCache MemoryObj。测试会在 worker 发布后清空原 Host 镜像，防止从原镜像读取造成误判。LMCache 用例调用真实旧版逻辑页换算函数，并验证目标层恢复、其他层不变和引用归还。开发机 8 项 Ascend 用例通过，无跳过。另使用独立 master 和两个原生 Mooncake TCP 客户端，只有生产者贡献内存，读取端没有本地 segment。

| CPU 探针 | 按需有效字节 | SDK 物化字节 | 目标整块 SHA-256 前 16 位 |
|---|---:|---:|---|
| 主线协议，整页 | 1,968 | 167,936 | `cc6bd7b06544f793` |
| 主线协议，自动区间 | 1,968 | 1,968 | `cc6bd7b06544f793` |
| B089 协议，自动区间 | 1,968 | 1,968 | `cc6bd7b06544f793` |

两页各有 128 行，每行 656 B。三行 miss 分成两个批次，映射窗口的有效容量为 1,312 B，实际注册按系统页上取整。目标 HMA 页跨度 132 行，包含层偏移、间隙和哨兵。第二轮全命中，不再读载荷。上述 85.33 倍是本合成选择下的物化字节差，不能换算成时延倍数。单测的 DS 用例使用真实 SDK 配内存后端。表中两版协议使用真实 Mooncake TCP。后续另在 B089 原生双 worker 回环执行相同 C8 CPU 探针，选中及物化各 1,968 B，输出与表中一致。见[本机记录](r7-local-results.jsonl) 的 c8_datasystem_b089。

### 现场复核与下一步

NPU 机需安装匹配的 vLLM、上述 Ascend 分支、CANN 和 AIV 映射支持。先对照原生 C8 路径，再把下列参数分别换为相同部署的 DataSystem 和 Mooncake staged 配置。探针为测试分配独立 namespace，结束时仅回收本次发布的操作。配置和现场记录保留在现场。

```bash
for p in page sparse auto; do
  python -B -m onload_tests.ascend_probe --config "$PRIVATE_STORE_CONFIG" --device npu --read-policy "$p"
done
```

该命令从合成的 resolver 输出进入同一已注册 Host 窗口和真实 AIV gather。它不执行模型。应核对整块摘要、目标间隙、三行 miss、两批、零剩余引用和零剩余读窗口。如果后端不支持区间读，可能物化整页，需看实际字节而非参数名。随后在真实 worker 中对比原生与外部页的逐层 attention 输出，并覆盖流中断、损坏对象、跨请求复用与块回收。

性能分析需分别记录 `admission_ns`、`plan_and_d2h_ns`、`fill_ns`、`submit_and_drain_ns` 和 PageTransfer 的明细。上述计数为累计时间，不能当成 p99。每次 gather 当前导出整批计划，每个有界批次等待一次流完成。下一步先测计划 D2H、服务端读取和 AIV 等待的占比，再考虑设备压缩、双窗口事件接力和批次调度。要解除全量 Host 镜像依赖，还需给 Core 增加逻辑 Host 块到私有尾页槽的重映射、调度页身份与代次下发、镜像和 CoW 目标改写、发布确认与回收协议。未完成这些改动前不得缩小原池冒充远端扩容。
