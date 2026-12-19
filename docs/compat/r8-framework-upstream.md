# R8 推理框架接入与上游协作设计

**建议先交付可单独安装的整页插件，再推动逐层缺行接口。** 整页插件已经能通过 vLLM 和 SGLang 的公开工厂加载，支持 DataSystem 和 Mooncake。它们适合冷启动前缀复用、整页写回和本机 CPU 缓存分级。要用远端池承载活跃 decode 的历史 KV，还需要在框架算出真实 miss 后、attention 消费目标槽之前取得控制权。这部分保留现有源分支，按独立接口逐步缩小差异。

本文按 2026-12-19 查询到的官方记录和本地检出的源码快照整理。路线图体现社区意图，PR 的状态以 PR 自身为准。文中的建议尚未向上游提交。底层传输、校验和租约参见 [R7](residency-r7-design.md)，昇腾原型参见 [worker 设计](r7-ascend-bridge.md)。

## 1. 两种工作负载与边界

| 场景 | 谁决定所需数据 | 上游已给出的入口 | 能释放的资源和限制 |
|---|---|---|---|
| 请求准入或主机冷页替换 | 框架前缀索引给出已封存的块键，按完整块恢复 | vLLM OffloadingConnector 的 secondary tier，SGLang HiCache dynamic | 框架管理 CPU 主缓存，插件持有有界读写窗口。命中后仍需本地 CPU 槽及框架 H2D。 |
| 长上下文持续 decode | 本层 top-k 与驻留表先消除 HBM 命中，剩余缺行携带目标槽 | 本地 fork 的 HiSparse worker 或 coordinator | 可在精确读、整页 staged 和设备直读间选择。公开的整页插件收不到这组行和目标槽。 |
| 多设备共享同一前缀 | 调度端验证模型、分片、字节布局和已封存长度，worker 按本地槽号消费 | 各框架自己的块键或 R7 的 PageSchema | 新整页插件隔离不同框架、布局和 rank。跨框架零拷贝还需要显式布局协议和转换。 |

```mermaid
flowchart LR
    V[vLLM OffloadingConnector] --> T[HiSparseTier]
    S[SGLang HiCache] --> H[HiSparseStorage]
    T --> P[HostPages 整页]
    H --> P
    P --> K[DataSystem 或 Mooncake]
    K --> C[框架 CPU 主缓存]
    C --> G[框架 H2D]
    M[HiSparse 本层驻留解析] -->|只传真实缺行与目标槽| F[现有 fork 的 PageTransfer]
    F --> K
    F -->|staged 或受支持的设备直读| D[本层目标槽与完成确认]
    D --> A[attention]
```

容量问题要用两组实验区分。第一组固定前缀首次写入和跨请求复用，比较公开插件与原生 CPU 层。第二组固定每步真实 miss 轨迹、KV 总量和本机 DRAM 上限，比较现有 HiSparse 分支的本地热页、staged 和 required。第一组的命中率不能用来推算第二组的 TPOT。本机 CPU 工厂测试只证明接口和失败语义。

## 2. 上游进展与实际分歧

### vLLM

[2026 Q4 路线图 #61024](https://github.com/vllm-project/vllm/issues/61024) 和 [KV Offloading RFC #33689](https://github.com/vllm-project/vllm/issues/33689) 均处于开放状态。多级缓存、分布式介质、异步后端与外置扩展为本次采用 secondary tier 提供了切入点。[HiSparse 跟踪 #60072](https://github.com/vllm-project/vllm/issues/60072) 和 [混合前缀 #73859](https://github.com/vllm-project/vllm/issues/73859) 还在处理共享、组间一致性和 indexer 等边界。[DP 本地共享 PR #74443](https://github.com/vllm-project/vllm/pull/74443) 尚未合入，跨机生命周期仍需另行处理。[DBO PR #71629](https://github.com/vllm-project/vllm/pull/71629) 已于 12 月 17 日合入，因此后续 worker 计划需与具体 microbatch 绑定。[同步耗时报告 #73997](https://github.com/vllm-project/vllm/issues/73997) 适合用来设计对照实验，不能据此断定所有环境都有相同瓶颈。

以 [9d96fcd 的 Connector 工厂](https://github.com/vllm-project/vllm/blob/9d96fcd5760a4a0074caddcc058838662ade2de9/vllm/distributed/kv_transfer/kv_connector/factory.py#L112-L156) 为准，`kv_connector_module_path` 可以装入外部 Connector。但 [HiSparseConnector 构造函数](https://github.com/vllm-project/vllm/blob/9d96fcd5760a4a0074caddcc058838662ade2de9/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L230-L284) 直接实例化 worker。[start_load_kv](https://github.com/vllm-project/vllm/blob/9d96fcd5760a4a0074caddcc058838662ade2de9/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L341-L374) 启动这一步并准备 forward，逐层等待、保存和等待保存方法均直接返回。此时尚未得到每层真实缺行。只替换 Connector 顶层将迫使维护者复制 worker 私有流程，无法安全替换 [行镜像及完成事件](https://github.com/vllm-project/vllm/blob/9d96fcd5760a4a0074caddcc058838662ade2de9/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py#L980-L1003)。

本地 vLLM `baa782ca6c` 的 `vllm/v1/hisparse/external_source.py` 已处理 `SourceLayer.mirror`、页替换、CoW、compact 和 mask 缺行，`external_prefix.py` 划分调度端和 worker 责任，另修改了 binding、runtime 及 worker 的 DMA、整块拷贝和回收点。这个分支仍要求单 rank、eager、MLA、禁用投机且单独使用 HiSparseConnector。公开的 [SecondaryTierFactory](https://github.com/vllm-project/vllm/blob/9d96fcd5760a4a0074caddcc058838662ade2de9/vllm/v1/kv_offload/tiering/factory.py) 能完整覆盖整页外存，明确限制所有载入先到 CPU。新插件使用此入口，不依赖原 fork 的外部页改动。两个配置对应不同 Connector，不能叠加后宣称实现了直接 HBM 换入。

### SGLang

[早期路线图 #28874](https://github.com/sgl-project/sglang/issues/28874) 已关闭，仍留有未完成项。[HiCache 路线图 #53712](https://github.com/sgl-project/sglang/issues/53712) 和 [分段与放置 #55312](https://github.com/sgl-project/sglang/issues/55312) 仍开放。其关注点包括 L3 经 L2 恢复、Linker 直达 L1、顺序确认以及压力下的撤销。缓冲区基础 [PR #49473](https://github.com/sgl-project/sglang/pull/49473) 已于 11 月 16 日合入。共享前缀 [PR #50811](https://github.com/sgl-project/sglang/pull/50811) 仍开放，初始范围受 NVIDIA CUDA、同进程、无 MTP 等约束。[PR #56712](https://github.com/sgl-project/sglang/pull/56712) 尝试按 Host 地址排序处理投机缺行，适合在命中判定后验证区间合并及反向散射。[全局 LRU 讨论 #56070](https://github.com/sgl-project/sglang/issues/56070) 尚不能当作可直接依赖的逐层淘汰 API。

[5a035f7 的工厂](https://github.com/sgl-project/sglang/blob/5a035f770d05384acb2df7b29459a6479859d50f/python/sglang/srt/mem_cache/storage/backend_factory.py#L115-L162) 已接收 `dynamic`，校验插件继承 `HiCacheStorage` 后按配置构造。[controller](https://github.com/sgl-project/sglang/blob/5a035f770d05384acb2df7b29459a6479859d50f/python/sglang/srt/managers/cache_controller.py#L799-L866) 注册主池与附属池，按 `interface_v1` 决定是否把 Host 索引交给插件。旧文档中的“工厂未注册”指没有内建 `datasystem` 短名。现在使用公开的 dynamic 入口，无须添加命令行选项或注册表分支。

本地 SGLang `381a7c1405` 的 `DataSystemStorage` 继承 fork 专有的 `HiCachePageStorage`。直接搬到上述官方版本会遇到缺失的基类。新实现直接继承 [HiCacheStorage](https://github.com/sgl-project/sglang/blob/5a035f770d05384acb2df7b29459a6479859d50f/python/sglang/srt/mem_cache/hicache_storage.py#L444-L565)，复用池提供的序列化与恢复方法。多池命中与[上游参考实现](https://github.com/sgl-project/sglang/blob/5a035f770d05384acb2df7b29459a6479859d50f/python/sglang/srt/mem_cache/hicache_storage.py#L1434-L1550)对齐。旧 `sglang-hicache-v1` 与新 `sglang-hicache-v2` 使用不同键域，升级后需要重新预热。旧的 `DataSystemCoordinator` 仍能在 CUDA DSA、index_kpool=1、无草稿 token 的范围内，在原生驻留解析后导出 miss 并调用 `gather_scoped`。该逐层处理与 HiCache 的整页前缀恢复分开维护。

### vLLM-Ascend

[Q4 RFC #24321](https://github.com/vllm-project/vllm-ascend/issues/24321)、[2027 Q1 规划草案 #26546](https://github.com/vllm-project/vllm-ascend/issues/26546) 和 [KV 共享 #24476](https://github.com/vllm-project/vllm-ascend/issues/24476) 体现长上下文、复用及共享池方向。[RFC #26043](https://github.com/vllm-project/vllm-ascend/issues/26043) 讨论 P/D 后按层获取所选冷行、保留 indexer 驻留，和活跃 decode 最接近。[同进程复用 #22762](https://github.com/vllm-project/vllm-ascend/issues/22762) 仍在讨论。整页能力已有 [AscendStore 同进程 PR #21924](https://github.com/vllm-project/vllm-ascend/pull/21924)、[Mooncake V2 逐层 Push #23495](https://github.com/vllm-project/vllm-ascend/pull/23495)、[MemFabric DCP Pull #24103](https://github.com/vllm-project/vllm-ascend/pull/24103) 合入。P/D 共享实验 [PR #21000](https://github.com/vllm-project/vllm-ascend/pull/21000) 也已于 12 月 9 日合入，早期跟踪页的 draft 标记已经过时。[C8 融合预取 #23973](https://github.com/vllm-project/vllm-ascend/pull/23973) 仍开放，[多机同进程 #26770](https://github.com/vllm-project/vllm-ascend/pull/26770) 仍为草稿。不能把已有的整块 P/D 传输等同于逐步、逐层、任意缺行的完成保证。

本地 `vllm-ascend c59a2b2590` 在 `b8a915851e` 上新增 `publish_external_page` 与 `bind_external_pages`，目前由持有页身份的集成方显式调用。现有 `hisparse_resolve_residency` 保留目标槽分配与 LRU，AIV 读取已映射 Host 窗口。完整 Host 池、eager 和当前流等待仍在，未验证 NPU 直写。建议先把 AscendStore 的 ready、撤销和过期标志映射为带代次的页租约，再让同一 worker 接收已验证的缺行源。避免同时改动原生 resolver 与算子，亦不默认共享 MemFabric 的地址可直接在另一进程使用。

## 3. 公共实现与数据流

| 层次 | 输入与处理 | 输出及约束 |
|---|---|---|
| [HostPages](../../hisparse_onload/framework_pages.py) | 显式兼容标识与框架布局域形成 SHA-256 前缀，再加入框架原始键。批量 resolve，只接受恰好一个 `data` 角色。 | `ObjectRef` 是查找结果，字节访问需重新取得 `ReadLease`。查到 manifest 后对象消失的批次按二分隔离，缺页失败，其他页可成功。 |
| 公共读写 | 读按键去重，按窗口字节和每批最多 128 个对象拆分，调用 `acquire_reads` 后对重复目标散射。写先按大小与摘要排除已有相同对象，再 `put_batch` 及逐页 `prefix_candidate.publish`。 | 校验失败禁止消费。拷贝成功或异常都释放租约。同一会话用互斥锁串行访问读写窗口，调度线程不持锁等待存储。读写窗口上限不含框架主池、序列化临时页和元数据。 |
| [HiSparseTier](../../hisparse_onload/framework_vllm.py) | 原始 `OffloadKey` 保留 4 字节组号，独立的域包含 CPU chunk 字节数。上游 `AsyncLookupManager` 按请求合并查询，初次返回 RETRY。每次 schedule end 提交查询，完成请求清理查询引用。 | 在 manager 锁内调用一次 promotion.materialize，未分配到槽按上游协议报告无操作成功。单后台线程做字节 I/O，有限排队，超限报告失败。无反复轮询线程。 |
| vLLM 完成 | 按 `chunk_id × row_stride` 访问已固定的 CPU 主池。检查维度、范围、重复目标、长度。 | 轮询只返回已完成 JobResult，部分读成功列出 `successful_keys`，失败键转 MISS，避免重复加载。drain 等到无后台任务再交还主池，不丢失待收结果。 |
| [HiSparseStorage](../../hisparse_onload/framework_sglang.py) | 域隔离 TP、PP、CP、DCP、DP、模型和布局，原始键补充池名。v1 验证每个 `l3_page_span` 的索引长度、对齐、范围及连续性。v2 合并同名池的请求。 | 每个池按输入顺序报告成功列表。按池复用一个平坦缓冲并调用 `set_from_flat_data_page`，即使上游分派方法名带 zero_copy 仍有主机拷贝。 |
| SGLang 命中 | 将 KV 和所有附属池键在一次 resolve 中提交。主池遇首个缺页截断，ALL_PAGES 限制连续长度，TRAILING_PAGES 对每个可能的终点维护最近缺页位置。 | 输出 `restorable_prefix_pages` 完整集合，供各 rank 求交集。若 KV 全命中、附属池只有第 3 页缺失、尾窗长 2，则可恢复长度为 1、2、5。计算复杂度与页数乘池数成正比。 |

```mermaid
sequenceDiagram
    participant F as 框架调度器或 HiCache 控制器
    participant P as 整页插件
    participant S as HostPages
    participant K as 页存储
    F->>P: 查找框架原始键及必要附属池
    P->>S: 按布局和组号组装对象名
    S->>K: resolve
    K-->>P: manifest 存在性
    P-->>F: 命中集合或异步 RETRY
    F->>P: 已固定的 CPU 槽和原始键
    P->>S: 读取一批唯一对象
    S->>K: resolve 后 acquire_reads
    K-->>S: 已校验的租约
    S->>P: 拷贝到指定槽，释放租约
    P-->>F: 逐项成功或失败
    F->>F: 仅成功的 CPU 槽可用于 H2D
```

查找与稍后的搬移可能间隔多个调度周期。当前整页插件搬移前会再解析一次，避免保留无限期引用或在失效后复用旧地址。若实测元数据占主导，可在两次回调间引入限额、可取消的短期快照，以真实命中次数和持有字节衡量收益。连续 decode 分支已有独立的请求级准入快照，不需要在每一层调用这套整页查询。

## 4. 可复现配置

使用包含本目录的 Python 环境，在各 worker 同步部署同一版本。私有配置文件权限限于运行用户。两个插件的 `store` 都可为 JSON 对象或本地 JSON 文件路径。以下示例中的地址、端口和模型标识均须换成部署值，`window_bytes` 至少容纳一个实际最大页。兼容标识应由部署系统根据租户、权重版本、分词和缓存盐策略、KV dtype、量化与 padding、层和分片布局、块长、推测模型等确定。改变物理格式必须变更标识。不要把客户端凭据置于命令行。

```json
{
  "backend": "datasystem",
  "namespace": "experiment-r8",
  "local": {"host": "127.0.0.1", "port": 31501},
  "owner": {"host": "127.0.0.1", "port": 31502},
  "window_bytes": 67108864,
  "rh2d_mode": "staged"
}
```

若使用 Mooncake，可将同一路径改成以下配置。只在受信任的实验命名空间使用。当前使用 hard pin，存储容量耗尽需要协调清理。插件的 `clear` 不会删除共享前缀。生产环境还需要有配额、可追踪的离线回收和多租户授权。

```json
{
  "backend": "mooncake",
  "namespace": "experiment-r8",
  "window_bytes": 67108864,
  "mooncake": {
    "local_hostname": "127.0.0.1", "metadata_server": "P2PHANDSHAKE",
    "global_segment_size": 268435456, "local_buffer_size": 67108864,
    "protocol": "tcp", "rdma_devices": "", "master_server_addr": "127.0.0.1:50051"
  }
}
```

**vLLM** 使用 [OffloadingConnector 的多级配置](https://github.com/vllm-project/vllm/blob/9d96fcd5760a4a0074caddcc058838662ade2de9/docs/features/kv_offloading_usage.md)。示例中主池为 1 GiB，`max_inflight` 是待收任务上限，不会创建相同数量的线程。完全本地部署可将 `locality` 改为 `LOCAL`，该字段供请求过滤和归因使用，不能改变数据的实际归属。

```bash
vllm serve "$MODEL" --kv-transfer-config '{
  "kv_connector":"OffloadingConnector", "kv_role":"kv_both",
  "kv_connector_extra_config":{
    "spec_name":"TieringOffloadingSpec", "cpu_bytes_to_use":1073741824,
    "secondary_tiers":[{
      "type":"HiSparseTier", "module_path":"hisparse_onload.framework_vllm",
      "store":"/private/store.json", "compatibility_id":"model-layout-revision",
      "max_inflight":32, "locality":"REMOTE"
    }]
  }
}'
```

**SGLang** 将以下 JSON 写入本地 `/private/hicache.json`，再启用动态后端。

```json
{
  "backend_name":"hisparse-pages", "module_path":"hisparse_onload.framework_sglang",
  "class_name":"HiSparseStorage", "interface_v1":1,
  "compatibility_id":"model-layout-revision", "store":"/private/store.json"
}
```

```bash
python -m sglang.launch_server --model-path "$MODEL" --enable-hierarchical-cache \
  --hicache-storage-key-scheme rank-suffix --hicache-storage-backend dynamic \
  --hicache-storage-backend-extra-config @/private/hicache.json
```

选择具有完整 Host 页读写方法的池。此版本拒绝统一键、拆头、控制器交错分片、BLOCK_GROUPS 和设备传输配置。不要对 dynamic 使用需要外部插件自行决定 CP 页归属的交错分片模式。先按单 rank 建立基线，再验证跨 rank 同步与失败语义。上述模型命令是部署样例，本机只执行了下节工厂测试。

## 5. 本地验证及准入条件

在共享仓库根目录执行。Python 环境需有 CPU torch 和相应 vLLM 的 Python 依赖。SGLang 源目录可用 `HISPARSE_SGLANG_ROOT` 指定。测试直接导入原版 HiCache API 和工厂，只替代两个随机故障注入环境变量，使用 CPU 模拟池。vLLM 测试使用原版 factory、异步查找和真实 TieringTransferJob，使用 NumPy 内存作为主池。设置 `HISPARSE_PROTOCOL_FILE` 时加载对应版本的 Python 页协议，底层 KVClient 用进程内测试实现。未指定时可使用已安装 SDK 或本仓库的协议副本。

```bash
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export PYTHONPATH="$PWD:$VLLM_ROOT:${PYTHONPATH:-}"
export HISPARSE_SGLANG_ROOT="$SGLANG_ROOT"
export HISPARSE_PROTOCOL_FILE="$DS_ROOT/python/yr/datasystem/hisparse.py"
nice -n 15 python3 -B -m unittest -v \
  onload_tests.test_framework_pages onload_tests.test_framework_vllm
```

Mooncake 需另装匹配的 wheel 和 master。以下测试自动选择本机临时端口、启停独立 TCP master 和客户端，只在当前进程运行。机器上没有这些依赖时该项会跳过。

```bash
MC_STORE_MEMCPY=0 MOONCAKE_TEST_MASTER="$MOONCAKE_MASTER_BIN" \
  nice -n 15 python3 -B -m unittest -v onload_tests.test_framework_pages
```

| 组合 | 本机结果及边界 |
|---|---|
| vLLM fork `baa782ca6c` 或官方 `9d96fcd576` × B089 或 mainline Python 协议 | 四组各运行 12 项，11 通过，Mooncake TCP 单独运行。包含 SGLang fork `381a7c1405` 和官方 `5a035f770d` 的动态工厂。对应 DS 协议通过 KVClient 替身执行，未计入双机 URMA 验收。 |
| Mooncake TCP + SGLang fork 工厂 | 8 项通过，其中一项完整调用本机真实 Mooncake master、客户端和 CPU 池。其余为两版 SGLang 工厂、附属池和通用协议的测试。未测 vLLM + Mooncake 的真实模型组合。 |
| 硬件和完整推理 | 未启动模型，尚无 CUDA/NPU、设备直写、连续批处理、图捕获、DP/TP 分布式正确性或性能结论。测试若报告框架依赖缺失的 skip，不能作为对应框架已验收的证据。 |

测试覆盖相同内容重复发布、冲突内容拒绝、错域隔离、窗口拆批、同一对象多槽去重、部分消失、摘要损坏、非连续或重叠目标、尾窗非单调前缀、组号隔离、异步队列上限、未分配槽、失败后停止重复提升、排空以及每个任务只报告一次。可直接检查 [公共与 SGLang 测试](../../onload_tests/test_framework_pages.py) 和 [vLLM 测试](../../onload_tests/test_framework_vllm.py)。

## 6. 建议拆分的上游改动

| 顺序与负责人 | 最小交付 | 合入前要证明的条件 |
|---|---|---|
| 1. 插件维护者 | 在外部包发布上述两个插件，向框架仅提配置示例和契约测试。保留原有内置 Mooncake、NIXL 和 AscendStore 路径可选。 | 关闭插件后无额外导入、线程或逐层分支。两版工厂复测，主机预算耗尽和后端断连可回退到原生未命中处理。先测原生 CPU 和内建后端基线。 |
| 2. vLLM HiSparse 维护者 | 引入可选 source factory。传入布局和本轮绑定，现有 Host 路径作为默认实现。分别接入已接受行镜像、CoW、整页封存、真实 miss 取数和最后释放。 | 与原生默认路径逐字节一致。验证 microbatch、草稿拒绝、抢占、取消、共享 CoW、连续前缀、乱序完成和引用归零。设备端不可在释放前继续写。 |
| 3. SGLang HiSparse 与 HiCache 维护者 | 在现有 coordinator 公开缺行计划和完成回调，槽所有权沿用 HiCache controller。后续批次输出紧凑缺行与设备事件，避免每层同步导出 `.tolist()`。 | HBM 命中不读后端，按地址重排后能恢复原槽顺序，未完成的写不提前发布。测试同一步 attention、尾窗跨 rank 交集、缺行失败后驻留身份回滚。 |
| 4. vLLM-Ascend 维护者 | 先接入调度器的已封存页身份、代次、撤销和 ready，再逐步解除完整 Host 镜像依赖。设备侧只暴露已协商的映射窗口或具有明确可见性确认的传输。 | 先验证 eager、indexer 驻留和跨请求隔离，再扩大到图捕获、共享池及 P/D。设备直写需单独验证 fence、超时隔离、地址复用与迟到完成。 |

面向 worker 的建议契约保持小而明确。调度侧给出请求、版本、逻辑块键、有效行、布局和读写意图。worker `bind` 为每个 microbatch 生成短期绑定，`mirror` 只接收确认的新行，`fork` 处理共享页写时复制，`seal` 在所有必需角色完成后才允许发布。驻留算法提供 `(request_slot, layer, source_row, destination_slot)`，`fetch` 返回完成对象。完成成功后才允许 attention 消费。失败时撤销这批新驻留身份，仍可能写入的目标槽隔离到排空。最后 `release` 回收引用。原始指针和跨进程租约留在各自进程中。这里的统一 source factory 和回调是提案，尚未在三个官方框架合入。

性能验收按生命周期和持续 decode 分组。按相同 KV、请求轨迹、预算和设备拓扑比较端到端 p50/p99、CPU 使用、调度等待、本地和远端字节、有效缺行、读放大、窗口占用和被拒绝的任务数。另开有剖析的复验轮次定位开销，保留无剖析对照。出现错误数据、失败后仍命中、引用泄漏或在途写覆盖复用槽时应立即撤销该修改，不能用吞吐提升抵消正确性失败。
