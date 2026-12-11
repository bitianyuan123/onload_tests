# HiSparse onload on DataSystem · 现状盘点与决策记录

这份记录区分当前源码已有的能力与阶段一需要增加的行为。对照现有框架可读[三个框架怎样使用 Ascend MemCache](#memcache)。核对项目取舍可读[为什么这样设计](#decisions)或[两版独立设计的差异](hisparse-onload-on-datasystem-独立方案交叉审视.md)。

<a id="baselines"></a>

## 源码基线

| 本地检出 | 本次核对的入口与历史差异 |
|---|---|
| SGLang `aa754655a936` | 历史报告中的部分 coordinator 行号对应 `57d5896402`，按函数名定位当前的调度和驻留路径。[coordinator](../sglang/python/sglang/srt/managers/hisparse_coordinator.py) |
| vLLM `3e8d2867b46a` | 核对工作区 `vllm/` 的 backend 与原生 CUDA 核，历史报告的部分核行号对应 `ae525e95b9`。[HiSparse backend](../vllm/vllm/v1/hisparse/backend.py) |
| vLLM-Ascend `cb2874824073` | AscendStore 的 Yuanrong KV Pool 后端和 HiSparse 整块前缀缓存分别合入。核对具体组合时要查后端对 Host Source 和设备 Indexer 的支持。[Yuanrong 接入 #6869](https://github.com/vllm-project/vllm-ascend/pull/6869) · [HiSparse 整块接入 #21924](https://github.com/vllm-project/vllm-ascend/pull/21924) |
| DataSystem `5b4a04f83eda` | KV、对象引用与发布路径已有实现。本文的 `AcquireRead`、设备绑定与清单发布属于拟议接口。[KVClient](../yuanrong-datasystem/include/datasystem/kv_client.h) · [worker 发布](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_publish_impl.cpp) |
| BoostKit `7209193b3814` | 核对读快照、写入预留与 NPU 执行分派。各硬件后端的验证进展见仓库说明。[RuntimeCore](../kvaf_boostkit/runtime/src/runtime.cc) · [执行器调度](../kvaf_boostkit/runtime/execution/execution_dispatcher.cc) · [后端状态](../kvaf_boostkit/README.md) |

## DataSystem 已有什么，离稀疏 onload 还差什么

| 领域 | 现有能力与局限 | 对设计的影响 |
|---|---|---|
| 对象与写入 | KV 支持 Create/MCreate、Set/MSet、Append、Exist、QuerySize、Expire。NX 遇已有键可返回成功并保留旧值；批接口可能部分成功。通用 KV 允许修改。键长按字节最多 1024，字符集受校验器约束。[KVClient](../yuanrong-datasystem/include/datasystem/kv_client.h)、[Validator](../yuanrong-datasystem/src/datasystem/common/util/validator.h) | 以不可变版本、内容摘要和 opId 查证结果。页键采用合法点号和定长摘要，授权域取自已鉴权会话 |
| 位置与引用 | ObjectClient 已公开 `GetObjMetaInfo`、`GIncreaseRef`、`GDecreaseRef`；worker 的 QueryAndGet/EncodeShm 能返回本机 SHM 信息并持有既有引用。对象级引用、TTL、客户端 Buffer 各有作用域。[ObjectClient](../yuanrong-datasystem/include/datasystem/object_client.h)、[QueryAndGet](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_query_and_get_impl.cpp) | 物理租约须固定具体分配和版本，每个读写者在自己的设备进程绑定 |
| 放置与内存上限 | worker 有主/从副本与淘汰；远端 Get 可先为远端写准备本机 SHM。已有迁移与目录换主逻辑。远读产生本地副本后，若全部请求继续保留整份本地 backing，仍会耗尽本机 DRAM。[远端 Get](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp)、[迁移接收与换主](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_migrate_impl.cpp)、[淘汰](../yuanrong-datasystem/src/datasystem/worker/object_cache/worker_oc_eviction_manager.cpp) | 固定本地字节上限，计入 ingress、读缓存、残缺副本和在途隔离 |
| 本机读与设备内存 | Get 有字符串、Buffer 等重载；本地 SHM 映射取决于路由。CUDA 注册可关闭、部分分片可失败；成功 host pin 仍需针对目标设备取得有效的读/写 alias。`MGetH2D` 以每 key 一个连续设备 Blob 为单位，外部 stream 模式需持有返回 buffer 至完成。[KVClient](../yuanrong-datasystem/include/datasystem/kv_client.h)、[SHM 分片 pin](../yuanrong-datasystem/src/datasystem/client/mmap_manager/shm_mmap_table_entry.cpp)、[CUDA 回调](../yuanrong-datasystem/src/datasystem/common/device/nvidia/cuda_host_memory.cpp) | 在可验证区间上做映射 gather，其余通过有界 staging 搬运 |
| 传输抽象 | 对象级 `IDataTransporter`、设备管理、worker URMA、独立 transfer engine 的本地注册和 receiver-driven read 属于不同调用路径。Ascend 有 RH2D scatter 接口，CUDA 的相应 P2P 方法返回不支持。单个注册接口无法证明 GPU 已能从远端直接取行。[对象传输](../yuanrong-datasystem/src/datasystem/client/object_cache/transport/data_plane/i_data_transporter.h)、[URMA](../yuanrong-datasystem/src/datasystem/common/rdma/urma_manager.cpp)、[Ascend](../yuanrong-datasystem/src/datasystem/common/device/ascend/acl_device_manager.cpp)、[CUDA](../yuanrong-datasystem/src/datasystem/common/device/nvidia/cuda_device_manager.cpp)、[transfer engine](../yuanrong-datasystem/transfer_engine/include/datasystem/transfer_engine/data_plane_backend.h) | 端点可达性与读写方向分别验证，测量按实际传输协议归类 |
| 持久化 | 本地 spill 用于内存压力下的周转。写策略还包括无二级缓存、同步 write-through、异步 write-back 及可淘汰变体；持久化接口可按版本保存、恢复和删除。异步接受与写入后端完成是不同状态。[写模式](../yuanrong-datasystem/include/datasystem/object/object_enum.h)、[异步发送](../yuanrong-datasystem/src/datasystem/worker/object_cache/async_send_manager.cpp)、[持久化接口](../yuanrong-datasystem/src/datasystem/common/l2cache/persistence_api.h) | 分开报告 owner 接收与指定后端耐久，按清单校验所有依赖 |

**vLLM-Ascend 已接入 Yuanrong DataSystem。** 通用 KV Pool 可配置 `AscendStoreConnector` 和 `backend=yuanrong`。调度侧按前缀块查键，执行侧用 `HeteroClient` 按键和设备地址段批量读写。配置可在满足设备条件时启用 Remote H2D。目前该后端写入使用 NX 与 `NONE_L2_CACHE_EVICT`。本项目需要的请求私有尾页、可选择的持久化策略和逐层稀疏取行各有单独的接口与完成条件。[Yuanrong 后端](../vllm-ascend/vllm_ascend/distributed/kv_transfer/kv_pool/ascend_store/backend/yuanrong_backend.py) · [上游部署指南](../vllm-ascend/docs/source/user_guide/feature_guide/kv_cache_pool_ascend_store.md)

该检出的 Yuanrong 后端拒绝 Host 缓冲，组合校验及单测明确拒绝 `HiSparse + AscendStore(backend=yuanrong)`。同一个 AscendStore 接口下，MemCache 后端已能同时处理 Host Source 和设备 Indexer，具体数据路径见下表。[组合校验](../vllm-ascend/vllm_ascend/distributed/kv_transfer/kv_pool/ascend_store/ascend_store_connector.py) · [后端兼容性测试](../vllm-ascend/tests/ut/distributed/ascend_store/test_hisparse_memcache_registration.py)

<a id="memcache"></a>

## 三个框架怎样使用 Ascend MemCache

一次前缀命中回答“这次请求可以跳过多少 prefill”，一次逐层 top-k 查询回答“执行本步 attention 前还缺哪些行”。两者可能相隔许多步，访问的内存也不同。以下按上表的框架基线与 [MemCache 1.5.0](https://gitcode.com/Ascend/memcache/blob/5669e9645c32bb629da02f75a443fb0dda6d3f1c/VERSION) 核对。

| 框架与入口 | 何时查池、写什么、恢复到哪里 | decode 当层缺行从哪里来 |
|---|---|---|
| vLLM 主仓原生 HiSparse | HiSparse 维护本机 Host Source。其外部前缀查询返回零个新增匹配 token。若部署额外的前缀 connector，外部匹配由相应 connector 处理。[原生前缀入口](https://github.com/vllm-project/vllm/blob/3e8d2867b46a52e75c5191c151ace1bb01d3ecfd/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py#L392-L395) | 驻留查询产生源行、目的热槽和数量，`_swap_rows` 从本机 host tensor gather 到 Hot。[原生行搬移](https://github.com/vllm-project/vllm/blob/3e8d2867b46a52e75c5191c151ace1bb01d3ecfd/vllm/v1/hisparse/runtime.py#L961-L970) |
| vLLM-Ascend，HiSparse + AscendStore | `MultiConnector` 组合两个 connector。AscendStore 按前缀块哈希和缓存组查询。保存时写出 Host Source 和 NPU Indexer，命中时分别恢复到本机 DDR 和 NPU。MemCache 组合要求 `host_tcp`、异步加载、整块传输和即时 host 镜像。保存 decode 新增块受 `save_decode_cache` 控制，默认关闭。[组合配置](../vllm-ascend/docs/source/user_guide/feature_guide/hisparse.md#ascendstore-settings) · [保存策略](../vllm-ascend/vllm_ascend/distributed/kv_transfer/kv_pool/ascend_store/pool_scheduler.py) | HiSparse 用本机已映射的 Host Source 地址向 NPU Hot 补行。外部 GET 发生在此前的块恢复阶段。[NPU 行搬移](../vllm-ascend/vllm_ascend/hisparse/cache_ops.py) |
| SGLang，HiCache 的 `npu_memcache` | HiCache 将 L2 主机页注册到后端，按页布局展开 K、V、index K、scale 等必要组件，批量查键、写回和预取。必要组件的首个缺口限制可复用的连续前缀。[插件与用法](../sglang/python/sglang/srt/mem_cache/storage/npu_memcache/README.md) · [组件键、地址及批量 I/O](../sglang/python/sglang/srt/mem_cache/storage/npu_memcache/npu_memcache_store.py) | 常规 HiSparse 要求关闭 radix cache，而 HiCache 要求启用它。原生 HiSparse 通过请求的 host 位置表从自己的主机池补行。这两个启动参数无法直接组合出逐层 MemCache 读取。[HiSparse 校验](../sglang/python/sglang/srt/arg_groups/hisparse_hook.py) · [HiCache 校验](../sglang/python/sglang/srt/arg_groups/kv_cache_hook.py) · [原生补行](https://github.com/sgl-project/sglang/blob/aa754655a936ff17a0efe2b256303fa7f1604ae5/python/sglang/srt/managers/hisparse_coordinator.py#L1495-L1498) |
| 本项目阶段一，vLLM / SGLang + DataSystem | 完整 prefill 页在所有必需角色齐备后发布不可变清单，跨请求导入时恢复必要的 Indexer 等状态。decode 新增行进入请求私有版本，部分页按需写时复制。[发布与导入](hisparse-onload-on-datasystem-详细设计.md#publish-reuse) | 框架把本层实际缺行映射为页对象、页内行与热槽。取得页读租约后，`GatherRows` 从有界主机窗口填入 GPU Hot，搬运结束再归还租约。页只在远端时，阶段一先按对象取回本机。[读租约与搬移完成点](../hisparse_onload/bridge.py) |

### MemCache 怎样管理对象和搬运字节

MetaService 维护对象位置、池空间、成员和淘汰。LocalService 可作为应用进程中的客户端，也可贡献池内存。键定位到对象后，MemFabric 按端点和拓扑在 HBM、DRAM 间搬运，配置 SSD 层时还支持预取和驱逐。前缀哈希、模型布局和 top-k 由框架解释。SSD 分层、单对象可见、多组件前缀一致、指定故障域下可恢复，各自有单独的成功条件。[架构与存储层](https://gitcode.com/Ascend/memcache/blob/5669e9645c32bb629da02f75a443fb0dda6d3f1c/README.md) · [预取与驱逐](https://gitcode.com/Ascend/memcache/blob/5669e9645c32bb629da02f75a443fb0dda6d3f1c/docs/zh/memcache_python_api.md#L831)

显式写路径先分配对象、填充字节，再由 `batch_write_finish` 将成功对象从 `ALLOCATED` 置为 `READABLE`。显式读路径先查全局虚拟地址（GVA），逐键取得读租约，再用 `batch_copy` 提交一组源地址、目的地址和长度。常规路径按区间检查可读对象与租约期限，因此调用方可以表达同一对象内不连续的行。批量加租返回逐键结果，部分失败时调用方仍须释放成功项。AscendStore 的 HiSparse 路径实际调用 `batch_get_into_layers`，按块布局提供目的地址与长度，其输入没有该步的 top-k 行偏移。[租约和发布 API](https://gitcode.com/Ascend/memcache/blob/5669e9645c32bb629da02f75a443fb0dda6d3f1c/docs/zh/memcache_python_api.md#L893) · [子区间检查](https://gitcode.com/Ascend/memcache/blob/5669e9645c32bb629da02f75a443fb0dda6d3f1c/src/memcache/csrc/client/mmc_client_local_gva_blob_tracker.cpp#L172) · [AscendStore 实际 GET](../vllm-ascend/vllm_ascend/distributed/kv_transfer/kv_pool/ascend_store/backend/memcache_backend.py)

### 对阶段一和后续拓扑的取舍

- **上游框架。** 保留“查询完整前缀”和“补齐本层缺行”两个入口。前者可以复用 connector 或存储插件，按缓存组与角色报告连续命中。后者由 HiSparse 提供真实 miss 行与目的热槽，并在 attention 前确认数据可用。组件逐键存在只能用于筛选候选，共享前缀仍由同一份不可变清单确认。[框架接入设计](hisparse-onload-on-datasystem-推理框架改造.md#framework-changes)
- **DataSystem 与算子。** 沿用内存位置、布局、方向与逐项完成结果；按字节和在途租约数量合批。AscendStore 把一次 GET 控制在 256 MiB 左右，单个超大键单独发送。涉及主机镜像时，上游等发送队列排空以防 host 槽过早复用。我们的窗口对每页持租约到搬运完成，后续可在这一约束下跨页合批。未来后端若支持租约范围内的多区间搬运，可将同一对象的相邻缺行合并，同时保留目的热槽次序。[分批实现](../vllm-ascend/vllm_ascend/distributed/kv_transfer/kv_pool/ascend_store/backend/memcache_backend.py) · [主机镜像写回](../vllm-ascend/vllm_ascend/distributed/kv_transfer/kv_pool/ascend_store/pool_worker.py)
- **双机验证。** 取一个只在远端的 64 行等长页，让本步只缺其中两行。AscendStore 组合在前缀恢复时已经把整块装入本机，本层从 DDR 取两行。我们的阶段一在本地页未命中时取回整个页对象，再向 GPU 搬两行。用相同选择序列比较提前恢复与按需读取，分别采集前缀跳算 token、本机驻留字节、跨机字节、设备有效行字节和单步 P99。这样可以量出按需方案节省的本机容量和引入的冷读代价。[双机测量方法](hisparse-阶段一开发与双机测试.md#性能实验)

## 框架与算子的现状

下表记录上述上游基线。阶段一工作区已接入的入口及其适用条件见[推理框架改造](hisparse-onload-on-datasystem-推理框架改造.md#framework-changes)和[开发验证记录](hisparse-阶段一开发与双机测试.md#本次开发验证记录)。

| 路径 | 上游基线 | 阶段一的修改范围 |
|---|---|---|
| vLLM | source/resident/hot 有不同的行号与步长。`HiSparseBackend` 可由 platform 选择；runtime 从 `cache_ops` 调用 resolve、按行 compact/masked gather 等。connector 的外部匹配入口 `get_num_new_matched_tokens` 在该检出返回 `(0,False)`。写入经 worker 的 spill、行镜像、restore 等路径。[runtime](../vllm/vllm/v1/hisparse/runtime.py)、[connector](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py)、[worker](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py) | 替换点覆盖外部前缀导入、有界 host backing、物理块写入、compact/masked 计划、延迟发布与流依赖。单改 backend 选择器无法闭合写回和生命周期 |
| SGLang | 历史位置按请求翻译为 host loc；单步融合核可记录 `int64 miss_src`、`int32 miss_dst` 和每请求计数。`SkipIO` 跳过字节搬移时驻留/LRU 仍更新。当前 `validate_hisparse` 要求关闭 radix cache，PD 接收有 direct admission，普通 prefill 结果也有 staging 入口。[协调器](../sglang/python/sglang/srt/managers/hisparse_coordinator.py)、[单步核](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh)、[配置校验](../sglang/python/sglang/srt/arg_groups/hisparse_hook.py) | 开放通用可选 IO provider，框架将本步热槽隔离至所有平面成功；跨请求导入需恢复配套状态、重建索引并测试短序列快路径。外部前缀命中不能靠删除配置检查启用 |
| BoostKit | 当前 InMemoryMetaManager 的 DSA key 绑定定长 slot；runtime 写入预留—搬运—提交、读快照 pin 与释放，执行器中有 URMA AIV、UB.MEM AIV、AICPU 等不同机制。UB.MEM 设备映射和 URMA 队列有各自的资源、生命周期和图约束。[单区域元数据](../kvaf_boostkit/meta_manager/src/in_memory_meta_manager.cc)、[运行时](../kvaf_boostkit/README.md)、[设备映射](../kvaf_boostkit/access_operator/transports/ubmem/device_mapping.cc) | 借鉴读快照、写入终态和 executor 分派。对象命名、分布式放置、配额与持久化继续由 DataSystem 负责；slot 编号、单个 MR、固定 AIV 资源均属后端细节 |

<a id="research"></a>

## 研究动机与实验范围

SAC 在其 SGLang/DeepSeek-V3.2、H20 与 CXL 池配置中实现按层 top-k 读取及新生成 KV 回写。论文 §4.3.3 将单请求 KV 放在同一 CXL 设备，按 GPU rank 轮转分布访问；附录 A 的 RDMA 基线将数据放在本机 DRAM，经 NIC loopback 模拟远端。该结果支持研究细粒度池化的价值，未测量本文的 host URMA + PCIe、GPU peer DMA 或 Ascend 950 链路，亦未给出这些路径的带宽门槛。[SAC 原文](../paper_research/papers/arxiv/2026/sac-cxl-sparse-attention-kv/paper.pdf)

阶段一分别测量远端池容量、整页取回字节和 PCIe 有效行字节。[容量与流量口径](hisparse-onload-on-datasystem-设计总览.md#capacity) · [双机测量条件](hisparse-onload-on-datasystem-阶段一并行任务清单.md#gate-g2)

<a id="decisions"></a>

## 为什么这样设计

| 决策 | 采用的方案、取舍与可复核条件 |
|---|---|
| 上游接入 | 推理框架保留推理语义和调度，按通用钩子把有效计划交给可选插件。搬运插件独立实现行搬运，避免两个上游仓库分别维护每种设备和 DataSystem 专用 kernel。关闭插件须通过原生路径回归；上游接纳仍需各社区评审 |
| 复用 BoostKit | 借鉴稳定访问表、未决操作保护和 provider 结构。两套完整 DDR 池并排部署会重复保存字节与生命周期；复用 BoostKit 的单域 key→slot 规则会限制多实例共享和迁移。Ascend provider 随阶段四单独交付 |
| 分阶段验证拓扑 | 阶段一采用两段可分别验证的 host URMA 与本机 PCIe。后续拓扑按端点、读写方向和驱动能力独立开放，保持对象、计划与完成契约兼容。[各阶段数据路径与能力门槛](hisparse-onload-on-datasystem-设计总览.md#phases) |
| 放置与窗口 | 逻辑页身份和本地物理 slot 解耦。不同对象可在不同 owner，按绑定表建有限本地窗口；固定 slab 仅可作为有预算窗口的内部优化。系统在数据集大于本机 DRAM 时仍须进展，并观察到远端占用增加、本地占用回落 |
| 精确性与发布 | 本步被选中的远端行保持待取。框架等待、重试、精确重算或显式失败；输出 `-1` 跳过有效 top-k、下一步才补读都会改变当前输出。预留的槽可分波填充；完成前不能对后续读者声明命中。失败须失效可能已覆盖的身份，排空后重建 |
| 前缀导入 | 以完整、不可变且兼容的对象清单导入前缀；按需复制到 HBM/本地 staging。只读别名只有在物理租约、代次、授权和 CoW 明确时才可用。写者按实际分片所有权确定；所有 TP/PP 的分片须齐全。可验证同内容的复制型布局可选代表写者 |
| 绑定与布局 | 服务端只返回位置提示或受限、带版本的读写租约。进程本地 `Bind` 根据端点生成设备映射或队列式描述符，读写方向分别探测。计划同时描述源/目的布局，完成含终态与可等待依赖。新增 NPU 或拓扑时复用这组契约 |
| 数据库可见性 | 先完成分片与 owner 确认，再按策略发布带摘要和依赖的不可变 manifest。选择耐久恢复时校验所有子对象和 manifest 的后端收据；decode 暂存、TTL、spill 或单次传输成功均不足以证明共享前缀可恢复 |

<a id="v3-plan"></a>

## 从原生算子名定位设计

旧实现名有时仍出现在代码评审里。下表按操作说明它在精确 onload 中的作用。

| 评审时会遇到的操作 | 应检查的行为 |
|---|---|
| `GatherRows` / `WriteBlocks` | 源和目的各有布局，写操作须确认绑定目标的字节可见。[行读](hisparse-onload-on-datasystem-算子设计.md#op-gather) · [块写](hisparse-onload-on-datasystem-算子设计.md#op-write) |
| `split_plan_by_reach` / `compact_masked_plan` | 前者把真实 miss 按可达性拆分，同时保留原选择位置。后者按原序输出 prefill mask 选中的源目行对与计数。[按可达性拆分](hisparse-onload-on-datasystem-算子设计.md#op-by-reach) · [按 mask 压缩](hisparse-onload-on-datasystem-算子设计.md#op-by-mask) |
| `rollback_remote_identity` | 清掉身份可防止下一次假命中。旧核可能已驱逐原行，仍需隔离、排空，按需重建字节和 LRU。[兼容回滚](hisparse-onload-on-datasystem-算子设计.md#op-rollback) |
| vLLM 与 SGLang 的 `resolve + reach` | vLLM 检查 resident group 后还查 hot identity，SGLang 建 top-k 哈希后扫描驻留槽。两者都应在真实 miss 确定后、驱逐配对前分流。[vLLM 钩子](hisparse-onload-on-datasystem-算子设计.md#op-v0) · [SGLang 钩子](hisparse-onload-on-datasystem-算子设计.md#op-g2b) |
