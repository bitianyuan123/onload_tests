# HiSparse 在 GPU、昇腾 NPU 和多种 KV 存储上的工程边界

2026-12-18 源码复核 · [DataSystem 元数据和双 worker 实验](residency-r5-metadata.md) · [精准读取与分块校验](residency-r5-sparse-design.md) · [B 端授权和回收](r5-owner-metadata.md)

## 判断与应用场景

**最容易跨栈复用的是页身份、逐层缺行计划、布局描述和完成条件。** 框架掌握模型的索引语义与当前步驻留状态，存储管理不可变版本与读保护，设备后端决定如何把已获准的字节写入目标槽。只统一一个 `get(key)` 或一个连续的行宽，会丢失这三方之间的约束。

实际需要分开验收三项能力。

| 业务时刻 | 主要问题 | 独立的验收点 |
|---|---|---|
| prefill 和第二个请求准入 | 整页前缀能否跨请求或实例复用 | 模型、分片、压缩语义和角色齐备，遇缺口只认连续前缀，最后一页的未写行不可发布 |
| prefill/decode 分离 | 已在另一台机器算好的 KV 如何移交 | 目标已预留，源持有至完成，尾部所有权移交且可回收 |
| 持续 decode | 每层 top-k 变化后，仅从容量更大的池端补齐真实 miss | 无须把全部活跃 KV 预铺在 A 的 DRAM。本步补齐且设备消费流可见，失败时不得使用部分结果 |

看见已有前缀插件或 P/D 直传接口，仍须单独检查第三项。R4 的 required 已经只向 GPU 写入选中行，B 端是否整页物化、是否重复定位仍需分开测量。主机缓存开销也要合并计算 A 侧 worker SHM、应用缓存、注册窗口、私有尾页和上游保留的 Host Source。

### 复核版本

路径均相对各自仓库。为保留原有研发树，指定仓库克隆到 `research_src/`，另对照两个上游主干当日快照。下表是本次分析的边界。持续变化的默认分支不保证与这些快照相同，各行也未做配套联编。

| 源码与版本 | 主要检查入口 |
|---|---|
| [vLLM 主干 9d96fcd5760a](https://github.com/vllm-project/vllm/tree/9d96fcd5760a4a0074caddcc058838662ade2de9/vllm/v1/hisparse) | `backend.py`、`coordinator.py`、`runtime.py`、`types.py`、`docs/design/hisparse.md` |
| [SGLang 主干 5a035f770d05](https://github.com/sgl-project/sglang/tree/5a035f770d05384acb2df7b29459a6479859d50f/python/sglang/srt) | `managers/hisparse_coordinator.py`、`arg_groups/hisparse_hook.py`、`mem_cache/storage/npu_memcache/` |
| [vLLM-Ascend b8a915851ee4](https://github.com/bitianyuan123/vllm-ascend/tree/b8a915851ee4da7ce8413ab95efbe421803e4024/vllm_ascend) | `hisparse/`、`attention/sfa_hisparse.py`、`distributed/kv_transfer/kv_pool/ascend_store/` |
| [LMCache 877684453725](https://github.com/bitianyuan123/LMCache/tree/877684453725dc7fba155603bcb30ec93756eb12/lmcache) | `v1/distributed/`、`v1/platform/devices/npu/`、`integration/sglang/unified_kv_adapter.py` |
| [LMCache-Ascend c5eb685edf9e](https://github.com/bitianyuan123/LMCache-Ascend/tree/c5eb685edf9e2e4b57b3b6b7d4fc789ede7a5276) | `README.md`、`lmcache_ascend/__init__.py`、`integration/vllm/logical_block_size.py` |
| [MemCache b1b858688641](https://gitcode.com/m0_55516326/memcache/tree/b1b858688641325ea43f8ff650a541ddfb0c7e83) | `src/memcache/csrc/client/`、`src/memcache/include/cpp/mmcache.h`、`docs/zh/memcache_python_api.md` |
| R5 的 [vLLM baa782ca6c](https://github.com/bitianyuan123/vllm/tree/baa782ca6cd9fa23e07b1cf8ee120ea622c62a2a/vllm/v1/hisparse) 与 [SGLang 381a7c1405](https://github.com/bitianyuan123/sglang/blob/381a7c1405e0832916fd4ac6c0cdde321259204a/python/sglang/srt/managers/hisparse_datasystem.py) | `external_source.py`、`external_prefix.py`、`DataSystemCoordinator`。独立开发分支，覆盖范围不可直接外推至上游 |

## 1. 框架侧已经解决了哪些问题

### vLLM 主干的页与行

`HiSparseCoordinator` 决定逻辑 Host 页、前缀和驻留变更。设备块由 KV cache manager 和 HMA 管理。`HiSparseConnectorWorker` 协调页拷贝和行镜像。`HiSparseRuntime` 管理每组 top-k、热槽、替换和流同步。`HiSparseCacheHandle` 是执行期缓存绑定，生命周期和含义与本工程的不可变对象 `ObjectRef` 不同。

| 入口 | 实际输入、处理与输出 | 推广时的改动 |
|---|---|---|
| `types.py::HiSparsePageTransfer` | transfer_id、host_block_id、device_block_ids、is_restore。一次页级迁移 | 完整页快照可绑定对象，仍需调度侧发布身份和回收通知 |
| `HiSparseRowMirror` | 多分支 source_starts、destination_start、num_rows 表示连续新行 | 先写私有有界窗口，commit 成功后替换页表。仅缩小原 Host 池将使逻辑行地址失真 |
| `HiSparseResidencyUpdate` | 页号、各设备组块号，增量更新已驻留页 | 共享准入只传不变描述，设备代次和热槽按步更新 |
| `runtime.py::_resolve_and_stage_group` | leader 在 copy stream 解析一次驻留，复用同组的换入计划，可提前提交 follower | 物理源取数须在已知选行后发起。每层取自己的对象，不能跨层复用字节 |
| `_swap_rows → hisparse_gather_compact → wait_for_staged_swap` | 读取 host 行、目标物理行和 swap_counts，完成事件等待后返回 attention 索引 | 适合增加可选外部行源。本机 pinned 的已有 fast path 保持独立，跨机失败向本步传播 |

主干已有 `HiSparseBackend.create_cache_ops`、`swap_blocks_batch`、注册、事件和设备视图等平台分派点。近期变更包括 [Indexer 与 Host 总预算](https://github.com/vllm-project/vllm/commit/349acd674c)、[XPU 后端](https://github.com/vllm-project/vllm/commit/f0c82c3a58) 和 [双微批重叠](https://github.com/vllm-project/vllm/commit/d52acf2863)。移植 R5 时尤其要保留 `_ubatch_key()`、token_offset、request_offset 和每微批就绪事件。单个全局读计划或一个 done 位会让相邻微批覆盖未消费的槽。QSA 的 BLNHC 行可含所有本地头的 K 和 V，额外索引、循环状态和滑窗不可当成同一行的可选尾部。

### vLLM-Ascend 的设备搬移和池化

[官方功能说明](https://docs.vllm.ai/projects/ascend/en/latest/user_guide/feature_guide/hisparse.html) 和快照的 `docs/source/user_guide/feature_guide/hisparse.md` 把实验性 HiSparse 约束到相应的 Model Runner V2、SFA/MLA 布局与设备。A2/A3 使用 arch22 解析器和 INT8 C8。950PR/950DT 的 SIMT 路径支持 BF16 和原生 E4M3FN C8，文档要求配套 SIMT 工具链。主 KV 与 Indexer 格式独立。不可将某个架构或其他模型的 C4 布局直接套用。

~~~mermaid
flowchart LR
    subgraph Admission["准入或完整前缀保存"]
      P["AscendStore 调度和 worker"] <-->|整块| K["MemCache host_tcp"]
      P <-->|主 KV| H["本机 Host Source"]
      P <-->|索引页| I["NPU Indexer"]
    end
    subgraph Decode["当前步当前层"]
      I --> T["top-k 与请求分组"]
      T --> R["AscendC 驻留解析"]
      R -->|命中| A["SFA attention"]
      R -->|miss 行与目标槽| G["Triton gather / 设备拷贝"]
      H --> G
      G -->|可见后| A
      A --> W["写入新行并维护镜像"]
      W --> H
    end
    R -. "拟接入的缺行接口" .-> S["外部行源和有界窗口"]
    S -. "按源布局读、按目标布局交付" .-> G
~~~

- `hisparse/backend.py::AscendHiSparseBackend.create_cache_ops` 在绑定时分配或复用 leader 工作区、Host 注册和 attention 行步长。`hisparse/cache_ops.py::HiSparseNPUOps.hisparse_resolve_residency` 检查张量及容量后调 AscendC。`hisparse_gather_compact` 用 counts，`hisparse_gather_plan` 可用 mask。`_gather` 将映射过的主存视图交给 `gather_rows_kernel`。这一路假定对应源行在可寻址的 Host 空间。仅换一个网络 KV 插件不会使它自动读远端。
- `hisparse/host_pool.py` 可按配置使用 ACL 注册和 MemFabric 映射，`hisparse/host_mirror.py::HostMirrorConnector` 还包含特定推测执行场景的镜像重叠。Host 映射、Host 的物理归属和谁有权在何时写，是三个独立问题。
- `ascend_store/hisparse/layout.py::plan_hisparse_store_views` 排除不参加传输的组，为 Host Source 和设备 Indexer 准备不同 BufferDescriptor。`build_pool_key_namespace` 纳入模型、草稿模型、缓存几何形状和适用的并行分片。`hisparse/admission.py` 中的 Resident 准入限制约束的是设备块，不能据此推导整个 Host 历史已有界。
- `ascend_store_connector.py` 第 213–236 行为同实例 HiSparse 组合设置硬条件，包括 `kv_both`、`load_async=true`、`use_layerwise=false`、`discard_partial_chunks=true` 和 `eager_host_mirror=true`。完整页可见性依赖接收完成，单 token prefill 也要先完成镜像。

下面的准入限制直接影响后端选择。源文件均在 [AscendStore backend](https://github.com/bitianyuan123/vllm-ascend/tree/b8a915851ee4da7ce8413ab95efbe421803e4024/vllm_ascend/distributed/kv_transfer/kv_pool/ascend_store/backend)。

| 路径 | 源码可证实的行为 | 对本项目的影响 |
|---|---|---|
| `MemcacheBackend` | `validate_hisparse_colocated_config` 要求 `host_tcp`，通过批量多层接口保存和恢复完整页 | 可作为前缀基线。MemCache 支持其他协议不能自动放宽这里的配置 |
| `YuanrongBackend` | 已有 `HeteroClient`，batch_is_exist、mget_h2d_from_multi_buffers、mset_d2h_from_multi_buffers，支持启用远端 H2D 和特定条件下预注册。register/get/put 遇 Host 类型主动拒绝，继承基类的混合准入拒绝 | 可复用设备多缓冲接口和错误回报。要做 HiSparse 整页组合，先补 Host 与设备的混合注册、读写及完成语义。要做逐层 miss，还要接运行时 |
| `MooncakeBackend` 与 `MooncakeMemFabricBackend` | 后者有完整 Host/Device 注册实现。两者共用的 `validate_hisparse_colocated_config` 在本快照显式拒绝，理由见 [Mooncake #4491](https://github.com/kvcache-ai/Mooncake/issues/4491) | 超时 PUT 仍可能有在途写，槽位过早重用会覆盖新对象。独立测通 Store API 后仍需证明真正的排空或隔离，不能直接删除上游拒绝条件 |
| `MooncakeConnectorV2` | `distributed/kv_transfer/kv_p2p/hisparse_pd.py` 和功能说明给出 MemFabric Pull 或按层推送的 P/D 路径 | P/D 数据移交可以成立，不能据此宣布同实例 Mooncake Store 前缀组合或持续 decode 行源可用 |

### SGLang 的备份、索引共享和存储插件

`HiSparseCoordinator` 的 `admit_request_into_staging` 完成预填历史备份，`admit_request_direct` 接收已写到 Host 的交接，`map_last_loc_to_buffer` 与 `_eager_backup_previous_token` 管理后续行。压缩模型只在生成新的压缩行时备份，首个 decode 步还会跳过已备份部分。不能以每一步一定产生一行物理 C4 作为跨框架协议。

`swap_in_selected_pages` 在共享 index 模型上由 anchor 层记录 miss 计划，后续层由 `_run_copy_only_kernel` 在侧流提前搬运并等事件。可以将**确定共享选行的层**的对象读取提前到 anchor 完成后，在同一批内按来源分组。无共享关系时预取只作为可丢弃提示，禁止用上一层的行直接替代本层 top-k。近期 [混合 DSA 池的 P/D 支持](https://github.com/sgl-project/sglang/commit/e1eea10b07) 也要求适配器按层映射处理。

本次快照还有四个直接的适配边界。

1. `arg_groups/hisparse_hook.py::validate_hisparse` 要求关闭 radix cache，并按模型、后端及推测执行模式检查。`mem_cache/hisparse_memory_pool.py::HiSparseHiCacheBuffer` 具有扩展的 index 表和受保护的 Host 行。对本次主干执行 `git grep -n HiSparseHiCacheBuffer HEAD` 只找到定义和单测实例，不能将其写成当前服务已全面接入的缺页机制。
2. `mem_cache/storage/backend_factory.py` 已注册 `npu_memcache`。`NpuMemcacheStore._batch_io_v2` 按 PoolTransfer 和页对齐的 host_indices 获取地址、尺寸、分量键，再调 `batch_get_into` / `batch_put_from`。这是 HiCache 的页或分量存储接口。该链路没有接收本层的目标热槽和 attention 同步条件。
3. `hardware_backend/npu/dsv4/dsv4_memory_pool.py` 第 521–526 行明确拒绝使用 HiSparse C4 device pool。单独可用的 NPU KV 存储插件和 GPU C4 内核无法证明这条路径已可运行。
4. R5 的 `DataSystemCoordinator.__init__` 只接受单步 CUDA DSA、未池化的 index keys 和连续 MLA 行。公共前缀发布还要求 TP=PP=1。先将 `_apply_plan` 的行源与设备提交拆开，再以单层、单步 NPU 参考算子扩展。禁用设备检查会失去原有正确性约束。

## 2. 存储端已有的可复用机制

### MemCache 可区分整对象接口和带租约的区间拷贝

在本次 [MemCache 客户端源码](https://gitcode.com/m0_55516326/memcache/tree/b1b858688641325ea43f8ff650a541ddfb0c7e83/src/memcache/csrc/client) 中，这两条路径有不同的校验和开销。

| 接口链 | 读取前 | 读取与结束 | 与 HiSparse 的关系 |
|---|---|---|---|
| `batch_get_into_layers → BatchGet` | `FetchBatchGetMetadata` 访问元数据服务，`CheckReadTarget` 检查所有目标缓冲长度之和等于 blob 大小 | `ReadBatchBlobs` 按介质和聚合阈值读，`CheckBatchReadDeadlines` 后异步上报 READ_FINISH | 适合多层整页填充。多目标缓冲本身未提供任意源偏移 |
| `batch_get_key_info → batch_add_lease → batch_copy → batch_remove_lease` | 获取候选 GVA、介质与大小。增租约按键返回结果，`UpdateLocalLeases` 按服务返回更新本地跟踪表 | `BatchCopyReadPath` 在正常校验路径调用 `FindReadable(gva,size)`，确认范围、可读性与期限，执行数据传输后重查期限，并按条件异步上报热度 | 可探索一份有界读租约下多次 GVA 子区间拷贝。仍需校验当前 key、版本、布局和数据完整性 |

`src/memcache/csrc/common/mmc_interval_map.h::MmcIntervalMap::Query(addr,size)` 支持区间内起始地址。默认读路径能验证 `GVA + offset` 和长度的覆盖。它不自动证明这段地址仍属于业务期待的版本。`batch_get_key_info` 与 `batch_add_lease` 分两次执行，后者只返回各键状态。若发生迁移或复用，适配器必须把实际获准的地址和版本绑定起来，必要时先增租约再确认位置。没有可验证的绑定时退回受保护的整对象接口或拒绝该能力。禁用跳过 tracker 验证的特殊模式。

同一进程对同 key 再次 `batch_add_lease` 可能续用原租约。多个并发请求需要本地独立的使用计数和最后使用者释放，不能让第一个结束的请求立即撤销共享读保护。批量部分成功只归还已获准的部分。如果 TTL 短于排队、传输和排空的最坏时延，必须在提交前拒绝或续租。使用 GVA 的数据面需要单独处理晚完成和可能只写了部分目标的情况。不能仅凭传输返回值推断设备消费流已经可见。

`docs/zh/memcache_config.md` 列出的 host_tcp、host_rdma、host_urma、host_shm、device_rdma、device_urma、device_sdma 受硬件和组合规则限制。`common/mmc_session_affinity.cpp` 的 `BuildAffinityOrder` 选择倾向的后端顺序，不能替代读取时的版本和租约检查。可借鉴 `BatchCopyReadPath` 对热度上报限频，把命中反馈聚合到对象，避免每个 token 都向主控发一次通知。

### LMCache 的主路径已经向独立进程演进

LMCache-Ascend 的 [维护说明](https://github.com/bitianyuan123/LMCache-Ascend/blob/c5eb685edf9e2e4b57b3b6b7d4fc789ede7a5276/README.md) 将稳定的进程内版本放在 `dsv4_support_045`，与 LMCache 0.4.5 配套。main 维护 MP 模式。读取代码时要区分仍在仓库中的旧文件和当前会被装配的调用链。

1. **控制与对象生命周期**。LMCache MP 以独立服务管理 L1/L2、回收和查询。`lmcache/v1/distributed/storage_manager.py` 有 `reserve_write → finish_write / abort_write` 和 `submit_prefetch_task → query_prefetch_status → read_prefetched_results → finish_read`。PrefetchHandle、L1 owner map、读锁和对象是不同实体。L1 owner 只在对应的 L1 管理范围内有意义，不等同于全局远端机器地址。
2. **存储扩展点**。`distributed/l2_adapters/base.py::L2AdapterInterface` 分离 lookup-and-lock、load、unlock、store 和对应的完成通知。二维 lookup 的 skip bitmap 标记组中的对象键，且是可忽略的提示，粒度不同于对象内的行掩码。已有 `mooncake_store_l2_adapter.py` 使用专用 C++ 扩展。将 DataSystem 或 Mooncake 放在这一层能复用准入和分层存储，若要求按行取数，还需要从上层传入本步的跨度和目标约束。否则仍会整块进入 L1。
3. **NPU 分派**。`lmcache/v1/platform/devices/npu/device_ops.py::NpuDeviceOps.ensure_native` 尝试导入可选 `lmcache_ascend`，再绑定必需的核心 `lmcache.npu_ops`。`NpuCacheContext` 识别每层格式和对象分组。`multi_layer_block_kv_transfer` 接受块 ID、页面几何、chunk 大小和跳过的前缀块数。缺少原生设备指针能力时明确失败，不能把设备地址包装成 CPU 张量。
4. **模式差异**。本版 [NPU MP 指南](https://github.com/bitianyuan123/LMCache/blob/877684453725dc7fba155603bcb30ec93756eb12/docs/source/platform/devices/npu/mp_mode.rst) 的 `lmcache_driven` 通过 IPC 设备句柄驱动读写，覆盖多平面 MLA/DSA。`engine_driven` 让引擎从命名共享内存 gather/scatter，指南将其限于单格式 GQA/MHA。前者的设备 IPC 不能单独证明远端池可直接写入 NPU。后者仍有本机主存容量需求。
5. **明确缺口**。`integration/sglang/unified_kv_adapter.py::_resolve_dsv4_full_page_tensors` 看到 HiSparse C4 重映射主动抛出异常。LMCache-Ascend 的 `logical_block_size.py` 需要分辨旧版 spec 中 block_size 是物理槽数还是已经换算后的逻辑 token 数。协议若只放一个 block_size 字段，会在某些版本中对压缩倍率重复换算。

旧版 `lmcache_ascend/v1/npu_connector/npu_connectors.py::_remote_batched_to_gpu` 仍有参考价值。它把远程描述 `ProxyMemoryObj` 和真实数据分开，通过注册的双缓冲和跨流事件重叠远端拉取与 scatter。`v1/storage_backend/storage_manager.py` 明确过滤未物化的 proxy，避免缓存一份已失效的远端句柄。`v1/transfer_channel/hixl_channel.py` 还展示了批量传输和状态检查。以上仅作为实现策略参考，不能据此声明当前 MP 路径已开启这些能力。

## 3. 可共用的最小接口与布局

### 从一个缺行到本步可见

下表是跨栈扩展建议。已有接口名指向本工程实现，新字段需在适配层显式传递或由受保护的进程内绑定提供。这里未定义上游已经共同接受的标准。

| 阶段 | 上游输出给下游的最小信息 | 校验与所有权 |
|---|---|---|
| 模型和分片注册 | 模型或权重修订、推理语义版本、tokenizer 与前缀域、LoRA/多模态身份、层与角色、并行分片、编码、逻辑跨度 | 使用会话真实租户隔离。模型名相同、总字节相同都不足以判定兼容 |
| 准入与写回 | page_key → 完整角色映射 → 不可变版本、长度、完整摘要、可选分块索引，附每个请求的独立引用 | 先提交对象，再发布完整清单。尾页有 valid 边界，共享时写时复制。失败只丢弃未确认的版本 |
| 驻留和选行 | 请求代次、step、微批、layer、shard、逻辑行与目标槽 pairs、有效数或 mask、目标分配代次 | 先判 HBM、私有尾页和有效缓存命中。重复源可重用，多个不同源写同一目标必须报错 |
| 布局与范围 | 两个独立 RowLayout，加源和目的有效字节界限，通过 `compile_spans` 生成 `(src_offset,dst_offset,length)` | 只合并兼容版本和授权域。按校验粒度对齐、去重、选择整页或范围，确保所有所需字节均被覆盖 |
| 源端读保护 | ObjectRef、区间及会话权限 → 本机只读 view+ranges，或目标受限的设备写操作 | 缓存位置只能作为路由提示。读租约、注册和设备分配单独持有，禁止把裸地址或 rkey 存入公共 manifest |
| 完成与消费 | 批次 ID、分片完成量、错误状态、设备可见性、可释放通知 | 源安全、目标完成、消费流可见和槽可重用分开判断。已提交且状态不明时隔离。所有必要分片成功后才允许本步 attention |

现有 [ShardLayout 与 RowLayout](../../hisparse_onload/layout.py) 的 v1 序列化包含 role、encoding、row_shape、page_rows、page_bytes、segments。每段按字节描述 offset、stride、length。`page_bytes` 表示相邻物理页首地址的距离。末页实际可用长度还要由背后 allocation 和 storage_offset 检查。源用紧凑布局，目标为带跨页空洞的 HMA 时，不得复用同一个 page_bytes。

对 C8 这类格式，必须同时保留**编码语义和物理跨度**。vLLM-Ascend [c8.py](https://github.com/bitianyuan123/vllm-ascend/blob/b8a915851ee4da7ce8413ab95efbe421803e4024/vllm_ascend/hisparse/c8.py) 的主缓存每行有 512 B NoPE、128 B BF16 RoPE、16 B FP32 scale，总计 656 B。INT8 和 E4M3FN 即使等宽也不能互换。独立 Indexer 与其 scale 需单列角色。C4 的 value 和 scale 可位于两个平面，压缩后的源行与原始 token 数也不同。单一的 `token_id // 64` 仅在特定映射下成立。

R6 已在共享仓库提供 [PageSchema、版本字段与测试向量](portable-page-schema.md)，并在 Mooncake 探针使用。下列信息中，模型摘要、层与 TP、压缩率、角色编码和布局已可校验。有效行、压缩位置和租约代次仍由框架或后端绑定。

- **逻辑几何**。每物理页覆盖多少原始 token、实际可存多少行、有效行、压缩位置映射和可能的尾部状态。滑窗与循环结构另带请求代次和窗口起点。没有稳定逻辑页身份时不跨请求复用。
- **物理几何**。同一 shard 内的 plane 顺序、各组件 dtype、量化方案、缩放粒度、填充、端序、存储偏移与页步长。跨设备仅在编码可直接解释时走字节拷贝，否则显式解码重排或拒绝。
- **位置和权限**。存储位置、内存类型、注册域、允许访问的区间和有效期绑定到临时租约。跨主机传递受限授权，不把进程内指针当成协议字段。

### 按实际传输能力选择路径

| 传输路径 | 首要依赖 | 必须单独证明的结果 |
|---|---|---|
| 本机 pinned → GPU/NPU | CUDA 注册、ACL Host 映射或支持的 MemFabric Offload，设备能解释本机布局 | 同步点、CPU/GPU/NPU 视图、真实 H2D 字节与注册生命周期 |
| B → A 主存 → 设备 | TCP、host RDMA 或 host URMA，A 有界窗口可供设备读取。双注册需同一批物理页 | A 的整页驻留、拼接拷贝、H2D、worker SHM 和注册页占用。成功收包不能证明零 CPU 复制 |
| B 发起到 A 设备的跨总线写 | RNIC 或 UDMA 到 GPU/NPU 目标的真实映射、平台与拓扑准入、受限目标、在途保护 | 从源地址到设备 HBM 的字节链，CQ 后消费流可见，A 未中转。PCIe 级联是否穿过 Host DRAM 必须由采集判断 |
| 设备从映射的远端地址主动读 | 远端窗口对设备可寻址，正确的映射、顺序、缓存一致性与撤销协议 | 要区分 UB.MEM 映射和 URMA 消息，也要区分设备发起的读与远端发起的写。测 CE/计算单元占用、事务粒度与尾时延 |

`PCIe through`、`PCIe direct` 在不同实现中可能表示不同链路。验收时应记录发起者、源/目的内存、每一跳、A 是否落主存、每跳实际字节和最终可见性。仅有 API 名称、协议字符串、拓扑图或聚合口吞吐都不足以判定物理直通。

## 4. 可先实施的性能优化和验证顺序

1. **优先减少重复定位，控制主存占用**。只缓存不可变身份和经验证的短期位置提示。按同一目录视图、对象版本和源端合并读取。对比无位置缓存、仅位置提示、完整页提升、本机热缓存四组。锁定选行、工作集和调用批宽，报告查目录次数、额外回源、DRAM 峰值与 p99。对象搬迁或授权撤销后，旧提示须失效，严禁盲目重放未完成传输。
2. **把多段读合并到一个受保护的源端操作**。多段命中同一对象时，单次检查身份、版本和授权，端侧按区间取数，批量返回结果或写入多个目标。跟踪每对象服务时间、批宽、SGE、WR、doorbell、CQE、实际复制量和 WQE 限制。小 payload 上优先减少控制往返。受限于 SDK 时把相邻间隙按代价合并。
3. **用已知共享索引重叠下一层**。在共同 anchor 的计划可见后发起下一层读取，两组有限窗口交替。逐组有独立微批代次和完成事件。相同索引不保证相同对象布局或有效 token 数。若预取挤占当层或因窗口不足而多次排空，缩小提前层数。
4. **减少强制 CPU 往返**。在设备侧先压缩实际 miss，只导出必要的计数和紧凑索引。避免逐行 `.item()`、全流同步、逐行注册、逐 token 热度上报。静态图先固定工作区、队列容量和事件槽。没有支持图回放及跨进程完成的后端时，显式选择 eager 模式。
5. **确保不把代价移到请求末尾**。单列发布、增量写、封页、一次或多次 retain、释放和排空。统计 host 页表、原生 SHM、注册窗口、缓存载荷和在途隔离分别占用的内存。未知提交结果、设备 reset、矩阵中途换版本等故障不计入正常性能排名，但要保留恢复证据。

### 分阶段验收

| 阶段 | 通过条件 |
|---|---|
| CPU 布局与合同 | 原框架参考实现和共享计划逐字节相同，跨页空洞、哨兵、负索引、压缩边界和多平面都可检测。拒绝错模型、错分片、过期代次和越界 |
| 单机 NPU | 先验证平台支持的原生 Host Source。对照原生 C8 或 BF16，每层检查选行与 attention 输出，独立核对注册、释放、图回放和微批重叠 |
| 双机主存 | 保持 NPU 算子不变，先让框架只看到已填好的有限窗口，验证所有对象身份、最小覆盖范围、容量压力和重试时序 |
| 双机设备目标 | 仅在授权能力验证通过后，以受控数据依次验证单口、双口、乱序完成、超时和撤销。禁止在状态未知的映射上复试。与 staged 同轨迹比较 p99、CPU、带宽、峰值 A 主存 |
| 真模型 | 相同权重、量化、tokenizer 与采样条件下核对连续生成和前缀复用。再测长上下文的真实 TTFT、TPOT、排队、SLO 吞吐和容量交点。回放和 CPU 用例只证明对应阶段 |

## 5. 开发机上的两个交叉检查

以下脚本从本工程根目录执行，`research_src` 指向上表的独立源码树。脚本仅运行 CPU 参考逻辑，不编译整套 CANN 或 MemCache。

### C8 行格式与共享跨度编译

在 CPU PyTorch 和 NumPy 环境上，直接加载上游的 `pack_c8_components`、`c8_storage_view` 和 `map_c8_physical_indices`。源为紧凑的 128 行页，目标物理步长 132 行，起始偏移 1 行。该例使用自造的非零层偏移和 HMA 间隙，以便检测写错地址。

~~~bash
python3 -B - <<'PY'
import runpy
import torch
from hisparse_onload.layout import RowLayout, compile_spans
c = runpy.run_path("research_src/vllm-ascend/vllm_ascend/hisparse/c8.py")
n, b, stride, w = 256, 128, 132, 656
raw = torch.arange(n * 512).reshape(n, 512).to(torch.int8)
rope = torch.arange(n * 64).reshape(n, 64).to(torch.bfloat16)
scale = torch.arange(n * 4).reshape(n, 4).to(torch.float32)
packed = c["pack_c8_components"](raw, rope, scale)
assert packed.shape == (n, w)
storage = torch.full((1 + stride + b + 1, w), 73, dtype=torch.int8)
cache = torch.as_strided(storage, (2, b, w), (stride*w, w, 1), storage_offset=w)
view, page_rows, stride_rows, cap = c["c8_storage_view"](cache)
ids = torch.tensor([[-1, 0, 127, 128, 255, 256]], dtype=torch.int32)
physical = c["map_c8_physical_indices"](ids, page_rows, stride_rows, cap)
assert physical.tolist() == [[-1, 0, 127, 132, 259, -1]]
src, dst = RowLayout.linear(b, w), RowLayout.linear(b, w, stride*w)
pairs = [(255, 0), (128, 127), (127, 128), (0, 255)]
spans = compile_spans(src, dst, pairs, packed.numel(), view.numel())
target = view.view(torch.uint8).reshape(-1)
for a, d, k in spans.tolist():
    target[d:d+k] = packed.reshape(-1)[a:a+k]
expected = torch.full_like(storage, 73)
for (r, _), p in zip(pairs, physical[0, 1:-1].tolist(), strict=True):
    expected[1+p] = packed[r].view(torch.int8)
assert torch.equal(storage, expected)
print("PASS", physical.tolist(), "copied bytes", int(spans[:, 2].sum()))
PY
~~~

实测结果为 `PASS [[-1, 0, 127, 132, 259, -1]] copied bytes 2624`。比较完整 backing storage，包含未写行、页间空洞和两端哨兵。此项只验证字节寻址，不包括量化数值误差、设备内核、映射可达性或模型精度。

### MemCache 的地址范围跟踪

直接包含该快照的独立区间表头文件，验证同一 blob 内的 576 B 子范围、跨对象越界、零长度、整数溢出与删除后的查找。

~~~bash
tmp=$(mktemp -d)
nice -n 15 c++ -std=c++17 -O0 -I research_src/memcache/src/memcache/csrc/common \
    -x c++ -o "$tmp/check" - <<'CPP'
#include "mmc_interval_map.h"
#include <cassert>
int main() {
    MmcIntervalMap<int> t;
    assert(t.Add(4096, 9216, 1));
    assert(t.Add(4096 + 9216, 9216, 2));
    assert(t.Query(4096 + 6 * 576, 576) && *t.Query(4096 + 6 * 576, 576) == 1);
    assert(!t.Query(4096 + 9216 - 1, 2));
    assert(!t.Query(4096, 0));
    assert(!t.Query(UINT64_MAX - 1, 16));
    assert(t.Remove(4096, 9216));
    assert(!t.Query(4096 + 6 * 576, 576));
}
CPP
"$tmp/check" && echo PASS
~~~

CPU 示例实测通过。它只验证范围表语义，尚未运行 MetaService、lease RPC、设备注册、RDMA/URMA 或基于 GVA 的真实传输。
