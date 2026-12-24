# vLLM HiSparse · 一个请求从准入到第 128 步

**版本说明**　本文固定在 NR 基线。已实现的 P/D 方案见[本轮设计](pd-runtime.md)与[现场复核](pd-results.md)。

**读路径的入口是一份已建立的本地请求状态。** 给定一个请求和当前层，执行进程必须能回答两件事。所选行是否已在 GPU 上可读？若没有，用哪个有效的源页、哪个偏移把它填回哪个设备槽？仅创建 `HiSparseConnector` 或取得 `HiSparseStore` 句柄都不足以回答。

本章跟踪固定版本 vLLM `2aa0802ddf40`、onload_tests `93a38cbe3195`、DataSystem B089 `2833f598de7e` 与主线 `27b504399e37`。原生对照取该 vLLM 分支的共同祖先 `9d96fcd5760a`。采用单 rank、非推测、MLA、独立 HiSparseConnector、`joint` 前缀和内存对象。数据经本机 DRAM 进入 GPU。机 A 运行推理及本地 DS Worker，机 B 保存数据。下文用“执行进程”指 vLLM Worker，用“A、B Worker”指 DS 服务。

主例用 214 个 prompt token、每单位 64 行、每行 584 B、一个源层 `L` 和一个索引层 `I`。这些是可核算的线性布局参数。第 1 至 128 步每步给历史增加一行。源码路径按实际模型描述，数值由单独的 CPU 用例验证。文末列出两者的差别。[跨机 P/D 交接](pd-handoff.md)另章说明。

## 第一轮之前必须具备的状态

### 谁持有数据，谁持有句柄

| 使用者 | 必须已有的输入 | 实际持有对象和产出 | 缺少时的处理 |
|---|---|---|---|
| 调度器 | `Request.request_id`、prompt、`num_computed_tokens`、各缓存组布局和容量 | `KVCacheManager` 分配本机块。`HiSparseCoordinator` 跟踪哪些页有主机后备、哪些设备页能释放。`PrefixScheduler` 只在联合前缀模式下查询外部历史 | 无命中则执行 prefill。无法分配时不能假设已导入 |
| 执行进程的连接器 | 调度下发的块号、前缀命令、驻留增量、复制与释放指令 | `HiSparseConnectorWorker` 将本机张量、`HiSparseCacheHandle`、`SourceLayer` 及可选 `PrefixWorker` 绑定在一起 | 角色不齐或来源失效时返回导入失败。不得继续使用未填充块 |
| 模型和索引组 | 可用的 indexer KV、当前查询、请求到状态槽映射、主 KV 驻留表和热槽 | indexer 给出逻辑 top-k。`HiSparseRuntime` 生成物理 attention 索引及真正缺行的搬移计划 | 索引数据不全时无法靠主 KV 的地址推导 top-k |
| 每层页源 | 正在使用的本机源块号及该块的行有效范围 | `SourceLayer.pages[a] → Page(ref, transfer, valid, owner, binding, users)`。未镜像的行还须由 GPU 保持有效 | 不允许把空块、未写行或新请求复用的旧槽当作命中 |
| 共享适配层 | 本层页引用、布局、源与目的行对 | `PageTransfer.store` 持有 SDK 对象。适配层生成区间，借用可读视图并调用复制算子 | 窗口不足时按条件拆批，出现未知完成时保留资源并终止消费 |
| DataSystem SDK | 已认证的客户端、命名空间、读策略与窗口预算 | `HiSparseStore._reader / _writer / _native_reader`，以及窗口、在途表、读写租约。真实 `KVClient` 由 SDK 侧访问 | 客户端、会话或授权异常由 SDK 和 Worker 处理。模型层不保存远端指针 |

**请求连续可读的条件**是对当前可访问历史中的每一层，每一个可能被选中的位置，要么有仍有效的设备副本，要么能由本地源块找到有效的页引用和行。索引组还必须就绪。这个条件不要求把全部主 KV 先读到 D 机的 DRAM，也不保证所有数据已在 DS 中持久化。

### 引擎初始化和请求准入是两件事

```mermaid
flowchart TB
  CFG["VllmConfig · KVCacheConfig"] -->|"role = SCHEDULER"| S["HiSparseConnectorScheduler"]
  S -->|"bind_kv_cache_manager → get_hisparse_coordinator"| CO["HiSparseCoordinator"]
  S -->|"joint · open_store(host_only=True)"| PS["PrefixScheduler.store"]
  CFG -->|"allocate_hisparse_kv_caches"| H["HiSparseHostPool"]
  H -->|"open_source_pool → PageSourcePool.open"| P["PageSourcePool"]
  P -->|"open_store → PageTransfer(store)"| TX["PageTransfer"]
  P -->|"bind_hisparse_kv_caches → bind_layer"| SL["SourceLayer · 每层一个"]
  SL -->|"public / Page.transfer"| TX
  CFG -->|"role = WORKER"| W["HiSparseConnectorWorker"]
  W -->|"register_kv_caches → bind_prefix"| PW["PrefixWorker"]
  PW -->|"sources[layer]"| SL
  TX -->|"store / for_store(private.store)"| DS["执行侧 HiSparseStore"]
```

1. 调度进程创建调度角色的 connector，在 `bind_kv_cache_manager` 绑定 manager 已有或新建的协调器。联合模式另外建立 `PrefixLayout`、`PrefixScheduler`。调度侧 `host_only=True` 用于前缀发现，不建立原生 READ 数据会话。
2. 执行进程创建 Worker 角色的 connector。缓存分配时，`HiSparseHostPool.__init__ → open_source_pool → PageSourcePool.open` 检查平台和配置，构造 `PageTransfer(store)`、`HostPlanExporter` 与共享 `TransferGuard`。`bind_layer(host_cache)` 从形状、dtype 得到容量、行数和行宽。外部后备张量是逻辑布局，不能把它的指针交给 DMA。
3. `register_kv_caches` 收集每层 handle。联合模式要求实际的 `SourceLayer`，用 `bind_prefix → PrefixWorker.bind_if_joint` 将 indexer 张量和主 KV 页源按层名关联。模型侧的 `HiSparseCacheHandle` 通过 runtime 调用页源协议，不接收 `KVClient`。
4. `hisparse_onload.bridge.open_store` 在调用进程内分别执行 `client = KVClient(**params)`，再调用 `client.init()`，构建 `HiSparseStore(reader,window_bytes,owner_client=writer,...)`。两个进程各自构造 SDK，不共享 Python 地址。配置中的 `owner` 表示目标 Worker 端点，无独立 owner 服务。

| 配置入口 | 字段如何传递 | 生效边界 |
|---|---|---|
| `kv_connector_extra_config` | `hisparse_source_provider="pages"`，`hisparse_source_store` 传给 `open_store`，`hisparse_indexer_mode="joint"` | 外部联合前缀要求启用前缀缓存、`eager_host_mirror=True`，source 与 indexer 为仅有的可传输组。外部页源默认要求 eager，显式 piecewise 仍禁止把主机 I/O 放入图内 |
| `hisparse_source_store` | `local` 和 `owner` 选 A、B 的连接参数。`client_options` 为公共选项，`namespace` 区分对象空间，`window_bytes` 限制读写窗口 | 原生 READ 要求不同的显式端点、匹配的传输池配置、内存对象和 staged。示例用 `integrity_mode="standard"`、`packed_intervals=True` |
| `native_read_mode` | `worker` 由 A 发 READ，`client` 由执行进程的 DS Client 发 READ，`off` 走普通读取 | 直读还要求 `native_read_trusted=True` 和 B 允许可信客户端。两个原生模式都保留本地 `_reader`。配置拼写与预算见[实现说明](implementation.md) |

定位以 vLLM 仓库为根。下文 `H/` 表示 `vllm/v1/hisparse/`，`C/` 表示 `vllm/distributed/kv_transfer/kv_connector/v1/hisparse/`。入口为 `C/connector.py:265–362`、`C/worker.py:244–323`、`H/runtime.py:268–335`、`H/binding.py:174–249,409–432`、`H/source.py:17–103`、`H/external_source.py:435–513`。共享层为 `onload_tests/hisparse_onload/bridge.py:65–234`。

## 准入 · 从一条 Request 得到可以读取的 Page

先区分两个身份。`rid` 只索引这次运行的请求状态，`page_key` 标识一个兼容的公共前缀单位。即便两个进程知道相同的 `rid`，本地分配的块号、页表和私有作用域仍相互独立。

### 请求字段如何进入清单查询

| 调用与位置 | 输入 | 处理 | 输出及下游使用 | DS RPC |
|---|---|---|---|---|
| `Scheduler.schedule → _get_local_prefix_cache_hit` | `Request.block_hashes`、可命中上限、各组缓存 | `KVCacheManager.get_computed_blocks → find_longest_cache_hit → BlockPool.get_cached_block`。当前无已算历史时先查本机，交给 connector 前扣掉未对齐的块尾 | `block_aligned_local → computed`。示例为 0 | 无 |
| `HiSparseConnector.get_num_new_matched_tokens → PrefixScheduler.match` | `request.prompt_token_ids`、`cache_salt`、`computed`、layout | `U=lcm(source_rows,index_rows)`。用模型和布局身份、salt 初始化摘要，按小端 uint32 token 累积，每个完整单位生成一个键。`keys[rid]` 缓存元组 | 候选 `keys[computed//U : get_max_cache_hit_length(num_prompt_tokens)//U]`。跳读、不兼容、未对齐或无候选直接返回零 | 生成键无 RPC |
| `matched_pages → store.resolve(candidates)` | 3 个候选键，要求角色集合 `layout.shards` | SDK 去重，按清单键批量探测并读取已存在的 JSON，再恢复输入顺序。框架遇空项或角色不全停止 | `matches[rid]=(0,3)`，返回 `(192,True)`。前者为新增 token 数，后者表示需异步加载 | 有候选时可有多次。B089 走 QuerySize，主线内存对象走 Exist，存在的清单再 Get |
| `update_state_after_alloc → PrefixScheduler.allocate` | `blocks.get_block_ids()` 的各组本机编号，`matches[rid]` 与键序列 | 以单位序号切出两组块号。已在本地的前段只验证，标记 `verify_only` | `loads[rid] → commands → HiSparseConnectorMetadata.prefix_loads[rid]`。另在分配期间登记待导入长度 | 本地分配，调度到执行进程传控制消息 |
| `start_load_kv → start_step → PrefixWorker.load → _load_request` | `PrefixPage` 列表，本地 indexer 张量、source 层 | 复核请求、位置连续性。`PrefixLookup → resolve_snapshot → retain` 取得逻辑引用。逐单位核对角色，验证已有历史。`gather_batch(_index_reads)` 导入索引，再 `_bind_sources → bind_public` | `indexers[I][index_block]` 有效，`sources[L].pages[source_block]` 有可读引用。`finished_recving / failed_recving` 反馈调度器 | 可重新 Get 清单、增引用、复核依赖、读取索引。仅绑定 source 不读整份主 KV |
| `update_connector_output → finish_host_import` | `_pending_import_tokens[rid]`、导入结果、请求是否仍存活 | 成功后标记已同步完整页，按策略安排尾页恢复与历史提升。错误不能当成有效设备页 | 调度器据此推进 prompt 剩余计算。恢复命令可能提前访问源页 | 状态更新本地，后续恢复和计算可触发读写 |

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant X as 调度侧 Store
    participant W as PrefixWorker
    participant Y as 执行侧 Store
    participant L as SourceLayer
    S->>S: get_computed_blocks → computed = 0
    S->>X: resolve([K0,K1,K2])
    X-->>S: 3 × dict[role,ObjectRef]
    S->>S: allocate → loads[D] → commands
    S->>W: prefix_loads[D] · 本机块号
    W->>Y: resolve_snapshot → retain(K0…K2)
    Y-->>W: LogicalRef[role]
    W->>W: PageTransfer.gather_batch(_index_reads)
    W->>Y: acquire 索引对象
    Y-->>W: ReadLease → 复制到 index_blocks
    W->>L: bind_public(17,ref,binding)
    W-->>S: finished_recving → finish_host_import
    S->>S: schedule · prefill [192,214)
```

`resolve` 这里回答“候选清单存在吗”。执行端还要拿到活的依赖引用。`resolve_residency` 则是每步 GPU 上的驻留判定。三个动作不可合并为“一次 resolve 后连续 128 次无 RPC”。

### 准入的本地调用和远端接收点

```text
Scheduler.schedule → _get_local_prefix_cache_hit
  → HiSparseConnector.get_num_new_matched_tokens → PrefixScheduler.match
  → _keys → PrefixLayout.keys → matched_pages → HiSparseStore.resolve
  → _resolve_unique → _read_records → _present
B089  KVClient.query_object_sizes → ObjectClientImpl::QuerySize
      [QuerySize RPC 到 A] WorkerOCServiceImpl::QuerySize
      → WorkerOcServiceGetImpl::QuerySize → QueryMetadataFromMaster
      [QueryMeta 到 Master] MasterOCServiceImpl::QueryMeta
      → OCMetadataManager::QueryMeta → QueryMetaFromMetaTable → SelectObjectLocation
主线   KVClient.exist → ObjectClientImpl::Exist → ExistHandler::Run
      [Exist RPC 到 A] WorkerOCServiceImpl::Exist → WorkerOcServiceGetImpl::Exist
      本地不能确认的键 → BatchExists
命中   KVClient.get → 普通 Get → 清单 JSON → _manifest_refs → ObjectRef.from_dict
调度   allocate_slots → update_state_after_alloc → allocate → commands
执行   start_load_kv → start_step → PrefixWorker.load → _load_request
      → PrefixLookup → resolve_snapshot → _ResolvedPages.retain → _hold_keys
      → increase_refs → GIncreaseRef → _validate_retained
      → _index_reads → gather_batch → _bind_sources → bind_public
反馈   get_transfer_results → prefix.drain → finished_recving / failed_recving
      → update_connector_output → finish_host_import
```

普通 `resolve` 先去重后恢复输入顺序，`_read_records` 每 1,000 个不同键分批探测。执行侧 `resolve_snapshot` 可利用启用且仍有持有者的活跃清单表。`retain` 持有依赖并复核，首次增加全局引用可能经 A 再到 Master。探测成功后若对象消失，要按失败处理。这里不会为每个 token 做一次远端目录查询。

定位见 `vllm/v1/core/sched/scheduler.py:1274–1313`、`vllm/v1/core/single_type_kv_cache_manager.py:3216–3239`、`H/external_prefix.py:41–231,246–491` 与 `C/connector.py:227–249,475–533`。

### 第三个单位如何装入 D 的块 17

```python
# 对应源码逻辑的伪代码，省略错误回滚和异步完成
K0, K1, K2 = layout.keys(tokens[:214], cache_salt)
page = PrefixPage(key=K2, source_blocks=(17,), index_blocks=(43,),
                  request_id="D", position=2, verify_only=False)
hold = lookup.retain(page.key)
binding = PrefixBinding(hold)
index_ref = hold["index/I/0"]
source_ref = hold["source/L/0"]
# _index_reads 为 index_ref 装配 D 端 indexers["I"] 的块 43
transfer.gather_batch(index_reads)
sources["L"].bind_public(17, source_ref, binding)
```

| 字段 | 在本例中的值与含义 | 后续哪一步读取 |
|---|---|---|
| `PrefixLayout.source_id / index_id`，`sources / indexers` | 各自的分配组 ID 与层名集合。`source_rows=index_rows=64`，所以每单位每层恰一块 | `layout.page` 从各组已分配 ID 切片。两个块长不同时会有多个角色，不能假定 1∶1 |
| `PrefixPage.key / position / request_id` | `K2` 由前 192 个 token 累积生成，逻辑位置 2，请求 D。该清单只管理 `[128,192)` | `_load_request` 核对次序，用 key 查清单。`position` 不能直接用作本机块号 |
| `source_blocks / index_blocks / verify_only` | D 端分配 `(17,) / (43,) / False`。角色尾号 `0` 是该联合单位内的块序号 | `_index` 对 tensor 按块切片。`_bind_sources` 将角色引用安装到主 KV 本地块 17 |
| `PrefixBinding.shards / readers` | 一个 `LogicalRef` 加本地持有者数。`bind_public` 增持，安装过程中临时持有者在完成后释放 | 绑定引用随源页存活。最后一个使用者退出后释放 DS 逻辑引用 |
| `Page.ref / transfer / valid` | `source_ref`、能在相应作用域读取它的 `PageTransfer`、64 位全有效掩码 | 之后按 `pages[17]` 查对象和布局，`valid & (1<<i)` 先于读请求 |
| `Page.owner / binding / users` | 公共页由 binding 保活，私有页由 `PrivateRequest` 管理。`users` 记录引用该 Page 的本地块别名数 | `clone / _replace / release` 操作本机别名。不能以 `users` 替代 DS 引用、数据租约或 GPU 完成事件 |

D 端前三个逻辑单位对应源块 `[11,4,17]`、索引块 `[41,42,43]`。生产端的源块原为 `[2,4,6]`。两边共享的是不可变对象身份。若只知道 `K2`，无法从它枚举 `K0` 与 `K1`。键和值的完整格式见[请求索引](catalog.md)。

### 最后 22 行决定能否进入 decode

在 CPU 对照中，生产端用 `SourceLayer.mirror` 写入 214 行，再用 `PrefixWorker.flush → _publish_candidate` 发布 3 个完整单位。生产端块 8 的 22 行已经写入私有对象。D 的 `PrefixWorker.load` 成功，导入了 192 行。此时两端仍可访问同一批模拟存储对象，但 D 的 `pages[9]` 尚不存在。对该块直接调 `gather` 得到 `KeyError(9)`。这证明对象仍在并不等于接收端拥有其绑定。

普通前缀复用继续计算后缀。示例用已知测试字节模拟后缀计算后的主 KV，执行 `mirror(data, [(192, 9*64, 22)])`。D 得到自己的私有对象，`pages[9].valid = (1<<22)-1`。读第 22 号页内行仍被拒绝。生产侧释放私有对象后，D 继续运行。真实引擎还会生产剩余 indexer 状态，测试没有执行这一步的模型计算。

**若 D 必须直接续接 P，不能把这个 192 行的成功返回当作完整 214 行交付。** 必须显式交付后缀主 KV、索引数据与有效长度，或由框架选择一致的重算路径。当前 vLLM DS 外部页源未接通这种完整交接。

## 每步开始 · 把请求映射到当前批次

调度器掌握逻辑分配和迁移，执行进程掌握张量与分片引用。请求可在批内换行。同一请求的持续驻留状态不能只用本步的批内序号索引。

| 真实字段 | 谁写、以什么为键 | 下游如何使用 |
|---|---|---|
| `manager.req_to_blocks[rid][q]` | 每个缓存组按请求维护 `list[KVCacheBlock]`。`block_id` 为本组编号，0 是空块 | 位置 `q` 在源组、设备组、索引组分别解释。源组编号形成执行端 host 块表。完整分配记录不能替代设备实际驻留 |
| `HiSparseCoordinator.request_states[rid]` | `_HiSparseRequestState.host_synced_pages` 记主机后备完整页，`num_host_synced_prefix_pages` 记连续边界。`in_flight_transfers[q]` 指向传输 ID，`pending_publication` 暂存待发布状态 | `pinned_host_synced_pages` 尚持设备引用，`released_pages` 已交还分配引用但仍可能命中。`gpu_copies_recorded_up_to / pages_to_revive` 管理可复用 GPU 副本的登记和恢复范围 |
| `synced_pages / stale_pages` | 前者表示已向执行端同步驻留信息的页边界，后者记录边界内又发生变化的页 | `take_residency_updates → residency_updates[rid]`。这个“同步”指驻留表增量，与 `host_synced_pages` 的数据备份完成分开 |
| `HiSparseResidencyUpdate.pages / block_ids` | 页号列表和按设备组排列的等长块号列表 | `update_hisparse_residency` 通过当前 `request_ids` 得到批内行，再用 `request_state_indices` 取状态槽，写入 `residency[group,s,q]`。块号 0 表示需查主机来源 |
| `HiSparseConnectorMetadata.command.page_transfers` | 每项含 `transfer_id, host_block_id, device_block_ids, is_restore` | `start_step` 执行 restore，普通迁移在 forward 后处理。`enqueued_transfer_counts / completed_transfer_counts` 按 ID 聚合，更新 `pending_transfers` |
| `host_cow_copies / host_block_ids / released_sources` | 调度器给出写时复制、需失效处理的块和可释放来源 | Worker 先释放旧来源，再进行复制和导入。CoW 完成用 `completed_host_cow_dst_ids` 确认。`SourceLayer.clone` 使别名指向同一 Page |
| `prefix_loads / prefix_saves / finished_prefix_requests` | 分别是 `rid → tuple[PrefixPage]`、待发布单位元组、结束的请求 ID | `load / flush` 和清理 `verified_pages`。常规 decode 不重新发布 prompt 以外的行 |
| `row_mirrors[rid] / all_context_pages_on_device` | 每项 `HiSparseRowMirror(source_starts,destination_start,num_rows)` 表示各设备组连续源行起点、主机逻辑行起点与长度。布尔字段表示本批上下文是否全在设备 | `_set_row_mirrors` 为写回准备行对。布尔字段只在真实设备表可用等条件下允许跳过 CPU 计划导出 |

```text
Scheduler.schedule
  → HiSparseConnector.build_connector_meta
  → HiSparseConnectorScheduler.build_connector_meta
  → HiSparseCoordinator.take_residency_updates
  [vLLM 批次控制消息，非 DS Get]
  → HiSparseConnector.start_load_kv → HiSparseConnectorWorker.start_step
  → _release_source_blocks → _copy_host_blocks → prefix.load → _restore_pages
  → 按本批请求设置状态槽并应用驻留增量
```

上述调用按发生条件列出。`start_step` 内的导入、恢复、释放可触发存储操作。仅把驻留增量写入设备不访问 DS。源码见 `H/coordinator.py:49–86,436–489,704–735,1003–1067`、`H/types.py:6–43`、`H/runtime.py:1265–1300`、`C/connector.py:61–91,138–249,475–533`、`C/worker.py:488–559`。

## 一层 top-k 如何定位到具体字节

### 从第 2 列的 174 到热槽 65

第 1 步选中 `[171,174,182,183,5,192,213]`。为看清查找关系，先假设这些历史行没有完整设备页且热槽为空。示例中的块号由测试指定，GPU 内核在生产运行时自行选择槽位。以下均用零起点，`t` 为查询行，`c` 为候选列。

```mermaid
flowchart TB
  P["logical_topk_indices[t,1] = 174"] -->|"req_id_per_token[t] → r"| R["本微批请求行 r"]
  R -->|"request_state_indices[first+r] → s"| S["状态槽 s"]
  S -->|"device_handle.block_table[s,p//Bd]"| V{"设备块 b > 0"}
  V -->|"是 · b × Bd + p % Bd"| AT["physical_topk_indices[t,1]"]
  V -->|"否 · host_block_table[first+r,2]"| H["源块 a = 17"]
  H -->|"g = a × 64 + 46"| G["源行 g = 1134"]
  G -->|"device_global_indices[s,j] == g"| HOT{"热槽命中"}
  HOT -->|"是 · store_hot_index"| AT
  HOT -->|"否 · lru_slots → hot_block_table"| D["目标 d = 65"]
  D -->|"store_hot_index(d,stride)"| AT
  D -->|"MissRows · (1134,65)"| X["SourceLayer.gather"]
  X -->|"divmod(1134,64) → pages[17]"| O["Page · valid 位 46"]
  O -->|"compile_spans · 46 × 584"| Y["ref.key · (26864,584)"]
  Y -->|"acquire_staged → RangeMap.offset"| Z["lease.view + 584"]
  Z -->|"gather_rows · dst + 37960"| RD["槽 65 · 本层完成事件"]
  AT -->|"physical_topk"| A["FlashMLA"]
  RD -->|"wait_for_staged_swap"| A
```

图按选择数据源的优先级绘制。CUDA 的 `translate_topk_entry` 实际先取主机块表构造 `g`，再取设备块表计算 `device_row`。`resolve_position` 优先采用有效的设备行，设备与源行都无效时写入 -1。读 GPU 上的主机块表不需要访问 CPU 或 DS。

这张图中有三种行号。`p=174` 是请求内逻辑行，`g=1134` 是本机主机池的逻辑行，`d=65` 是本层热区的物理行。缺行计划已经携带 `g`，`SourceLayer.gather` 不会用 `p` 或 `rid` 到 DS 询问哪一页。

| 实际输入 | 本地处理 | 输出及去向 |
|---|---|---|
| `logical_topk_indices[T,K]`，`req_id_per_token[T]`，`num_valid_rows` | 先过滤无效查询与位置。微批起点 `first=request_offset`，`r=req_id_per_token[t]`，`s=request_state_indices[first+r]` | `first+r` 用于本批块表，`s` 用于跨步保留的设备驻留状态。无效列填 `-1` |
| 设备表、源表及行数 `Bd,Bh` | 优先设备块。无驻留时 `q,i=divmod(p,Bh)`，`a=host_block_table[first+r,q]`，要求正块号 | `g=a*Bh+i`。本例 `q=2,i=46,a=17`。空块不能参与读 |
| `device_global_indices[s,j]` 和 `lru_slots[s,*]` | 组内按源行身份复用已有槽，合并重复需求，防止本步仍使用的槽被替换。`h=hot_block_table[first+r,j//Bt]` | `d=h*Bt+j%Bt`。热区 attention 索引为 `(d//Bt)*attention_block_stride+d%Bt`。本例步长等于 64，生产张量可能有额外跨度 |
| `MissRows.source / destination / counts / storage` | int32 连续存储依次容纳源矩阵、目的矩阵、每个查询的有效计数。`HostPlanExporter.decode` 只保留计数内的非负行对 | `[(g,d),…]`。只有启用请求亲和性才附加状态槽。物理 attention 索引保留原列顺序，缺行列表按需压缩 |
| `SourceLayer.pages[a]` | `divmod(g,Bh)` 还原块号和行号，校验容量、`Page.valid`、目的槽冲突。按 `(block,request_slot)` 组织行对 | `(page.transfer, request_id_or_None, item)` 进入 `gather_scoped`。若是 `PrivateTail`，直接用尾页读接口。可选 request_id 在典型路径取状态槽字符串，不能当成全局请求身份 |

### 每组只做一次驻留判定，每层分别取 KV

```python
# 伪代码。省略 CUDA 流的具体调用，保留依赖和错误边界
for step in range(1, 129):
    start_step(connector_metadata)
    for group in index_groups:
        topk = indexer(query, indexer_kv)
        physical_topk, miss_rows = hisparse_resolve_residency(topk, tables)
        pairs = leader.prepare_misses(miss_rows, req_id_per_token=rows,
                                      state_indices=state_indices)
        for layer in group:
            layer.external_source.gather(layer.hot.cache, pairs)
            layer._mark_staged(group.copy_stream)
            layer.wait_for_staged_swap()
            attention(layer.physical_kv_cache, physical_topk)
    finish_forward()
```

实际代码由层执行触发。`HiSparseRuntime.resolve_residency` 在 leader 进入 `_resolve_and_stage_group`，`_launch_residency_kernel` 将 `MissRows` 存入 `external_plans[_ubatch_key()][start,stop]`。第一次 `_swap_rows` 将其换成 Python 行对列表。若 `prefetch_decode_group` 为真，复制流先为 follower 一并发起搬移，否则 follower 走 `_stage_this_layer`。不同层使用各自的 `pages[a]` 和目的张量。共享计划不意味着共享各层字节。

一般路径中，packed 导出会同步复制一份计划到 CPU，compact 路径筛选后导出。若设备表存在、调度保证 `all_context_pages_on_device` 且快速路径开启，`try_device_only` 用异步断言检查计数并令计划为空。单凭某步热槽全中无法推断 CPU/GPU 没有同步。`check_host_io` 拒绝在 CUDA Graph 捕获内部执行主机 I/O。

```text
FlashMLA 稀疏后端 → convert_logical_to_physical_topk
  → HiSparseCacheHandle.resolve_residency → HiSparseRuntime.resolve_residency
  → _resolve_and_stage_group → _launch_residency_kernel
  → cache_ops.hisparse_resolve_residency                [CUDA]
  → _swap_rows → SourceLayer.prepare_misses → HostPlanExporter.decode
  → SourceLayer.gather → gather_scoped → 按页取回并复制
  → _mark_staged → wait_for_staged_swap → _bf16_flash_mla_kernel
```

定位见 `vllm/v1/attention/backends/mla/index_group.py:229`、`flashmla_sparse.py:1047,1633`、`H/runtime.py:983–1227,1441–1465`、`H/plan_export.py:16–160`、`H/external_source.py:326–431`、`csrc/hisparse_kernels.cu:208–287,352–760`。

## 适配层 · 将页内行对变成一次批量读

`onload_tests/hisparse_onload` 是执行进程内的共享库。本例没有额外的 issuer 或 owner 进程。它知道如何把布局、行号和完成事件拼起来，不负责给请求分块、选出 top-k 或决定分布式对象的权威位置。

### 第一步实际发出的区间

| 源块及类型 | 请求位置 `p` | 页内 `i` | `(对象内偏移,字节数)` | 目标行 `d` |
|---|---|---|---|---|
| 17，公共 | 171、174、182、183 | 43、46、54、55 | `(25112,584), (26864,584), (31536,1168)` | 64、65、66、67 |
| 11，公共 | 5 | 5 | `(2920,584)` | 68 |
| 9，私有 | 192、213 | 0、21 | `(0,584), (12264,584)` | 69、70 |

三个对象共 6 段，7 行合计 4,088 B。第 54、55 行相邻，合为一段。第 43、46 行之间的间隙不读。第 46 行的原始偏移为 `26864`，在**块 17 自己的紧凑视图**中只需跳过前一个 584 B 区间，目标在 `65*584=37960`。使用 `lease.view + 26864` 会越过这份紧凑视图。

### 字段级装配和所有权

| 结构与 API | 输入和处理 | 输出、使用者与失效条件 |
|---|---|---|
| `PrefixLookup(store,keys)` | `_keys` 保序去重，`_snapshot` 为 SDK 的 `resolve_snapshot` 结果。`manifests()` 取角色表，`retain(key)` 取得逻辑引用 | 用于准入、发布复核。快照不能代替持有依赖，也不会常驻 128 步当页表 |
| `PageTransfer / for_store(store)` | 根实例保存 `store,read_policy,scoped_reads,mapped,staged_cache,tail_pool`。私有写入派生实例换成私有 store，复用会话相关资源 | 页源和页引用同时保存读者。只拿 `ref.key` 而丢掉作用域，无法执行合法的私有读 |
| `item=(ref,raw,src_layout,dst_layout,pairs)` | `raw` 是该层目标张量的字节视图，保留层起点与块步长。`pairs=[(i,d)]`。`RowLayout(page_rows,page_bytes,segments)` 中每个 `Segment(offset,stride,length)` 指定段在块中的起点、跨行步长和长度 | `compile_spans` 产生 `(x,y,n)`，分别为对象偏移、目的偏移、长度。`y=(d//Bdst)*dst_page_bytes+(d%Bdst)*stride+offset`，仅连续线性布局可简化 |
| `gather_scoped → _domain → _read_chunks` | 相邻的同一传输组可合批。共享锁对象仅标识组，未持有它包住整个 I/O。批预算限制每次读项数和窗口占用 | 同一 transfer 和请求走 `_gather_chunk`。共享会话的多个作用域经 `_gather_scoped_chunk → _gather_selected`。其余分开读，读者与输出位置不能串换 |
| `acquire_staged → choose_ranges` | exact 在批内按相同 `ref` 汇总坐标，根据 `sparse_read_granularity` 对齐，再排序合并重叠或相邻范围。`ReadPolicy.mode` 决定整页、稀疏、自动或精确，`max_ranges,max_percent,merge_gap_bytes` 等影响其他策略 | `requests=[(ref,ranges)]`，必要时附同序 `scopes`。数据校验要求可能扩大读取范围。`cold_union` 仅在开启统计后计算字节，不参与请求生成 |
| `_fetch / _cached_fetch` | 有局部读用 `acquire_sparse_reads` 或 `acquire_scoped_sparse_reads`。全页批用 `acquire_read(s)` 或 `acquire_scoped_reads`。显式启用区间缓存时，在可预留预算内扣除已有字节 | `leases` 与输入顺序一致。全命中可跳过数据获取，预算不足允许旁路。不应将一次调用换算为一次网络往返 |
| `RangeMap / CompactSource` | `starts,ends,biases` 描述各段。`offset(x,n)` 二分定位，验证区间完整包含，返回 `x+bias`。`CompactSource._bind` 只替换源偏移 | `_copy_leases` 经分组或逐项复制，`gather_rows` 或批量算子以 `(x′,y,n)` 搬移。等待可安全释放的完成点，再归还 lease。层 ready 事件控制 attention 读取 |

```python
# 同一调用内，chunk[k]、scopes[k]、requests[k]、leases[k] 一一对应
for (g, d) in missing:
    a, i = divmod(g, page_rows)
    page = pages[a]
    require(page.valid & (1 << i))
    by_page[a].append((i, d))
for a, pairs in by_page.items():
    page = pages[a]
    item = (page.ref, raw_dst, src_layout, dst_layout, pairs)
    reads.append((page.transfer, None, item))
gather_scoped(reads)      # 内部按作用域、范围、预算拆分
```

以上伪代码采用无亲和性、无本地尾页的主例。对照 `hisparse_onload/batch_groups.py:26–67`、`bridge.py:276–424,814–957`、`layout.py:12–65,136–194`、`sparse_reads.py:69–106,196–251,270–355`、`range_cache.py:104–135`。

## DataSystem · 页清单、不可变对象和物理读授权

### 存储和索引单位

在应用层，**联合单位**决定公共前缀可见性，**分片对象**是独立存储和固定内存的单位，**字节区间**是实际读请求的单位。DS 的通用对象服务按对象键处理请求，没有 token 到行的模型知识。调用者负责产生兼容的页键和布局。

| 结构与位置 | 关键字段和查找方式 | 何时使用 |
|---|---|---|
| `HiSparseStore`，推理进程或调度进程 | `_scope` 由 namespace 与持久化标志生成。`_reader` 查前缀与普通读，`_writer` 写数据和提交记录，`_native_reader` 按模式选 A 端 client 或连接 B 的 client，off 为空 | 调度与执行各建实例。`_window(limit,used,peak)` 控制借用预算。`_reads` 管理在途请求。`_live_manifests` 是可选的活跃清单缓存 |
| `manifest`，DS 对象 | `S="hs1."+H(namespace)+".m"`，`m=S+".manifest."+H(page_key)`。`H` 为字符串 UTF-8 的 SHA-256 十六进制。值为 `{type:"manifest",page:page_key,shards:{role:ref.to_dict()}}` | `resolve` 按键取角色映射。`publish_manifest` 或 `PrefixCandidate.publish` 选择完整结果。私有尾页没有这一项 |
| `ObjectRef`，清单中序列化，执行端为不可变数据类 | `key` 定位对象，`size` 限定长度，`digest` 为整对象摘要，`durable` 选择持久性，`op_id` 关联提交操作，`chunk_bytes / chunk_digests` 可选。`_binding` 在本地由分块信息派生 | `ref.key` 是后续读的 `k`。不携带本机块号、最新地址或读权限。标准 data3 按对象键与请求范围读。启用 data2 时需考虑校验块对齐 |
| `_ResolvedPages / LogicalRef`，SDK | 前者为 `page_key → 角色表或 None` 的只读快照，后者以 `_shards[role]` 提供 ref，以 `_keys` 记录需归还的引用 | `retain` 增加逻辑持有并复核依赖。`release` 减引用。两者不固定某个 DMA 地址 |
| `_PrivateStore`，SDK | `private_request()` 随机生成 secret 派生私有作用域。`_ops` 为操作号集合，`_active[op_id]` 计数，`_cached_versions` 管理本地版本令牌 | `_check_ref / _enter_op` 防止错域与使用中的回收。私有作用域可按块版本创建，不能根据 `rid` 推导。D 需要自己的授权 |
| `_SparsePlan / _ReadPool._pending`，SDK | `_SparsePlan(ref,ranges,size)` 表示部分读。待处理字典以整页 ref 或完整区间计划为键，值为 `_Fetch(ready,users,buffer,view)` | 加锁预留，完全相同且仍在途的计划可复用。最后一个用户归还后释放预算。相同 ref 的不同区间不能直接当作相同计划 |
| `ReadLease / WriteLease`，SDK | 读租约以 `view` 暴露字节，稀疏读另带 `ranges`，`release()` 在最后一次访问结束后归还。写租约持有 `store,op_id,size,view,_state,_receipt` | 读视图的地址仅在有效期内可用。写状态由 open 进入 committed 或 aborted。`shm_region()` 的映射保护不能代替内容租约 |
| Master、A/B Worker、直读 Client | Worker 鉴权后以 `K=tenant+"$"+k`（无租户时 `K=k`）查表。Master 目录给出地址、版本、大小。B 的 `ObjectTable` 固定对象，`Exports` 记会话授权。代理端 `state.bindings[K]` 或客户端 `bindings[k]` 保存 grant | grant 允许从原分配读取。已知对象键不能替代授权。会话轮换、对象换代、端点变更后重新判定。详见[逐表定义与锁](directory.md) |

### 批次在协议上怎样表达

对第 1 步的六段请求，用 `k17、k11、k9` 表示从三个本机块取得的 `ref.key`。在 `worker` 模式按该顺序组包时，与 `GetReqPb` 字段等价的例子如下。实际实现可按端点和约束重排或拆分，返回后要还原调用方顺序。这里的编号仅便于读者对照上表，协议不传 vLLM 源块号。

```text
object_keys          = [k17, k11, k9]
read_interval_counts = [3, 1, 2]
read_offset_list     = [25112, 26864, 31536, 2920, 0, 12264]
read_size_list       = [  584,   584,  1168,  584, 584, 584]
native_read          = {operation: READ, session: 当前读会话标识}
```

`read_interval_counts` 的前缀和把每个键对应到展平数组的起止位置。对 `k17`，三个区间在结果中占 2,336 B。以该例顺序计算，`k11` 紧跟在 2,336 B 之后，`k9` 在 2,920 B 之后。SDK 对每个对象交付相应视图，页内偏移按各自的 `RangeMap` 换算。Client 直读命中授权时，区间直接在本机组装，不会再向 B 发送这份 READ 控制消息。

| 协议和持有者 | 字段关系及数据结构 | 访问、释放与安全边界 |
|---|---|---|
| `GetReqPb.native_read → NativeReadRequestPb` | `operation` 区分 BIND、READ、RELEASE、CLOSE。`session` 是读会话标识。`client_id / token / tenant_id` 等由 DS 客户端随请求提交 | A 或 B 先鉴权，再按身份与会话取授权表。不能拿推理请求 ID 代替 DS 会话 |
| Master `OCMetadataManager` | 目录经路由找到负责的节点。节点内按键分片，分片中的 TBB 并发哈希表保存 `K → ObjectMeta` | 代理冷键取位置与版本，主线和 B089 的路由不同。主机本地页表无需成为整份目录的分布式副本 |
| B `ObjectTable / Exports` | 对象表按租户键取得受保护的源对象。`Exports` 以 principal、session 及 `K` 保留 `Pinned`，其中有源对象和 `NativeReadGrantPb` | B 先固定源分配，再授权。`urma_info` 给出注册段信息，`version / size / instance_id` 分别用于代次、越界与连接实例检查 |
| `NativeReadReplyPb.grants` 与客户端绑定 | A 按 `K` 保存代理授权。Client 直读按 `k` 保存。代理客户端的 `proxyKeys` 仅跟踪会话键预算 | 物理授权的撤销与 `ReadLease.release` 分开。隔离、超时未排空、跨信任域和硬件访问限制仍需实机验证。不能把“授权已缓存”解读为“远端对象永远不会换代” |

协议定义见 B089 `src/datasystem/protos/object_posix.proto:164–216`。`read_interval_counts` 是按对象分组的区间描述，不规定物理 WR、SGE 或 CQE 数。

### 从一次读调用到数据面

```mermaid
sequenceDiagram
    participant T as PageTransfer
    participant C as 本机 DS Client
    participant A as A Worker
    participant M as Master
    participant B as B Worker
    T->>C: acquire_scoped_sparse_reads → native_read_intervals
    alt worker
        C->>A: Get(READ, session, keys, intervals)
        opt 有未授权对象
            A->>M: QueryMeta(cold)
            M-->>A: address, version, size
            A->>B: BatchGetObjectRemote(BIND)
            B-->>A: Pin → grants
        end
        A->>A: Execute → UrmaReadRanges → WaitNativeReads
        A-->>C: GetRspPb.objects[0] → SHM
    else client
        opt 有未授权对象
            C->>B: Get(BIND, session, cold)
            B-->>C: Pin → grants
        end
        C->>C: PullNativeRanges → Execute → WaitNativeReads
    end
    C-->>T: _compact_read → ReadLease(view,ranges)
    T->>T: _copy_leases → wait → release
```

图中 `C` 包括 SDK 和其 C++ 客户端。两种 READ 都由 A 机发起，字节来自 B 原分配。地址计算为 `grant.urma_info.seg_va + seg_data_offset + x`，目标是 A 共享窗口或执行进程自身的注册窗口。`x` 是对象内偏移，`x′` 是读完后在紧凑结果里的位置。物理授权可复用，紧凑窗口地址每次按返回视图计算。

```text
执行进程 Python
  HiSparseStore.acquire_scoped_sparse_reads → _acquire_sparse_reads
  → _check_read_scope → _check_ref → _read_plan → _reserve_scoped_reads
  → _ReadPool.reserve → acquire_batch → _fetch_batch → _load_sparse_batch
  → _read_intervals → _read_interval_batch → _native_batch
  → KVClient.native_read_intervals → _read_packed_intervals
执行进程 C++
  NativeIntervals → ObjectClientImpl::ReadNativeIntervals → BuildPackedRead
  → 检查 session、注册身份、预算
worker 模式
  NativeReadRpc(READ) → ClientWorkerRemoteApi::Get
  [Get RPC 到 A] WorkerOCServiceImpl::Get → WorkerOcServiceGetImpl::Get
  → Authenticate → GetPacked → HandleNativeRead → ReadNativeWindow
  若冷键 → BindNativeSources → QueryMetadataFromMaster
    [QueryMeta 到 Master] MasterOCServiceImpl::QueryMeta → OCMetadataManager::QueryMeta
    → QueryMetaFromMetaTable → SelectObjectLocation
    [BatchGetObjectRemote 到 B] WorkerWorkerOCServiceImpl::BatchGetObjectRemote
    → BatchGetObjectRemoteImpl → ApplyPeerReadLease → Exports::Apply → packed::Pin
    返回 A → CheckGrant → state.bindings.emplace
  A → native_read::Execute → UrmaReadRanges → WaitNativeReads → AddShmUnit
  返回 Client → ValidShmWindow → SetShmObjectBuffer → GetReadMapping
client 模式
  PullNativeRanges → MatchRegistration → bindings.count
  若冷键 → NativeReadRpc(BIND)
    [Get RPC 到 B] WorkerOCServiceImpl::Get → Authenticate → GetPacked
    → HandleNativeRead → nativeExports_.Apply → packed::Pin → CheckGrant
    返回 Client → CheckGrant → bindings.emplace
  Client → GetMemoryBufferHandle → native_read::Execute → UrmaReadRanges → WaitNativeReads
两支共同返回
  _PackedIntervalBuffers → _compact_read → ReadLease → RangeMap.offset
  → gather_rows 或批量复制 → Completion.wait → 归还读视图
```

| 本次缺行的状态 | 重新查前缀 | 查询远端位置与控制 RPC | 数据操作 |
|---|---|---|---|
| HBM 完整页或热槽命中 | 否 | 无补行 RPC | 直接用物理索引 |
| 本地 `PrivateTail`，或有效区间缓存完全覆盖 | 否 | 无补行 RPC | 从本地借用对应字节，搬到目标槽 |
| worker，A 尚无授权 | 否 | Client 到 A 的 Get。仅冷键由 A 查询 Master，按来源到 B 绑定 | B 原池 → A 共享窗口 → GPU |
| worker，A 已授权 | 否 | 每个实际下发批仍有到 A 的 Get，复用绑定 | 仍需 READ 未在本地的数据 |
| client，指定 B 尚无授权 | 否 | 直接向 B 发 Get(BIND)，不经 A 查 Master 选位置 | B 原池 → Client 注册窗口 → GPU |
| client，有效授权全部命中 | 否 | 这一批原生数据读无需额外控制 RPC | 本机提交 READ、等待完成和搬移仍有成本 |
| off，本机 Worker 有对象 | 否 | 普通 SDK Get 仍可能走本机 RPC。整页与 packed 路径不同 | 整页可返回 SHM。显式 packed 读可在 Worker 走 `LoadPacked → Pin → Copy` |

表内忽略重定向、重试、预算轮换、分批、并发合并、发布与回收。跨多个 Worker 或 Master 时次数可增加。若某个对象刚写出新版本，即使逻辑页号不变，仍可能需要新授权。`client` 的读会话不能消除前缀查询、索引导入、写入和引用管理各自的操作。

`prefetch(ref,executor=...)` 是 SDK 的整对象异步预取，返回 `Future[ReadLease]`。通常的逐层稀疏主路径直接 acquire。组内复制流提前搬移 follower 和这个 SDK API 是两种机制。`standard` 模式的 data3 局部读可精确到字节，整页读仍经 `_verified_buffer` 核对长度与摘要。原生 strict 要配合有效的分块配置，传输可能扩大到校验块。不能把所有配置的物理字节都按 `miss_count × row_bytes` 计算。

SDK 定位见 B089 `python/yr/datasystem/hisparse.py:73–125,327–383,637–812,943–1084,1306–1406,1946–2054,2070–2447,2534–2548`。两版 RPC 分支和完整重试入口见[多轮调用栈](decode.md)、[前缀与普通 Get](prefix-rpc.md)、[传输与完成](transport.md)。

## 写回如何改变下一步的读取

```mermaid
flowchart TB
    V["GPU 新行 · p=214"] -->|"finish_forward → _enqueue_host_mirror"| M["mirror · dst = 9 × 64 + 22"]
    M -->|"_write · base.valid 与 written 取并集"| C{"可在独占 PrivateTail 追加"}
    C -->|"append_tail → write_blocks → wait"| T["PrivateTail · valid=23 行"]
    C -->|"否 · 局部改写 · acquire_read(base_ref)"| B["bytes(base.view)"]
    B -->|"begin_write → view[:] = original"| W["WriteLease.view"]
    C -->|"否 · 无基页 · begin_write"| W
    W -->|"write_blocks → Completion.wait"| F["新页字节"]
    F -->|"commit_confirmed → commit"| O["新 ObjectRef"]
    T -->|"满页时可 DeferredSeals.submit"| O
    O -->|"_write / install 回调"| P["SourceLayer.pages[9]"]
    T -->|"独占追加 · 更新 ref, valid"| P
    P -->|"_retire → retry_releases"| R["按 users 释放旧引用"]
```

| API 与语义 | 输入 → 处理 → 输出 | 对外可见时刻 |
|---|---|---|
| `finish_forward → _finish_mirror_phase → _enqueue_host_mirror → _enqueue_row_dma → mirror` | 将设备行段转成 `changes[block][row]=src`。本例 `p=214`，`a=9,i=22`。对未覆盖的有效行保留旧值 | 生成计划时尚未改页表。真实是否镜像取决于调度与写入映射 |
| `PageTransfer.write → begin_write(op_id,size)` | 需要旧对象时先取出其内容，再预留本机窗口并把旧字节复制进 `WriteLease.view`。`write_blocks` 写入字节，等待设备使用结束 | 当前 Python SDK 的普通 `begin_write` 是本地预留。只有设备复制完成也不足以发布对象 |
| `commit_confirmed → commit(write)` | 通过 `_commit_bytes` 写不可变对象和必要的操作记录，返回 `ObjectRef`。提交结果不明时 `query_commit(op_id)` 再确认，`abort` 只终止本地开放租约 | 提交可能涉及 Worker 与 Master RPC。确认后 `_write` 才安装对应版本。可见行掩码从 `(1<<22)-1` 变成 `(1<<23)-1` |
| 可选 `PrivateTail / DeferredSeals` | 未满页可在本机按有效掩码追加。满页封存时保持旧的可读状态，成功回调才切换引用，错误需处理或排空 | 本请求可读的时间可早于 DS 完成时间。其他请求没有这个私有尾页的入口 |
| `PrefixWorker.flush → _publish_candidate → candidate.publish` | 仅在允许的 prompt 完整单位收齐 source、index 角色并确认内容后发布。`SourceLayer.share` 从私有对象转公共对象还可能有一次取回与重写 | 公开清单可供其他请求发现。decode 新增行将私有块写满也不会自动发布 |
| `request_finished_all_groups / released_sources / release_native_reads` | 请求结束清理调度状态，块回收或重用时减少本地别名并释放所有权。物理会话按预算或关闭单独撤销 | 请求结束、最后一次字节访问、逻辑引用归零和物理撤权各有完成条件 |

读失败不得把本层未填的数据交给 attention。`_swap_rows` 在可恢复异常时清空组内来源标签并抛错。DMA 完成未知时 `TransferGuard` 保留受影响资源、拒绝继续使用，不能立即把槽或视图交给下一请求。调用位置见 `C/worker.py:830–860,1021–1104`、`H/external_source.py:105–290`、`hisparse_onload/bridge.py:1140`、`async_seal.py:12–39,87–153`、B089 `hisparse.py:1578–1664,1839,1902`。

## 128 步 · 按轮次核对页表和字节

### 公共前缀加私有后缀

[脚本](capture_import.py)建立两个独立的 `PrefixWorker` 和独立页表，两个 SDK 端点共享内存字典。两种角色都在同一 CPU 进程。调用真实的 `PrefixScheduler.match / allocate / commands`、`PrefixWorker.flush / load`、`SourceLayer.prepare_misses / gather / mirror` 与两版 SDK。指定本机块号，手工生成 `MissRows` 来模拟驻留结果。按预先给定的 KV 字节逐行核对热区，另检查私有对象隔离、无效行、按位追加与清理。

**每一步都能在[原始记录](import-128.csv)中复查。** `length_before` 是该步进入页源前的历史长度。`miss` 和 `destination` 按列一一对应。`spans` 的格式为 `本机块号:对象内偏移+长度`。`calls/read_bytes` 仅统计补行经模拟客户端原生读入口的调用与字节。`write_read_bytes` 仅统计为重建旧页而走同一入口的字节，不含写入、回读校验和控制消息。`manifest_lookups` 是对清单键的探测和 Get 计数。

| 步 | 读之前 | 补行 | 镜像后的变化 |
|---|---|---|---|
| 1 | 192 行公共历史和 22 行私有历史 | 7 行、6 段、4,088 B，块 17、11、9 一批 | `p=214` 写入块 9 的行 22，有效 23 行 |
| 2 | 之前的 174 仍驻留，第 1 步的新行已入页表 | 补 `214,6,193`，共 1,752 B | 块 9 有效 24 行 |
| 3 | 刻意复用上一步的选择 | 零缺行、零数据读 | 新增 `216` 仍会读 37,376 B 旧页。该步不能记作零 I/O |
| 42、43 | 历史长度分别为 255、256 | 第 43 步仍可读取前一页的最后一行 | 第 42 步写满块 9，第 43 步首次写块 22，无旧页读取 |
| 106、107 | 历史长度分别为 319、320 | 依旧使用当前页版本 | 块 22 写满，转入块 5 |
| 128 | 已有 341 行 | 读 `340,4` 两行，共 1,168 B | 写入 `341`，块 5 有效 22 行，历史长度 342 |

四种组合逐步记录一致，表内保留一份。补行共 259 行，127 次模拟读、151,256 B，清单探测与读取为 0。特意关闭尾页缓冲后，128 次追加有 126 次先读旧整页，合计 4,709,376 B。这个结果刻意放大了小 top-k、逐行提交的影响，不代表生产性能。普通 DS 元数据处理、旧页回读和新对象授权不会因清单查询为零而消失。

### 另一组对照 · 4,096 行私有历史与 top-k 512

[第二个脚本](capture_128.py)使用 Lab 的 HS-023 两帧已采集选择，交替构造 128 步。每步单请求单层，按驱动每 4 步追加一个压缩行，关闭私有尾页。首步前已直接通过 mirror 构造 64 个私有页。该组没有跑联合前缀准入。两组的行号、槽号和写回频率不能混用。

| 每种 SDK 与模式组合 | 结果 | 如何复核 |
|---|---:|---|
| 选择 / 命中 / 缺行 | 65,536 / 51,402 / 14,134 | 逐步求和 `selected / hits / misses`。命中率约 78.43%，取决于两帧交替模式 |
| 补行有效字节 | 8,254,256 B | `14,134 × 584`，共 11,988 个区间、128 次模拟读 |
| 重建旧页 | 1,158,656 B | 31 个旧页，每个 37,376 B。合计 159 次原生读入口调用，含补行 |
| 新写数据 / 写后校验取回 | 各 1,196,032 B | 32 次追加，每次 1 行有效增量，分别按整页计费。和 31 次旧页读取分开 |
| 共享清单访问 | 0 | 观测清单键，并检查回放期间未调用根 store 的 `resolve / resolve_snapshot` |

[逐步 CSV](decode-128.csv)保存 2 版 SDK × 2 模式 × 128 步以及每步输出摘要。`calls,keys,fresh` 含写回旧页，`gather_*` 只含补行。`fresh` 按本次回放首次出现的键计，不能当作物理 BIND 次数。两个脚本均没有运行模型前向、CUDA 驻留内核、真实 P/D 通道、DS 守护进程或 URMA。所有 RPC 描述来自对应源码路径，不是这两组 CPU 记录的网络观测。

### 复现

从配套仓库检出[固定版本](README.md)，在安装好 torch、vLLM 所需依赖与共享层的隔离环境下运行。`LAB` 是 hisparse-lab 根目录，两个 DS 变量分别指向对应源码根目录。清空 `HISPARSE_*` 调优覆盖，勿用 `python -O`，并将输出与原始 CSV 比较。

```bash
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export LAB DS_B089 DS_MAIN
export PYTHONPATH="$VLLM:$ONLOAD:$SGLANG/python${PYTHONPATH:+:$PYTHONPATH}"
cd "$ONLOAD/docs/compat/native-read"
run_dir=$(mktemp -d)
python3 -B capture_import.py > "$run_dir/import-128.csv"
python3 -B capture_128.py --b089 "$DS_B089" --mainline "$DS_MAIN" > "$run_dir/decode-128.csv"
diff -u import-128.csv "$run_dir/import-128.csv"
diff -u decode-128.csv "$run_dir/decode-128.csv"
```
