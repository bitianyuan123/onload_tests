# 一次请求的多轮 decode 与跨进程调用栈

新请求先确认可复用的历史，再计算缺少的 prompt。普通首次 decode 开始时，框架已拥有本地请求状态。后续每步从当前批次与块表开始，无需再用请求 ID 查整份 KV。物理读授权可在导入 index 时就建立，也可能到首次补行才需要。

`k = ObjectRef.key` 是 SDK 使用的对象名，`K` 是 Worker 加入租户后的内部键。`p` 为层内逻辑行，`d` 为目标物理行。键与持有者见[元数据表](catalog.md)，地址换算见[top-k 寻址](topk.md)。调用栈以**独立进程、B089、内存对象、普通单步解码**为主，列出主线分歧。`→` 表示同进程调用或顺序依赖，`[RPC]` 标出请求边界，`[DMA]` 标出数据搬移。实际分组、重试与事件交错由运行时决定。

## 从请求到下一个 token

这张图从 vLLM 联合前缀入口展开。图中箭头表示控制依赖。后面的时序图分别标出框架命令、DS 服务和设备搬移。只画普通 decode 的行镜像，未画整页迁移和抢占。

```mermaid
flowchart TB
  A["Request · request_id / prompt_token_ids"] -->|"_get_local_prefix_cache_hit"| B["本地已算长度"]
  B -->|"PrefixScheduler.match → resolve"| C{"完整外部前缀长度"}
  C -->|"count ≥ 1 · allocate → commands"| D["prefix_loads"]
  D -->|"PrefixWorker.load → _load_request"| E["索引已导入 · 源页已绑定"]
  C -->|"count = 0 · allocate_slots"| P["计算未命中 prompt"]
  E -->|"finish_host_import → schedule"| P
  P -->|"mirror → _write · 完整页可 flush"| F["本请求 SourceLayer.pages"]
  F -->|"build_connector_meta → start_step"| T["本步批次与状态槽"]
  T -->|"resolve_residency"| G{"本组驻留结果"}
  G -->|"MissRows → prepare_misses"| R["每层待补行对"]
  R -->|"gather → gather_scoped"| U["本机字节或经 SDK 取回"]
  U -->|"_copy_group → _mark_staged"| H["本层 ready event"]
  G -->|"空计划 · _mark_staged"| H
  H -->|"wait_for_staged_swap → _bf16_flash_mla_kernel"| J["本层输出"]
  J -->|"下一层 · resolve_residency"| G
  J -->|"最后一层后 · finish_forward"| W["处理本步待镜像行"]
  W -->|"后续批次 · start_step"| T
  W -->|"请求结束 · request_finished_all_groups"| Z["归还分配引用"]
```

“本层 ready event”记录在该组搬移流上。`wait_event` 建立 GPU stream 顺序，不要求 CPU 等待整个设备空闲。全命中可省掉页源读和远端 READ。导出计数、状态更新、CUDA 事件、写回仍可能发生，不能据此断言全步没有同步或 RPC。

### 请求状态如何跨越 prefill 和多步 decode

| 时点 | 已知状态 | 下一次查找从哪里开始 |
|---|---|---|
| 新请求，`num_computed_tokens == 0` | 只有请求输入和模型配置，尚无该请求的页引用 | vLLM 先查本机块，再把块对齐后的命中长度传给 connector。无外部候选可跳过 `resolve` |
| prefill 完成 | 共享单位已导入，未命中部分经过计算。新行可能在设备、私有尾页或已提交对象中 | 调度器已分配逻辑块，执行进程持有对应层的来源或设备位置。源行必须已有效才能作为读源 |
| decode 第 1 步至第 N 步 | 复用当前请求的映射。每步批次行和驻留位置可以改变 | 先判驻留，再对缺行查页表。每批是否需要 RPC 由访问方式和授权状态决定，写回另计 |
| 请求完成、失去映射或更换执行进程 | 旧槽号、块号和授权不能跨实例直接使用 | 按框架协议释放、重算或显式交接。普通路径不能从 `rid` 重新枚举私有历史 |

## 准入 · 连续前缀和首次本地绑定

以一个已有本地完整单位、又找到一个完整外部单位的请求为例。令 `U = lcm(source_rows,index_rows)`，本地已算 `U`，第 2 个单位可用，第 3 个缺角色。`match` 的返回增量为 `U`，`loads[rid]` 包含前两个单位。第 1 个只核对历史，第 2 个导入。此例用于解释控制流，与后文私有历史回放分开。

```mermaid
sequenceDiagram
  participant Q as vLLM Scheduler
  participant C as 调度侧 SDK
  participant F as ConnectorWorker
  participant S as 执行侧 SDK
  Q->>Q: PrefixLayout.keys → keys[rid]
  Q->>C: matched_pages → resolve(keys[1:stop])
  C-->>Q: role → ref, 后一页缺角色
  Q->>Q: allocate_slots → allocate → loads[rid]
  Q->>F: build_connector_meta → prefix_loads[rid]
  F->>S: PrefixLookup → resolve_snapshot(keys[0:2])
  loop 每个需要核对或导入的单位
    F->>S: retain(page.key) → _hold_keys
    S->>S: _validate_retained → _present
    S-->>F: LogicalRef → PrefixBinding
  end
  F->>F: _matches_local · 仅 verify_only 页
  F->>F: _index_reads → PageTransfer.gather_batch
  F->>S: acquire_read / acquire_reads 或区间读
  S-->>F: index_blocks 对应的字节已交付
  F->>F: _bind_sources → bind_public(block,ref,binding)
  F-->>Q: get_transfer_results → finished_recving / failed_recving
  Q->>Q: update_connector_output → finish_host_import
```

调度端和执行端各有 SDK 实例。两次查询覆盖的键集合可以不同。执行端 `PrefixLookup.retain` 还要持有逻辑引用并复核依赖。`_index_reads` 本身就可能发出首批 READ，因此不能把第一次 BIND 固定记在首个 decode 层。`source` 对象只安装引用时，字节可延后到真实缺行再取。

### 请求、目录与逻辑引用的调用栈

```text
vLLM 调度
  Request.update_block_hashes → request_block_hasher → hash_block_tokens
  Scheduler.schedule → _get_local_prefix_cache_hit → KVCacheManager.get_computed_blocks
  → coordinator.find_longest_cache_hit → 按组匹配 → BlockPool.get_cached_block
  → make_block_hash_with_group_id → get_one_block → _cache.get → _blocks[block_id]
  调度器用本地命中长度调用 HiSparseConnector.get_num_new_matched_tokens → PrefixScheduler.match
  → _keys → PrefixLayout.keys → matched_pages → HiSparseStore.resolve
vLLM 执行
  HiSparseConnector.start_load_kv → HiSparseConnectorWorker.start_step
  → PrefixWorker.load → _load_request → PrefixLookup → resolve_snapshot
SDK 未命中的 page_key
  _resolve_unique → _key("manifest", page_key) → _read_records → _present
  B089  KVClient.query_object_sizes → ObjectClientImpl::QuerySize → ClientWorkerRemoteApi::QuerySize
    [RPC QuerySize → A] WorkerOCServiceImpl::QuerySize → WorkerOcServiceGetImpl::QuerySize
    → Authenticate → ConstructNamespaceUriWithTenantId → QueryMetadataFromMaster
    → GroupKeysByMetaOwner → QueryMetaDataFromMasterImpl → WorkerRemoteMasterOCApi::QueryMeta
    [RPC QueryMeta → Master] MasterOCServiceImpl::QueryMeta → OCMetadataManager::QueryMeta
    → QueryMetaFromMetaTable → SelectObjectLocation → A: ConfirmKeys → sizes
  主线  KVClient.exist → ObjectClientImpl::Exist → RunExist → ExistHandler::Run
    → DoExistRpcCall → ObjectControlRpcClient::Exist
    [RPC Exist → A] WorkerOCServiceImpl::Exist → WorkerOcServiceGetImpl::Exist → IsLocalObject
    未确认项 → QueryExistMetadata → QueryExistMetadataGroup → QueryBatchExists
    [RPC BatchExists → Master] MasterOCServiceImpl::BatchExists → OCMetadataManager::BatchExists
    → GetShardIndex → table.find → HasReadableLocation → A: CollectBatchExistsResults → exists
SDK 命中的 manifest
  _reader.get(hits) → ObjectClientImpl::Get → GetBuffersFromWorker → ClientWorkerRemoteApi::Get
  [RPC Get → A] WorkerOCServiceImpl::Get → WorkerOcServiceGetImpl::Get
  → GetRequest::Init → ProcessGetObjectRequest → TryGetObjectFromLocal
    A 有对象 → ReturnToClient → SHM 或 payload
    A 缺对象 → QueryMetadataFromMaster → GetObjectsFromAnywhere → 按来源分组
      [RPC BatchGetObjectRemote → B] WorkerWorkerOCServiceImpl::BatchGetObjectRemote
      → BatchGetObjectRemoteImpl → GetObjectRemoteBatchWrite → GetObjectRemoteHandler
      → GetObjectRemoteImpl → LockEntryForRemoteGet → LoadPayloadAndFillResponse
      A: HandleBatchSubResponse → ReturnToClient
  SDK: json.loads → _manifest_refs → ObjectRef.from_dict → _check_ref
执行端保留
  PrefixLookup.retain → _ResolvedPages.retain → _retain_shards → _hold_keys
  → _reader.increase_refs → ChangeReferences → ObjectClientImpl::GIncreaseRef
  [首增 RPC GIncreaseRef → A] WorkerOCServiceGlobalReferenceImpl::GIncreaseRef
  → BatchGRefLock → ObjectGlobalRefTable::GIncreaseRef → UpdateMasterForFirstIds
  [首增 RPC GIncreaseRef → Master] MasterOCServiceImpl::GIncreaseRef
  → OCMetadataManager::GIncreaseRef → AddGlobalRef
  SDK: _validate_retained → _present(payload keys + manifest key) → LogicalRef
```

以上列出独立 Worker 的批量取回分支。目录与 A 同进程时走本地 API。普通 Get 还可单对象远取，或随目录结果取得值。主线可通过传输层回退。详见[存在性探测与普通 Get](prefix-rpc.md)、[引用首增末减](write-rpc.md)。对照源文件 [PrefixScheduler.match](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L156)、[PrefixWorker._load_request](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/external_prefix.py#L437)、[SDK _read_records](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/python/yr/datasystem/hisparse.py#L1502)。

### 无共享前缀与 SGLang 准入

| 路径 | 本地调用与数据装配 | 下一步可见的状态 |
|---|---|---|
| vLLM 未命中或未开启 joint | 计算未命中的 prompt，`build_row_mirrors → mirror → _write`。联合模式下 `PrefixWorker.flush` 仅处理已安排的完整 prompt 单位 | 先有私有页，再按条件发布、保留并绑定公共页。关闭 joint 时跳过该清单流程 |
| SGLang 普通同进程恢复 | 本地启用树时由 `init_next_round_input → match_kv_cache` 得到已有长度。随后 `prepare_for_extend → restore_prefill_prefixes → _restore_one → _prefix_keys → _retain_prefix → _restore_pages → alloc_extend → _prefix_reads → gather_batch` | 读回 KV **及** index。写 `req_to_token` 或经 `external_prefixes` 交接。成功才扩展 `prefix_len` |
| SGLang prefill 完成 | `process_batch_result_prefill → admit_request_into_staging → _admit → _write_rows → append`，按条件调用 `_publish_page`。随后 `_set_logical_rows` | `requests[slot]` 持有 `RequestPages`。`state.pages`、`state.length` 与 `req_to_host_pool` 生效。进入运行队列时分配设备槽 |
| SGLang 分离部署 | `admit_request_direct` 持有已接收的 ingress 行，可经 `_bind_prefix` 恢复 index 并登记 KV 引用 | 不可把该路径的下载量套到普通 `_restore_pages`。恢复条件和布局见[适配器](framework.md) |

两框架的摘要格式、角色名和位置空间不同。只在兼容身份和角色集合相同的范围复用。空前缀不代表推理缺少 KV，可由本次 prefill 重新生成。

## 每步每层 · 从驻留判断到 attention

```mermaid
sequenceDiagram
  participant W as ConnectorWorker
  participant A as FlashMLASparseImpl
  participant R as HiSparseRuntime
  participant P as SourceLayer
  participant T as PageTransfer
  loop 每个 decode step
    W->>W: start_step → prepare_forward
    loop 每个使用稀疏 KV 的层
      A->>R: convert_logical_to_physical_topk → resolve_residency
      opt 索引组首层
        R->>R: _resolve_and_stage_group → _launch_residency_kernel
      end
      opt 需要为本层准备数据
        R->>P: _swap_rows → prepare_misses 或复用已导出计划
        R->>P: gather(hot.cache, pairs)
        opt 有有效行对
          P->>T: gather_scoped → _gather_scoped_chunk / gather_batch
          T-->>P: _copy_leases → _copy_group → wait
        end
        R->>R: _mark_staged(copy_stream)
      end
      R-->>A: wait_for_staged_swap → physical_topk_indices
      A->>A: _bf16_flash_mla_kernel
    end
    W->>W: finish_forward → _finish_mirror_phase
    opt 本步有待镜像的行
      W->>P: _enqueue_host_mirror → _enqueue_row_dma → mirror
    end
  end
```

```text
vLLM 的 BF16 路径
  FlashMLASparseImpl._forward_bf16_kv → convert_logical_to_physical_topk
  → HiSparseCacheHandle.resolve_residency → HiSparseRuntime.resolve_residency
    组首层 → _resolve_and_stage_group → _launch_residency_kernel → hisparse_resolve_residency
           → _swap_rows → _mark_staged                  本层及配置预取的后续层
    本层尚未就绪 → _stage_this_layer → _swap_rows → _mark_staged
    _swap_rows → external_plans[_ubatch_key()][(start,stop)]
      首次导出 → SourceLayer.prepare_misses → HostPlanExporter.decode
      每个需补层 → SourceLayer.gather → pages[block] → gather_scoped
  → wait_for_staged_swap → physical_topk_indices → _bf16_flash_mla_kernel

SGLang 的普通 DSA 路径
  ScheduleBatch.prepare_for_decode → map_last_loc_to_buffer → _eager_backup_previous_token
  → ModelRunner → prepare_decode → forward_decode → store_mla → swap_in_selected_pages
    首层 → _run_swap_in_kernel → load_cache_to_device_buffer_mla(skip_io=True)
         → export_miss_plan → _apply_plan → DataSystemPageSource.gather
         → requests[slot].pages[layer,page] → gather_scoped
         → 按 _prefetch_groups 为每个后续层再次 _apply_plan
    已准备共享层 → 检查 _ready_shared_layers → top_k_device_locs_buffer
  → page_table_1 → _forward_flashmla_sparse 或 _forward_flashinfer_sparse_mla
```

首层导出一次行对可以供同组后续层使用。每一层仍需自己的 KV 数据。vLLM 普通错误会使组内 `device_global_indices` 失效，SGLang 清除受影响的驻留身份。若无法确认设备操作完成，`DrainError` 阻止直接归还资源。参见 [vLLM _swap_rows](https://github.com/bitianyuan123/vllm/blob/2aa0802ddf40ea3012a9863095dcdfa3c8cea907/vllm/v1/hisparse/runtime.py#L1080) 与 [SGLang _run_swap_in_kernel](https://github.com/bitianyuan123/sglang/blob/d520d156edc6d172aed9dba8a5d356c459d8d811/python/sglang/srt/managers/hisparse_datasystem.py#L686)。


## 首次远端缺行和后续复用

按第二个请求的 `p=430` 与 `p=390` 说明。它们在同一层、同一页，查到同一个 `ref.key`。第一步 `430` 写入 `d=577`，下一步它仍驻留。第二步 `390` 要求新数据，`d=1087`。这两个目的位置已在 [CPU 逐行样本](row-evidence.csv)核对。下图的 DS RPC 与 DMA 按源码推导，条件是无本机数据缓存、授权未轮换、单个持有者、每步各一个 packed 批，没有重试。其他请求和页可同批。

```mermaid
sequenceDiagram
  participant F as 页源
  participant C as DS Client
  participant A as A Worker
  participant M as Master
  participant B as B Worker
  F->>C: acquire_scoped_sparse_reads · 含 430
  alt worker · 首次授权
    C->>A: Get(READ, k, intervals)
    A->>M: QueryMeta(K, skip_add_location)
    M-->>A: address=B, version, data_size
    A->>B: BatchGetObjectRemote(BIND, K, version)
    B-->>A: grants → bindings[K]
    A->>A: Execute → UrmaReadRanges → WaitNativeReads
    A-->>C: GetRspPb.objects[0] → SetShmObjectBuffer
  else client · 首次授权
    C->>B: Get(BIND, k, session)
    B-->>C: grants → bindings[k]
    C->>C: PullNativeRanges → Execute → WaitNativeReads
  end
  C-->>F: _compact_read → lease.view, ranges
  F->>F: _copy_group → wait · d=577
  F->>F: 下一步 · 430 命中 · 390 缺失
  F->>C: acquire_scoped_sparse_reads · 含 390
  alt worker · 已授权
    C->>A: Get(READ, k, intervals)
    A->>A: bindings.at(K) → Execute → WaitNativeReads
    A-->>C: GetRspPb.objects[0]
  else client · 已授权
    C->>C: bindings.find(k) → Execute → WaitNativeReads
  end
  C-->>F: _compact_read → 新视图
  F->>F: _copy_group → wait · d=1087
```

图中 `Execute` 表示 `native_read::Execute`。READ 从 B 的注册段取字节，发起者是 A 机的 Worker 或执行进程内的 DS Client。`WaitNativeReads` 等待本机事件。两次 `view+584` 可能指向不同窗口，第一次代表 430，第二次代表 390。每次按当前视图重算偏移，已有物理授权仍可复用。

### 发起读取的本地调用栈

多请求、同读会话、开启 `scoped_reads`、部分页、未命中本机缓存时，沿下列分支执行。同 transfer 和同请求的单组稀疏读可走 `acquire_sparse_reads`，整页走 `acquire_read(s)` 或 `acquire_scoped_reads`。`prefetch` 可选。

```text
页源 gather → batch_groups.gather_scoped → groupby(_domain)
  → PageTransfer._read_chunks → _gather_scoped_chunk → _gather_selected
  → acquire_staged → compile_spans → choose_ranges → _fetch
SDK HiSparseStore.acquire_scoped_sparse_reads → _acquire_sparse_reads
  → _check_read_scope → _check_ref → _read_plan → _reserve_scoped_reads
  → _ReadPool.reserve → _ReadPool.acquire_batch
  → _fetch_batch → _load_sparse_batch → _read_intervals → _read_interval_batch
  → _native_batch → KVClient.native_read_intervals → _read_packed_intervals
  → pybind NativeIntervals → ObjectClientImpl::ReadNativeIntervals
  → BuildPackedRead → Session.mutex → 检查模式、预算、注册与会话状态
```

### Worker 代理的服务端调用栈

```text
Client  NativeReadRpc(READ) → GetAvailableWorkerApi → ClientWorkerRemoteApi::Get
        → PreGet → GenerateSignature → DS_OC_DISPATCH(Get)
[RPC Get → A]
A       WorkerOCServiceImpl::Get → WorkerOcServiceGetImpl::Get → Authenticate
        → GetPacked → packed::Validate → HandleNativeRead → nativeProxies_.sessions[principal + session]
        → ReadNativeWindow → state.bindings.count(K)
未绑定  BindNativeSources → QueryMetadataFromMaster(cold, 0, query, false, true, true)
        → GroupKeysByMetaOwner → QueryMetaDataFromMasterImpl → SetQueryMetaInfo
        → GetWorkerMasterApi → RedirectRetryWhenMetasMoving → WorkerRemoteMasterOCApi::QueryMeta
[RPC QueryMeta → Master]
Master  MasterOCServiceImpl::QueryMeta → VerifySignatureAndTimestamp
        → OCMetadataManager::QueryMeta → QueryMetaFromMetaTable → SelectObjectLocation
A       CorrectQueryMetaResponse → QueryMetadataFromRedirectMaster → ConfirmKeys
        → 按 B 地址分组 → NativePeerRequest → CreateRemoteWorkerApi
        → WorkerRemoteWorkerOCApi::BatchGetObjectRemote → BatchGetObjectRemoteWrite
[RPC BatchGetObjectRemote(BIND) → B]
B       WorkerWorkerOCServiceImpl::BatchGetObjectRemote → VerifySignatureAndTimestamp
        → PrepareBatchGetObjectRemoteReq → BatchGetObjectRemoteImpl → ApplyPeerReadLease
        → Exports::Apply → packed::Pin → FillRequestUrmaInfo → CheckGrant → sessions_
A       Read → ReceivePayload(空) → CheckGrant → state.bindings.emplace(K, grant)
所有键   ReadNativeWindow → AllocateMemoryForObject → native_read::Execute → UrmaReadRanges
[DMA B 原分配 → A 的 ShmUnit 有效区]
A       WaitNativeReads → 检查 drained、完成数与字节 → AddShmUnit → GetRspPb.objects[0]
Client  ValidShmWindow → SetShmObjectBuffer → GetReadMapping → Session::Record
```

A 会先定位会话并持有会话锁，随后在 `ReadNativeWindow` 中检查每个键。已绑定键从上面的 `bindings.count` 直接进入窗口分配。B089 的 `ConfirmKeys` 检查目录响应完整性，随后 `BindNativeSources` 仍要求每个键存在。主线对冷键改用四参数 `QueryMetadataFromMaster(cold,0,query,true)` 和 `MetadataRouteResolver::GroupOwners`，合并后检查缺失集合。详见[代理权限与版本差异](directory.md)。

### Client 直接 READ 的调用栈

```text
Client  PullNativeRanges → GetAvailableWorkerApi → MatchRegistration
        → nativeReader_.bindings.count(k)
未绑定  NativeReadRpc(BIND, cold, probes) → ClientWorkerRemoteApi::Get → PreGet
[RPC Get(BIND) → 指定 B]
B       WorkerOCServiceImpl::Get → WorkerOcServiceGetImpl::Get → Authenticate
        → GetPacked → packed::Validate → HandleNativeRead → nativeExports_.Apply
        → packed::Pin(K, expectedVersion=0) → FillRequestUrmaInfo → CheckGrant
        → sessions_ → GetRspPb.native_read.grants[]
Client  核对数量 → CheckGrant → bindings.emplace(k, grant)
所有键   GetMemoryBufferHandle → GetLocalSegmentInfo → native_read::Execute → UrmaReadRanges
[DMA B 原分配 → Client 进程内 BufferHandle]
Client  WaitNativeReads → 核对 window.data、有效长度和完成数 → Session::Record
```

直读时 `_native_reader = _writer`，即连接 B 的 KVClient。清单、引用等普通调用仍可能经 `_reader` 访问 A。只有 B 显式允许可信客户端、对象确在 B、身份和传输实例有效，才可采用这条路径。绑定不经 Master 选择其他副本。重连、会话关闭、逻辑引用及写入不能计入“已授权的单次补行零控制 RPC”。源码见 [PullNativeRanges](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/client/object_cache/object_client_impl.cpp#L3163)、[HandleNativeRead](https://github.com/bitianyuan123/yuanrong-datasystem/blob/2833f598de7e4de6fceca2dea36b7fc487af9259/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L414)。

### 完成通知、GPU 交接和本地 DDR 对照

```text
发起线程  UrmaReadRanges → urma_read::Build → urma_read::Execute
          → PostNativeReads → CreateEvent(user_ctx) → ds_urma_post_jetty_send_wr
          → WaitNativeReads → WaitToFinish → Event::WaitFor
完成线程  ServerEventHandleThreadMain → PollJfcWait → CheckAndNotify → Event::NotifyAll
返回线程  native_read::Execute 校验 → Window → NativeReadPage → _IntervalSlice
SDK       _compact_read → ReadLease.view / ranges
运行库    acquire_staged → CompactSource._bind → RangeMap.offset
          → _copy_leases → _copy_group
            可映射 → gather_registered → ReadMappings.plan → _submit
                   → hisparse_copy_registered → copy_kernel → ticket.wait
            其他   → gather_packed 或 _copy_read → gather_rows → Completion.wait
          → _release_read → ReadLease.release → _ReadPool._drop
框架      本层依赖满足 → attention 使用物理索引

对照组 off · A 有对象，实际选中 packed
  ReadPackedIntervals → ClientWorkerRemoteApi::Get
  [RPC Get → A] WorkerOCServiceImpl::Get → WorkerOcServiceGetImpl::Get
  → GetPacked → LoadPacked → 对象表查找 → packed::Pin → packed::Copy
  → memcpy 到 RpcMessage → SendPayload → Client 视图 → 本地搬移
```

`off` 的整对象 SHM 与本机打包路径不同。直接命中框架 pinned memory 时不进入上述 DS 服务。`worker` 原生路径要求远端来源，不能拿本机 `packed::Copy` 作为 `worker` 的热读结果。分组、缓存、状态机和设备完成见[传输附录](transport.md)。

## 每一轮还会查什么、发什么

下表只计算**一个实际读取批次**的补行控制调用。假定单个异进程 Master、单 B、无重试、有稳定连接。清单、引用、写回、首次获取共享内存 fd、切批及清理另计。`k` 和 `K` 只表示同一个对象在两种命名空间下的键。

| 条件 | 本轮按顺序访问 | 推理进程 → A | A → Master / A → B | 推理进程 → B | 数据 |
|---|---|---|---|---|---|
| 设备已有行 | 设备块表或热槽标签，输出物理索引 | 0 | 0 / 0 | 0 | 无补行 |
| 缺行，本机尾页或字节缓存满足 | 框架页表、有效位或长度、作用域、字节覆盖 | 0 | 0 / 0 | 0 | A DRAM → GPU |
| worker，有未绑定键 | 页表 → `proxyKeys` 预算 → A 会话、`bindings[K]` → 目录 → B `ObjectTable` | 1 Get | 1 QueryMeta / 1 BIND | 0 | READ → SHM → GPU |
| worker，全已绑定 | 页表 → A 会话与 `bindings[K]` → 连接段表 | 1 Get | 0 / 0 | 0 | READ → SHM → GPU |
| client，有未绑定键 | 页表 → 注册身份、`bindings[k]` → B `ObjectTable` | 0 | 0 / 0 | 1 BIND | READ → 进程池 → GPU |
| client，全已绑定 | 页表 → 注册身份、`bindings[k]` → 连接段表 | 0 | 0 / 0 | 0 | READ → 进程池 → GPU |
| off，A 有完整对象且选用 packed | 页表 → A 对象表 → `packed::Pin` | 1 Get | 0 / 0 | 0 | DDR 打包 → 客户端 → GPU |

`proxyKeys` 仅用于追踪已绑定键数、判断是否需要轮换，不能在推理进程中代替 A 的 `bindings`。部分缓存命中还要考虑覆盖差集、重组预算和分批。第 2 步复用第 1 步的对象键，仍请求了 126,144 B。第 8 步的额外 74,752 B 则来自两个旧页，详见[八步回放](walkthrough.md)。


## 写入、换代和结束 · 下一轮能读到哪一版

| 边界 | vLLM | SGLang |
|---|---|---|
| 当前行产生 | `finish_kv_update` 标记设备 KV 更新边界。普通 decode 不触发逐层提前镜像 | `store_mla` 写当前设备行，新行在本步可用 |
| 何时镜像 | `finish_forward → _finish_mirror_phase → _enqueue_host_mirror → _enqueue_row_dma → SourceLayer.mirror` | 下一步 `map_last_loc_to_buffer → _eager_backup_previous_token`。首次跳过，之后按长度判断，备份 `pos=L-2` |
| 页表怎么变 | `_write` 聚合 `changes[block][row]=src`，计算旧位图与新写入行的并集，完成后安装 `pages[block]` 或更新独占页的 `ref,valid` | `_write_rows → DataSystemPageSource.append → WritePipeline.write_layers`。备齐后更新 `pages`、`length`，协调器写 `req_to_host_pool` |
| 下一步查到什么 | 未封存时为该请求可读的 `PrivateTail`，确认后为新 `ObjectRef`。旧 `Page.users` 归零再退还 | `state.pages[layer,page]` 记录本次安装的引用。没有下一步时，最后生成行未必已备份 |

```mermaid
sequenceDiagram
  participant F as 页源
  participant T as PageTransfer
  participant S as SDK
  participant W as 写入 Worker
  participant M as Master
  F->>T: write(op_id, pairs, base_ref, ...)
  alt 可以保留私有尾页
    T->>T: append_tail → write_blocks → wait
    T-->>F: PrivateTail · 更新本请求页表
    opt 页满且选择异步封页
      F->>F: DeferredSeals.submit → poll → _complete
    end
  else 提交不可变对象
    opt 部分页且旧值只在对象中
      T->>S: acquire_read(base_ref)
      S-->>T: ReadLease.view → bytes
    end
    T->>S: begin_write(op_id,size)
    S-->>T: WriteLease.view
    T->>T: write_blocks → Completion.wait
    T->>S: commit_confirmed → commit(write)
    loop intent / payload / 可选 receipt
      opt 需分配目标缓冲
        S->>W: Create(k,size)
        W-->>S: shm_id 或 urma_info
      end
      S->>W: Publish(k,NX)
      opt 创建新目录项
        W->>M: CreateMeta(meta, address=W)
        M-->>W: CreateMetaRspPb.version
      end
      W-->>S: PublishRspPb
    end
    S-->>T: ObjectRef
    T-->>F: 返回引用或完成 Future
    F->>F: pages[block] = Page(...) / pages.update
  end
```

图示单条提交的主要依赖，省略逐项确认和回滚。若提交返回不确定，`commit_confirmed` 调用 `query_commit(op_id)`，核对操作号、大小和摘要后才接纳结果，其他情况传递错误。`begin_write` 预留 SDK 窗口，`write_blocks` 修改窗口字节，均不发布 DS 对象。`commit` 确认成功后框架才替换已提交页的引用。延迟封页时先安装可读的私有尾页，后台沿提交路径生成引用，`DeferredSeals._complete` 校验完成并调用安装回调。只有完整公共页走清单发布。新对象有新的 `k`，旧授权无法据此直接读取新页。

### 写入和撤销的调用栈

```text
写入   PageTransfer.write → 按需 acquire_read(base_ref) → begin_write → write_blocks → Completion.wait
       → commit_confirmed → HiSparseStore.commit → _commit_bytes
       → _commit_group（standard）→ _writer.set_immutable 或逐键批接口
Client SetImmutableEntry → SetImmutableOnWorker → PutToWorker
       [可选 RPC Create → W] WorkerOcServiceCreateImpl::Create → CreateImpl
       本机 SHM、UB 搬移或随 Publish 带 payload
       [RPC Publish → W] WorkerOCServiceImpl::Publish → WorkerOcServicePublishImpl::Publish
W      PublishImpl → PublishObjectWithLock → PrepareForPublish → PublishObject
       → RequestingToMaster → CreateMetadataToMaster
       [RPC CreateMeta → Master] MasterOCServiceImpl::CreateMeta → OCMetadataManager::CreateMeta
       → CreateMetaForBinaryFormat → CreateMetaFirstTime → PersistCreatedMeta
W      SetCreateTime → 标记内容完整 → 释放写锁
SDK    _verify_memory_commit（按策略）→ 收据确认 → 返回 ref
共享   PrefixCandidate.publish → _select_manifest → set_immutable(dependencies) → get
       → 核对胜出的角色表，按需 retain 并绑定

释放   vLLM released_sources → start_step → release → _replace → _drop
       SGLang RequestRetirer → release_request → RequestPages.close
公共   LogicalRef.release → decrease_refs → ObjectClientImpl::GDecreaseRef
       [末减 RPC → A] WorkerOcServiceGlobalReferenceImpl::GDecreaseRef → UpdateMasterForFinishedIds
       [末减 RPC → Master] OCMetadataManager::GDecreaseRefWithServerApi → GDecreaseRefImpl
       → CheckIsNoneNestedRefById → 按策略删除或保留
私有   _discard / _discard_group → 检查 _active → 查 intent → 删除数据、收据、意图
退租   HiSparseStore.release_native_reads → _ReadPool.drain → KVClient.release_native_reads
       → ObjectClientImpl::ReleaseNativeReads → CloseNativeSession
       worker [Get(CLOSE) → A] HandleNativeRead → 遍历 peers
              [BatchGetObjectRemote(RELEASE) → B] ApplyPeerReadLease → Exports::Apply
       client [Get(RELEASE) → B] HandleNativeRead → Exports::Apply
       B: Exports::Release → retired.swap → sessions_.erase → 锁外销毁
```

**请求结束、对象删除和会话撤销可发生在不同时间。** 根 SDK 会话可服务多个请求。新键超预算时 `ReadNativeIntervals` 也会触发 `CloseNativeSession` 再绑定。未排空时保留 `quarantine`，不得因超时就复用目的区。进程失联后的自动撤权尚未闭环。详见[批量写入与 NX 冲突](write-rpc.md)、[对象删除与授权释放](directory.md)。

## 证据与复核入口

| 结论 | 证据 | 可以核验的量 |
|---|---|---|
| 哪些声明在两次准入间可复用 | [重叠前缀试验](metadata.md) · [逐次调用](prefix-evidence.csv) | 活跃清单省去一次清单探测和读取，逻辑增引用与存活复核仍在 |
| 同页的热行和冷行走不同路径 | [前两步行坐标](row-evidence.csv) · [八步账目](walkthrough.md) | 目标摘要、缺行位置、`ref` 对应区间和紧凑偏移 |
| 每个批次的 RPC 由哪些条件决定 | [目录栈](directory.md) · [传输栈](transport.md) | 两版源码分支、协议字段与异步完成，未测真实网络次数 |
| 写回是否进入稳态长尾 | [性能报告](performance.md) · [现场验证](field.md) | 历史现场各自的分母与版本，不能替代本版联跑 |
