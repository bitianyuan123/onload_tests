# 两个框架怎样从请求定位到缺行，再交给 Attention

[设计总览](design.md) · [多步 decode](decode.md) · [top-k 寻址](topk.md) · [准入与普通 Get 调用栈](prefix-rpc.md) · [缺行传输](transport.md) · [八步回放](walkthrough.md) · [现场复测](field.md)

本文追踪 vLLM `2aa0802ddf40`、SGLang `d520d156edc6`、hisparse-lab `73a1a4836210` 和 onload_tests `93a38cbe3195`。以下路径和行号以各仓库根目录为起点。调用栈按源码分支展开，未把静态分析当成现场执行轨迹。

**一次请求有三种查找。** 准入时先确定本请求的可用历史，在满足条件时由 prompt 和布局身份查连续完整前缀。活动请求的根元数据由框架本地状态和页表共同构成，见[请求级索引及准入实验](catalog.md)。每一步在 GPU 查驻留表，只有真实缺行才在进程内查页引用。获取对象字节时，SDK 再检查可用的本机数据或物理读租约。前两种查找成功，都不能证明第三种查找无 RPC。

| 触发时机 | vLLM | SGLang | 需要访问 DS 的条件 |
|---|---|---|---|
| 准入、重算或新的 prefill 分段 | `PrefixScheduler.match`，导入时 `PrefixWorker._load_request` | `restore_prefill_prefixes`，写入时 `_admit` | 有符合条件的联合前缀才查 manifest。调度匹配与执行时保留引用可各查一次 |
| 每步、每组首层 | `hisparse_resolve_residency` | `load_cache_to_device_buffer_mla(skip_io=True)` | GPU 上计算命中、分配槽和生成缺行计划，无 DS RPC |
| 每个需补齐的层 | `SourceLayer.pages[block]` | `requests[slot].pages[layer,page]` | 查 Python 字典无 RPC。`gather_scoped` 以后视缓存、租约和读取模式而定 |
| 新 KV 与前缀发布 | 行镜像或整页迁移，`PrefixWorker.flush` | 下一步备份前一行，prefill 可发布联合页 | 独占尾页可以先在本地追加。提交私有对象、发布公共 manifest、归还租约均有独立时机 |

## 1. vLLM 的请求、块与源页

### 1.1 进程与索引

`HiSparseConnector` 分成调度端与执行端。调度端拥有分配状态和块号，执行端按层持有字节引用。两端通过 `HiSparseConnectorMetadata` 和完成反馈同步，不共享 Python 对象。`Page.owner` 是私有对象作用域，和旧实验中的独立 owner 服务无关。

| 所在位置和容器 | 键 → 值 | 更新者与有效期 |
|---|---|---|
| 调度端 `BlockHashToBlockMap` | `_cache: dict[BlockHashWithGroupId,int]`，再按 ID 索引 `_blocks: list[KVCacheBlock]`。重复键另存 `_dup_ids[hash][id]` | `BlockPool` 的本地前缀索引。块引用归零仍可保留 hash，直到驱逐或重用 |
| 调度端，每个 group 一个 manager | `req_to_blocks: defaultdict[str,list[KVCacheBlock]]`，`[request_id][page_idx]` → 本组的 block | `allocate_slots` 分配。host、device、indexer 各有编号，空块不能当数据源 |
| 调度端 `PrefixScheduler` | `keys[rid]` → 累积摘要元组，`matches[rid]` → `(start,stop)`，`loads[rid]` → `PrefixPage` 元组，`sent_pages[rid]` → 已发送边界 | 匹配、分配、发命令分别写表。`failed` 抑制失败请求重复导入，`finish` 清理 |
| 调度端 `HiSparseCoordinator` | `request_states[rid]` → 含 `host_synced_pages/released_pages/stale_pages` 集合的记录，`pending_transfers[id]` → 挂起迁移，`gpu_copies[hash]` → GPU 块元组，`_gpu_copy_readers[block_id]` → 正在使用的请求、页序号 | `advance_scheduled`、传输完成和驱逐通知维护。`synced_pages` 与 `stale_pages` 支持增量更新 |
| 执行端，每个 `SourceLayer` | `pages: dict[int,Page]`，源块号 → `(ref,transfer,valid,owner,binding,users)` | `mirror`、`bind_public`、`clone` 安装。`valid` 为行位图，`ref` 为 `ObjectRef` 或 `PrivateTail`。不同层同号块的字节不同 |
| GPU，批次张量和跨步状态张量 | `req_id_per_token[t]` → 批内请求号 `r`，`request_state_indices[r]` → 状态槽 `s`。host、hot 表按 `r` 查，device 表和 `device_global_indices/lru_slots` 按 `s` 查 | Worker 每步绑定批序并应用增量。热槽身份只能在对应请求状态和索引组内复用 |

源码定位见 `vllm/v1/core/block_pool.py:58`、`vllm/v1/core/single_type_kv_cache_manager.py:237`、`vllm/v1/hisparse/coordinator.py:50`、`vllm/v1/hisparse/coordinator.py:169`、`vllm/v1/hisparse/external_source.py:64`、`vllm/v1/hisparse/runtime.py:1006`。

### 1.2 准入和联合前缀

`hisparse_source_store` 配合 `pages` provider。独立 `HiSparseConnector`、`joint` 和开启 prefix caching 才使用联合前缀。`MultiConnector` 组合只允许指定的 HiSparse 与 Offloading 两个内置子项，采用 `offloader`，不执行这里的联合发布。关闭外部复用仍可使用私有页。开启外部前缀要求 `eager_host_mirror=True`。

`PrefixLayout` 要求一个 host source 组和一个设备 indexer 组。联合单位 `U=lcm(source_rows,index_rows)`。摘要从模型、配置、布局、角色和 salt 开始，逐单位加入小端 uint32 token 字节。第 k 个 key 覆盖历史至第 k 个完整单位。`source/{layer}/{i}` 和 `index/{layer}/{i}` 必须齐备。LoRA、可恢复输入、encoder 输入或 prompt embeddings 不生成这组 key。

`vllm/v1/hisparse/source_config.py:32` · `vllm/v1/hisparse/external_prefix.py:41` · `vllm/v1/hisparse/external_prefix.py:142`

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant P as PrefixScheduler
    participant W as 执行端 Connector
    participant X as PrefixWorker
    participant D as 执行端 SDK
    S->>S: _get_local_prefix_cache_hit(request, limit)
    S->>P: get_num_new_matched_tokens → match(request, aligned)
    opt 候选非空且允许复用
        P->>P: matched_pages → 调度端 store.resolve(candidates)
    end
    P-->>S: count * U, bool(count)
    S->>S: allocate_slots(request, ...)
    S->>P: update_state_after_alloc → allocate(request, blocks, count * U)
    opt prefix_loads 非空
        S->>W: build_connector_meta → prefix_loads
        W->>X: start_step → load(prefix_loads)
        X->>D: _load_request → PrefixLookup → resolve_snapshot(keys)
        loop 每个连续的 PrefixPage
            X->>D: lookup.retain(page.key)
            D-->>X: LogicalRef
            X->>X: PrefixBinding(hold) → 检查 shards.keys()
            alt page.verify_only
                X->>X: _matches_local(page, binding.shards)
            else 需要导入
                X->>X: imports.append((page,binding))
            end
        end
        opt imports 非空且校验通过
            X->>X: transfer.gather_batch(_index_reads(imports), request_id=req_id)
            X->>X: _bind_sources(page,binding) → bind_public
        end
        W->>X: get_transfer_results → prefix.drain()
        X-->>W: finished, failed
        W-->>S: KVConnectorTransferResults → KVConnectorOutput
        S->>S: update_connector_output → finish_host_import
    end
```

| 调用栈与位置 | 输入 → 处理 → 输出 |
|---|---|
| `vllm/v1/core/sched/scheduler.py:1275` → `vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py:475` → `vllm/v1/hisparse/external_prefix.py:156` | 首次计算时，先取本地命中，再把按块向下对齐的长度传给 `match`。若非 `U` 的倍数则拒绝外部扩展。`matched_pages` 遇第一处缺页或角色不全终止，不跳洞 |
| `vllm/v1/core/sched/scheduler.py:1664` → `vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py:501` → `vllm/v1/hisparse/external_prefix.py:184` | `blocks.get_block_ids()` 按组和页切出 `source_blocks/index_blocks`。旧前缀标成 `verify_only`。异步导入请求进入 `WAITING_FOR_REMOTE_KVS` |
| `vllm/v1/core/sched/scheduler.py:2064` → `vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py:137` → `vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py:488` | `commands` 输出拉取和发布任务。`start_step` 先处理上一步传输、等待事件、回收旧映射、处理 CoW，再导入前缀并恢复必要设备页 |
| `vllm/v1/hisparse/external_prefix.py:437` → `hisparse_onload/prefix_snapshot.py:15` → `vllm/v1/hisparse/external_source.py:272` | Worker 重新取得快照并保留逻辑引用。校验已有本地历史，先将 indexer 数据读入对应设备块，再把 source role 绑定为整页有效的 `Page`。导入本身不要求预取所有 source 字节 |
| `vllm/v1/hisparse/external_prefix.py:475` → `vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py:489` → `vllm/v1/core/sched/scheduler.py:4232` → `vllm/v1/hisparse/coordinator.py:704` | 缺角色、内容不匹配等可恢复错误回报失败，不能计入有效前缀。完成状态不明的 `DrainError` 保留引用并上抛 |

图中执行端 Connector 包含 `HiSparseConnector` 和它持有的 `HiSparseConnectorWorker`。执行端 `get_transfer_results` 主动收集 `prefix.drain()`，`_build_transfer_output` 将 `finished_recving / failed_recving` 装入模型执行返回值。`PrefixWorker` 不向调度器发起 RPC。见 `vllm/v1/worker/gpu/kv_connector.py:293,398`。

跨请求复用共享的是已发布的完整角色表。调度端一次 `resolve` 没有取得永久读权限。Worker 的 `PrefixLookup` 可在同一快照上多次 `retain`，导入与后续 `flush` 各自创建快照。两个请求同时提交同一前缀时，`candidate.publish` 返回胜者。内容不匹配时停止延长已验证的前缀，不能把本地分叉接到另一个请求的历史上。

### 1.3 索引组内哪些操作只执行一次

此处展开 BF16 FlashMLA 的 decode 分支。[整步时序](decode.md)覆盖调度和镜像。调度元数据进入 `HiSparseConnectorWorker.start_step`，有增量时调用模块函数 `update_hisparse_residency`。同一 Worker 的 `prepare_forward` 调各组组长的 `HiSparseCacheHandle.prepare_group_for_batch`，为组内每层设置 `forward`。组长由 `is_group_leader` 标识，与模型层号 0 无关。

```mermaid
sequenceDiagram
    participant B as FlashMLASparseImpl
    participant I as HiSparseMLAIndexGroup
    participant H as HiSparseCacheHandle
    participant R as HiSparseRuntime
    participant P as SourceLayer
    B->>I: convert_logical_to_physical_topk(layer_index, topk, attn_metadata, …)
    I->>H: resolve_residency(req_id_per_token, host_block_table, topk, …)
    H->>R: resolve_residency(device_handle=self, …)
    opt is_group_leader
        R->>R: _resolve_and_stage_group → _launch_residency_kernel
        R->>R: hisparse_resolve_residency → physical_topk_indices, MissRows
        loop 当前层以及 prefetch_decode_group 指定的 followers
            opt external_plans[key] 仍为 MissRows
                R->>P: _swap_rows → prepare_misses(rows, …)
                P-->>R: pairs → external_plans[key]
            end
            R->>P: _swap_rows → gather(hot.cache, pairs)
            R->>R: _mark_staged(copy_stream)
        end
    end
    opt 本层 _swap_staged[ubatch] 为 false
        R->>R: _stage_this_layer → _swap_rows
        R->>P: gather(hot.cache, pairs)
        R->>R: _mark_staged(copy_stream)
    end
    R->>R: wait_for_staged_swap → wait_event(layer_ready)
    R-->>H: physical_topk_indices, valid_topk_counts
    H-->>I: HiSparseTopKResult
    I-->>B: decode_topk, decode_lengths
    B->>I: physical_kv_cache(layer_index)
    I-->>B: 本层 KV 视图
    B->>B: _bf16_flash_mla_kernel(q, kv, decode_topk, decode_lengths, heads)
```

图中 `R` 和 `P` 分别代表当前处理层自己的运行时和页源。各层共享 `group.external_plans[_ubatch_key()][(start,stop)]`。常规 `decode_batch` 设置 `prefetch_decode_group=True`，组长在 copy stream 上逐层调用 `_swap_rows`。后续层进入时，`_swap_staged` 已置位就只等待自己的事件，不再调用 `gather`。没有组预取时，未就绪的层才执行 `_stage_this_layer`。空计划的 `gather` 直接返回。内置 host pool 分支调用 `hisparse_gather_compact`，不经过 `SourceLayer`。见 `vllm/v1/hisparse/runtime.py:1080–1225,1341–1369`。

**GPU 驻留解析的输入输出。** `p` 是请求内逻辑位置，`j` 是选中的热槽号。`B_h/B_d/B_t` 分别代表源页、直接可读设备页和热区的每块行数。公式针对存在相应页表且块号有效的情况。

```text
r = req_id_per_token[t]                         s = request_state_indices[r]
b = device_block_table[s, p // B_d]            若有效直接取 b*B_d + p%B_d
a = host_block_table[r, p // B_h]              g = a*B_h + p%B_h
device_global_indices[s, j] == g               命中复用 j，缺失从 lru_slots 选 j
h = hot_block_table[r, j // B_t]               d = h*B_t + j%B_t
attn_idx = (d // B_t) * attention_block_stride + d%B_t
source = SourceLayer.pages[a]                  pairs += [(g%B_h, d)]
dst_byte = (d // B_t) * stride0_bytes + (d%B_t) * row_bytes
```

`translate_topk_entry` 先得到可用设备行或源行。内核在共享内存中对同一请求的源行建临时哈希表、去重，扫描热槽并分配缺行。`store_hot_index` 将行号按注意力步长转换。无效项输出 `-1`。`g` 是框架的源行号，不能当作 DS 地址。数据由该层 `Page.ref` 和布局解析，精准读取后源偏移还需按返回区间重新计算。

`csrc/hisparse_kernels.cu:208` · `csrc/hisparse_kernels.cu:246` · `csrc/hisparse_kernels.cu:493` · `csrc/hisparse_kernels.cu:561` · `csrc/hisparse_kernels.cu:760`

| 本地调用栈 | 字段装配与同步 |
|---|---|
| `vllm/v1/worker/gpu/kv_connector.py:266` → `HiSparseConnector.start_load_kv` → `HiSparseConnectorWorker.start_step/prepare_forward` | `request_ids` 与 `request_state_indices` 确定批内顺序和稳定状态槽。按 `residency_updates` 更新，和上一步 host 写事件排序 |
| `vllm/v1/attention/backends/mla/flashmla_sparse.py:1011` → `vllm/v1/attention/backends/mla/index_group.py:229` → `vllm/v1/hisparse/runtime.py:1441` → `vllm/v1/hisparse/runtime.py:1178` | `_forward_bf16_kv → convert_logical_to_physical_topk → HiSparseCacheHandle.resolve_residency → HiSparseRuntime.resolve_residency`。Leader 调 `_resolve_and_stage_group`，copy stream 等待 Top-K 就绪 |
| `vllm/v1/hisparse/runtime.py:1024` → `csrc/torch_bindings.cpp:1297` → `csrc/hisparse_kernels.cu:352` | `_launch_residency_kernel` 将 GPU 计划缓冲绑定为 `MissRows(source,destination,counts)`，按微批和 token 切片存入 `external_plans`。所有上下文页可直接读且允许快速路径时，`try_device_only` 异步断言零缺行，计划置空 |
| `vllm/v1/hisparse/runtime.py:1080` → `vllm/v1/hisparse/external_source.py:416` → `vllm/v1/hisparse/plan_export.py:110` | `_stage_this_layer → _swap_rows`。`prepare_misses` 仅首次导出计数范围内的有效 `(g,d)`。启用请求亲和性才增加 `state_indices[req_id_per_token[t]]`，这并非原始字符串请求 ID。普通导出有设备到主机的同步成本 |
| `vllm/v1/hisparse/external_source.py:326` → `hisparse_onload/batch_groups.py:31` | `gather` 检查目的槽冲突和 `valid`，按 `(block,request_slot)` 聚合 `(row,d)`。普通页选择对应 transfer，尾页选择 `PrivateTail`。空计划提前返回。取数失败且未进入不可恢复状态时清空组内 GPU 身份并抛出 |
| `vllm/v1/hisparse/runtime.py:1171` → `vllm/v1/attention/backends/mla/flashmla_sparse.py:1047` | 计算流等待本层 ready event。`decode_topk` 和 `decode_lengths` 返回给执行后端，由它调用 `_bf16_flash_mla_kernel`。索引先写并不意味着字节已经可读 |

### 1.4 写回、可见性和淘汰

```mermaid
flowchart TB
    A["HiSparseRowMirror"] -->|"_resolve_row_mirrors → src,dst,count"| B["runs"]
    B -->|"_enqueue_row_dma → SourceLayer.mirror(source,runs)"| C["changes[block][row] = src + i"]
    C -->|"_write(changes,raw,layout,stream) → entries()"| D["writer, args, options"]
    D -->|"单块 writer.write(*args, **options)"| E["refs[block]"]
    D -->|"多块 WritePipeline.write_entries(…)"| E
    E -->|"安装 Page(ref,writer,valid) 或更新 page.ref, page.valid"| F["SourceLayer.pages[block]"]
    Q["prefix_saves"] -->|"PrefixWorker.flush → PrefixLookup.manifests()"| M{"manifests[page.key]"}
    M -->|"无清单且非 verify_only → _publish_candidate(page)"| U["source 与 index 分片"]
    F -->|"新建 source 分片时 share(block,shard_id)"| U
    U -->|"candidate.publish(shards) 且 candidate.matches"| L["lookup.retain(page.key)"]
    M -->|"已有清单且 _matches_local(page,existing)"| L
    L -->|"PrefixBinding(hold)"| J["binding"]
    J -->|"_bind_sources → bind_public(block,ref,binding)"| Y["公共 Page"]
```

1. `HiSparseCoordinator.build_row_mirrors` 按块切开调度区间，设备源为每组 `block_id*B+off`，目标为 host 组 `block_id*B+off`。缺块时跳过对应页。Worker 可根据实际 `slot_mapping` 修正候选。`vllm/v1/hisparse/coordinator.py:849`、`vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py:581`。
2. `mla_attention.py` 在 KV 更新之后调用 `HiSparseCacheHandle.finish_kv_update`。只有绑定了回调的非 dummy、非 decode、非 FULL Graph、非微批分支才可调用 `submit_layer_mirror`。普通 decode 由 `GPUModelRunner → finish_forward → _finish_mirror_phase → _enqueue_host_mirror → _enqueue_row_dma → mirror` 处理需要镜像的层。`_finish_mirror_phase` 返回后，`finish_forward` 才调用 `prefix.flush`。没有完整 prompt 页的保存命令时，`flush` 直接返回。已有清单时校验本地内容，避免再次 `share`。另有计划性整页 `_transfer_external_pages`。`save_kv_layer` 本身为空。`vllm/model_executor/layers/attention/mla_attention.py:1104`、`vllm/v1/hisparse/runtime.py:1383`、`vllm/v1/worker/gpu/model_runner.py:2343`、`vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py:762`、`vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py:945`、`vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py:447`。
3. `_write` 计算 `old.valid | written`。独占、无重叠的私有尾页可以追加，其他局部写以旧引用为基础生成新版本。等待这一批返回引用后才安装页表，再退还旧引用。延迟封页时先持有可读尾页，成功回调才替换为对象引用。`share` 等待封页并检查完整位图，私有对象转公共对象还会 `acquire_read → bytes(lease.view) → put`，这条前缀发布路径有复制。`vllm/v1/hisparse/external_source.py:127`、`vllm/v1/hisparse/external_source.py:201`、`vllm/v1/hisparse/external_source.py:279`、`vllm/v1/hisparse/external_prefix.py:391`。
4. CoW 先 `clone` 固定快照，再共享同一个 `Page`，后续写分离。调度端的 `KVCacheBlock.ref_cnt`、Worker 端的 `Page.users`、`PrefixBinding.readers`、SDK 的物理读租约各自计数。`released_sources` 记录重分配块及归零、无 hash 的非空块，Worker 下一次 `start_step` 在复用前执行 `release → _replace → _drop`。`users==0` 后才关闭私有作用域或释放公共绑定，失败项可重试。`vllm/v1/hisparse/block_pool.py:23`、`vllm/v1/hisparse/external_source.py:223`、`vllm/v1/hisparse/external_source.py:290`、`vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py:553`。
5. GPU 页的 `host_synced`、交还分配引用、实际被驱逐是三个时点。设备页可在交还引用后继续命中，真正被驱逐时才撤销映射。请求结束删掉连接器的请求表项，已缓存的公共页可留存。`vllm/v1/hisparse/coordinator.py:436`、`vllm/v1/hisparse/coordinator.py:472`、`vllm/v1/hisparse/coordinator.py:1031`、`vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py:524`。

## 2. SGLang 的请求槽和按层页表

`coordinator_factory` 读取 `sparse_extra_config["datasystem"]`。配置未给出时使用原生协调器。下文限定为 `DataSystemCoordinator` 和普通 CUDA DSA 的同进程 prefill/decode。`plan_only=True` 让原生内核计算驻留和缺行，实际取数交给页源。

此版 `arg_groups/hisparse_hook.py:124–149` 的 `validate_hisparse` 要求 `disable_radix_cache`。普通请求经过通用 `match_kv_cache` 入口也没有本地 radix 跨请求命中。`ScheduleBatch.prepare_for_extend` 另行调用 `restore_prefill_prefixes`，根据允许的 token 范围查 DS 前缀。可选的[一次 P/D 交接](metadata.md)使用票据，普通分段复用本请求已有状态。

### 2.1 三张映射表和两类身份

| 进程内位置 | 输入键 → 值 | 访问和更新 |
|---|---|---|
| GPU `ReqToTokenPool.req_to_token`，int32 二维张量 | `[slot,p] → full_loc`，`slot=req.kv.req_pool_idx` | 请求分配、扩展或恢复前缀时填写。`full_loc` 是 KV 分配器位置，不是请求内行号 |
| GPU `full_to_hisparse_device_index_mapping` | `[compressed_loc] → device_loc` | prefill 用 `translate_loc_from_full_to_hisparse_device` 找到设备源。decode 将新分配位置映射到保留槽 |
| GPU `req_to_host_pool`，int64 二维张量 | 正常准入后 `[slot,p] → p`，无效为 `-1` | `_set_logical_rows` 和备份成功后填写。此时它保存请求内行号。P/D 直接准入在转换前可暂存 ingress 位置 |
| GPU `req_to_device_buffer`，int64 二维张量 | `[slot,j] → 设备行号` | `alloc_device_buffer/_grow_device_buffers` 分配。`req_device_buffer_size[slot]` 是 CPU 容量表 |
| GPU `req_device_buffer_tokens`、`req_device_buffer_token_locs`、`lru_slots` | `[layer,slot,j] → token 身份、设备行、LRU 顺序项`，分别为 int32、int32、int16 | 驻留内核读改，保留最新 token 的槽与可淘汰热槽分开。释放时重置 |
| CPU `DataSystemCoordinator.requests: dict` | `slot → RequestPages`，其中 `pages[(layer,page)] → (transfer,ref)` | `request_id` 为外部字符串 ID，`slot` 可回收。`length` 限制可读范围，`holds` 持有公共前缀，`retired` 保存待清理的旧引用 |

`python/sglang/srt/mem_cache/memory_pool.py:533` · `python/sglang/srt/managers/hisparse_coordinator.py:729` · `python/sglang/srt/managers/hisparse_coordinator.py:1214` · `python/sglang/srt/managers/hisparse_datasystem.py:532` · `python/sglang/srt/managers/hisparse_page_source.py:23`

```mermaid
flowchart TB
    P["slot, p, layer"] -->|"req_to_token[slot,p]"| L["full_loc"]
    L -->|"translate_loc_from_full_to_hisparse_device(full_loc)"| V["prefill 数据源"]
    P -->|"load_cache_to_device_buffer_mla → j"| T["layer, slot, j"]
    T -->|"req_device_buffer_token_locs[layer,slot,j]"| D["device_loc = d"]
    P -->|"缺行 → _miss_src = req_to_host_pool[slot,p]"| R["source"]
    R -->|"divmod(source,page_size)"| O["page, offset"]
    O -->|"requests[slot].pages[layer,page]"| F["transfer, ref"]
    F -->|"ref, kv_layers[layer], row_layout"| I["item"]
    O -->|"pairs 中的 offset"| I
    D -->|"缺行 → _miss_dst → pairs 中的 target"| I
    I -->|"gather_scoped([(reader, request_id, item), …])"| K["kv_layers[layer] 已补齐"]
    D -->|"top_k_device_locs_buffer[b,k] = d"| A["page_table_1"]
    D -->|"命中 → kv_layers[layer][d]"| H["已驻留 KV"]
    A -->|"_forward_flashmla_sparse(page_table_1, …)"| Z["DSA attention"]
    H -->|"kv_cache"| Z
    K -->|"gather 返回后使用 kv_cache"| Z
```

图中 `item=(ref,kv_layers[layer],row_layout,row_layout,[(offset,target),…])`。源和目的由同一条 `(slot,source,target)` 缺行记录关联。`page_table_1` 的对应项在内核内就写入，只有所有缺行已补齐才返回给 attention。全命中时无需读取页表。

例如请求槽 6、层 3、位置 130、每页 64 行，源是 `requests[6].pages[3,2]` 内第 2 行。若换入目的设备行为 417，则 `pairs=[(2,417)]`，attention 用设备行 417。另一个请求即使也要位置 130，必须先查自己的 `RequestPages`。共享仅通过保留的相同公共对象引用发生。

### 2.2 准入、导入和发布

| 入口 → 内部调用 | 关键字段与可见性 |
|---|---|
| `ScheduleBatch.prepare_for_extend → restore_prefill_prefixes → _restore_one → _prefix_keys` | 有 `compatibility_id` 且 TP=PP=1 才启用。摘要域含模型兼容 ID、salt、extra_key、dtype、页大小、行宽、index 与 KV 层。将上一摘要与整页小端 int64 token 拼接后再次摘要。多模态、LoRA、会话等路径返回空键。与 vLLM 的公共键不互通 |
| `_retain_prefix → PrefixLookup.manifests/retain → _history_matches` | 从已对齐的 `prefix_len` 起，受 `extend_end-1`、最大命中长度和可用页数约束。逐页确认 `kv{i}`、`index{i}` 角色齐备。已经有本地历史时还需验证它与公共历史一致 |
| `_restore_pages → alloc_extend → _prefix_reads → gather_batch` | 取回 index 和 KV 到新分配的位置。成功才更新 `prefix_len/num_matched_prefix_tokens/storage_hit_length`。已有分配则写 `req_to_token`，否则通过 `external_prefixes` 交给 `alloc_for_extend`。普通失败释放未交付的位置，完成未知则保留引用 |
| `SchedulerBatchResultProcessor.process_batch_result_prefill → admit_request_into_staging → _admit → _write_rows → DataSystemPageSource.append` | prefill 完成后等待 producer stream，按真实 GPU 位置组织各层数据。可共享整页走 `_publish_page`，已存在的候选检查长度及各角色摘要。竞争时以胜者为准，内容不符或保留失败时当前活动请求从该页起改写私有页 |
| `_set_logical_rows → ack_staging_queue → move_ready_reqs → alloc_device_buffer` | 登记请求内行号，按完成事件顺序进入运行队列，初始化设备槽并设置 `_skip_first_backup`。只需发布即结束的 prefill 另走 `publish_finished_prefill` |

源码定位见 `python/sglang/srt/managers/schedule_batch.py:952`、`python/sglang/srt/managers/schedule_batch.py:1026`、`python/sglang/srt/managers/hisparse_datasystem.py:208`、`python/sglang/srt/managers/hisparse_datasystem.py:298`、`python/sglang/srt/managers/hisparse_datasystem.py:395`、`python/sglang/srt/managers/hisparse_datasystem.py:504`、`python/sglang/srt/managers/scheduler_components/batch_result_processor.py:580`、`python/sglang/srt/managers/scheduler.py:4994`、`python/sglang/srt/managers/hisparse_coordinator.py:1159`。

P/D 分离走另一条路径。`admit_request_direct` 可使用已接收的主机行，`_bind_prefix` 对已持有的公共前缀只恢复 index，再把各层 KV 引用写入 `state.pages`。此路径和普通 `_restore_pages` 的数据量不同。`python/sglang/srt/managers/hisparse_datasystem.py:265`、`python/sglang/srt/managers/hisparse_datasystem.py:605`。

### 2.3 多步解码时的写入顺序

以下是 `mapped_reader is None`、批次非空、普通 DSA 解码的成功分支。`ScheduleBatch` 在调度侧准备位置，`ModelRunner` 在模型执行入口单独调用 `prepare_decode`。图中 `L` 是本步序列长度。

```mermaid
sequenceDiagram
    participant B as ScheduleBatch
    participant M as ModelRunner
    participant A as DSA backend
    participant C as DataSystemCoordinator
    participant P as DataSystemPageSource
    participant W as WritePipeline
    loop 每个 decode step
        B->>C: prepare_for_decode → map_last_loc_to_buffer(…)
        C->>C: _eager_backup_previous_token(…)
        opt 非首次且 L-1 与 state.length 不同
            C->>C: pos=L-2, src=req_to_device_buffer[slot,min(pos,capacity)]
            C->>P: _write_rows → append(state,pos,[src],kv_layers,decode=True)
            P->>W: write_layers(transfer,op_id,layers,layout,pairs,size,…)
            W-->>P: shards[role] → ref
            P->>P: state.pages.update(changes), state.length += 1
            P-->>C: append 返回
            C->>C: req_to_host_pool[slot,pos] = pos
        end
        C->>C: _grow_device_buffers → reserved_buffer_loc
        M->>C: prepare_decode(forward_batch.batch_size)
        loop 每个 DSA 层
            opt k 非空且 save_kv_cache
                A->>A: forward_decode → store_mla
            end
            A->>C: swap_in_selected_pages(req_pool_indices,seq_lens,topk,layer_id)
            alt _is_shared_index_layer[layer_id]
                C->>C: 检查 layer_id 属于 _ready_shared_layers
            else 独立索引层或共享组首层
                C->>C: super()._run_swap_in_kernel(record_plan=True)
                C->>C: export_miss_plan → (slot,source,target)
                C->>P: _apply_plan → gather(requests,plan,layer_id)
                loop skip in _prefetch_groups.get(layer_id, ())
                    C->>P: _apply_plan → gather(requests,plan,skip)
                end
                C->>C: _ready_shared_layers = _prefetch_groups.get(layer_id, ())
            end
            C-->>A: top_k_device_locs_buffer → page_table_1
            A->>A: _forward_flashmla_sparse 或 _forward_flashinfer_sparse_mla
        end
    end
```

| 调用点 | 输入、处理和输出 |
|---|---|
| `python/sglang/srt/managers/schedule_batch.py:1786` → `python/sglang/srt/managers/hisparse_coordinator.py:1222` → `python/sglang/srt/managers/hisparse_datasystem.py:663` | 设本步序列长度为 `L`。首步跳过备份。后续若 `L-1 != state.length`，取 `pos=L-2`、`j=min(pos,device_buffer_size)`，等待生产流，按 `req_to_device_buffer[slot,j]` 找上一 token 的各层 KV。随后为本步的 `L-1` 重新绑定位置 |
| `python/sglang/srt/managers/hisparse_page_source.py:100` | `append` 要求 `start==state.length`。按页拆出 `(src,offset)`，`write_layers` 以旧引用为基础写增量。准备完所有层后，`pages.update(changes)` 和 `length+=length_delta` 才生效。延迟封页回调再安装对象引用，旧引用进入 `retired`。decode 不带公共 key |
| `python/sglang/srt/model_executor/model_runner.py:2321` → `python/sglang/srt/layers/attention/dsa_backend.py:3403` → `python/sglang/srt/managers/hisparse_datasystem.py:756` | 在常规 DSA 分支，有新 KV 且允许保存时 `store_mla` 写当前行，`swap_in_selected_pages` 接收本步 Top-K。`layer_id` 必要时映射到池内层号，已预取的共享层必须在 `_ready_shared_layers` 中 |
| `python/sglang/srt/managers/hisparse_datasystem.py:686` → `python/sglang/srt/managers/hisparse_coordinator.py:1500` → `python/sglang/srt/managers/hisparse_page_source.py:74` | `record_plan=True` 输出 `_miss_src/_miss_dst/_miss_count`。`skip_io=True` 跳开原生数据复制。`export_miss_plan` 用有效计数筛选，输出 `(slot,source,target)`，可选 `IndexerQueue.export` |
| `python/sglang/srt/managers/hisparse_page_source.py:202` → `hisparse_onload/batch_groups.py:31` → `python/sglang/srt/layers/attention/dsa_backend.py:3487` | 检查 `source<state.length`、目标容量及写冲突，按 `(slot,page)` 合并。`request_id` 取 `state.request_id`。相同计划应用到所有共享层之后，才把 `page_table_1` 交给后端 |

若配置 `mapped_reader`，`super()._run_swap_in_kernel` 返回后改走 `mapped_reader.consume`，直接传本层及预取层号、请求槽、缺行计数、源、目的和结果张量，跳过 `export_miss_plan` 与 `_apply_plan`。共享层尚未就绪时直接报错。

当前 token 当步已在设备上可见。请求若在这一轮结束，不保证再有下一轮将其备份成私有对象。不能用“每步结束已提交所有层”描述该实现。

### 2.4 失败、请求撤销与并发

- `_apply_plan` 普通异常会把本组首层相关的 `req_device_buffer_tokens` 置为 `-1` 并上抛。无法确认 CUDA 完成时，`requires_healthy_device` 记录 `DrainError`，禁止继续复用该 Worker。`python/sglang/srt/managers/hisparse_datasystem.py:41`、`python/sglang/srt/managers/hisparse_datasystem.py:732`。
- `RequestRetirer.release/retract → DataSystemCoordinator.release_request → HiSparseCoordinator.release_request` 区分 staging 与运行中的请求。等待可能重叠的生产流，归还物理槽、清映射、重置 LRU，再由 `RequestPages.close` 等待封页、关闭私有作用域、释放逻辑引用。`python/sglang/srt/managers/scheduler_components/request_retirer.py:97`、`python/sglang/srt/managers/hisparse_coordinator.py:1417`、`python/sglang/srt/managers/hisparse_datasystem.py:775`、`python/sglang/srt/managers/hisparse_page_source.py:45`。
- 两个框架的这些字典和张量都在本地管理，不提供跨进程锁。应用依靠调度顺序、事件和完成反馈控制同一槽的复用。跨请求的公共前缀用完整角色发布与逻辑保留处理竞争。若多个请求的读取属于同一开启 `scoped_reads` 的 transfer 锁域，`gather_scoped` 才会合并相邻工作并按预算切批。其他情况按连续的 reader 和 request ID 分组。一个框架批次可能产生多个物理 READ。

## 3. 测试入口实际覆盖的调用栈

`hisparse-lab/scripts/native_read.py` 对两个适配器都用相同的历史和缺行计划。`trace` 校验 HS-023 输入摘要后轮用前两组 Top-K，在 CPU 用标签和 LRU 生成缺行。`device_plan` 只是将计划转换为张量。每请求初始 4096 行，页大小 64 行，每行 584 B，512 个普通热槽，另保留最新行。`append` 模式每 4 步追加一行。数据由固定种子生成。

```text
scripts/native_read.py:281  run → store_for → PageTransfer
  :325  Vllm → PageSourcePool.bind_layer(meta_tensor)
        Sglang → DataSystemPageSource.new_request(str(i))
  :326  adapter.plan(step)  对所有 step 预先生成
  :330  adapter.mirror(history, 0)
  :335  for step, plan
    :341  可选 mirror(incoming, step.append)
          Vllm.mirror   → SourceLayer.mirror → _write
          Sglang.mirror → DataSystemPageSource.append(layer=0 的张量表)
    :343  Vllm.export   → SourceLayer.prepare_misses
          Sglang.export → export_miss_plan
    :345  Vllm.gather   → SourceLayer.gather
          Sglang.gather → DataSystemPageSource.gather(requests, plan, 0)
          两者均进入 gather_scoped
    :347  synchronize → 截止计时
    :365  strict 逐步校验或 light 最后一步校验
  :381  ReplaySession 退出并检查租约回收及窗口余额
```

| 可以由该脚本验证 | 该脚本没有调用 |
|---|---|
| 两套源行编号转换、真实页源写入、导出、取数、目标字节和回收 | 调度准入、联合前缀真实发布与跨请求导入、完整 Worker 启动、请求抢占与恢复 |
| 在配置真实 DS 且相应计数通过时，验证指定 native READ 路径有实际提交和完成 | GPU 驻留内核、模型生成的本步 Top-K、真实 attention、采样、TTFT 与 TPOT |
| `mirror_ns`、`plan_export_ns`、`gather_host_ns`、`fence_ns` 及进程 CPU 时间 | 真实跨层并行、前后步重叠、CUDA Graph 重放、整机 DS Worker CPU 开销 |

`ready_ns` 从写回结束起算，含计划导出、主机 gather 与设备同步。`total_ns` 再加本步可选写回。构建计划、初始历史、校验和关闭单独处理。CPU fixture 不经过 URMA。真实 Worker/Client 模式还要求 SDK 调用无失败、WR 非零且全部完成、字节非零，关闭后驻留键归零且释放计数增加。`scripts/native_read.py:33`、`scripts/native_read.py:89`、`scripts/native_read.py:315`、`scripts/native_read.py:369`。

**布局和模型限制。** 本脚本是一层线性页，`64×584=37,376 B`。另一脚本 `scripts/native_read_probe.py:11` 构造 `37,440 B` 页，按 `row*576` 和 `64*576+row*8` 分别取 value、scale。它只检查 DS 协议与紧凑区间结果。借用 V4 的 Top-K 样本、验证分段字节都不能证明已运行 V4 模型。

vLLM 的外部源要求单 rank MLA、禁用投机解码，默认 eager。显式 PIECEWISE 仅允许受约束的 V2/V3/V3.2 分支。SGLang 的 DS 协调器要求 CUDA、`HiSparseDSATokenToKVPool`、`index_kpool==1`、连续 MLA 行且无 draft。原生协调器中另有 DSV4 分支，不能据此推断 DS 协调器支持它。SGLang 的 mapped history 图捕获要求本地且 `native_read_mode=off`，不覆盖这里的 Worker/Client 远端读。`vllm/v1/hisparse/graph_policy.py:19`、`python/sglang/srt/managers/hisparse_coordinator.py:589`、`python/sglang/srt/managers/hisparse_datasystem.py:65`、`python/sglang/srt/managers/hisparse_datasystem.py:99`。
