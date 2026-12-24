# 请求如何找到 KV Cache · 元数据、索引与副本

[架构视图](design.md) · [top-k 寻址](topk.md) · [多轮 decode](decode.md) · [框架实现](framework.md) · [DataSystem 目录](directory.md)

**收到一条请求，框架先确定已有多少连续历史可用。** 对新 prompt，可用历史来自本机计算结果和已发布的共享前缀。对正在 decode 的请求，框架已经持有上一步留下的块表、页引用和设备驻留状态。两者的查询入口不同。

## 请求入口与根元数据

这里把“根元数据”定义为能回答三个问题的记录或一组关联表。它们描述当前请求已算到哪里、每一层每一页从何处读、哪些行还不能读。**普通路径由推理框架维护这组信息。** 在本书核对的 DataSystem B089 和主线版本中，HiSparse 适配器没有写入一条可供 `get(request_id)` 恢复整份 KV 的记录。

| 进入框架时已知什么 | 先查什么 | 能得到什么 | 仍需完成什么 |
|---|---|---|---|
| 新请求，携带 prompt、模型与缓存配置 | 框架已有计算进度，再按允许复用的范围计算候选前缀键 | 连续命中长度、按单位排列的角色引用 | 校验、持有并装入可复用部分。剩余 token 由 prefill 计算。零命中也能建立请求 |
| 同一进程继续 decode | vLLM 的 `req_to_blocks[rid]` 与执行端块表，或 SGLang 的 `requests[slot]` | 已分配的页、可用行和本地引用 | 逐层查设备驻留，缺行才访问页源。必要时获取物理读授权 |
| SGLang 显式启用分离式 prefill/decode 交接 | 接收端用约定上下文推导 `ticket`，调用 `claim_handoff` | 截至 prompt 结束的一次交接记录，包含长度、公共页键和私有分片引用 | 校验并建立接收端页表，确认交接后回收来源。后续 decode 不更新该记录 |
| 原进程状态已丢失，只有旧 `rid` | 普通路径没有按此 ID 查询当前页表的入口 | 不能推导私有页版本、合法尾长或持有者 | 若另存了输入和已生成 token，可重新匹配可复用部分并重算其余历史。仅凭 ID 无法续跑 |

`rid` 是推理请求标识。一个请求可以引用多个公共单位和许多私有对象，两个不同 `rid` 也可引用同一个公共单位。DataSystem 接口接收的是调用方构造的对象键。`QueryMetaReqPb.request_id` 由 Worker 为一次目录请求生成，不能拿它查模型请求。`ObjectMeta` 记录单个对象的位置、版本和长度，无法列出某个会话的所有层和页。

入口见 vLLM `vllm/v1/core/sched/scheduler.py:1274–1313`、`vllm/v1/hisparse/source_config.py:98–139`、`vllm/v1/hisparse/external_prefix.py:100–231,437–491`。DataSystem 服务见 `src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp`，B089 第 2394–2399 行、主线第 3414–3419 行。

### 一个 prompt 如何产生多个可查的键

下图用 vLLM 独立 `HiSparseConnector` 的联合前缀举例。`U = lcm(source_rows, index_rows)`。为便于演示取两者都是 64，prompt 有 214 个 token，无本机命中。`K0`、`K1`、`K2` 是本图对三个 `page_key` 的简写。图中区间均为左闭右开。

```mermaid
flowchart TB
    I["Request · prompt_token_ids[0:214]"] -->|"PrefixLayout.keys(tokens, cache_salt)"| K["keys[rid] = (K0, K1, K2)"]
    K -->|"PrefixScheduler.match · resolve(keys[0:3])"| Q["HiSparseStore._resolve_unique"]
    Q -->|"_key(manifest, K0)"| M0["K0 · hash 前 64 个 token"]
    Q -->|"_key(manifest, K1)"| M1["K1 · hash 前 128 个 token"]
    Q -->|"_key(manifest, K2)"| M2["K2 · hash 前 192 个 token"]
    M0 -->|"_manifest_refs"| R0["shards · [0,64)"]
    M1 -->|"_manifest_refs"| R1["shards · [64,128)"]
    M2 -->|"_manifest_refs"| R2["shards · [128,192)"]
    R0 -->|"record[0]"| C["matched_pages · 连续且角色齐全"]
    R1 -->|"record[1]"| C
    R2 -->|"record[2]"| C
    C -->|"3 个单位 · allocate → commands"| B["prefix_loads[rid] · 3 个 PrefixPage"]
    B -->|"_load_request · retain → gather_batch"| E["index_blocks → 设备索引"]
    E -->|"_bind_sources → bind_public"| D["source_blocks → SourceLayer.pages"]
```

**键覆盖的上下文长度和清单实际指向的数据长度不同。** `K2` 的摘要包含兼容域、salt 和前 192 个 token。它的清单只描述第三个单位 `[128,192)` 的 source 与 index 数据，既没有指向 `K1` 的父指针，也没有列出前 128 个 token 的页地址。框架从已有的 token 序列一次生成全部候选键，可以批量查，不需要逐级访问远端树。若只给出 `K2`，SDK 无法反向枚举前两个单位。

`HiSparseStore.resolve(page_keys)` 按输入顺序返回 `list[dict[role,ObjectRef] | None]`。`matched_pages` 遇到第一份空记录或角色集合不完整就停止计数。批量查询可能已经取回后面的清单，匹配结果仍然只取连续部分。只有执行端重新核对并持有引用、导入 index、绑定 source 成功后，调度端才可采用该段历史。普通未命中与执行端导入失败分别走计算和失败处理，详见[调用栈](decode.md)。

以图中的 `K2` 为例，在内存模式下令 `H` 表示对 UTF-8 字符串取 SHA-256 十六进制。下面省略租户前缀，层名取自准入用例。`kv_ref`、`index_ref` 均为数据对象引用。

```python
S = "hs1." + H(namespace) + ".m"
manifest_key = S + ".manifest." + H(K2)
manifest = {
    "type": "manifest",
    "page": K2,
    "shards": {"source/L/0": kv_ref.to_dict(), "index/I/0": index_ref.to_dict()},
}
```

`manifest_key` 对应的值是序列化后的清单。`kv_ref.key` 才指向本层该块的 KV 字节，`index_ref.key` 指向 indexer 的数据。角色名末尾的 `0` 是**联合单位内部**的块序号，`K2` 所在的请求逻辑位置由 `PrefixPage.position = 2` 表示。实际分配的设备或源池块号放在 `index_blocks / source_blocks` 中，不能从 `K2` 计算出来。

若只存 `H(完整 prompt)` 这一条根记录，两个末尾不同、前 192 个 token 相同的请求，用整串键做一次精确查找会互相错过。当前实现让两者生成相同的前三个键，代价是首次准入需处理的候选数随完整单位数增长。批量查询减少往返次数，仍要处理每个候选的存在性和命中清单。

### 可复现的准入结果

在 B089 和主线各运行 10 个 CPU 用例。调用真实的 `Request`、`PrefixLayout`、`PrefixScheduler.match / allocate / commands / finish` 和 `HiSparseStore`。用内存字典替代 KV 服务，给定本机已算长度与分配的块号。脚本还逐项断言三份清单的实际 JSON 字段。以下结果截至调度端生成导入命令，未运行执行端、GPU 或物理网络。

| 清单与请求条件 | 本机已算 | 本次查询的单位 | 新增可导入 token | 原因 |
|---|---:|---|---:|---|
| 只有 `K2` | 0 | 0、1、2 | 0 | 后面的完整清单无法补第一个缺口 |
| 只有 `K0` 和 `K2` | 0 | 0、1、2 | 64 | 第 2 个单位缺失，须从位置 64 开始计算 |
| 三份均在，请求 A 换成 B，输入相同 | 0 | 0、1、2 | 192 | 请求 ID 未参与外部键计算 |
| 三份均在，本机已有一单位 | 64 | 1、2 | 128 | 调度端只查后缀。执行命令还含第 0 单位的 `verify_only` |
| 本机已有全部三个完整单位 | 192 | 无 | 0 | `match` 未调用 `resolve`，仍有 22 个 token 待算 |
| 结束 A 后复用同一 ID，改动 `tokens[70]` | 0 | 0 和两个新键 | 64 | 第二个及后续累积摘要都改变 |
| 原输入换 `cache_salt` | 0 | 三个新键 | 0 | 缓存域隔离 |
| 输入截到恰好 192 个 token | 0 | 0、1 | 128 | `get_max_cache_hit_length` 为 logits 保留最后一个 token，191 向下对齐到 128 |

[两版结果](admission-evidence.csv) · [采集脚本](capture_admission.py)。`resolve_calls` 只计调度器发出的 SDK 调用，不能换算成 RPC 次数。执行端持有前缀、每批读数据以及写回另行计数。

## 一份正在增长的请求 KV 由谁管理

仍以三份清单均已导入的请求为例。按每 token 一行说明，压缩模型需先按层换算行号。prefill 完成后，前三个单位可引用公共页。最后 22 行不能独立构成完整的联合前缀。第一个新输入行 `p=214` 落在 `divmod(214,64)=(3,22)`。这次追加改变的是该层的私有尾页和本地有效范围，已有公共清单仍可供其他请求使用。

| 管理范围 | 查找入口与实际内容 | 如何建立、更新和释放 |
|---|---|---|
| vLLM 活动请求 | 调度进程 `Request.num_computed_tokens` 记录计算进度，各组 `req_to_blocks[rid][q]` 给出块。执行端 `host_block_table[r,q] → a`，按层 `SourceLayer.pages[a] → Page`。`Page.valid` 是行位图 | `PrefixWorker._load_request` 绑定共享来源。`mirror → _write` 处理新增行并更新页。块别名由 `Page.users` 管理，最后一个使用者退出后才能释放来源。调度进度不能单独证明源行已经写好 |
| SGLang 活动请求 | `req.kv.req_pool_idx → slot → DataSystemCoordinator.requests[slot]`，`RequestPages.length` 是已纳入页源的长度，`pages[layer,q] → (transfer,ref)` | `_admit` 建立请求状态。`_write_rows → append` 准备各层后更新页和长度。最近的设备行可先于备份存在。`release_request` 清理引用并归还资源 |
| DataSystem 公共数据 | `manifest(page_key) → shards[role] → ObjectRef.key`。同一单位可关联多层、多块。Master 按对象键管理目录，Worker 保存清单正文和数据 | `publish_manifest` 发布完整角色。`retain` 保护依赖，对象地址另由物理授权管理。一个请求结束不等于删除共享清单 |
| 私有新增数据 | 本地 `Page.ref` 或 `state.pages` 指向已提交对象，启用尾页缓冲时也可指向本地 `PrivateTail`。私有作用域及操作号控制对象归属 | 新版本写成后替换本地引用，旧版本待使用者释放再回收。`commit` 只确认这次对象写入，不会自动发布前缀或持久化整请求的进度 |

**为什么可以省去整请求目录。** 准入时已有 prompt 可以重建所有公共候选键。运行时已有本地页表可以定位私有历史，追加一个 token 只需更新发生变化的页。另写一份可从任意机器接管的全局目录，还要约定跨层一致的提交点、旧版本保留期限和接管者权限。当前正常路径不承诺原进程丢失后按请求 ID 继续 decode。代价是必须保留框架状态，或具备重算所需的输入。需要跨机接管时，见[交接与恢复边界](metadata.md)。

下文按这些入口展开各张表。A 指接收代理请求的 Worker，B 指持有源对象的 Worker，M 指负责该键的 Master 服务。M 可与 Worker 同进程。`TBB` 指 `tbb::concurrent_hash_map`。GPU 张量均为进程内设备数组。以 B089 为主，另列主线差异。

## 从 token 序列到清单对象

vLLM 的本机块哈希与外部页键分别计算。只有独立的 `HiSparseConnector` 启用 `joint`、前缀缓存与 `eager_host_mirror`，才走这里的联合前缀流程。`MultiConnector` 使用 `offloader` 管理 indexer 时不走该流程。SGLang 的外部匹配还要求设置 `compatibility_id`，并满足单 rank 和输入类型限制。

| 查询范围 | 实际输入和组键方法 | 谁查哪张表 | 输出及后续操作 |
|---|---|---|---|
| vLLM 本机完整块 | `Request.update_block_hashes` 计算 `hash_function((parent_block_hash, tuple(block_tokens), extra_keys))`。按组查询时拼接 `group_id.to_bytes(4,"big")` | 调度进程 `BlockPool.get_cached_block → BlockHashToBlockMap.get_one_block`，用字节串查 `_cache`，再以整数查 `_blocks` | 返回各组的块或缺失。协调器汇总可用长度，作为外部查询的起点。已有本机命中不发 DS 查询来翻译块号 |
| vLLM 联合前缀 | `PrefixLayout.keys` 以 `identity` 初始化 SHA-256，先加入 JSON 编码的 salt，每个完整单位再加入小端 uint32 token 序列，保存当时的十六进制摘要 | `PrefixScheduler._keys` 将结果缓存在 `keys[rid]`。单位大小为 source 与 indexer 块行数的最小公倍数 | `keys[start:stop]` 传给 `resolve`。输入不兼容、长度不对齐或无候选时不查。执行端用 `PrefixPage.key` 再取得相应角色 |
| SGLang 已有历史 | `Req.init_next_round_input → match_kv_cache → tree_cache.match_prefix` 是通用入口 | 此版 `validate_hisparse` 强制 `disable_radix_cache`。普通非会话请求在禁用的树上得到空匹配。`_prefix_keys` 也排除 session 请求 | `_restore_one` 检查 `req.prefix_len` 和 `holds_kv`。本请求此前算过的分段可保留，不能由此推断本机跨请求 radix 命中 |
| SGLang DS 前缀 | `_prefix_keys` 先摘要 `sglang-dsa-v1`、兼容 ID、salt、extra_key、dtype、页大小、行宽和各层定义，逐页算 `SHA256(previous_digest + little_endian_int64_tokens)` | 协调器在本次 extend 中对 `origin_input_ids` 计算候选，用 `old // page_size` 跳过已持有部分。受 `extend_end-1` 和分配器可用页数限制 | `_retain_prefix` 查完整角色，长前缀沿用已经校验的历史。未发布的私有页无此键 |
| DS 清单 | SDK 用各框架的 `page_key` 构造 `m`，内容为 `{type:"manifest",page:page_key,shards:{role:ref}}` | SDK 在当前快照或活跃记录中查，未命中时探测对象存在性并获取清单 JSON。Worker 有清单内容，Master 目录保存版本、大小及位置 | `_manifest_refs → ObjectRef.from_dict → _check_ref`。读取时 `ref.key` 对应另一个数据对象，不能把清单键传给原生 READ |

源码见 vLLM `vllm/v1/request.py:245–250`、`core/kv_cache_utils.py:57–68,746–776,1012–1097`、`core/kv_cache_manager.py:406–448`、`core/block_pool.py:181–206`、`hisparse/external_prefix.py:41–121,142–200`。SGLang 在 `python/sglang/srt/` 下的 `managers/req.py:1147–1206`、`mem_cache/common.py:215–270`、`arg_groups/hisparse_hook.py:124–149`、`mem_cache/unified_radix_cache.py:786–795`、`managers/schedule_batch.py:961–965`、`managers/hisparse_datasystem.py:208–243,395–420`。SDK 键格式和写入记录详见[对象字典](metadata.md)。

## 准入与每步查表

### vLLM

| 所在进程与字段 | 容器、键 → 值 | 读写 API、有效期和并发边界 |
|---|---|---|
| 调度进程 `BlockHashToBlockMap` | `_cache: dict[BlockHashWithGroupId,int]`，块号再查 `_blocks: list[KVCacheBlock]`。重复项 `_dup_ids[hash]` 为 `dict[int,None]` | `get_one_block / insert / pop` 维护本机前缀索引。引用归零可保留 hash，驱逐或重用才移除 |
| 调度进程，各组 `req_to_blocks` | `defaultdict[str,list[KVCacheBlock]]`，`[rid][q] → KVCacheBlock` | `allocate_slots` 与释放管理该组分配。调度端决定块号及 CoW，host、device、indexer 分组取值 |
| 调度进程 `PrefixScheduler` | 四个 `dict` 以 `rid` 索引，`keys → tuple[page_key,…]`，`matches → (start,stop)`，`loads → tuple[PrefixPage,…]`，`sent_pages → int`，另有 `failed: set` | `match / allocate / commands / finish`。联合导入只采用连续完整前缀。匹配结果是候选，执行进程仍要保留依赖 |
| 调度进程 `HiSparseCoordinator` | `request_states: dict[rid,_HiSparseRequestState]`，页号集合 `host_synced_pages / released_pages / stale_pages`，`in_flight_transfers: dict[页号,传输号]`。`pending_transfers: dict[传输号,_PendingTransfer]` | `advance_scheduled / update_residency` 依据 `synced_pages` 与脏项传增量。完成时核对原请求状态实例，防止旧传输改动重用的请求 ID |
| 调度进程 GPU 副本索引 | `gpu_copies: dict[BlockHashWithGroupId,tuple[KVCacheBlock,…]]`，`_gpu_copy_readers: dict[块号,tuple[(rid,q),…]]` | GPU 副本可跨请求复用。驱逐时 `_unmap_evicted_page` 反查使用者，修改驻留元数据 |
| 执行进程 `PrefixWorker` | `sources: dict[str,SourceLayer]`，`indexers: dict[str,Tensor]`，`verified_pages: dict[str,int 或 None]` 按请求记已确认边界 | `_load_request` 复核角色并绑定来源。`PrefixBinding.readers` 归零时释放共享的 `LogicalRef`。调度端只发命令和接收完成信息 |
| 执行进程 GPU 块表与热槽 | `r=req_id_per_token[t]`，`s=request_state_indices[r]`。设备表 `device_block_table[s,p//B_d]`，源表 `a=host_block_table[r,p//B_h]`，热区表 `hot_block_table[r,j//B_t]`。`device_global_indices[s,j]` 为 int32，`lru_slots[s,*]` 为 int16 | `hisparse_resolve_residency` 先计算源行与设备行，优先采用有效设备行，否则用 `g=a*B_h+p%B_h` 比对热槽。仅缺行才选槽 `j`，`d=hot_block_table[r,j//B_t]*B_t+j%B_t`。各 `B` 为本表块行数 |
| 执行进程 `external_plans` 与按层 `SourceLayer.pages` | `dict` 按微批切片存 `MissRows`，引用 int32 的源、目的和计数张量。每层 `dict[int,Page]`，`a → {ref,transfer,valid,users,owner,binding}` | `gather` 检查 `valid` 位图。`clone / _replace / release` 管理别名与 `users`。`mirror` 写后更新页或分离共享基页。私有 `ref` 也可为 `PrivateTail`。本层数据就绪后才能消费 `d` |

vLLM 定位以 `vllm/v1/` 为根。`core/block_pool.py:40-106`、`core/single_type_kv_cache_manager.py:237,734`、`hisparse/coordinator.py:50-84,187-195,436-489,1003-1067`、`hisparse/external_prefix.py:100-147,235-248,276-310,437-487`、`hisparse/runtime.py:647-716,1006-1102`、`hisparse/external_source.py:64-96,205-298,326-372`。GPU 算子见仓库根下 `csrc/hisparse_kernels.cu:208,246,493,561,760`。

### SGLang

| 所在进程与字段 | 容器、键 → 值 | 读写 API、有效期和并发边界 |
|---|---|---|
| 执行进程 `ReqToTokenPool` 与分配器 | `free_slots: list`，`req_to_token[slot,p]` 为 GPU int32，取完整池位置。`full_to_hisparse_device_index_mapping[compressed_loc]` 为 GPU int64，取设备位置 | 按 `req.kv.req_pool_idx` 定位，可回收。`restore_prefill_prefixes` 以临时 `dict[rid,locations]` 返回或写回分配位置。压缩位置按模型换算 |
| 执行进程 `DataSystemCoordinator` | `_pd_prefixes: dict[rid,list]` 暂存分离部署的前缀引用。`requests: dict[slot,RequestPages]` 保存请求 ID、`length`、`holds`、`retired`、`seals` | `_retain_prefix / _admit` 接管引用。`close / release_drained` 排空封页、释放私有对象和共享引用，槽位才可重用 |
| 同进程 GPU 位置表 | `req_to_host_pool[slot,p]` 为 int64，普通 DS 模式存 `p` 或 `-1`。`req_to_device_buffer[slot,j]` 为 int64，存 `d`。CPU int64 的 `req_device_buffer_size[slot]` 存容量 | `_set_logical_rows / alloc_device_buffer / _grow_device_buffers` 维护。分离部署接收阶段可暂存入口位置，完成转换后按逻辑行读取 |
| 同进程 GPU 驻留表 | `req_device_buffer_tokens / req_device_buffer_token_locs / lru_slots` 按 `[layer,slot,j]` 取身份、物理行、LRU 项，类型依次为 int32、int32、int16。`_miss_src / _miss_dst / _miss_count` 为 int64、int32、int32 | `swap_in_selected_pages → export_miss_plan` 只导出缺行。按层改写，复用前清理。预取配置可另分配计划缓冲 |
| 同进程 CPU `RequestPages.pages` | `dict[(layer,q),(transfer,ref)]`，页内行 `i` 由计划中的源行除以 `page_size` 取余 | `DataSystemPageSource.gather` 检查长度与目的冲突。`_write_rows → append` 要求起点等于旧长度，准备完所有层后合入变更并推进 `length`。旧引用进 `retired` |

SGLang 定位以 `python/sglang/srt/` 为根。`mem_cache/memory_pool.py:528-549`、`mem_cache/allocator/hisparse.py:60-69`、`managers/hisparse_coordinator.py:718-782,1222`、`managers/hisparse_datasystem.py:188-242,348-400,453-534,663-730,756-809`、`managers/hisparse_page_source.py:23-79,100-188,202-229`。

## SDK 在推理进程中保存什么

本节各表都在调用 SDK 的进程中。前缀准入、发布复核或交接可涉及清单查询。每轮缺行先使用框架现有 `ref`，然后查已启用的缓存与在途读。`ReadLease` 持有一次输出，`LogicalRef` 持有清单引用的对象。二者的释放时机不同。

| 字段与作用 | 容器、键 → 值 | 访问与有效期 |
|---|---|---|
| 共享前缀的本地快照 | `_ResolvedPages._pages` 用 `MappingProxyType` 包装 `page_key → {role:ObjectRef} 或 None`。`_LiveManifests._entries: dict[page_key,_LiveManifest]` 保存 `shards,size,users` | `resolve_snapshot` 固定本次查询结果与 epoch。可选活跃表按字节限额、加锁维护，仅重叠持有期间复用，最后一人释放即移除。`retain` 仍要持有并复核依赖 |
| SDK 逻辑引用 | `LogicalRef._shards` 为角色映射，`_keys` 保存待释放对象键 | `_hold_keys → increase_refs → _validate_retained` 成功后交框架。`release` 受锁保护，部分失败只剩失败键待重试 |
| 私有对象及本地版本 | `_PrivateStore._ops: set[op_id]`，`_active: dict[op_id,int]`，`_cached_versions: WeakValueDictionary[op_id,令牌]` | 写入登记操作号。锁内维护在用次数，仍有使用者时限制删除。`cached_read_version` 同时返回 epoch。`discard`、批量回收使旧版本失效 |
| 全页、区间缓存与历史实验的租约缓存 | `LeaseCache.pages` 是 `OrderedDict`，`(id(scope),weakref(scope),ref) → 持有整页租约的条目`，另核对版本。`RangeCache.pages` 的键追加版本，`SelectionCache.pages` 再追加精确 `ranges`，值含已读字节 | 在锁内查找与借用，按预算驱逐空闲条目。原生模式拒绝旧的 HISPARSE_LAB_LEASE_BYTES 开关。RangeCache 在预算足够时只读差集，不能同时启用 DS 窗口映射。缓存命中能省去数据读取，仍要检查作用域、版本和生命周期 |
| 本机页池，可选 | `HostPageCache._pages: dict` 按 `(id(scope),ref.key,size,digest,version)` 查页，`_evictable: OrderedDict` 维护可淘汰项。注册填充器 `_RegisteredHostCache._active: dict[offset,end]` | 条件变量协调填充和读者。注册填充另在锁内拒绝重叠目的区间，完成未知时隔离。仅配置对应 provider 才涉及此表 |
| SDK 读窗口与计划 | `_ReadPool._pending: dict[ObjectRef 或 _SparsePlan,_Fetch]`。计划含引用、区间元组和总大小。值含 `ready: Future`、`users,buffer,view` | `reserve / acquire_batch` 合并同时在途的同一计划。锁内计数，最后一次 `_drop` 释放。在途去重本身不维持跨步命中 |
| 一次区间读的偏移索引 | `RangeMap.starts / ends / biases` 是三个有序对应的 `list[int]`，存原区间起止和位移修正 | `offset(x,n)` 二分定位区间并检查覆盖，返回 `x+biases[i]`。按本次打包重建，只在该窗口有效 |
| CUDA 映射缓存，可选 | `ReadMappings.regions: OrderedDict` 按对齐后的本机虚址取 `_Region`，含注册守卫、设备别名、范围、用户计数 | 借用加锁，空闲才可撤销。复用 CUDA 映射时还要持有对应输出窗口，映射本身不能证明字节有效 |

**私有作用域与读会话的关系**　vLLM 的 `SourceLayer._write` 对需要独立版本的块调用 `private_request()`，独占尾页追加可沿用旧 Store。SGLang 的 `new_request` 在每个请求起点创建私有 Store。两者都用 `PageTransfer.for_store` 关联同一个根读会话。相邻读项可以在检查作用域后共用一次读批，具体数量见[合批观测](walkthrough.md)。

SDK 见 `python/yr/datasystem/hisparse.py:73-115,397-426,468-530,638-703,851-1084,1436-1502,1850-1900,1989-2059,2624-2655,2792,2883`。适配层以 `onload_tests/hisparse_onload/` 为根，见 `bridge.py:276-371`、`lease_cache.py:45-54,128-171`、`range_cache.py:173-185`、`staged_cache.py:50-56,101-139`、`host_cache.py:113-149,192-239,284-302`、`mapped_read.py:25-90`、`sparse_reads.py:199-226`。

## 页表建好后，如何取得缺行的读授权

设备未命中时，框架按已建立的映射找出 `ObjectRef`。SDK 再确定需要访问本机缓存还是获取物理授权。下图从一个已经确认的缺行开始，`g` 表示源池行号，`d` 表示目标设备行号，`B_h` 是 vLLM 源块的行数。

```mermaid
flowchart TD
    P["活动请求 · p · layer"] -->|"hisparse_resolve_residency"| V["vLLM · g, d"]
    P -->|"swap_in_selected_pages"| S["SGLang · slot, p, d"]
    V -->|"gather / pages[g // B_h]"| R["ObjectRef · k, size"]
    S -->|"gather / pages[layer, q]"| R
    R -->|"acquire_staged → choose_ranges"| C{"本机可读字节"}
    C -->|"acquire_intervals · 全覆盖"| W["lease.view"]
    C -->|"worker · Get(READ)"| A["A · bindings[K]"]
    C -->|"client / PullNativeRanges"| D["SDK · bindings[k]"]
    A -->|"冷键 · QueryMeta"| M["M · ObjectMeta"]
    M -->|"QueryMetaInfoPb"| Q["A · address, version, size"]
    Q -->|"BatchGetObjectRemote · BIND"| B["B · ObjectTable → Exports"]
    D -->|"冷键 · Get(BIND)"| B
    B -->|"CheckGrant / emplace"| G["发起方 · grant"]
    A -->|"命中 · bindings.find"| G
    D -->|"命中 · bindings.find"| G
    G -->|"Execute → UrmaReadRanges"| U["A 端 Window"]
    U -->|"NativeReadPage → _compact_read"| W
    W -->|"RangeMap.offset / gather_rows"| H["HBM · d"]
```

A 消费 M 返回的目录项后发起 BIND。M 不发起 READ。GPU 驻留命中、未封存的私有尾页和普通 Get 可提前结束或分流。图中只展开进入原生区间读的分支。

| 相邻的键 | 如何转换 | 不能据此推断的内容 |
|---|---|---|
| `(rid,p) → q,i` | `rid` 为请求 ID，`p` 为该层使用的逻辑行。`q,i = divmod(p, page_rows)`。压缩场景先由模型适配器确定行单位 | `q` 仅在该请求与布局内有效。批次序号、请求状态槽和可复用物理块号各自独立 |
| `page_key → m → role → ref`（准入时） | `H(x)=SHA256(UTF8(x)).hexdigest()`。内存命名空间 `S="hs1."+H(namespace)+".m"`。`m=S+".manifest."+H(page_key)`。清单正文 `shards[role]` 解码成 `ObjectRef` | `page_key` 由框架按兼容域与累积 token 生成。vLLM 的 `source/{layer}/{i}` 与 SGLang 的 `kv{i}` 不能直接互读。私有写有独立命名空间，跳过清单 |
| `ref → k → K` | `k=ref.key`。常规内存对象为 `S+".data3."+H(op_id)+"."+str(size)+"."+digest`，分块校验用 `data2` 与 `binding`。鉴权后构造 `K=tenant+"$"+k`，无租户取 `k` | `ref` 能校验键与长度，未包含位置、版本或读权限。清单键 `m` 也按同样租户规则进入目录 |
| `K → B → grant → 地址` | A 按 `K` 取 `address/version/data_size`，B 对照本机对象固定分配。直读要求 SDK 已连接 B。对对象内字节偏移 `x`，`src=seg_va+seg_data_offset+x` | 同一对象可以读多个不连续区间，共用授权。`x` 根据行布局的一个或多个分段产生，紧凑窗口的目的偏移另算 |

## 已绑定与未绑定对象的查找

C++ 侧按实际访问顺序列出。`worker` 模式先到 A。`client` 模式只对预先选定、允许直读的 B 做 BIND。授权只适用于当前身份和传输实例。普通 packed 读可使用位置提示，不能用位置提示提交单边 READ。

| 进程、结构及权限范围 | 容器、键 → 值 | 访问 API、并发与失效 |
|---|---|---|
| 客户端 `nativeReader_` 的 `Session` | 代理用 `proxyKeys: unordered_set<string>` 记录 `k` 做预算。直读用 `bindings: unordered_map<string,NativeReadGrantPb>` 按 `k` 存授权 | `PullNativeRanges / MatchRegistration` 核对身份、模式，`mutex` 串行化。直读新键向 B 发送 `Get(BIND)`。超预算先关闭旧会话再重建。代理命中仍向 A 发送 `Get(READ)` |
| A 的 `nativeProxies_.sessions` | `unordered_map<string,shared_ptr<Session>>`，以租户、客户端 ID 构成的 `principal` 加会话 ID 索引。内部 `bindings[K] → grant`、`peers[B地址] → 对端会话ID` 均为 `unordered_map` | `HandleNativeRead / ReadNativeWindow`。表锁管理增删，单会话锁覆盖绑定、读取与关闭。只把缺授权的键交目录。`CLOSE` 逐 B 释放 |
| A 的拓扑快照与本批分组 | `RoutingSnapshot.sortedOwners_: vector<RoutingOwnerEntry>`。`BatchRouteDecision.perKeyDecision` 为按 K 查路由决策的 `unordered_map` | 分布式部署中 `LocateMetaOwnersBatch` 计算 `MurmurHash3_32(K)`，`FindEntry` 二分查区间。集中模式用配置 Master。快照是拓扑副本，版本描述路由，未描述对象 |
| M 的权威目录 `OCMetadataManager.metaShards_` | `array<MetaTableShard,64>`，按 `std::hash<string>(K)%64` 分片。每片 `table: TBB<ImmutableString,ObjectMeta>`。值含 `meta`、`locations: unordered_map<ImmutableString,AckState>`、`multiSetState` | `QueryMetaFromMetaTable / SelectObjectLocation` 检查可见性和副本状态。B089 只查路径用 `const_accessor`。写者使用分片锁与键级 accessor。`skip_add_location=true` 不把 A 的临时窗口登记为副本 |
| M 的待删除索引与 A 的一次查询 | M 的 `deleteIds_: map<string,DeleteMeta>` 按 `K+"/版本"` 检索。A 的 `QueryMetadataFromMasterResult.queryMetas` 是 `vector<QueryMetaInfoPb>`，`absentObjectKeysWithVersion` 是 `map<string,uint64_t>` | M 查删除中版本。A 按 `meta.object_key` 对应返回项，`ConfirmKeys` 区分路由失败和缺失。缺失表随本批销毁。`BindNativeSources` 按 B 地址聚合完整结果 |
| A 的普通区间读 `ownerHints_`，默认关闭 | `IntervalOwnerHints` 使用 `vector<Slot>`，每组最多四项，按哈希和完整 K 匹配，存 `shared_ptr<const QueryMetaInfoPb>` 和期限 | `Find / Remember / Invalidate` 分组加锁、到期清理。仅保留满足约束的主地址提示。原生授权仍需 B 的 Pin |
| B 的本机对象表，A 本地命中也用同类表 | `ObjectTable = SafeTable<ImmutableString,ObjectInterface>`，内部 `TBB` 按 K 取 `shared_ptr<SafeObject<ObjectInterface>>`，`realObject_` 是 `unique_ptr`。实际对象指向 `ShmUnit` | `FindIfPresent / packed::Pin` 在对象读锁内检查发布、大小、完整性、内存模式及版本。A 代理携带版本，直连 BIND 取 B 本机版本。删除或驱逐会移除本机可查入口 |
| B 的 `nativeExports_.sessions_` | 两层 `unordered_map`，`principal+session → K → Pinned`。`Pinned` 含 `Source` 与授权，保留 `ShmUnit` 和按配置获取的 `ShmGuard` | `Exports::Apply` 逐键固定，再在互斥锁内合入，同批重复键拒绝，既有授权要比对版本与实例，预算超限则失败。`RELEASE` 移除。当前未实现按 TTL 自动撤销，也未联动目录删除。源端保留引用时，旧分配仍可能占用内存 |

**位置与权限分别验证。** 目录只回答“哪台 Worker 可能保存哪个版本”。`CheckGrant` 接受 B 的 `{version,size,instance_id,urma_info}` 后，发起方才可用绑定读取。热授权不逐步复查目录，要求保持同键内容不可变。`native_read_trusted_client` 默认关闭。直接导入大段内存的部署需要可信客户端，逐对象的软件边界检查不提供硬件级租户隔离。

**主线差异。** 主线 `MetadataRouteResolver::GroupOwners` 按 `HostPort` 聚合，`BindNativeSources` 再检查缺失集合，Master 只查路径也用独占 `accessor`，B 的 `table.Get` 另排除追加对象。不得将 B089 的锁并行度套用到主线。

DataSystem 的 C++ 路径以下均相对 `src/datasystem/`。见 `common/object_cache/native_read.h:48-112`、`client/object_cache/object_client_impl.cpp:3109-3313`、`worker/object_cache/service/worker_oc_service_get_impl.cpp:90-132,414-550,645-701`、同名头文件 `worker/object_cache/service/worker_oc_service_get_impl.h:233-241`、`topology/routing/routing_snapshot.h:135-142,262-291`、`master/object_cache/oc_metadata_manager.h:91-98,1089-1102`、`master/object_cache/oc_metadata_manager.cpp:1176-1354`、`master/object_cache/oc_global_cache_delete_manager.cpp:423-441`、`worker/object_cache/interval_owner_hints.h:81-208`、`worker/object_cache/packed_intervals.h:124-161`、`worker/object_cache/native_read_exports.h:35-125`。主线见 `worker/metadata_route_resolver.cpp:89-126`、`master/object_cache/oc_metadata_manager.cpp:1460-1509`、`worker/object_cache/packed_intervals.h:128-151`。

## 传输完成后，哪些表还保留引用

物理传输由 A 或直连 SDK 发起。数据依次经过连接与段表、完成事件、可借用窗口。共享前缀的逻辑引用在准入时建立，释放时沿 SDK、接入 Worker、Master 逐级减少。

| 所在进程与字段 | 容器、键 → 值 | 访问与释放条件 |
|---|---|---|
| 发起方 `UrmaManager.urmaConnectionMap_` | `TBB<string,shared_ptr<UrmaConnection>>`，远端地址 → 连接。每连接 `tsegs_` 是 `TBB<uint64_t,unique_ptr<UrmaRemoteSegment>>`，`seg_va` → 导入段 | `PostNativeReads` 持 `remoteMapMutex_` 共享锁，比较 `instance_id`，`GetRemoteSeg` 查段。连接重建后拒用旧实例授权 |
| 本进程注册内存 `localSegmentMap_` | `unique_ptr` 持有 `TBB<uint64_t,unique_ptr<UrmaLocalSegment>>`，本机段基址 → 注册段 | 段级注册按地址复用，TBB accessor 保护插入。只有持有对象或窗口后，才可用相应偏移寻址 |
| 发起方 `tbbEventMap_` | `TBB<uint64_t,shared_ptr<UrmaEvent>>`，`WR.user_ctx` 中的请求号 → 完成事件 | `CreateEvent / CheckAndNotify / WaitNativeReads` 按 WR 关联完成，`DeleteEvent` 清理。无法证实排空时 `Session.quarantine` 持有目的分配并禁止复用 |
| A 的 `memoryRefTable_` | `SharedMemoryRefTable` 的两张 TBB 表，`ClientKey → ObjectRefInfo<ShmKey>`，`shm_id → (shared_ptr<ShmUnit>,unordered_set<ClientKey>)` | `AddShmUnit / RemoveShmUnit` 按客户端再按 SHM 键加锁。只为代理返回的临时窗口计引用，无新对象键。直连 SDK 从自己的注册内存获取窗口 |
| SDK 的 `IMmapTable.mmapTable_` | `unordered_map<int,shared_ptr<IMmapTableEntry>>`，Worker 的 `store_fd` → 本进程映射 | `GetMmapEntryByFd / ClearExpiredFds` 使用 `shared_timed_mutex`。有效数据起点为 `base+offset+metadata_size`。`shm_id` 管分配寿命，`store_fd` 管映射 |
| SDK 的 `ObjectClientImpl.globalRefCount_` | `TBB<string,int>`，SDK 内部引用键 → 持有次数 | `GIncreaseRef / GDecreaseRef` 以共享锁和键级 accessor 聚合首增末减。内部键取决于租户上下文，Worker 再鉴权构造 K |
| 接入 Worker 与 M 的 `globalRefTable_` | 两端各有 `clientRefTable_` 和 `objectRefTable_` 两张 TBB 表。正向 `持有人 → shared_ptr<ObjectRefInfo<string>>`，内表 `K → uint32_t`。反向 `K → unordered_set<持有人>` | Worker 按 `ClientKey`、M 按 `Worker.address` 去重。`GIncreaseRef / GDecreaseRef` 只跨层传播首个与最后一个持有人变化。M 开启持久化时另存 `GLOBAL_REF_TABLE` |
| M 的 `OCNestedManager` | 父所在 M 的 `dependencyTable_: unordered_map<ImmutableString,set<ImmutableString>>`，父 K → 子键集合。子所在 M 的 `nestedRef_: ObjectRefInfo<string>`，子 K → 父引用数 | `AddNestedRelationship` 持锁维护。清单发布记录对象依赖。普通引用归零仍要检查父依赖，物理固定另走 `RELEASE` |

传输与引用见 `common/rdma/urma_manager.h:61-63,699-704`、`common/rdma/urma_resource.h:476-477,572`、`common/rdma/urma_manager.cpp:743-759,891-955,1610-1675`、`client/mmap/immap_table.h:93-96`、`client/mmap/immap_table.cpp:32-75`、`common/object_cache/object_ref_info.h:47-50,148-255,420-442`、`client/object_cache/object_client_impl.cpp:3952-4020,4057-4116`、`master/object_cache/oc_nested_manager.h:178-181`。

## 副本与并发控制

| 变更 | 谁拥有最终决定权 | 其他进程如何得知 | 保证范围 |
|---|---|---|---|
| 批次重排、块复用、CoW | 框架调度与执行状态 | vLLM 通过 connector 命令与完成反馈更新，SGLang 在本地按请求槽和事件更新 | 本机张量是执行计划。换批重绑请求下标，不能把旧槽解释成新请求 |
| 两个请求发布同一前缀 | DS 对单个 manifest 键执行 NX，调用方复读获胜记录 | 未命中时读清单。活跃快照只在受保护的持有期内复用 | 依赖先就绪，再让完整角色集合可见。不同内容不能拼接。没有覆盖整个请求的分布式读写锁 |
| 对象新增位置、删除、迁移 | 负责该键的 Master 管理版本与位置，持有 Worker 检查本机内容 | 发布、位置确认、删除通知和路由重定向。普通远取按路径登记副本，原生查询使用 `skip_add_location` | A 的紧凑窗口没有完整对象，不能作为目录中的可用副本。主线和 B089 的跨 Worker 同键冲突见[写入附录](write-rpc.md) |
| 物理分配仍被读取 | B 的 `Exports` 固定对象，A 或 SDK 持有会话描述符 | BIND 返回 grant，关闭或轮换触发 RELEASE。连接实例不符拒绝提交 | 不逐步推送目录变化。完整对象删除与内存可重用之间有时间差，失联自动撤权仍待实现 |

执行端没有同步整个 Master 目录。拓扑快照用于寻找负责节点，清单快照提供角色与对象名，物理授权固定原分配，数据缓存保存字节。这四项可各自命中或失效。接着看[一批 top-k 怎样查这些表](topk.md)以及[每步的 RPC 分支](decode.md)。
