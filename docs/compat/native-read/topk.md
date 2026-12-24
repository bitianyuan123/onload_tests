# 从一批 top-k 到 attention 的物理行

一次 decode 需要两份输出。**attention 索引保留每个查询的选中顺序，搬移计划只包含需要补齐的行。** 同一行可以出现在多列，或在下一步换到另一列。列号不能当成缓存槽号。前文[元数据表](catalog.md)说明页表如何建立，本章从已准入请求开始，追踪本层的读路径。

## 一批查询产生哪两份数组

以 vLLM 的 BF16 FlashMLA decode 和 SGLang 的普通二维 DSA decode 为例。`T` 为查询行数，`N` 为批内请求数，`top_k` 为每行候选数，`c` 为候选列号，`k` 与 `K` 仍表示对象名和租户键。单步每请求生成一个 token 时 `T=N`。`p` 为索引器给出的请求内逻辑行，`i` 为页内行，`j` 为请求内热槽，`d` 为本层目标张量中的物理行号。

```mermaid
flowchart TB
    V["vLLM · logical_topk_indices T×top_k"] -->|"resolve_residency"| RV["hisparse_resolve_residency"]
    S["SGLang · top_k_result N×top_k"] -->|"swap_in_selected_pages"| RS["load_cache_to_device_buffer_mla"]
    RV -->|"physical_topk_indices, valid_counts"| IV["FlashMLA 索引"]
    RS -->|"top_k_device_locs_buffer"| IS["page_table_1"]
    RV -->|"prepare_misses → (g,d)"| GV["SourceLayer.gather"]
    RS -->|"export_miss_plan(…) → (slot,p,d)"| GS["DataSystemPageSource.gather"]
    GV -->|"pages[block] → (ref, raw, src_layout, layout, pairs)"| B["gather_scoped"]
    GS -->|"pages[layer,page] → (ref, kv_layers[layer], layout, layout, pairs)"| B
    B -->|"_copy_group → Completion.wait()"| D["本层 KV"]
    D -->|"wait_for_staged_swap() → physical_kv_cache"| AV["_bf16_flash_mla_kernel"]
    IV -->|"physical_topk, decode_lengths"| AV
    D -->|"kv_cache"| AS["flashinfer_sparse_mla_forward"]
    IS -->|"indices=page_table_1"| AS
```

图中是普通外部页源路径。无缺行时跳过取数，已有 KV 可直接用于 attention。共享索引的后续层可以复用计划，但必须分别填入各层的 KV。SGLang 的可选 `mapped_reader.consume` 会在导出前分流。图中没有包含其他模型、推测解码或 CUDA Graph 路径。

### vLLM · 请求号、块号与热槽

```python
HiSparseCacheHandle.resolve_residency(
    req_id_per_token, block_table, logical_topk_indices, *,
    block_size, num_valid_rows, return_valid_counts=False,
    attention_indices_out=None, valid_counts_out=None)
SourceLayer.prepare_misses(rows, *, req_id_per_token, state_indices)
SourceLayer.gather(destination, pairs, stream=None, *, require_valid=True)
```

| 输入 | 本层处理 | 输出及下游用法 |
|---|---|---|
| `logical_topk_indices[t,c]=p`，int32 `[T,top_k]` | `r=req_id_per_token[t]` 取批内请求行。`s=request_state_indices[r]` 取跨步状态槽。先检查有效查询、位置和表界限 | `r` 查当批表，`s` 查常驻表。无效位置的物理索引为 `-1` |
| 设备块行数 `B_d`、源块行数 `B_h` | `device_handle.block_table[s,p//B_d]` 若为正块号 `b`，直接取 `d=b*B_d+p%B_d`。需主机后备时，`a=host_block_table[r,p//B_h]` 必须为正 | 设备页无需换入。源行 `g=a*B_h+p%B_h` 是进程内逻辑编号，不能解引用 |
| 同一请求中需要主机后备的 `g` | CUDA 共享内存哈希表合并重复引用。`device_global_indices[s,j]==g` 时复用 `j`，未命中才从可淘汰槽中分配。`h=hot_block_table[r,j//B_t]`，`B_t` 为热块行数 | `d=h*B_t+j%B_t`。命中和新分配都回填原查询位置。仅首次需要搬移的引用写入 `MissRows` |
| `MissRows.source/destination` 各为 int32 `[T,top_k]`，`counts` 为 int32 `[T]` | `prepare_misses` 按 `column<counts[t]` 及非负源、目的导出 `(g,d)`。启用请求亲和性才附加 `s`。`divmod(g,B_h)=(a,i)` | CPU `SourceLayer.pages[a] → Page`。检查 `Page.valid & (1<<i)`，按 `(a,request_slot)` 汇集 `(i,d)`，取该页的 `transfer/ref` |
| `d`，每热块的物理行跨度 `attention_block_stride` | `store_hot_index` 计算 `(d//B_t)*attention_block_stride+d%B_t`。跨度包含可能的块间隔 | `physical_topk_indices[t,c]`。BF16 分支按 `[T,1,top_k]` 交给 `flash_mla_sparse_fwd`，带有效长度。复制流记录完成事件后计算流才可读取 |

`MissRows.bind` 将连续缓冲展平，再切成全部源、全部目的、全部计数三段。它的第 `c` 个缺行不一定来自 top-k 第 `c` 列。一般路径仍可能为导出计划执行 D2H 同步，只有满足全设备驻留等条件时才用 `try_device_only` 绕过。

源码见 `vllm/v1/attention/backends/mla/index_group.py:229`、`vllm/v1/hisparse/runtime.py:1024,1080,1171,1441`、`csrc/hisparse_kernels.cu:208–287,352–760`、`vllm/v1/hisparse/plan_export.py:20,110`、`vllm/v1/hisparse/external_source.py:326,416`、`vllm/v1/attention/backends/mla/flashmla_sparse.py:1047,1633`。

### SGLang · 请求槽、逻辑行与设备行

```python
DataSystemCoordinator.swap_in_selected_pages(
    req_pool_indices, compressed_seq_lens, top_k_result, layer_id)
export_miss_plan(sources, targets, counts, slots, columns, queue=None)
DataSystemPageSource.gather(requests, plan, layer)
```

| 输入 | 本层处理 | 输出及下游用法 |
|---|---|---|
| `top_k_result[b,c]=p`，int32 `[N,top_k]`，`s=req_pool_indices[b]` | DSA 调用者传 `forward_batch.seq_lens`。`req_to_token[s,p]` 是分配器位置。正常准入后的 `req_to_host_pool[s,p]` 存请求内行号 `p` | 数据源以 `(s,p)` 查找。同一 `p` 在不同请求内可以指向不同内容 |
| `layer_id,s,p` 与热区容量 | 短序列直接用设备行。长序列的最新行走保留槽，其他行按 `req_device_buffer_tokens[layer,s,j]` 判命中，缺失时按 `lru_slots` 选槽 | `d=req_device_buffer_token_locs[layer,s,j]`，写回 `top_k_device_locs_buffer[b,c]`。设备行来自分配器，不能用 `s*容量+j` 代替 |
| `record_plan=True`、`skip_io=True` | 内核写 `_miss_src[:N]` int64 `[N,top_k]`、`_miss_dst[:N]` int32 `[N,top_k]`、`_miss_count[:N]` int32 `[N]`。导出时把 `slots[b]` 加到有效列前 | `(s,p,d)`。`_apply_plan` 调 `gather`，先查 CPU `requests[s]`，要求 `0<=p<state.length`。`(page,i)=divmod(p,page_size)` |
| `state.pages[layer,page]` | 取 `(transfer,ref)`，按 `(s,page)` 汇集 `(i,d)`。目的为 `kv_layers[layer]` | 返回 `page_table_1=top_k_device_locs_buffer[:N,:top_k]`。FlashInfer 分支以 `indices=page_table_1` 读取相应设备行 |

两个页源都跳过重复的同源同目标写入，拒绝同一目标收到不同源。SGLang 的检查包含请求槽。这个检查发生在导出之后，不能据此推断 SGLang 的驻留内核支持任意重复 top-k。本例两组原始输入均是 512 个互异位置。

源码见 `python/sglang/srt/managers/hisparse_datasystem.py:194,686–772`、`hisparse_coordinator.py:1500`、`hisparse_page_source.py:74,202`、`python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh:458–472,513–584,690–711`、`python/sglang/srt/layers/attention/dsa_backend.py:3487,3517,4204`。

## 从页内行到批量读取

`gather_scoped(reads, *, stream=None)` 的每项为 `(reader,request_id,(ref,dst,src_layout,dst_layout,pairs))`。`pairs` 已经是页内行对物理目标行。未封存的 `PrivateTail` 自己提供数据。已提交页通过所属 `PageTransfer` 读取。跨请求合批要求会话兼容，保留每项原来的作用域。下面按任一已提交页展开。

| API | 输入与处理 | 返回值如何进入下一步 |
|---|---|---|
| `compile_spans(src,dst,pairs,src_size,dst_size)` | 校验布局、边界及写冲突。单页源的每个段取 `x=segment.offset+i*segment.stride`。目标 `(b,v)=divmod(d,dst.page_rows)`，`y=b*dst.page_bytes+dst_segment.offset+v*dst_segment.stride` | int64 `[M,3]`，每段一行 `(x,y,n)`。`n` 为有效段长。`y` 始终留在推理进程 |
| `acquire_staged(transfer,items,admissions,scopes=None)` | `choose_ranges(store,ref,ranges,policy,…)` 汇总 `(x,n)`。standard、data3、exact 下重叠或相邻字节合并。RangeCache 能预留空间时只取差集，否则可旁路读取本次请求范围 | 单作用域 `acquire_sparse_reads([(ref,ranges),…])` 或跨作用域 `acquire_scoped_sparse_reads([(scope,ref,ranges),…])`。全为整页时可走 `acquire_read(s)` |
| `KVClient.native_read_intervals(mode,intervals,*,trusted=False)` | SDK 校验作用域，保留读窗口，原生模式将实际缺少的区间展开为 `(ref.key,x,n)`。按键分组，受区间数和窗口上限约束切批 | 原始顺序恢复后，SDK 提供 `ReadLease.view` 与 `ranges`。整段或分块校验策略可能扩大区间 |
| `CompactSource._bind` → `RangeMap.offset(x,n)` | 要求整个 `[x,x+n)` 都被覆盖，将源偏移替换为紧凑视图内偏移 `x′`，保留 `y,n` | `(x′,y,n)`。连续页也可直接使用原始布局 |
| `gather_rows(src_buffer,dst_tensor,src_layout,dst_layout,pairs,*,stream=None,mapped=False)` | `_copy_group` 在条件满足时优先批量使用已注册映射，或打包提交。普通分支按行搬运 | 从 `address(lease.view)+x′` 对应的可读字节填入 `dst_tensor.data_ptr()+y`。确认完成后才能释放租约并允许 attention 消费 |

同一批有多个请求时，`scoped` 取决于读项持有的 Store 和传输上下文。两个请求也可能带来几十个作用域。第 1 步 vLLM 实际为 60 个源块使用 60 个作用域，SGLang 只有 2 个请求级作用域。二者均合为一次稀疏读。第 8 步使用尾页时两者实际走了不同 API，见[逐次记录](scope-evidence.csv)。

### 哪个进程读取哪块内存

| 实际选择 | 第一次需要数据时 | 后续又缺同一对象的行 |
|---|---|---|
| 本地 DDR，`off`，已进入 packed 分支 | `ReadPackedIntervals → Get → GetPacked → LoadPacked`。A Worker 查 `objectTable_`，`packed::Pin` 固定本地对象，`packed::Copy` 逐区间复制到 RPC 消息 | 若 SDK 未缓存，仍有本机 Get 和复制。普通整页 Get 可映射 SHM，两种成本分开统计 |
| A Worker 代理 READ | `NativeReadRpc(READ) → HandleNativeRead → ReadNativeWindow`。新键须经目录查询与 B Worker 授权。A 按 `Session.bindings[K]` 读 B 的对象原池，`K` 是鉴权后的租户键。数据写入 A 注册的共享窗口 | 命中有效授权时省去 Master 查询和 B 的控制 RPC。每个实际下发的读批仍有 Client 到 A 的 Get。Client 映射 A 返回的 SHM |
| 可信 DS Client 直接 READ | `PullNativeRanges` 缺失绑定时向指定 B 发 `NativeReadRpc(BIND)`，由 B 固定本机对象。Client 按 `k=ref.key` 将授权存入自己的 `bindings[k]` | 有效绑定命中时 Client 自行发起 READ 到注册的本机传输窗口，无逐批控制 RPC。要求显式可信配置和固定目标 |

两条 READ 均按 `grant.urma_info.seg_va + grant.urma_info.seg_data_offset + x` 定位 B 端源。`native_read::Execute → UrmaReadRanges → urma_read::Build` 在授权范围与本机窗口内构造 WR，一个 WR 使用一对源、目的 SGE。批量 API、门铃和完成计数不一一对应。成功须确认提交已排空、字节数和 WR 完成数相符。**B 的授权不包含 GPU 目的地址**，两种模式都经过 A 的 DRAM。

目标写入由框架分配槽和调度流保证独占。页源再检查目标范围和同批冲突，SDK 校验对象作用域。这些检查不能替代设备槽的所有权管理。取数失败时不得按已生成的索引继续 attention。完成状态不明时必须保留窗口与目标，禁止提前复用。

源码见 `hisparse_onload/batch_groups.py:31`、`layout.py:136,152`、`sparse_reads.py:69,264`、`bridge.py:788–957`、`ops.py:517`。两版 DS 的完整分支分别见[普通 Get](prefix-rpc.md)、[目录和授权](directory.md)、[区间与完成](transport.md)。

## 两步算例 · 第二个请求的第 430 行

HS-023 的两个真实 top-k 样本由 `hisparse-lab/scripts/native_read.py:16–60,85–172` 回放。脚本用 CPU 重建 LRU 和缺行，复制同一组选择给两个请求，使用固定种子生成测试字节。以下是脚本的真实索引和由布局推导的相对地址。**回放调用真实页源，未运行模型索引器、GPU 驻留判定或 attention。** [CPU 逐步记录](decode-evidence.csv)中的 KVClient 端点也替换为内存实现。

- 每请求 4,096 历史行，1 层，`top_k=512`。源为线性 `64×584=37,376 B` 页。不能代入含 scale 分段及 padding 的 C4 布局。
- 每请求预留 66 源页。第二个请求 `slot=1`，vLLM 的 `source_base(1)=(1+66)*64=4288`。源占位张量 `[133,64,584]` 在 meta 设备上。SGLang 使用 `requests[1].pages[0,page]`。
- 目标为 uint8 `[2,576,584]`。vLLM 视作 `[18,64,584]`，SGLang 视作 `[1152,584]`。本脚本令 `d=576+j`。这是测试布局，真实运行由热块表或设备行表给出 `d`。

可直接筛选[逐行记录](row-evidence.csv)中 `request=1` 的数据。第 1 步，前四列刚好构成该请求第 6 页的全部缺行。每一行通过 vLLM `pages[73]` 或 SGLang `pages[0,6]` 取得所属对象。`g=4288+p`，`i=p%64`。

| top-k 列 | `p` | `g` | `i` | 对象内 `x` | 紧凑 `x′` | `j` | `d` | 目标字节 `y` |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 0 | 427 | 4715 | 43 | 25112 | 0 | 0 | 576 | 336384 |
| 1 | 430 | 4718 | 46 | 26864 | 584 | 1 | 577 | 336968 |
| 2 | 438 | 4726 | 54 | 31536 | 1168 | 2 | 578 | 337552 |
| 3 | 439 | 4727 | 55 | 32120 | 1752 | 3 | 579 | 338136 |

该页请求 `((25112,584),(26864,584),(31536,1168))`。最后两行相邻，合成一个区间。以第 430 行为例，各进程使用下列地址和索引。

```text
B Worker 对象内          46 × 584 = 26864
READ 远端源              seg_va + seg_data_offset + 26864
A 端该键的紧凑视图       address(lease.view) + 584
目的张量                 target.data_ptr() + 9 × 37376 + 1 × 584
                         = target.data_ptr() + 336968
回放校验                 target[1,1,:] == golden[1,430,:]
若按上述连续布局调用引擎  vLLM stride=64 → 9 × 64 + 1 = 577
                         SGLang page_table_1[1,1] = 577
```

第 2 步，前四列变成 `[430,438,390,260]`，`j=[1,2,511,0]`，对应 `d=[577,578,1087,576]`。430 从第 1 列移到第 0 列，仍在槽 1，**不再发 READ**。同页的 390 却未命中。它与稍后选中的 389 合成 `(2920,1168)`，按 `view+584` 写入 `target+634808`。原有的 427 未被选中，槽 0 此时可交给 260。

| 两请求合计 | 命中位置 | 待补行 | 读取键 | 区间 | 请求字节 | 模拟端点调用 |
|---|---:|---:|---:|---:|---:|---:|
| 第 1 步 | 0 | 1024 | 60 | 418 | 598016 | 1 |
| 第 2 步 | 808 | 216 | 56 | 184 | 126144 | 1 |

[逐行探针](capture_rows.py)中，两个框架第 430 行第 1、2 步的目标摘要均以 `6b45b087de0cd4f1` 开头。第二步命中记录的 `range_start/range_size/compact` 为空。

脚本在首步也填最新行保留槽。真实引擎可直接命中已写入的最新行。此表用于核对选中位置、读量和批次，不能据此推算现场的物理 WR 数、带宽或 attention 时延。其余六步和写回引入的额外读取见[八步回放](walkthrough.md)，框架异常与释放调用栈见[框架附录](framework.md)。
