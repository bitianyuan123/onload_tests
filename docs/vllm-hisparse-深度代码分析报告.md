# vLLM HiSparse 实现剖析

这份报告追踪一个历史 token 怎样从 host source 页进入 GPU 热区，并说明调度器何时可以收回原来的 GPU 页。需要增加池化后端时，直接查[vLLM 的 connector、worker 与 runtime 改动](hisparse-onload-on-datasystem-推理框架改造.md#framework-vllm)。

当前检出为 `3e8d2867b46a`。正文的历史 CUDA 行号对应 `ae525e95b9` 的 `csrc/hisparse_kernels.cu`。修改当前版本时按函数名定位。[驻留与搬运核](../vllm/csrc/hisparse_kernels.cu) · [runtime](../vllm/vllm/v1/hisparse/runtime.py) · [coordinator](../vllm/vllm/v1/hisparse/coordinator.py) · [worker](../vllm/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py)

下文用一行 KV 核对不同编号。`req_state_idx=42`、`batch_idx=3`，请求内位置 100 映射到块 41 内的槽 7，在 `B=64` 时设备物理行是 2631，attention 视图下标是 10503。取 `L_g=4`、`K=2048`、`HOT=4096`，bf16 行宽 1152 B。[SGLang 对应实现](sglang-hisparse-深度代码分析报告.md) · [两侧算子差异](hisparse-算子差异分析.md)

---

## 1. 定位与场景视图

**本地 KV 连接器**：host pool 为可下沉的 KV 分配 backing，新写的 dirty 行可以暂时只有 GPU 副本。GPU 的两类存储为——**常驻页**（最近写入窗口的写回缓存，`coordinator:88-97` 类文档）与**热区**（每请求 HOT 槽 LRU，核函数按需换入）。与 SGLang 的定位差异：

- **不要求 PD 分离**（prefill 走 staging 路径，§4.3）；**不关前缀缓存**——在稀疏 attention 的 source/resident/hot 三种角色中，由 source 组发布哈希（§3.4）。
- 模型：DSA / QSA；**不支持 DSv4**（`layout.py:65-69`）。
- 投机 = 并集式（HOT ≥ R×K 硬校验），不是双核函数（§4.2）。

### 1.1 一个请求的存储全景（贯穿例子）

```
host pinned（LBNHC 层最外，压平 [host_rows, 576]）
  host 行号 g = 全局 KV slot（恒等，:9-11 注释，无需查表）
  p=100 → source_block_table[3, 1]=89 → g = 89×64+36 = 5732

GPU 共享 slab（HMA 打包，块最外；所有组共用一块物理显存）
  物理块 b 当前给某一组 = [该组层0页|该组层1页|…|可能的 padding]
  各组字节区间重叠、块号独占；块 0 = 沉洞（无 GPU 副本/读 host）

  请求 42 常驻页：residency[组,42,页] → GPU 块号（0=读host）
  请求 42 热区：hot_block_table[3, 0..63] → GPU 块号（恰好 ceil(HOT/B)=64 块）
                身份表[42,j]=g；j=7 装 5732，绑定块 41 → phys=2631

GPU indexer 组：独立普通 KV 组，全量驻留，前缀可缓存
```

**常驻页与热区共址**：`binding.py:385-391` 硬断言同 storage、同基址、同 stride。这是块最外布局的根本驱动——两种租约切换归属无需搬字节。

### 1.2 文件地图（只列核心）

| 层 | 文件 | 职责 |
|---|---|---|
| CUDA 核 | `csrc/hisparse_kernels.cu` | 解析核 + gather_compact + gather_plan + invalidate |
| 批量 DMA | `csrc/cache_kernels.cu:110-192` | cuMemcpyBatchAsync |
| 布局 | `vllm/v1/hisparse/layout.py` | 组划分、HMA 打包、host 定容 |
| 运行时 | `runtime.py` | 分页视图、索引组状态、解析调用、失效器 |
| 绑定 | `binding.py` | slab 视图绑到注意力层 |
| 协调器 | `coordinator.py` | host 块生命周期、页状态机、spill、驻留策略 |
| worker | `.../hisparse/worker.py` | DMA 描述符、行镜像、host 写事件、IPC |
| 消费 | `.../mla/flashmla_sparse.py`、`flashinfer_mla_sparse.py`、`index_group.py` | 物理索引 → 稀疏 MLA |

---

## 2. 概念坐标系（vLLM 特有的三组区分）

vLLM 额外需要三组区分：

### 2.1 两套请求下标空间

| | `batch_idx` | `req_state_idx` |
|---|---|---|
| 值域 | `[0,num_reqs)` 每步紧凑 | `[0,max_num_seqs)` 跨 step 稳定 |
| 索引哪些表 | source/hot 块表（每步重建） | 身份表/LRU/residency（持久） |
| 批次重排 | 变 | **不变 ⇒ 热区状态零搬移** |

代码原名即 `input_batch.py:44-53` 注释 `# batch_idx -> req_state_idx`。核函数两级查表：`request_ids[bid]` → batch_idx；`request_state_indices[batch_idx]` → state_row（`:388-392`）。SGLang 的 rid 同时承担两角色，一级即可。

### 2.2 槽/页/行/块四词

| 词 | 单位 | 逻辑/物理 | 例 |
|---|---|---|---|
| 块 block | B token | 物理（分配单位，块表元素值） | host 块 89 与 GPU 块 41 **编号空间无关** |
| 页 page | B token | 逻辑（块表末维下标） | 序列页 p/B vs **热区页 j/B**（作用域不同！） |
| 行 row | 1 token | 物理（扁平下标） | g（host）/ phys（GPU） |
| 槽 slot | 1 token | 逻辑（热区内第几格） | j=7 |

另注意 `num_tokens`（query 行数）≠ `host_rows/hot_rows`（KV 存储行数）。

### 2.3 组 / 页 / 物理块（HMA 打包）

- **组** = 共用一张块表的一批层。组顺序固定：`[source(host), indexer, *resident, *hot, *regular]`（`layout.py:225-334`）。
- **页** = 一层一块的字节段（`B×row_bytes`），**非分配单位**。
- **物理块** = 分配单位，`bytes_per_block = max(各组页字节和)`；块最外强制（`:411-413`）。
- 每层基址可推导：`offset + l×layer_stride`（`binding.py:288-295`），块最外下 `layer_stride = page_size_bytes`（`layout.py:414`）。基址烧进 `as_strided` 的 `storage_offset`（`runtime.py:95-100`），gather 以启动参数取 `data_ptr()`（`:1456`）——**无需设备端基址数组**（逐层 launch，一次一个基址）。

**B 由源组传导**：源组块大小唯一（`layout.py:189-192`）→ 常驻/热区沿用（`:212,217`）→ 运行期校验 host=常驻（`coordinator:149-158`）、常驻=热区（`:1159-1160`）。不是三方独立强制相等。

**热区块数恒定**：`blocks_per_request = ceil(HOT/B)`（`layout.py:205-207`），请求获得热区时一次租满（`single_type_kv_cache_manager.py:3119-3123`），**与选中哪些 token、miss 多少无关**——槽位与块静态整除绑定，驱逐只改身份。

---

## 3. 布局与管理表

### 3.1 设备视图与 host 视图

```python
# 每层热区视图（runtime.py:95-100）
cache = as_strided(raw, size=(num_blocks, B, row_width),
                   stride=(block_stride//itemsize, row_width, 1),
                   storage_offset=byte_offset//itemsize)
# 第0维=物理块号；第1维=块内偏移；第2维=内容元素
# 字节地址（cache_row_ptr，:121-127）：
addr = base + (phys//B)*block_stride + (phys%B)*row_bytes

# host（runtime.py:803）：LBNHC 层最外 → 本层连续 → 压平
host_cache = kv_cache.view(-1, row_width)     # [host_rows, D]
addr = host_base + g*row_bytes                # 无块间跳跃
```

两个 stride：`block_stride_bytes`（字节，gather 用）与 `attention_block_stride = block_stride/row_bytes`（token 槽位，resolve 用）。贯穿例子：294,912 与 256。

host 容量 = `host_pool_gib / logical_block_bytes`（`layout.py:337-392`）；pinned 注册页对齐、注册范围与使用范围分离（`runtime.py:218-226`）。

### 3.2 管理表（组 leader 独有，follower 持引用）

`runtime.py:591-654` 一次性分配，形状固定（CUDA graph 安全）。

| 表 | 形状 | dtype | 元素语义 | 核内读写 |
|---|---|---|---|---|
| 身份表 `device_global_indices` | `[max_reqs, HOT]` | i32 | 槽 j 装的 **host 行 g**；-1=空 | **读+写**（`:754` 唯一点写） |
| LRU `lru_slots` | `[max_reqs, HOT]` | i16 | 排列第 s 位是槽 j | 读+全重写 |
| 热区绑定 `hot_block_table` | `[max_reqs, ceil(HOT/B)]` | i32 | **热区页 j/B** → GPU 块号 | **只读** |
| host 源表 `source_block_table` | `[max_reqs, max_pages]` | i32 | **序列页 p/B** → host 块号 | 只读 |
| 常驻表 `residency` | `[组数, max_reqs, max_pages]` | i32 | 序列页 → GPU 块号；0=读host | 只读 |
| `request_state_indices` | `[max_reqs]` | i32 | batch_idx → state_row | 只读 |
| 输出 `physical_topk_indices` | `[max_swap_rows, K]` | i32 | attn_idx（stride 编号） | 只写 |
| 中间 `device_topk_rows`(hot_indices) | `[max_swap_rows, K]` | i32 | 先暂存 host 行编码，后覆写 phys | **读+写复用** |
| miss 计划 `swap_host/device_rows` + `swap_counts` | `[max_swap_rows, K]`×2 + `[max_swap_rows]` | i32 | (g, phys) 按行分段 | 只写 |
| `valid_topk_counts` / `swap_stats` | `[max_swap_rows]` / `[2]` | i32/u64 | 有效数 / 命中 miss 计数 | 只写/原子 |

**hot_indices 三态编码**（`encode_host_row`，`:265-267`，对合运算）：`≥0` 已解析物理行；`-1` 无效；`≤-2` 暂存 host 行（g = -2-值）。省掉额外 scratch。

**身份表存 g 而非 p 的三个理由**：host 行=全局 slot 无需映射表；p→g 翻译顺便完成常驻判定（同遍历查两表，`:228-258`）；全局键让写后失效直接比对（§3.5）。代价：每元素都翻译（但只是查页表+乘加）。

### 3.3 页状态机与驻留策略（CPU 侧）

页三态（`coordinator:48-71`）：**dirty**（仅 GPU 副本）→ **clean**（host 副本完整，`valid_pages`）→ **unpinned**（clean 且引用已释放，池可回收但块仍可被读）。

```
update_residency（:525-547）每步：
  请求还不能读 host？
    空闲 ≥ transition_watermark 且未占满准入窗口 → 保持 pinned
    否则 → require_hot（下步分配热区，转读 host）
  能读 host → 从尾向头 unpin 全部 clean 页（保留 ACTIVE_TAIL_PAGES=2 个在途尾页）
```

`transition_watermark = max(Σhot块, num_blocks//10)`（`:161-162`）。失页回调：池把块分给别人 → `_lose_page` 置 null + require_hot（`:456-487`）。

### 3.4 spill 五阶段与前缀缓存

```
① 计划+pin（coordinator:771-827）→ ② 下发命令 → ③ worker 执行
   （restore 在 forward 前 H2D；spill 在下一步提交，排在 draft 镜像之后）
→ ④ 回执计数 → ⑤ 全部 worker completed 才释放 GPU 引用（:999-1003）
   → 发布 host 块哈希（按本实例 host 写完成的连续页发布本地前缀，:621-647）
```

在稀疏 attention 的 source、resident 和 hot 三组中，source 组按本机 host 写完的连续页发布前缀哈希。resident/hot 组关闭 `prefix_cacheable`，存活的 GPU 副本仍可被同实例的 host 前缀命中复用。indexer 是另一组，拥有自己的块和传输属性。`finish_host_import` 收到外部传输完成通知后推进 host source 的可读状态，调用方仍须确认下一次 top-k 所需的 indexer 块确实可用。跨实例接手时要分别跟踪这两类数据。[组布局](../vllm/vllm/v1/hisparse/layout.py#L249) · [导入完成与前缀依赖](../vllm/vllm/v1/hisparse/coordinator.py#L687)

### 3.5 行镜像与写后失效

- **行镜像**：不等页封存，本步写过的 token 行即同步 host。调度器给页内包络（`coordinator:833-886`），worker 用实际写过的 slot（staging 流异步 D2H 的 slot_mapping）筛出连续 run（`worker.py:107-156`）。
- **写后失效**：host 行被重写 ⇒ 热区旧副本作废。专用核 `invalidate_written_slots`（`:898-935`）：grid=(被写 token 数, 组数)，**指针的张量**（各组身份表基址打包成 i64 数组，`runtime.py:1093-1102`）一次 launch 失效所有组；对齐时以 int4 一次读四个槽；实际带宽需实测。

---

## 4. 算子 IPO

Python runtime 按 index group 调度解析工作。host 包装负责参数校验和启动，设备驻留核写出索引与 miss 计划，另一次 gather 启动再搬 KV 字节。

### 4.1 解析核 `hisparse_resolve_residency`

**调用方提供的输入**（核函数视角，`:323-351`）：§3.2 各表 + 标量（各表步长、B、HOT、hash_size、max_union_rows、attention_block_stride 等）。host 包装 22 参数 = 14 必选 + 8 optional，成对约束（request_ids↔source 表、三 swap 张量同供等，`:1104-1184`）。

**解析顺序**

```
阶段P  top-k 预取（:369-377）      ★身份解析前先发 2 个 top-k 加载，
                                   ILP 掩盖三级下标依赖链
阶段0  填充守卫+领头选举（:378-423）state_row<0 → 写-1退出；
                                   ★非首行退出，领头扫出 end_row，R=end-first
阶段1  位置翻译+常驻直通（:448-521）★同遍历查 source 表得 g、查 resident 表得直通
                                   三分支：常驻→直接输出；无效→-1；否则暂存 -2-g
       全常驻快路径（:513-521）    host 位置数=0 → 全行 swap_counts=0，return
阶段1b 并集建哈希（:523-572）      ★键=g；atomicMin 记首次引用；
                                   并集 > max_union_rows → __trap()（硬失败）
阶段2  槽位序扫描+命中位图（:574-609）★按槽位序（非LRU序）扫，读合并；
                                   kSlotBatch=4 批量加载；__any_sync warp 收敛探测
阶段2b LRU 序紧凑（:612-669）      查位图判命中，ballot+popc+scan 分区
阶段3  miss 配对驱逐（:677-777）   ★is_miss = (entry==position) 只有首次引用算 miss
                                   身份覆写 + 计划记录 + 两套索引写出
阶段4  跨行补写（:789-812）        ★仅 R>1：同 chunk 内晚解析的条目补写索引
阶段5  LRU 三段重写（:823-835）    [陈旧可驱逐 | 刚载入 | 命中]
```

**返回的索引和被更新的状态**　`attention_indices`（attn_idx）+ `hot_indices`（phys）+ `valid_counts` + 紧凑 miss 计划（按行分段 `clamp(total-(row-first)×K, 0, K)`，`:782-787`）+ 身份/LRU 原地更新 + stats。**不写 KV 字节**。

**两套编号一次写出**（`store_hot_index`，`:188-200`）：

```cpp
hot_indices[index] = physical_row;                       // → gather（字节寻址）
attention_indices[index] = (phys/B)*attention_block_stride + phys%B;  // → 注意力核
```

贯穿例子：phys=2631 → attn_idx = 41×256+7 = **10,503**。自检 10,503×1152 = 41×294,912+7×1152 = 12,099,456 ✓。

**统计口径**：对走热区解析的有效引用，`write_entry_index` 把首次实际换入计一次 miss，同一行后续引用计作 hit；纯常驻直通可绕开该分支。传输量应由紧凑计划的有效 miss 数乘各搬运层的行字节数计算。

**执行配置**：grid=num_tokens（行粒度），block=1024 固定；smem 按预算定 hash_size（目标容量因子为 4，还受实际内存预算约束）；唯一特化轴 `kBlockSize`（所有启用块大小=64 → 移位特化，表未提供不检查该项，`:1294-1298`）。驻留核只处理索引，字节复制由 gather 核完成。

### 4.2 投机：并集式（同一核函数，R 变大）

vLLM 投机路径的容量要求为**HOT ≥ R×K 硬校验**（`runtime.py:133,142-150`），默认 `(R+1)×K`；装得下就不需要暂存/额外页/回滚。

```
① 调度 sort：有 draft 的请求排前，一请求占 R 个连续行
② req_id_per_token：device 二分（metadata.py:10-29）
③ prepare_for_batch：decode_batch=False，prefetch_decode_group=True
④ indexer 产 [num_tokens, K]（恒二维，步维压进行维）
⑤ leader 解析：首行 block 处理 R×K 并集（阶段1b 去重 + 阶段4 补写）
⑥ 各层 attention 前 wait_event
⑦ q/topk reshape (num_reqs, R, ·)
⑧ finish_forward：镜像非 draft 层 + 写后失效
⑨ 下一步开头补镜像 draft 层（drafter 在 target 后才写，worker.py:960-976）
⑩ 采样；被拒 token 的常驻页自然覆写，无需回滚
```

与单步的全部差异 = 阶段 0 领头选举 + 阶段 1b 并集 + 阶段 4 补写。**绑定表全程只读、LRU 照常、释放无需并集**——满足 I1，是主契约的 R 扩展。超界 `__trap()`（`:564-572`）硬失败，不做近似准入。HOT 上限 32768（int16）。

### 4.3 prefill：staging 重映射（不走热区）

```
① build_staging_plan（runtime.py:542-580）：用到的块紧凑打包
② remap（:417-454）：sort+cumsum+scatter 无数据依赖重编号（graph 安全）
③ ensure_gpu_sources（:469-535）：常驻已有的标 D2D，其余 miss_mask=1（H2D）
④ gather_prefill_cache（:809-841）：staged 张量 ≥256 行（规避 trtllm-gen 缺陷）
⑤ attention 读 staged + plan.block_table
```

换入用 `gather_plan` 核（`:841-868`）：**mask 形式**计划（`[num_rows,K]`+mask，与选择同形），逐元素判 mask 跳过——无驱逐决策故无需紧凑重排。

### 4.4 三个辅助核对比

| 核 | grid | 占用意图 |
|---|---|---|
| resolve | `(num_rows)` ×1024 | 纯索引，尽量并行 |
| gather_compact（`:871-894`） | `(min(rows,64), min(8,64/rows))` ×512，**≤64 block** | **刻意限流**，行向 grid-stride 消化超量，给后续层计算留 SM |
| gather_plan（`:841-868`） | `(rows, min(ceil(K/32),256/rows))` ×1024 | staging 单行也要填满设备（列向交织） |
| invalidate（`:898-935`） | `(num_tokens, num_groups)` ×256 | 每 block 扫一行身份表 |

gather_compact 伪代码：

```python
for row in range(blockIdx.x, num_rows, gridDim.x):
    for col in range(warp_col_start, clamp(counts[row],0,K), col_stride):
        g, dst = miss_global[row*K+col], miss_hot[row*K+col]
        dst_ptr = cache_row_ptr(hot, dst, B, block_stride, row_bytes)
        if g < host_rows: copy_row_warp(host + g*row_bytes, dst_ptr)
        else:             zero_row_warp(dst_ptr)        # 越界源清零不留脏
```

**层无关**：同一份计划逐层换基址重放（leader 解析一次，各层 gather 依次排 copy 流、各 record 事件）——不需要 SGLang 式专用回放核。

---

## 5. 传输与流编排

### 5.1 拷贝原语的 vLLM 增量

本地 CUDA 拷贝分支如下。`copy_row_warp`（`:59-87`）按对齐三档降级（16B uint4 / 4B / 逐字节），`__ldcg/__stcg` 绕 L1 留 L2；**无显式多路 ILP 编排**（依赖编译器与硬件 outstanding）。host 层强制 row_bytes%16==0 ⇒ 实际几乎总走 16B 路径。

### 5.2 页级 DMA：驱动批量

spill/restore/行镜像走 `cuMemcpyBatchAsync`（`cache_kernels.cu:110-192`，CUDA≥12.8；否则逐描述符回退；ROCm 8192 分块）。worker 用 numpy 视图直填描述符（`worker.py:700-708`）批量填写；描述符池化复用。**每层基址 host 侧逐层取 `data_ptr()`**——块内偏移纯算术，无需设备数组。

### 5.3 五条流与一个 step 时序

| 流 | 承载 |
|---|---|
| 计算流 | attention、KV 写、restore H2D |
| copy_stream（组级） | **解析核 + 各层 gather_compact** |
| dma_stream | spill D2H、行镜像 |
| staging 流 | slot_mapping D2H 快照 |
| prefill_stream | fp8 prefill gather+上转换 |

```
调度器：spill 计划+pin / update_residency / 元数据下行
worker.start_step：
  slot_mapping D2H（staging流）→ 上一步 draft 镜像+spill（dma流）
  → wait(上一步 host_write_event) → CoW CPU memcpy → restore H2D
  → 填 request_state_indices / residency
forward（graph replay）：
  新 token KV → 常驻视图
  indexer → logical_topk_ready 事件
  每组 leader：copy流 wait → resolve → 逐层 gather + record eventₖ
  各层 attention 前 wait(eventₖ) → 读 attention_cache[attn_idx]
finish_forward：行镜像 + 写后失效 → record host_write_event
回执上行 → coordinator 释放 pin → 发布哈希
```

**host 写事件双缓冲**（`worker.py:329-333,427-430`）：本步 forward 前必等上一步 host 写落地（调度器可能已复用块）。

### 5.4 IPC 三层

1. **调度器↔worker**：连接器元数据携带物理页传输、请求相关的行镜像和 residency 更新；调度器持有请求生命周期。多 worker 计数相加、拷贝 id 取并集。
2. **TP rank 间**：满足 shared-host 条件（复制型 MLA、对应并行与多进程配置）时每节点一份 shm（32 段并行 pre-fault）；**单写者 rank**（leader）做 DMA；CUDA IPC 事件经 CPU gloo all_gather 分发，非写者 wait leader 的写完成；CoW 后全体 barrier。
3. **进程内**：指针张量（§3.5）。

---

## 6. 输出消费与约束

### 6.1 attention 消费

- FlashMLA（`flashmla_sparse.py:1462-1489`）：`flat_kv_row_view` 展平保留块间空洞 ⇒ 索引必须是 attn_idx；`unsqueeze(1)` 补 h_kv=1；页表被 top-k 索引取代。
- FlashInfer（`flashinfer_mla_sparse.py:1069-1144`）：`page_rows=gcd(B,64)`，每 token 一个"请求"，`seq_lens=valid_counts` 截断；空行保护。
- **全常驻分支**（`index_group.py:234-252`）：全部页常驻或 prefill 规模 → 普通 Triton 转换，**不进 HiSparse 解析核**。
- KV 写路径：写**常驻视图**（slot_mapping 来自常驻组）；非 decode 批每层 finish 触发行镜像。

### 6.2 约束与默认值

当前平台需注册 HiSparse backend。本仓 CUDA 和 ROCm 均有实现；ROCm 为每 rank 独立 host 池。禁 PP>1、DCP>1 及单独选择 cudagraph_mode=FULL，要求 reserve-full-isl 与 hybrid manager；FULL_AND_PIECEWISE 在支持的 decode 批次可包含 FULL graph。[后端](../vllm/vllm/v1/hisparse/backend.py) · [配置校验](../vllm/vllm/config/vllm.py)

默认：HOT=(R+1)×K；eager_host_mirror=True；host_pool_gib 必填；resolve 1024 / gather 512×≤64 / plan 1024×≤256 / invalidate 256；kHashLoadInverse=4；ACTIVE_TAIL_PAGES=2。

一致性四支柱：绑定核内只读；host 写事件双缓冲步间等待；写后失效核；spill 全 worker 完成才释放。两条降级 tripwire：LRU 越界当未命中、驱逐越界标 Invalid 跳过拷贝。

### 6.3 设计文档与代码的三处出入

1. `block_pool_id=None` 不存在，实际是 `host_resident: bool` + bind_host_pool。
2. follower 从不单独持有 LRU（leader 一份，follower 引用）；profiling 前只 delattr 存储视图。
3. spill 释放：文档说 enqueued 即释放，代码要求全部 completed（更保守）。

---

## 附录：源码索引（核心）

| 主题 | 位置 |
|---|---|
| 两套下标原注释 / 传递链 | `input_batch.py:44-53,294-306`；`worker.py:388-389`→`runtime.py:938` |
| host 行=全局 slot / 压平 | `:9-11`；`runtime.py:803`；`layout.py:465` |
| 视图构造 / 共址断言 / 基址推导 | `runtime.py:95-100`；`binding.py:385-391,288-295` |
| B 传导 / 热区定租 / 块最外强制 | `layout.py:189-192,212,217,205-207,411-413`；`coordinator:149-158` |
| 管理表分配 / leader 独有 | `runtime.py:591-654,697-712` |
| 解析核主体 / host 包装 | `:323-836 / 1014-1337` |
| 预取 / 守卫 / 领头选举 | `:369-377 / 378-411 / 412-423` |
| 翻译+常驻直通 / 全常驻快路径 | `:217-261,448-512 / 513-521` |
| 并集哈希 / trap / 扫描 / 紧凑 | `:523-561 / 564-572 / 574-609 / 612-669` |
| 驱逐 / 补写 / LRU 写回 / 两套索引 | `:677-777 / 789-812 / 823-835 / 188-200` |
| hot_indices 编码 / 统计口径 | `:265-267 / 270-300` |
| 特化条件 / smem 预算 | `:1291-1301 / 1253-1285` |
| gather_compact / gather_plan / invalidate | `:871-894,1405-1461 / 841-868,1339-1403 / 898-935,948-1012` |
| 拷贝 / 清零 / 字节寻址 / 块算术 | `:59-87 / 91-119 / 121-127 / 169-177` |
| 批量 DMA / 描述符填写 | `cache_kernels.cu:110-192`；`worker.py:700-708` |
| 页状态机 / 驻留 / spill / 收养 / 发布 | `coordinator:48-71 / 525-547 / 771-827,995-1051 / 267-299 / 621-647` |
| 行镜像 / 写后失效 / host 写事件 | `coordinator:833-886`；`worker.py:107-156,329-333,427-430` |
| 投机约束 / 并集 trap / draft 延迟镜像 | `runtime.py:133-157`；`:564-572`；`worker.py:960-976` |
| prefill staging | `runtime.py:417-454,469-535,542-580,809-841` |
| 共享 host shm / IPC 事件 / 单写者 | `runtime.py:293-369`；`worker.py:159-191,240-243` |
| attention 消费 / 全常驻分支 | `flashmla_sparse.py:1462-1489`；`index_group.py:234-262` |
| 前缀可缓存关闭 / 并发估算 | `single_type_kv_cache_manager.py:2970-3003`；`layout.py:498-525` |
