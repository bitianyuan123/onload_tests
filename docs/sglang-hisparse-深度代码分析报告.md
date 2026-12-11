# SGLang HiSparse 实现剖析

这份报告沿着一次本地 decode，从 indexer 选出历史位置开始，追踪到 HBM 槽、字节拷贝和 attention 下标。需要把 host 页接入分布式池时，直接查[协调器与存储插件改动](hisparse-onload-on-datasystem-推理框架改造.md#framework-sglang)。

当前检出为 `aa754655a936`。正文沿用原剖析的行号，其中部分 coordinator 行号对应 `57d5896402`。修改当前版本时按函数名定位。[协调器](../sglang/python/sglang/srt/managers/hisparse_coordinator.py) · [单步核](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse.cuh) · [投机核](../sglang/python/sglang/kernels/jit/csrc/kvcacheio/hisparse_spec.cuh) · [参数校验](../sglang/python/sglang/srt/arg_groups/hisparse_hook.py)

下文用线性 MLA 举例。请求槽 `rid=42`，请求内位置 `p=100`，热槽 `j=7` 对应物理行 517。每页 1 行，每行 1152 B，类型为 bf16，取 `K=2048`、`HOT=4096`、61 层。其它行布局在相应章节单列。[vLLM 对应实现](vllm-hisparse-深度代码分析报告.md) · [两侧算子差异](hisparse-算子差异分析.md)

---

## 1. 定位与场景视图

HiSparse 的 decode 用 indexer 选取历史 KV 并换入 GPU 工作集。部署指南列出 PD decode；源码同时有 prefill 结果进入 `admit_request_into_staging` 以及 PD 接收后 `admit_request_direct` 两条准入路径。DSA、DSv4、MiniMax M3 根据模型与布局分派；当前 `validate_hisparse` 要求关闭 radix cache。[部署指南](../sglang/docs/docs/advanced_features/hisparse_guide.mdx) · [staging 入口](../sglang/python/sglang/srt/managers/scheduler_components/batch_result_processor.py) · [PD decode 入口](../sglang/python/sglang/srt/disaggregation/decode.py)

DSA 仍须保有用于 indexer 计算的状态；共享 KV 的层可以省掉重复的 index-K 分配。这里只分析 attention KV 的换入。实际每 token 的索引开销取决于 dtype、模型和共享层配置。跨请求跳过 prefill 还须恢复 indexer 与其他必要状态。

### 1.1 一个请求的存储全景（贯穿例子）

```
host pinned（layer_first，每层视图 [host_size, 1, 576]）
  token 0 ─────────────────────────── token 4999
  p → h 经 req_to_host_pool[42, p] 查表（HiCache 映射非恒等；p=100 → h=5678）

GPU 设备池（每层独立张量 kv_buffer[l]，[size+1, 1, 576]）
  请求 42 的缓冲 = padded = HOT + page_size = 4097 个物理槽位
  槽位 j: [0 ─────────── 4095] [4096]
          ├── 热区（LRU）────┤   ↑ 最新 token 保留槽（不进 LRU）
          j=7 装 p=100，绑定物理槽位 d=517
  绑定表跨层广播同一组 d，单步核函数内只读

GPU index K 池：全量驻留，indexer 算分用
```

最近写入的 token 先占用一个保留槽。下一步覆盖该槽前，协调器把上一行备份到 host（§2.6）。

### 1.2 文件地图（只列核心）

| 层 | 文件 | 职责 |
|---|---|---|
| 单步核 | `hisparse.cuh` | 融合核（解析+拷贝一次 launch）+ 计划回放核 |
| 投机核 | `hisparse_spec.cuh` | gather/commit 双核，cuckoo + CLOCK |
| C4 原语 | `kernels/jit/include/sgl_kernel/deepseek_v4/kvcacheio.cuh` | DSv4 页内寻址与拷贝 |
| 封装 | `kernels/ops/kvcache/hisparse.py` | JIT 实例化、校验 |
| 分配 | `srt/mem_cache/allocator/hisparse.py` | 逻辑/物理双分配器 + 映射表 |
| 池 | `srt/mem_cache/hisparse_memory_pool.py`、`pool_host/mla.py` | 设备/host 池与布局 |
| 协调 | `coordinator` | 生命周期、流编排、预取、投机状态 |
| 消费 | `srt/layers/attention/dsa_backend.py` | top-k → FlashMLA |

---

## 2. 布局与管理表

### 2.1 线性 DSA 设备池和 token 粒度绑定

```python
kv_buffer = [torch.zeros((size + page_size, 1, D), ...) for l in range(L)]
# memory_pool.py:4996-5003
```

- 第 0 维 = 设备物理槽位 d；`d=0` 是 padding 沉洞（graph 填充 token 写垃圾输出用，分配器永不分配、释放只收 ≥page_size，`allocator/hisparse.py:96-100`）。
- **B_bind=1** 表示每个热槽一个绑定项。线性 DSA 行的地址为 `base + d × item`。分配器的 `hisparse_page_size` 取配置的 `page_size`，可大于 1；例如本仓 PD 测试使用 64。[分配器](../sglang/python/sglang/srt/mem_cache/allocator/hisparse.py) · [PD 用例](../sglang/test/registered/e2e/models/test_dsa_glm52_hisparse.py)
- `item`：bf16 = 1152 B；DSA fp8 缩放 = 656 B（512 fp8 NoPE + 16 scale + 128 bf16 RoPE，`dsa_quant_k_cache.py:8-10`）。
- 每层基址互不相关、不可推导 → 收集成设备端 `data_ptrs` 数组（`memory_pool.py:4934-4938`），供全层融合拷贝核索引。

### 2.2 host 池：layer_first 默认，page_first 可选

| | layer_first（私有池默认） | page_first（HiCache 共享池可选） |
|---|---|---|
| 形状 | `[L, host_size, 1, D]`（`pool_host/mla.py:400-407`） | `[host_size, L, 1, D]`（`:408-414`） |
| 本层 token 连续 | 是 | **否**（层交错在 token 内） |
| 行距 | `item` | `item × L`（`:481`） |
| 传给核函数 | 实参基址，行距=item | **晚绑定** `host_binding=[基址,行距]` |

`host_size ≈ size × ratio`（`coordinator:637-652` 传 host_size=0 走推导分支）。晚绑定实现：`hisparse_memory_pool.py:295,307-317`——graph 捕获前建 zeros 显存槽，HiCache attach 后 copy_ 真值。

**拷贝长度恒为 item（只搬本层一个 token），行距是独立参数**——二者解耦（`hisparse.cuh:204-207` 注释）。

### 2.3 DSv4 C4：页内两段

64 token/页，页内 `[64×576B value][64×8B scale][pad]` = 37,440 B（`kvcacheio.cuh:17-24`）。**一个 token 的 value 与 scale 不连续**：

```python
page, off = index >> 6, index & 63
value_ptr = page_base + off * 576
scale_ptr = page_base + 64*576 + off * 8      # kvcacheio.cuh:31-40
```

拷贝原语把 73 个 64-bit 字当统一空间一轮装完（§5.2）。host 池镜像同布局。

### 2.4 MHA（非 MLA）：K/V 两套独立池

`IsMLA=false` 时（MiniMax M3）host 与 device 各有 K、V 两个基址，同一 `src_loc/dst_loc` 在两侧各算一次线性地址、各搬一次 `item_size_bytes`（`hisparse.cuh:238-242`）。**索引仍只有一套**——K 与 V 共用槽位号，只是字节要搬两趟。`IsDsv4Layout` 与 `!IsMLA` 互斥（`:208,409` static_assert：C4 是 K-only 布局）。

### 2.5 管理表（GPU 常驻、形状固定）

`coordinator:674-756`。核函数拿到的是**本层切片**（二维）。

| 表 | 形状（全量） | dtype | 元素语义 | 核内读写 |
|---|---|---|---|---|
| 身份表 `req_device_buffer_tokens` | `[L, max_reqs, padded]` | i32 | 槽 j 装的 token 位置 p；-1=空 | **读+写**（驱逐覆写） |
| 绑定表 `req_device_buffer_token_locs` | `[L, max_reqs, padded]` | i32 | 槽 j → 物理槽位 d | **只读**（`hisparse.cuh:380` const） |
| LRU `lru_slots` | `[L, max_reqs, HOT]` | i16 | 排列第 s 位是槽 j；s=0 最冷 | 读+全重写 |
| host 索引 `req_to_host_pool` | `[max_reqs, max_ctx+page]` | i64 | p → host 槽 h；-1=未分配 | 只读（**仅 miss 时查**） |
| 输出 `top_k_device_locs_buffer` | `[max_reqs, K]` | i32 | 第 i 个选中 token 的 d；-1=无效 | 只写 |
| `num_real_reqs` | `[1]` | i32 | 真实请求数（设备标量） | 只读 |

**两个容量必须分开**：身份/绑定表末维 = `padded = HOT+page`（`:706-717`），LRU 末维 = `HOT`（`:718-725`）——**保留槽不进 LRU**，否则会被当驱逐候选。若仅按有符号 int16 槽号换算，槽号最大为 32767。实际 HOT 上限还受 kernel 配置与共享内存限制。

单步核的目的绑定在初始化时可跨层广播；身份表和 LRU 记录该层实际选过的 token。只有已验证共用 indexer 与绑定的组可用 anchor 计划回放。普通独立层可选出不同的行；投机轮转还会改变各层物理绑定。

### 2.6 三地址空间与生命周期

```
逻辑槽位（容量 size×ratio，虚拟编号）
   │ full_to_hisparse_device_index_mapping（0=未映射）
   ▼
设备物理槽位 d（容量 size）◀── 绑定表[rid,j]（恒定）── 槽位 j

请求内位置 p ── req_to_host_pool[rid,p] ──▶ host 物理槽位 h
```

双分配器可用量为 `min(逻辑余量, 设备侧余量 × compress_ratio)`。线性 DSA 的压缩比为 1；host/device 容量比另用于定容。[HiSparseAllocatorBase.available_size](../sglang/python/sglang/srt/mem_cache/allocator/hisparse.py)

协调器在请求准入、生成新 token 和结束请求时更新这些表。

1. **分配 decode 热槽**（`alloc_device_buffer`，`allocator:263-275` + `coordinator:966-1014`）：prefill 转 decode 时取出已映射物理槽、**清零映射**（隔离外部寻址）、身份表初始化 `arange(HOT)`（恒等驻留）、绑定跨层广播。
2. **direct-to-host 修正**（`coordinator:907-939`）：RDMA 只写 host ⇒ 长序列身份表置 -1（全 miss）；短序列预载全量（快路径假设恒等驻留）。
3. **保留槽步间更新**（`coordinator:1131-1197`）：每步把新 token 逻辑 loc 重映射到槽 HOT 的物理槽；eager 备份流把上一 token D2H，下一步 `wait_for_pending_backup` 挂回计算流——**换入读 host 前上一 token 必已落地**。
4. **释放**：非投机直接还缓冲物理槽；投机取**缓冲 ∪ 暂存区**并集去重（`coordinator:1354-1362`，轮转后单侧不再权威）。
5. **写路径**：`set_mla_kv_buffer` 经 Triton 翻译核把逻辑 loc 翻成物理槽再写（`hisparse_slot_mapping.py:8-58`）。

---

## 3. 单步算子 IPO

**结构：两层一次 launch**。host 包装（`hisparse.cuh:785-958`）校验/降级/发射；device 核（`:376-771`）解析+拷贝融合。1 launch = 1 层 × 1 step × 整 batch。各阶段见下表。

### 3.1 调用方提供的本层输入

| 参数 | 形状 | 读写 | SGLang 特有语义 |
|---|---|---|---|
| `top_k` | `[bs, K]` i32 | 只读 | 值 = token 位置 p（**SourceKey 恒等**） |
| `req_pool_indices` | `[bs]` | 只读 | bid → rid（**一级映射**，rid 即持久槽） |
| `seq_lens` | `[bs]` | 只读 | 保留槽判定 + 短序列快路径需要 |
| 身份表 / 绑定表 / LRU | §2.5 | 读写/只读/读写 | |
| `host_cache_locs` | `[max_reqs, max_ctx]` i64 | 只读 | **仅 miss 时查**（阶段 3 记计划 `:700`、阶段 5 取源 `:756`） |
| `host_cache_k` 或 `host_binding` | 基址 / `[2]` i64 | 只读 | 二选一（§2.2 晚绑定） |
| `device_buffer_k` | 基址 | 只写字节 | 本层 KV 目标 |
| `host_cache_v` / `device_buffer_v` | 基址 | 只读 / 只写字节 | **仅非 MLA**（§2.4），与 K 同索引各搬一趟 |
| `device_locs`（可选） | `[max_reqs, max_ctx]` i32 | 只读 | 池直通第三来源（§3.4） |
| `num_real_reqs` | `[1]` | 只读 | 填充守卫 |
| miss 计划输出（可选） | `[bs, cap]`×2 + `[bs]` | 只写 | RecordMissPlan 时记录，供 skip 层回放 |

标量：各表第 0 维步长 + `item_size_bytes` + `page_size`（**单步核内未用**，保留槽由编译期 `newest_slot=HOT` 定位，`:513`）。

**编译期 13 个模板参数**（`:362-375`）：BLOCK_SIZE / NUM_TOP_K / HOT_BUFFER_SIZE / IsMLA / IsDsv4Layout / SPARSE_BLOCK_SIZE / TopKIsBlocks / RecordMissPlan / SkipIO / PassThroughDeviceLocs / LateBoundHostBase / SeqLensT / ReqPoolIndicesT。运行时仅 dtype 四选一分派（`:880-957`）。

### 3.2 核怎样识别命中、选择目的槽并复制行

```
阶段0  填充守卫（:427-432）          bid ≥ num_real → 输出全-1，return
阶段0' 短序列快路径（:452-473）      seq_len ≤ HOT 且非直通 → 恒等驻留直查绑定表
阶段1  建哈希（:517-551）            key=p；两条互斥捷径：
                                     直通实例查 device_locs（:526）
                                     非直通实例查保留槽 p==seq_len-1（:534）
阶段2  LRU 序扫描+紧凑（:554-635）    warp↔32槽，ballot+popc+scan
阶段3  miss 配对驱逐（:644-705）      第 m 个 miss 领 evictable[HOT-1-m]（最冷端）
                                     ★身份覆写 + 计划同点记录（此处查 host 表）
阶段4  LRU 三段重写（:714-748）      [陈旧可驱逐 | 刚载入 | 命中]
阶段5  拷贝（:750-770）              warp↔1 miss token：
                                     src = host_base + h × host_row
                                     dst = dev_base + d × item
```

以请求 42 的位置 100 为例。身份表 `[42,7]==100` 时，绑定表给出设备行 517，attention 直接读该行。如未命中，核选择驱逐槽并改写身份，从 `host_cache_locs[42,100]=5678` 指向的 host 行搬 1152 B 到目的槽。外部适配器若在热槽扫描前检查 host 可达性，可能把已经在 517 的行误判成远端缺页。[框架读计划的接入点](hisparse-onload-on-datasystem-推理框架改造.md#framework-resolver)

**阶段 5 可分离**：作者注释（`:750`）"can be separated into a new kernel if parallelism is a concern"——`SkipIO=true + RecordMissPlan=true` 可产出不复制 KV 的计划，但仍写身份/LRU。生产路径须持有计划、执行搬移并接好完成与出错后的失效逻辑；仅设置调试 skip_io 会给出错误的 attention 输入。

### 3.3 返回的下标和更新的状态

| 输出 | 内容 |
|---|---|
| `top_k_device_locs[bid, i]` | 物理槽位 d（= attn_idx，B=1 退化）；-1 无效 |
| 身份表 | 仅被驱逐槽点写 |
| LRU | 全排列重写 |
| miss 计划（可选） | `(h, d, count)`，层无关可回放 |
| KV 字节 | 仅被驱逐物理槽覆写 item 字节 |

### 3.4 设备槽直通与按块选择

**池直通 `device_locs`**：token 仍在常规 KV 池时直接返回池槽位，绕过热区（第三来源）。三处作用：关短序列快路径、建哈希阶段提前分流（`:526-533`）、越界掩蔽。**当前仅 `HiSparseHiCacheBuffer` 传入（`hisparse_memory_pool.py:397`），该类只被单测引用，生产路径未启用**。默认实例 `PassThroughDeviceLocs=false`，相关代码编译期消除。

**块选 `TopKIsBlocks`**（MiniMax M3）：indexer 输出块号，核内展开 `NUM_TOP_K_TOKENS = NUM_TOP_K × SPARSE_BLOCK_SIZE`（`:413`）。这里的块展开改变参与驻留判定的位置集合。

### 3.5 smem 与执行配置

`HASH_SIZE=2K`（`:323`）；smem = i32 区（top_k + 两组 chunk 偏移 + hash keys + 2）+ i16 区（lru_out + hash vals）（`:326-329`）。K=2048、HOT=6144 时 **46,608 B** < 48KB；HOT=8192 触发 opt-in（`:842-847`）。grid=bs（1 block↔1 请求），block=960 线程（30 warp，可配 1..1024）。SM90 上界 2 block/SM ⇒ H200 驻留 ≈264；**真实并发上限由缓冲容量决定**（`disaggregation/decode.py:1732-1749` 按 padded+scratch 折算），不是 SM 数。

---

## 4. 预取与投机

### 4.1 共享索引预取（anchor/skip）

由共享 indexer 的层组发起预取。

- 分组：`_build_prefetch_groups`（`coordinator:134-156`），按模型是否共享 indexer 输出。
- anchor 解析 + 记录计划（`:1552-1558`）→ fork 到 `prefetch_stream` 逐层发射**专用回放核** `copy_cache_planned`（`hisparse.cuh:964-1016`）。
- 回放核**固定 4 block** + `__launch_bounds__(BLOCK_SIZE,1)`：刻意低占用，把 SM 让给重叠的计算（实测注释 H200 bs=100：183us→29us，`:982-1015`）。
- skip 层只 `event.wait` + 复用 anchor 槽表（`:1540-1547`）。
- 回放核只支持直传 host 基址（行距硬编码 item，`:1011`）——预取仅用于私有 host 池路径。

### 4.2 投机解码如何验证与提交

**分派点**：`coordinator:1421-1430` 按 top-k 维数分流——`ndim==3`（`[bs,R,K]`）→ `spec_swap.swap_in`（`:510-544`）→ JIT 编译 `hisparse_spec.cuh`；`ndim==2` 才走单步核。

当候选行的并集超过 HOT 时，先把本次验证需要的行装入暂存区，再按接受结果更新热槽。

```
一个请求的投机存储：
  缓冲 [0,HOT) 热区 + [HOT, HOT+page) 额外页（验证 token 写这里，拒绝即弃）
  暂存区：独立 S 个物理槽/请求，S = min(R×K, max(1024, R×K−HOT))（:211-217）
```

**十步编排**：

```
① 调度 target_verify 批（alloc_logical_only 只预留逻辑槽）
② prepare_verify（:337-397）：验证 loc → 额外页物理槽，写映射
③ target 前向：indexer 产 [bs,R,K]（dsa_backend.py:2907-2919）
④ 分派 ndim==3 → spec_swap
⑤ gather 核（grid=(bs,tiles), block=64，spec:434-641）
     每 occ 查：额外页 → 热区 cuckoo → 暂存联合哈希
     命中标 CLOCK 纪元；miss CAS 认领暂存槽 → host→暂存拷贝（不碰热区）
⑥ commit 核（grid=bs, block=512, PDL，spec:653-976）
     三路径（见下表）→ cuckoo 删旧插新 → epoch++/cursor 前进/计数清零
⑦ attention 读 [bs×R, K] 槽表
⑧ 采样接受/拒绝
⑨ commit_accept_tokens（:428-508）：接受者额外页/暂存→热区持久槽 + host 备份 + 清映射
⑩ 下一轮
```

**commit 三路径**（判定量 `spec:714-733,804-806`）：

| 条件 | 路径 | 驱逐 | 搬运 | 写绑定表 |
|---|---|---|---|---|
| miss+hit ≤ HOT | union_clock | CLOCK 分区采样 ≤6 候选 | **零拷贝交换** | **是** |
| 并集 > HOT，暂存够 | 近似准入 | 只保留最后 1 步工作集（`APPROX_ADMISSION_STEPS=1`，`:30`） | 零拷贝交换 | **是** |
| 暂存也满 | direct_overflow | 哈希探测 | host→victim 直拷 | **否** |

**所有权轮转**（`spec:885-887`，仅 rotate_compact 分支）：

```cpp
req_device_buffer_locs[victim] = new_loc;   // 热区槽改绑暂存物理槽
req_scratch_locs[unique_idx]  = old_loc;    // 暂存拿走被驱逐者的物理槽
```

gather 已拷进暂存，交换两个 int32 即完成换入——**零拷贝的代价是破坏 I1**，连锁后果：释放取并集（§2.6）、各层独立轮转（L 维真独立）。

**四个设计决策**：验证 token 写额外页（拒绝零回滚）；gather 不驱逐（不知谁被接受，先暂存）；commit 交换不拷贝（避免搬两次）；CLOCK 不 LRU（R 行下 LRU 要 R 遍扫描，注释 `:737-740` "avoid replaying four LRU passes"）。

**新增 4 张持久状态**（单步 2 张之外，`coordinator:219-245`）：

| 表 | 形状 | 用途 |
|---|---|---|
| `_cache_index` | `[L, max_reqs, 2, hash_size]` i64 | cuckoo 双候选位（hash_size=大于2×HOT的最小2幂） |
| `_cache_policy` | `[L, max_reqs+1, HOT]` i32 | 行0=打包游标；行rid+1=CLOCK 纪元 |
| `_scratch_state` | `[max_reqs+1, metadata_width]` i32 | 行0=计数器；行rid+1=epoch 标签联合哈希（epoch++ 惰性清空） |
| `req_to_scratch` | `[L, max_reqs, S]` i32 | 暂存槽→物理槽 |

cuckoo 插入踢出上限 64（`spec:262`），失败置降级标记 → 查询线性扫描兜底（`:209-215`）。**哈希是加速结构，身份表是真相**。

**约束**：R∈[2,8]、K≥1024、R×K≤16384、page_size−1≥k_spec、**仅 DSA**（DSv4 C4 投机被拒，`coordinator:193-194`）。

---

## 5. 传输与流编排

### 5.1 六条传输路径

| 路径 | 方向 | 机制 | 流 |
|---|---|---|---|
| PD 接收 | prefill → decode **host**（可下沉部分） | Mooncake 将该部分写到 host；配套 indexer/常驻数据按各自目标处理 | NIC |
| staging 备份 | GPU → host | 页级核拷贝 | write_staging_stream |
| eager 备份 | 上一 token GPU → host | 同上；C4 散 token 用 `transfer_cache_dsv4_mla` | decode_backup_stream |
| swap-in | host → 热区 | 融合核零拷贝读 pinned（`cudaHostGetDevicePointer`，`runtime.cuh:123-137`） | 计算流 |
| 预取回放 | host → skip 层缓冲 | copy_cache_planned | prefetch_stream |
| 投机接受 | 额外页/暂存 → 持久槽 | 设备内 Triton 搬移 | 计算流 |

### 5.2 拷贝原语的 SGLang 增量

本地 CUDA 拷贝分支如下。

- **通用 MLA**（`hisparse.cuh:141-181`）：内联 PTX `ld.global.nc.v2.b64` + `st.global.cg.v2.b64`，`kPairsPerLane=2` 显式 ILP——656B=41 对，一轮全装再统一存，同一拷贝循环内提高并发读数；实际 PCIe 事务数取决于访问合并和平台。
- **C4**（`kvcacheio.cuh:42-76`）：value/scale 不连续 → 73 个 64-bit 字统一空间，32 lane×2 轮装 value 主体、lane<8 装尾字、其余广播装 scale。ROCm 版 `transfer_dsv4_item_warp`（`hisparse.cuh:105-139`）。
- **ROCm 宽路径门槛**（`:39-89`）：wave64 下 128-bit 路径要求 `item ≥ WARP_SIZE×16`，否则只有半 warp 干活（实测慢 14-22%）；加载 non-temporal 防缓存污染。

### 5.3 一个 decode step 时序

```
调度器(CPU)                        计算流                     旁路流
────────────────────────────────────────────────────────────────────
map_last_loc_to_buffer
 ├─ eager 备份上一 token ────────────────────────────▶ backup_stream
 └─ grow 缓冲 / 重映射保留槽
forward（graph replay）
 ├─ num_real_reqs.fill_(bs)
 ├─ 新 token KV → 保留槽（经映射翻译）
 ├─ indexer → top_k
 ├─ 每层 swap_in_selected_pages：
 │    anchor: 融合核（解析+拷贝+记计划）
 │             └─ fork ──────────────────────────────▶ prefetch_stream
 │    skip:   event.wait + 复用 anchor 槽表            （回放×N 逐层 record）
 ├─ FlashMLA 按物理槽位 gather
 └─ （投机）gather→commit(PDL)；verify 后 commit_accept_tokens
下一步 wait_for_pending_backup：event 挂回计算流
```

### 5.4 IPC 要点

- 协调器与池在 scheduler 进程内，forward 经指针传入（无 IPC）。
- PD 边界：host 池 DRAM 指针经 ZMQ 注册给 prefill（`mooncake/conn.py:3897-3952`），RDMA 单边写直落 host；完成通知后 `admit_request_direct`。
- TP 一致性：staging 就绪判定 `event.query()` 后 CPU gloo `all_reduce(MIN)`（`coordinator:1105-1113`）——跨进程共识。
- HiCache 晚绑定 = 进程内跨模块地址传递（§2.2）。

---

## 6. 输出消费与约束

### 6.1 attention 消费

`dsa_backend.py:3253-3259`：`page_table_1 = swap_in_selected_pages(...)` → `[bs,K]` 物理槽位。

- bf16 FlashMLA（`:3509-3549`）：`indices.unsqueeze(1)` 补 h_kv=1 维，直接 gather；`topk_length` 截断 -1 尾。
- fp8（`:4070-4093`）：`kv.view(-1,64,1,D)` 只是核内 tiling 分页，**索引仍是 token 粒度**（page_size=1 语义）。

**paged attention 关联**：B=1 ⇒ "page table" 退化为 token 槽位表，无「页号×页大小+偏移」换算。

### 6.2 约束与默认值

当前校验要求关闭 radix，按模型、dtype 和平台配对后端，禁 mixed chunk。线性投机校验列出 EAGLE、EAGLE3、UNO、DFLASH 并限制 topk=1。共享索引预取另受 PP 限制；PD decode 是指南给出的部署。

默认（`factory.py:65-110`）：top_k=2048、device_buffer_size=2×top_k、ratio=2、swap_in_block_size=960。

一致性三支柱：映射清零隔离外部寻址；备份 event 先于换入；投机释放取并集。

---

## 附录：源码索引（核心）

| 主题 | 位置 |
|---|---|
| 单步核主体 / host 包装 | `hisparse.cuh:376-771 / 785-958` |
| 守卫 / 快路径 / 建哈希 / 扫描 / 驱逐 / LRU / 拷贝 | `:427-432 / 452-473 / 517-551 / 554-635 / 644-705 / 714-748 / 750-770` |
| 两条互斥捷径 | `:526（直通）/ 534（保留槽）/ 449（非直通置 nullptr）` |
| 13 模板参数 / dtype 分派 / smem opt-in | `:362-375 / 880-957 / 842-847` |
| 拷贝原语 / C4 / ROCm 门槛 | `:141-181 / kvcacheio.cuh:42-76 / :39-89` |
| 计划回放核（固定 4 block） | `:964-1016` |
| 池直通唯一传入者（仅测试） | `hisparse_memory_pool.py:380-399` |
| 晚绑定 | `hisparse_memory_pool.py:295,307-317`；核 `:422-423` |
| 设备池 / 沉洞 / data_ptrs | `memory_pool.py:4996-5003 / allocator:96-100 / :4934-4938` |
| host 池两布局 / 行距 | `pool_host/mla.py:400-414 / 480-481` |
| C4 页常量 / 取址 | `kvcacheio.cuh:17-24 / 31-40` |
| MHA 双基址 / C4 与 MHA 互斥 | `hisparse.cuh:238-242 / 208,409` |
| fp8 行宽 656 | `dsa_quant_k_cache.py:8-10` |
| 管理表 / 两容量 | `coordinator:674-756 / 706-725` |
| 收割 / direct-to-host / 保留槽 / eager 备份 | `coordinator:966-1014 / 907-939 / 1131-1197 / 1199-1294` |
| 释放并集 / 各层分叉 | `coordinator:1354-1362 / 308-311` |
| 预取分组 / 编排 | `coordinator:134-156 / 1517-1569` |
| 投机分派 / swap_in | `coordinator:1421-1430 / 510-544` |
| 投机四表 / S / 约束 | `coordinator:219-245 / 211-217 / 193-209` |
| prepare_verify / accept | `coordinator:337-397 / 428-508` |
| gather / commit 核 | `hisparse_spec.cuh:434-641 / 653-976` |
| 三路径 / 轮转 / CLOCK / 近似准入 | `spec:714-733,804-806 / 885-887 / 809-830 / 30,751-753` |
| cuckoo 踢出/降级 / PDL 双 launch | `spec:262,209-215,899-901 / 1110-1148` |
| PD 注册 / 准入 / TP 共识 | `disaggregation/decode.py:847-879 / 1732-1749`；`coordinator:1105-1113` |
| attention 消费 | `dsa_backend.py:3253-3259 / 3509-3549 / 4070-4093` |
| 约束 / 默认 | `hisparse_hook.py:114-162`；`factory.py:65-110` |
