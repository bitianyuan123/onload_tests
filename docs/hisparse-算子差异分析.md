# vLLM 与 SGLang 的 HiSparse 算子差异

在单步 DSA decode 中，两个框架都能把真实 miss 表达为「从哪一行复制到哪个物理槽」。这个边界适合接公共搬运后端。请求内位置的解释、热槽身份、LRU 和最终 attention 索引仍须遵守各框架的约定。[阶段一设备接口](hisparse-onload-on-datasystem-算子设计.md#op-layout) · [两个框架的适配点](hisparse-onload-on-datasystem-推理框架改造.md#framework-changes)

对照工作区 SGLang `aa754655a936` 与 vLLM `3e8d2867b46a`。下文对照输入输出，再用同一历史位置走完两侧流程，并说明布局、层组和投机分支的适配条件。示例取请求状态行 42、批内行 3、历史位置 100、逻辑热槽 7、top-k 2048、热容量 4096，bf16 单行 1152 B。vLLM 用每块 64 行、四层同组、块号 41，SGLang 逐槽绑定到物理行 517。历史行号以相应报告的检出为准。[SGLang 上游实现](sglang-hisparse-深度代码分析报告.md) · [vLLM 上游实现](vllm-hisparse-深度代码分析报告.md)

## 1. host 源页、HBM 常驻页和热槽

### 1.1 三种存储角色

| 角色 | 位置 | 装什么 | 准入策略 |
|---|---|---|---|
| host 源层 | 本机 host pool | 可下沉的历史 KV；新生成的 dirty 页可能仅在 GPU | 明确写完成后才可读；池化还须版本化获取 |
| 常驻页 resident | GPU | 最近写入窗口（host 的写回缓存，`coordinator.py:89-98` 类文档） | 按写入时间 |
| 热区 hot | GPU | indexer 选中的历史 token，每请求 HOT 槽 | 按 top-k + LRU |

解析优先级：常驻捷径 → 热区身份表 → miss 从 host 搬入。**SGLang 无常驻页角色**，近似物 = 可选池直通表 `device_locs` + 保留槽 j=HOT（最新 token 固定槽，不进 LRU）。

### 1.2 共址（vLLM 布局的根因）

`binding.py:385-391` 硬断言常驻视图与热区视图**同 storage、同基址、同 stride**——同一块 GPU 内存的两个别名（官方不变式 `docs/design/hisparse.md:309`）。两种角色向同一个 HMA 分配器租块（lease），块释放后可直接租给另一角色，**无需搬字节**。代价：布局必须满足按块分配 ⇒ 被迫块最外（§4.1）。

### 1.3 组 / 页 / 物理块（vLLM）

- **页** = 一层一块的字节段（`B×row_bytes`），**非分配单位**（`kv_cache_interface.py:233-234`）。
- **组** = 共用一张块表的一批层，调度器眼里一组即一层（`:683-686`）。组内页字节和超过 `hot_group_page_limit` 就开新组（`layout.py:265,302-313`）⇒ 61 层模型是几个组，不是一组 61 层。
- **物理块** = 分配单位。**各组字节区间重叠、块号独占**（`:639-641`）：

```
块 b 的 bytes_per_block 字节：
  若归组0：[组0层a页|组0层b页|pad]
  若归组1：[组1层c页|组1层d页]      ← 同一段字节，不同时刻不同主人
bytes_per_block = max(各组页字节和)   ← 取最大不是求和（kv_cache_planning.py:420-437）
```

### 1.4 分配、绑定、选择和执行的单位

源码中至少有四个不同的单位。区分这些单位后，可以分别调整池对象大小、地址表和 kernel 配置。

| 单位 | SGLang | vLLM |
|---|---|---|
| 分配页大小（token/页） | 分配器和模型使用配置的 page_size；CUDA PD 用例有 64。示例可取 1 | 从 source specs 取得同一 block size；本文示例取 64，resident/hot 沿用 |
| 热区绑定粒度 B_bind | 每个热槽保存一个绝对目的槽，等价 B_bind=1，与上面的分配页大小独立 | 绑定表保存整块号，`table[j // B] * B + j % B` 得物理行 |
| 选择单位 | 线性 DSA 按位置，MiniMax 可按稀疏块选，需再展开 | 本文 DSA 路径按 token |
| CTA block size | 单步 CUDA 核使用配置的线程数 | CUDA resolve 与 gather 有各自的线程块配置 |

SGLang 绑定使用逐槽索引；vLLM 的线性 DSA 视图可在每个物理块之间留下其他层和对齐空间。简单无额外填充的例子中，`block_stride_bytes = L_g * B * row_bytes`，实际应从视图读取。分配块大小不能决定层布局或选择粒度。在块内，vLLM 每个 miss 只从 host 拷所选行；热区所租块数由 HOT 预先决定。源码可对照 [SGLang 分配器](../sglang/python/sglang/srt/mem_cache/allocator/hisparse.py)、[SGLang PD 配置实例](../sglang/test/registered/e2e/models/test_dsa_glm52_hisparse.py)、[vLLM 布局](../vllm/vllm/v1/hisparse/layout.py)和 [vLLM 地址换算](../vllm/csrc/hisparse_kernels.cu)。

**热区块数恒定**：`ceil(HOT/B)` 一次租满（`single_type_kv_cache_manager.py:3119-3123`），**与选中哪些 token、miss 多少无关**。4096 个 token 全 miss 也只用 64 块——槽位与块静态整除绑定，驱逐只改身份表不改块归属。代价仅是 HOT 不对齐 B 时尾部 ≤B−1 槽闲置。

**绑定粒度和源/目的布局分别传递**。下面为无额外 padding 的打包示例。

```
角色一（除法）：绑定表压缩率 B_bind   项数 = ceil(HOT/B_bind)，槽 j → 项 j/B_bind
角色二（乘法）：步长因子 B_layout     block_stride_bytes = L_g × B_layout × row_bytes
                                     attention_block_stride = L_g × B_layout
```

前者问「表怎么压缩」，后者问「内存怎么排列」。合成一个参数会绑死两个自由度：想压缩表但不想改布局就做不到。

---

## 2. 单步解析器的输入、处理和输出

以下按调用时传入的字段、解析顺序和输出消费者对照。

### 2.1 调用方传入的张量和参数

| 参数 | SGLang | vLLM | 适配方式 |
|---|---|---|---|
| 选择结果 | `top_k [bs,K]`，1 block=1 请求 | `global_indices [num_tokens,K]`，1 block=1 行 | 行 grid+领头选举，R=1 退化 |
| 身份表键 | token 位置 p | host 行 g | SourceKey（宽松定义）+ 可空 host 表（§4.2） |
| 绑定表 | `[max_reqs, HOT+page]` 每槽一项，值=物理槽位 | `[max_reqs, ceil(HOT/B)]` 每 B 槽一项，值=块号 | B_bind=1 恒等退化：`table[j/1]*1+j%1 = table[j]` |
| host 源索引 | `host_cache_locs [max_reqs,max_ctx]` i64，**仅 miss 查** | **无**（g=全局 slot，`:9-11`） | 可空 |
| 源页表 | **无** | `source_block_table [num_reqs,max_pages]`，每元素查 | 可空（对应上行的 host 映射） |
| 常驻捷径 | `device_locs` 每 token 一项（可选，生产未启用） | `resident_block_table` 每 B token 一项存块号，0=读host | 可空 + B_resident |
| 保留槽 | j=HOT 固定槽；**身份表末维 HOT+page，LRU 末维 HOT**（`coordinator:706-725`） | 无保留槽（最新 token 在常驻页） | **三字段**：hot_capacity / lru_capacity / newest_slot_index。两容量不可合一（保留槽不进 LRU） |
| LRU | `[L,max_reqs,HOT]` i16 | `[max_states,HOT]` i16 | 共享有效 index 组一份，独立层单持 |
| 请求身份 | `req_pool_indices[bid]`→rid（一级，rid 即持久槽） | `request_ids[bid]`→batch_idx→`request_state_indices[...]`→state_row（两级） | 可空，空时恒等。两级换来批次重排零搬移 |
| 序列长度 | `seq_lens` 必需（保留槽判定+短序列快路径） | 不需要 | 条件必需：有保留槽时不可省 |
| KV 基址 | 解析也传（融合核阶段 5 用） | 解析不传（纯索引） | 只有实际拷贝才使用 KV 基址。plan-only 需另外隔离可能已更新的驻留元数据 |
| miss 计划形状 | 扁平 per-request：`[bs,cap]`+counts | 按行分段：`clamp(total-(row-first)×K,0,K)`；prefill 用 **mask 形式** `[num_rows,K]`+mask（`:841-868`） | 可适配每行计数或 mask；源编号按实际位宽检查 |
| vLLM 独有 | — | attention_indices / attention_block_stride / valid_counts / stats / max_union_rows / hash_size | 全部可空或标量 |

### 2.2 从命中判断到写回计划

| 阶段 | 差异 | 判定 |
|---|---|---|
| 填充守卫 | SGLang `bid≥num_real`；vLLM `state_row<0`（两级间接后） | 统一 state_row<0，SGLang 无映射时退化为 bid 比较 |
| 快路径 | SGLang `seq_len≤HOT`（解析前判，恒等驻留）；vLLM `host_positions==0`（翻译后判，全常驻） | **两个都保留**：判据语义不同不可互替（长序列全常驻 vLLM 走而 SGLang 不走） |
| 建哈希 | 键 p vs g；容量编译期 2K vs 运行时 min(hash_size,4RK)；Knuth 取模 vs `__umulhi` 无除法；值 i16 vs i32 | 键=SourceKey、容量/函数取 vLLM 形式； 值 dtype 需实测（i32 功能全但 smem 翻倍挤驻留） |
| 命中检测 | SGLang LRU 序间接 gather 读身份表、命中即写输出（1 pass）；vLLM 槽位序合并读+位图、LRU 序紧凑（2 pass） | 语义等价，性能取舍需实测（取决于命中率与 HOT） |
| miss 配对驱逐 | SGLang 看 `!=TOKEN_HIT`，vLLM 用 `entry==position` 选首现 | 分别按两侧有效输入约束验重复位置和槽配对 |
| LRU 写回 | 三段 `[陈旧 \| 刚载入 \| 命中]`，写法不同数学等价 | 可按上述顺序回放 |
| 拷贝 | 同核阶段 5 vs 独立 gather 核 | 记录计划、完成各平面的 gather 后才可比较输出，原地身份须隔离 |

**拷贝原语**：SGLang 内联 PTX 成对 64-bit、`kPairsPerLane=2` 显式 ILP（656B 载荷在一次循环中发出多路读取，`hisparse.cuh:142-169`）；vLLM 根据源地址、目的地址和长度选择三档拷贝粒度（`:59-87`）。656B = DSA fp8 缩放行宽（512 fp8 NoPE + 16 scale + 128 bf16 RoPE，`dsa_quant_k_cache.py:8-10`），与贯穿例子的 bf16 1152B 是两种 dtype 配置，算子只当标量收。 ILP 收益需实测，SGLang 思路可反哺。

### 2.3 调用方消费的索引、计划和字节

| 输出 | SGLang | vLLM | 适配方式 |
|---|---|---|---|
| 注意力下标 | 物理槽位 d（B=1 ⇒ d=phys=attn_idx，一个数走到底） | attention_indices（含空洞视图下标） | attention_block_stride=1 退化 |
| 目的地坐标 | 与上同一个数 | hot_indices（phys 块坐标编码） | 可合并输出 |
| 有效计数 / 统计 | 无 | valid_counts / stats[2] | 可空 |
| 身份表更新 | 覆写 p | 覆写 g | SourceKey |
| LRU 更新 | 三段重写 | 同 | 可按上述顺序回放 |
| 计划源/目的/计数 | i64 h / i32 d / per-request | i32 g / i32 phys / per-row | 保留 i64 源或经检查转换为有界分片内 i32 偏移 |
| KV 字节 | 阶段 5 写 | 不写 | SkipIO |

**两个输出服务两个消费者**（注意力核 / gather 核），不是主备索引。

---

## 3. 完整示例：一个 token 走完两侧全链路

用开头的请求分别追踪身份键、物理行和 attention 下标。

```
【A 索引空间】
indexer 输出 p=100
  SGLang: SourceKey=100（恒等）      vLLM: source_bt[3,1]=89 → g=89×64+36=5732
  扫身份表第 7 格匹配 → j=7          （存的值一个是 100 一个是 5732，同一份数据两种身份证）
  查绑定表:
    SGLang: bind[42,7]=517 → phys=517
    vLLM:   hot_bt[3,0]=41 → phys=41×64+7=2631
  产注意力下标:
    SGLang: attn_idx=517（B=1 无重编号，一个数走到底）
    vLLM:   attn_idx=41×256+7=10,503（含空洞视图下标）

【命中 → B/C 空间不参与，attention 直接 gather】

【若 miss（设驱逐槽 evict=3000）】
  身份覆写（A）: identity[42,3000] = SourceKey
  定源（A）:
    SGLang: ★此时才查 host_cache_locs[42,100]=5678 → g=5678
    vLLM:   g 就是 5732，不查表
  定目的（A）:
    SGLang: dst = bind[42,3000]
    vLLM:   hot_bt[3,46]=207 → phys_dst=207×64+56=13,304
  计划 (src=g, dst=phys) —— 二元组，两条寻址路径互不相交
  B host 寻址: host_base + g×行距
    SGLang: 5678×1152；vLLM: 5732×1152=6,603,264
  C device 寻址:
    SGLang: dev_base[l] + dst×1152（无块间跳跃）
    vLLM:   本层基址 + 207×294,912 + 56×1152 = 本层基址 + 61,111,296
```

**自检**：attn_idx×row_bytes = 10,503×1152 = 12,099,456 = 41×294,912+7×1152 ✓（同一位置两种单位）。

**这个 token 的其它 60 层在哪**：

```
SGLang：61 个独立张量的同一行号 517，各层基址互不相关（查 data_ptrs 数组）
vLLM：  同组 4 层在块 41 内相邻页。层 c 地址 = slab + 41×294,912 + 2×73,728 + 7×1152
        = slab + 12,246,912
        自检：层 c 基址 = slab+147,456，代入 gather 公式 147,456+41×294,912+8,064 ✓
        其余 57 层在别的热区组，各有块表块号（各组区间重叠、块号独占）
```

**两个「本层字节偏移」不可直接比**：参照点不同（独立基址 vs slab 含层偏移 147,456）；行号空间不同（517 紧凑无空洞 vs 2631 含块间空洞——`2631×1152=3,030,912` 是错的，只有块间项被放大 L_g=4 倍，块内项 8,064 不变）。

**镜像关系**：SGLang 推迟翻译（miss 才查 host 表），vLLM 提前翻译（阶段 1 查源表顺便判常驻）。

---

## 4. 五类差异深析

每类：**产生原因 → 关键图/代码 → 判定**。

### 4.1 内存布局：B 与共址如何决定步长排列

#### 4.1.1 用张量 stride 对照两侧地址

「SGLang 每层独立张量 vs vLLM 打包 slab」**不是同层次对比**。vLLM 常规路径同样是一块 backing + 每层 `as_strided` 视图（`worker/utils.py:596-642`），且支持 6 种布局、其中 3 种是层最外（`kv_cache_layout.py:23-28`）。**块最外是 HiSparse 的特定要求，不是 vLLM 的通用原则**。

同层次要比的是两侧**本层视图**（固定层下标后剩下的维度）：

| | SGLang `kv_buffer[l]` | vLLM `hot.cache` |
|---|---|---|
| shape / stride（元素） | `(size+page, 1, D)` / `(D, D, 1)` | `(num_blocks, B, D)` / `(bytes_per_block/itemsize, D, 1)` |
| 第 0 维语义 | token 槽位 d | **物理块号 b** |
| 相邻 token 地址差 | row_bytes 恒定 | 块内 row_bytes；相邻块的块首间距为 block_stride_bytes |
| 本层数据物理连续 | 此线性 DSA 视图连续 | 取决于实际块步长；打包示例的相邻块之间含其他层数据 |

用贯穿例子画出两侧本层的字节序列（B=64、L_g=4、row_bytes=1152）：

```
SGLang 本层（B=1，每层独立张量）：
  [t0][t1][t2][t3]...              每段 1152 B，恒距 1152
  地址 = dev_base[l] + d × 1152     ← 一次乘加，无除法

vLLM 本层（B=64，块最外）：
  [块0: t0..t63]───跳过 221,184 B───[块1: t64..t127]───跳过───...
   73,728 B                          ↑ 同组其它 3 层的页
  地址 = 本层基址 + b × 294,912 + (d%64) × 1152
        其中 b = d/64                 ← 一次除法 + 一次取模 + 两次乘加
  自检：294,912 − 64×1152 = 294,912 − 73,728 = 221,184 ✓
```

#### 4.1.2 vLLM 当前如何把共址映射到块最外布局

```
① 两种存储角色共址（§1.2）
   binding.py:385-391 硬断言：常驻视图与热区视图同 storage / 同基址 / 同 stride
   动机：块从常驻角色释放后可直接租给热区角色，零字节搬移
        │
        ▼
② 常驻页必须走通用块管理器分配
   常驻页是「最近写入窗口」，由调度器按序列页分配（与常规 KV 同一套机制）
   通用块管理器的分配单位是「一个块号」，不是「一层的字节段」
        │
        ▼
③ 该实现用统一 bytes_per_block 的块最外 backing，组内逐层放页
   layout.py 在构造 HiSparse 张量配置时校验这一布局
        │
        ▼
④ 热区因共址只能跟随同一布局
   ⇒ 热区本层视图第 0 维是块号，寻址出现 /B、%B 与 block_stride
```

共址保证两个角色看见相同的物理字节；块最外是此处 HMA 实现的布局约束。共用块号本身也可由多个基址各自计算偏移。SGLang 线性 DSA 示例每层持有独立张量并按绝对槽号寻址。

#### 4.1.3 两条约束不能互相解释

容易混为一谈的两件事，实际由不同原因驱动：

| 约束 | 决定什么 | 驱动原因 | 源码 |
|---|---|---|---|
| **块大小统一** | derived 组与源组共用 B（示例为 64） | 当前实现要求源 specs 有唯一块大小，并向 resident/hot 传递 | `layout.py:189-192` |
| **块最外** | 维度的**顺序** | HMA 的块最外 backing 与同层 resident/hot 共址校验 | `layout.py:411-413` |

即使 B 统一，也可以选层最外布局（vLLM 常规路径就是）；即使块最外，B 也可以取别的值。**两条约束正交**。

#### 4.1.4 host 侧：两侧都层最外，差异在映射

共址约束只作用在 GPU（host 只有单一角色，无需两角色互换），所以 host 两侧都是层最外、本层 token 连续：

| | SGLang | vLLM |
|---|---|---|
| 默认布局 | layer_first（`pool_host/mla.py:400-407`） | LBNHC（`layout.py:465`） |
| 本层视图 | `[host_size, 1, D]`，行距 = item | 压平 `[host_rows, D]`（`runtime.py:803`），行距 = row_bytes |
| **p → host 行** | **查表** `req_to_host_pool[rid,p]`（HiCache 分配非恒等） | **恒等**：host 行 = 全局 KV slot（`:9-11`） |
| 可选布局 | page_first（行距 = item×L，晚绑定传参） | 无 |

**这个「查表 vs 恒等」正是 §4.2 索引语义差异的根源。**

#### 4.1.5 布局在哪两个点被感知（互不重叠）

| 阶段 | 函数 | 感知量 | 单位 | 例子值 |
|---|---|---|---|---|
| resolve（产索引） | `store_hot_index`（`:188-200`） | attention_block_stride | token 槽位 | 256 |
| gather（搬字节） | `cache_row_ptr`（`:121-127`） | block_stride_bytes | 字节 | 294,912 |

换算 `attention_block_stride = block_stride_bytes / row_bytes`（`runtime.py:105,109`）；硬约束 `block_stride % row_bytes == 0`（`runtime.py:104`）保证重编号是纯整数算术。

**resolve 完全不碰 block_stride_bytes，gather 完全不碰 attention_block_stride**——这是「决策/寻址分离」在代码里的直接体现。

#### 4.1.6 判定

 **两个 stride 作为运行时标量即可**。令 B=1、L_g=1 ⇒ `attention_block_stride=1`、`block_stride_bytes=row_bytes`，vLLM 两个公式恒等退化为 SGLang 形式：

```
attn_idx = (d/1)×1 + d%1 = d + 0 = d
addr     = base + (d/1)×row_bytes + (d%1)×row_bytes
         = base + d×row_bytes + 0 = base + d×row_bytes
```

**对算法零影响**：核心状态转移全在编号空间，布局只改这两处寻址算术。

**官方文档覆盖**：布局选择只写结果没写因果（共址→块最外这条链只在代码硬校验里）；「一组解析一次+逐层拷贝」写了做法与动机（`hisparse.md:237-241`）但没点破「解析层无关」这个底层原因。

### 4.2 索引语义：翻译时机互为镜像

#### 4.2.1 两个钩子：流水线上只有两处需要翻译

从 indexer 输出 p 到最终字节地址，链上有两次「换编号」：

```
indexer 输出 p（请求内相对位置）
     │
     │ ★钩子一 key_of：p → SourceKey        ← 决定身份表里存什么
     ▼
  SourceKey ──比对身份表 identity[j]──▶ 命中槽 j？
     │                                    │
     │ 命中 → 查绑定表 → phys → attn_idx   │ 结束（不碰 host）
     │                                    │
     │ miss（驱逐一个槽）                  │
     ▼                                    │
     │ ★钩子二 host_row_of：SourceKey → g  ← 决定从 host 哪一行读
     ▼
   host 行 g ──× host 行距──▶ host 字节地址
```

**两个钩子的位置固定，但「哪个钩子干活」两侧正好相反**：

| | 钩子一 key_of（阶段1，**每个选中位置都过**） | 钩子二 host_row_of（阶段3，**只有 miss 才过**） |
|---|---|---|
| SGLang | **恒等**（SourceKey = p，零指令） | **查大表** `req_to_host_pool[rid, p]` |
| vLLM | **查小页表 + 乘加**（p → g） | **恒等**（g 就是 host 行，零指令） |

#### 4.2.2 为什么必须这样安排：两侧的 host 寻址方式不同

根源在 §4.1.4 那张表的最后一行——**热区的身份键到 host 行的映射是不是恒等**：

```
SGLang：host 池以页为单位分配（pool_host/hisparse.py:38 alloc_page）
        分到的物理页号取决于当时池的空闲情况 ⇒ 与请求内位置 p 无关
        ⇒ 必须维护 req_to_host_pool[rid, p] 这张表才能找到 host 行
        表形状 [max_reqs, max_compressed_context_len + page]（coordinator:682-687）
        ★ 这是一张「请求数 × 上下文长度」的大表

vLLM： host 池按全局 KV slot 编号，host 行 i 就是全局 slot i（:9-11 注释）
        ⇒ 不需要额外的逐 token host 行映射表
        但 indexer 给的是请求内相对位置 p，仍需 p → 全局 slot
        ⇒ 查 source_block_table[batch_idx, p/B]（每请求一张小页表）+ 乘加
```

#### 4.2.3 SGLang 不用 g 作索引，省在哪（量化）

假设 SGLang 改用 g（host 行）作身份表键，那么**每个选中位置在阶段 1 都要查一次大表**。对比两种安排：

```
设 K=2048，命中率 90% ⇒ miss 数 = 2048 × 10% ≈ 205

【现状：键=p，miss 才查表】
  阶段1：2048 个位置 × 0 次查表（恒等）        = 0 次大表访问
  阶段3：205 个 miss × 1 次查表                = 205 次大表访问
  合计 205 次

【若改成：键=g，阶段1 就翻译】
  阶段1：2048 个位置 × 1 次查表                = 2048 次大表访问
  阶段3：0 次（g 已在手）                      = 0 次
  合计 2048 次

放大倍数 = 2048 / 205 ≈ 10×
```

在上述每个 miss 只取一次逻辑源行的假设下，访问次数比为 1 / miss 率。命中率越高，提前翻译越亏——而 HiSparse 的设计目标恰恰是高命中率（热区装的就是反复被选中的 token）。

代价还有访存形态：`req_to_host_pool` 是 `[max_reqs, max_ctx]` 的 **i64** 大表（`coordinator:682-687`）。同一请求内 2048 次访问按 p 散乱跳（p 是 indexer 选出的历史位置，不连续），跨整个上下文长度，locality 很差；miss 时才查的 205 次同样散乱，但总量少一个数量级。

**反过来看 vLLM 为什么敢提前翻译**：

| 因素 | vLLM 的情况 |
|---|---|
| 表规模 | `source_block_table` 是 `[num_reqs, max_pages]` **i32**，max_pages = max_ctx/B。相对 SGLang 的 `[max_reqs, max_ctx]` i64：末维小 B=64 倍、元素小 2 倍 ⇒ **总字节小 128×** |
| 单次成本 | 一次页表读 + 一次移位 + 一次掩码 + 一次乘加（`block_div/block_mod` 在 B 为 2 的幂时走移位路径，`:169-177`） |
| **顺带收益** | **同一次遍历里把常驻判定也做了**（`:243-258`）——常驻表同样按 `p/B_resident` 索引，B 传导一致时（§1.4）与源表**共用同一个页号** |
| 若不提前翻译 | 常驻判定仍要单独遍历一次算 p/B ⇒ 反而多一遍 |

vLLM 的 `translate_topk_entry`（`:217-261`）一次调用同时产出 g 与 resident_row。**提前翻译不是额外开销，是把两件事合并成一件事。**

注意该函数的嵌套结构：常驻判定写在 `if (source_block_table != nullptr)` 内部（`:228` 开、`:243` 嵌套）。**这不是遗漏**——解析核的生产调用点断言源表必非空（`index_group.py:253-254`），全常驻 / prefill 规模的批走 `_convert_once` 普通转换、**根本不进解析核**（`:234-252`）。源表为空只是核函数保留的通用性，此时无常驻表可查也符合语义。

#### 4.2.4 两种索引翻译的接口

适配器提供源身份键和 host 行换算。SGLang 通常让真实 miss 查询较大的 host 位置表，vLLM 用较小的 source 块表同时翻译和检查常驻。两侧核对同一个请求内的源数据身份。

```
source_block_table == nullptr  ⇒ key_of 恒等      （SGLang 走这条）
host_loc_table     == nullptr  ⇒ host_row_of 恒等 （vLLM 走这条）
```

这两个钩子可统一表达源行翻译。上述 90% 热命中示例中，提前翻译所有位置会增加约十倍的逻辑查表次数；实际访问还取决于融合核是否再次查询同一行、缓存命中和特定布局。

 **写后失效使用同一种身份键。**：身份表存什么键，写后失效就必须用同种键比对。vLLM 的 `invalidate_written_slots` 拿被重写的 host slot 去比身份表（`:898-935`，逐元素 `row[offset] == slot` 则置 -1），因为它的键就是 g。若归一后换了键语义而失效逻辑没跟着换 → **静默读陈旧数据**（不报错、结果错）。

设计要求适配层强制提供 `invalidation_keys()`，并加测试断言「写后必 miss」。

### 4.3 模型格式：gather 感知，resolve 入口除外

三种格式的寻址形态（SGLang 三种全有，见 SGLang 剖析 §2.1-2.4；vLLM 只有 MLA 一种）：

| 格式 | 一个 token 的字节 | 寻址 | 统一 row_bytes？ |
|---|---|---|---|
| MLA（两侧） | 一段连续（bf16 1152 / fp8 缩放 656） | 1 次线性 | 能 |
| MHA（仅 SGLang MiniMax M3） | K/V 两个基址各一段 | 2 次线性 | 能（各一个） |
| DSv4 C4（仅 SGLang） | 页内 value/scale 两段分离 | 页定位+2 次页内偏移 | **不能**（576 vs 8） |

C4 关键数字（`kvcacheio.cuh:17-40`）：页 64 token，`kPageBytes=37440`（584×64 上取整到 576 倍数），`kScaleOffset=36864`。index=100 → 页1偏移36 → value 地址 58176、scale 地址 74592；误用线性 `100×584=58400` 差 224B 且 scale 找不到。

**核实开关归属**：`IsMLA`/`IsDsv4Layout` 虽是解析核模板参数，但核内只出现在 static_assert（`:409`）与拷贝调用点（`:759`），注释明说 "selects the miss-copy addressing"（`:350-352`）——**本质属 gather**，只因融合才挂在解析模板列表上。

**唯一反例 `TopKIsBlocks`**（MHA 块选）：indexer 输出块号，resolve 入口解码（`:332-343`）且改变工作单元数 `NUM_TOP_K_TOKENS = NUM_TOP_K×SPARSE_BLOCK_SIZE`（`:413`）。注意此时模板 NUM_TOP_K 计**块**，展开后才是 K。解码后驻留/LRU 仍 token 粒度（`:411-412` 注释）。

**准确表述**：KV **存储格式**只在 gather 感知；**选择结果语义**必须在 resolve 入口感知。

实验原型可在 resolve 中展开 token 或块选择，在 gather 中按线性、双平面或 C4 页布局执行复制。当前检出的 vLLM 拒绝 DeepSeek V4 的 HiSparse 配置。接入还需核对模型索引、页布局、写回和 attention 路径，单独验证这些组合。[vLLM 布局检查](../vllm/vllm/v1/hisparse/layout.py)

### 4.4 投机 decode 如何提交或丢弃候选行

同一请求一次处理多个候选位置时，设备热槽数量仍然有限。两种实现对候选槽的提交与回收采用不同的状态机。

| | vLLM 并集式 | SGLang 暂存轮转式 |
|---|---|---|
| 建模 | 同 step R 行压成批内连续行 | R 个独立投机步，[bs,R,K] 三维 |
| 约束 | **HOT ≥ R×K 硬校验**（`runtime.py:133,142-150`），默认 (R+1)K，上限 32768（int16） | HOT 可 < R×K |
| 超容量 | `__trap()` 硬失败（`:564-572`） | 近似准入（只保留最后 1 步工作集） |
| 核函数 | **同一个解析核**（领头选举+并集去重+跨行补写） | **另一对核** gather/commit（`hisparse_spec.cuh`，分派 `coordinator:1421-1430`） |
| 驱逐 | LRU 照常 | CLOCK / 近似准入 / 溢出三路径 |
| 绑定表 | **只读** | rotate_compact 分支**读+写**（`:885-887`） |
| 换入 | 字节拷贝 | **所有权交换零拷贝** |
| 验证 token | 常驻页（拒绝自然覆写） | 额外页（接受后搬移） |
| 释放 | 直接 | **缓冲 ∪ 暂存区去重**（`coordinator:1354-1362`） |
| 持久状态 | 2 张（身份+LRU） | +4 张（cuckoo 双候选/CLOCK 纪元/epoch 标签联合哈希/暂存槽表，`coordinator:219-245`） |
| 绑定表核内只读 | **满足** | **破坏**（仅 rotate_compact；direct_overflow 不写绑定表） |
| 判定 | 参数扩展（R 从 1 变大） | 独立契约 |

**SGLang 为什么这样设计**（四个决策）：验证 token 写额外页（拒绝零回滚）；gather 不驱逐（不知谁被接受，先拷暂存区）；commit 交换不拷贝（gather 已搬过，再搬=两次）；CLOCK 不 LRU（R 行下 LRU 要 R 遍扫描，`:737-740` 注释）。

**cuckoo 而非 smem 哈希的原因**：双核函数间映射必须跨 launch 持久，且驱逐要删除旧条目——cuckoo 删除 O(1) 置 -2（`:27`），开放寻址删除需墓碑会碎片化。踢出上限 64 失败则降级线性扫描（`:209-215,262,899-901`）——哈希是加速结构，身份表是真相。

**释放语义连锁**：轮转是交换，物理槽在热区/暂存区间移动。只释放热区侧 → 暂存侧泄漏；两侧都释放不去重 → 双重 free。且必须取**全层**（各层独立轮转分叉，`coordinator:308-311`），不能只取 anchor 层。

**四个可共用组件**（划界后仍复用）：拷贝原语、块算术、哈希函数、**认领-发布-复用模式**（vLLM smem atomicMin 首现 ≡ SGLang 全局 CAS 认领+threadfence 发布+自旋复用，`:566-602`；差别只在单 launch 用 smem+barrier、双 launch 用全局内存+fence+自旋）。

### 4.5 层维度：解析层无关，拷贝层相关

**解析核两侧都不遍历层**（SGLang 全函数无 layer 变量；vLLM grep layer 零命中）。层由调用方切片传入。依据：单步槽位号层无关（`hisparse.cuh:699` "locs are layer-independent"）。

**在模型允许共享 index 且绑定兼容时，两框架可以一组解析一次**：

| | SGLang anchor/skip | vLLM leader/followers |
|---|---|---|
| 分组依据 | 模型共享 indexer 输出（`coordinator:134-156`） | 同一 index group（`index_group.py:339-379`） |
| 状态归属 | 普通层分别保存状态；共享组实际消费 anchor 的计划 | **组内共享一份**（`runtime.py:631-641`） |
| 其余层 | 专用回放核（固定 4 block 低占用） | 同一 gather_compact 逐层换基址（≤64 block 限流） |

**拷贝侧四种 layer_span**：

| 形态 | 位置 | 一次 launch 覆盖 |
|---|---|---|
| fused 核内层循环 | SGLang C4 全层拷贝（`hisparse.cuh:258-268`） | 全部层 |
| fused 页级 | SGLang HiCache 页级（`transfer.cu:241`） | 全部层 |
| single 逐层 | vLLM gather_compact（`:871-878`） | 一层 |
| batched 描述符 | vLLM 写回 DMA（`worker.py:676-710`） | 全部层（描述符级） |

**基址送达机制由 launch 覆盖几层决定**（不是「有没有基址」）：两侧都持有每层基址。SGLang 基址不可推导（L 次独立分配）且全层 launch 要 L 个基址 ⇒ 显存指针数组 `dst_caches[layer_id]`；vLLM 基址可推导（`offset+l×layer_stride`，`binding.py:288-295`）且逐层 launch ⇒ host 侧烧进视图 storage_offset，启动参数按值传入（`:1456`）。**字节加法两侧都在 device 核内**。

**C4 不是永远逐 token**：下标列表按页分组连续时走页级快路径（`memory_pool_host.py:530-543`）；`_to_page_indices` 只取每组首元素（`:427-428`），调用方须保证整页否则静默丢数据。

**写回合并边界**：按相同 resident_source_index 的连续层段合并，段尾一次批量 DMA（`worker.py:728-734`）；描述符上限平台相关（CUDA 0=无上限，ROCm 分块，`cache_kernels.cu:93-107`）。

**判定**：在同一有效共享组内可按组解析。层和目的视图的绑定分别验证。拷贝 launch 形态需实测——fused 与 single 并行划分不同（warp 绑 token 层串行 vs warp 绑 miss 层间 launch 并行），SM 占用与访存局部性不同，不是「加个 for 循环」。归一契约的目的地必须能表达多层，否则 C4 被迫退化失去省 launch 收益。

---

## 5. 差异汇总与可行性

### 5.1 四种性质

| 性质 | 实例 | 吸收方式 |
|---|---|---|
| **语义级**（状态机不同） | 投机 cuckoo+轮转（§4.4） | 划出边界（独立契约） |
| **格式级**（载荷字节格式） | C4 / MHA 分离 K/V（§4.3） | 编译期策略（解析不感知，TopKIsBlocks 除外） |
| **策略级**（语义等价的性能取舍） | 扫描顺序、哈希值 dtype、layer_span、拷贝 ILP | 实测后定 |
| **参数级**（同一语义不同数值/编号） | stride、SourceKey、绑定粒度、请求下标（§4.1-4.2） | 运行时标量+可空指针 |

单步 DSA 的数据移动可共用；暂存轮转等有不同提交或释放语义的路径需要独立处理。

### 5.2 接入时如何做差分

- **身份。** 把同一位置在两框架的源身份、物理目的行、attention 下标分别记录下来，执行一次写后失效。用缓存键的实际坐标检查下一次访问，避免请求位置与 host 行混用。
- **布局。** 记录实际张量的源、目的行步长和块步长。在跨块、非连续块尾、双平面、C4 value/scale 分段的输入下逐段比字节。框架存在保留槽时，同时检查身份表容量和 LRU 容量。
- **执行。** 用短序列、全驻留、远端源但 HBM 已命中、有效冷行、重复选择和按层不同的绑定分别测试。远端有效行在本层补齐后才能进入 attention。开启投机时另验该框架的候选提交和释放方式。
- **性能。** 单遍间接扫描与双遍合并读取、哈希值位宽以及多层合并 launch 均需在指定硬件、热容量和命中率下实测。更换布局或内存池时重新记录每次实际搬运的字节。[本地解耦原型](hisparse-算子归一与解耦设计.md) · [阶段一算子验收](hisparse-onload-on-datasystem-算子设计.md#op-changes)

## 附录：源码索引（差异论点专用）

| 论点 | 位置 |
|---|---|
| 共址三硬校验 / 官方不变式 | `binding.py:385-391`；`docs/design/hisparse.md:309` |
| 块最外强制 / 6 种布局 / 常规路径每层视图 | `layout.py:411-413`；`kv_cache_layout.py:23-28`；`worker/utils.py:596-642` |
| B 传导三步 / 热区定租 | `layout.py:189-192,212,217,205-207`；`coordinator.py:149-158`；`single_type_kv_cache_manager.py:3119-3123` |
| 块算术函数 / SGLang 无块算术（page_size 形参未用） | `:179-186,169-177`；`hisparse.cuh:403`（全文无引用）；`coordinator:1453` |
| 组/页/块定义 / 区间重叠块号独占 / 取最大 | `kv_cache_interface.py:233-234,683-686,639-641,743-745`；`kv_cache_planning.py:420-437,544-549` |
| 两 stride 感知点 / 整除约束 | `:121-127,188-200`；`runtime.py:104-109` |
| host 行=全局 slot / 压平 / LBNHC | `:9-11`；`runtime.py:803`；`layout.py:465` |
| SGLang host 两布局 / 行距 / 晚绑定 | `pool_host/mla.py:400-414,480-481`；`hisparse_memory_pool.py:295,307-317` |
| 翻译+常驻同遍历 / 写后失效 / 块算术移位 | `:217-261 / 898-935 / 169-177` |
| 解析核入口断言源表非空 / 全常驻不进核 | `index_group.py:253-254 / 234-252` |
| SGLang host 大表形状与分配 / 按页 alloc | `hisparse_coordinator.py:682-687`；`pool_host/hisparse.py:18-57` |
| 两容量（padded vs HOT） | `hisparse_coordinator.py:706-725` |
| 两条互斥捷径 | `hisparse.cuh:526,534,449` |
| C4 常量/取址/拷贝 | `kvcacheio.cuh:17-24,31-40,42-76`；`hisparse.cuh:105-139` |
| fp8 行宽 656 | `dsa_quant_k_cache.py:8-10` |
| IsDsv4Layout 只属拷贝 / TopKIsBlocks 入口解码 | `hisparse.cuh:350-352,409,759 / 332-343,413,411-412` |
| MHA 双基址 / NHD 形状 / page_size=1 | `hisparse.cuh:234-242`；`memory_pool.py:2669-2680`；`coordinator:1494` |
| 投机分派 / 三路径 / 轮转 / 近似准入 | `coordinator:1421-1430`；`spec:714-733,804-806 / 885-887 / 30,751-753` |
| cuckoo 删除/踢出/降级 / 认领发布 | `spec:27,262,209-215,899-901 / 566-602` |
| 投机四表 / S / 释放并集 / 各层分叉 | `coordinator:219-245 / 211-217 / 1354-1362 / 308-311` |
| vLLM HOT 校验/上限/trap / 并集去重 | `runtime.py:133-157`；`:564-572,533-561` |
| 解析无层循环 / locs 层无关 | `hisparse.cuh:376-771,699`；`:323-836` |
| anchor/skip vs leader/follower / 组共享状态 | `coordinator:134-156,1552-1568`；`runtime.py:631-641,1002-1010`；`index_group.py:339-379` |
| 官方按组解析+逐层拷贝 | `docs/design/hisparse.md:237-241,154-156` |
| C4 全层核 / 页级快路径 / 首元素陷阱 | `hisparse.cuh:258-268,247-252`；`memory_pool_host.py:530-543,427-428` |
| vLLM 基址推导/启动参数 / DMA 逐层取 | `binding.py:288-295`；`runtime.py:95-100`；`:1456`；`worker.py:700-707` |
| 写回合并 / 描述符上限 | `worker.py:728-734`；`cache_kernels.cu:93-107` |
| 拷贝原语 ILP 对比 | `hisparse.cuh:142-169`；`:59-87` |
| 前缀缓存唯一发布者 | `single_type_kv_cache_manager.py:2970-2978,2810-2815` |
