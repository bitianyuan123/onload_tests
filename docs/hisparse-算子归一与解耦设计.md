# HiSparse 算子归一与解耦设计

> **性质**：**纯设计文档**。目的与可行性 → 架构层解耦 → 详细设计（结构/API/分支策略）→ 落地路径。
> **不含差异论证**：逐参数 IPO 对比与可归一判定见《hisparse-算子差异分析.md》
> **前置阅读**：《hisparse-基础知识.md》（通用概念、三个坐标空间、贯穿例子）；两份实现剖析（框架各自的布局/管理/传输/IPO）
> **术语前提**：「常驻页」「热区」「保留槽」「slab」「组 / 页 / 物理块」「SourceKey」、两个 stride、四条不变式 I1-I4 的精确化定义见《hisparse-算子差异分析.md》§1（组页块见 §1.3），本文直接使用
> **本文新引入的类型**：`GroupHandle` / `LayerView` / `BatchDesc`（§9）、`AddressingPolicy`（§10）、`MissPlan`（§11）、`KvSource` / `KvDestination` / `KvTransport`（§12）、`SpecWorkspace`（§13）
> **设计依据**：差异分析 22 项判定（18 项可直接归一 + 4 项条件保留）+ 两侧真实源码核实
> **路径**：vLLM 相对 `f:\code\LLM\vllm`；SGLang 相对 `f:\code\LLM\sglang`
> **贯穿例子**：沿用《hisparse-基础知识.md》§0（rid/state=42、p=100、j=7、vLLM B=64/L_g=4/块41、SGLang 槽位517），§18 调用示例用同一组数字

---

## 0. 设计目标与可行性

### 0.1 目的

**让「稀疏 KV 按需换入」成为可被任意框架/模型复用的能力单元。**

当前能力锁在两个框架的私有实现里，各有一半：

| 能力 | vLLM | SGLang |
|---|---|---|
| DSA 稀疏 KV 卸载 | ✅ | ✅ |
| QSA（indexer_budget） | ✅ | ❌ |
| DeepSeek V4 C4 布局 | ❌（`layout.py:65-69` 拒绝） | ✅ |
| MHA 块选（非 MLA） | ❌ | ✅ |
| 小 HOT 跑多步投机 | ❌ | ✅ |

第三个框架接入要从零重写。**归一后：填适配协议即可，不写 CUDA。**

### 0.2 为什么可行（差异分析的四个支撑事实）

1. **决策路径同构**：建哈希→命中→LRU 紧凑→驱逐→身份覆写→计划，在所有参数化差异下不变（差异分析 §0）。
2. **参数化差异可恒等退化**：B=1、attention_block_stride=1、可空指针，vLLM 公式退化为 SGLang 形式（差异分析 §2-4）。
3. **解析/拷贝可分离**：SGLang 模板空间已有 `SkipIO + RecordMissPlan`，作者注释明说可拆核（`hisparse.cuh:750`）。
4. **解析层无关**：两侧解析核都无层循环，按组归一持久状态有代码依据（差异分析 §4.5）。

**唯一语义级差异**（SGLang 暂存轮转投机，破坏 I1）划为独立契约 B，不强行归一（§13）。

### 0.3 解耦的三个正交轴（概览）

| 轴 | 变化的是什么 | 吸收机制 | 详见 |
|---|---|---|---|
| **框架轴** | 寻址、下标、管理表布局 | 运行时数据（可空指针 + 标量） | §3、§10 AddressingPolicy |
| **模型轴** | 字节格式、选择语义 | 编译期策略（影响最内层循环） | §3、§12 CopyPolicy / §3 SelectionPolicy（实例数 §14） |
| **算法轴** | 投机状态机 | 划出边界（独立契约） | §3、§13 契约 B |

三轴不相乘：框架差异不进模板、模型差异不进运行时 if-else、算法差异不混入主契约。这是「不需要大量 if-else」（§16）的结构保证。各轴的组件级展开见 §3。

---

# Part I：结构设计

## 1. 最小契约

```
sparse_resolve : 选择结果 + 驻留状态 → 物理索引 + miss 计划   （纯索引）
sparse_gather  : miss 计划 + 两端地址 → KV 字节               （纯字节）
```

**这个切分是设计的基础**：决策与搬运分离，才能独立替换传输技术。

## 2. 四条不变式

| 不变式 | 内容 | 为什么必须 |
|---|---|---|
| **I1 绑定恒定** | 绑定表核函数内只读，驱逐只改身份表 | 不移动物理块，框架块管理器引用计数不被破坏 |
| **I2 键空间一致** | 身份表存什么键，失效就用同种键 | 否则静默失配，热区读陈旧数据 |
| **I3 计划同点决策** | miss 计划在驱逐决策点记录 | 计划与身份表一致 |
| **I4 形状恒定** | 输出形状与 batch 内容无关 | CUDA graph 可捕获 |

**这四条是可移植的充要条件**：满足它们，任何框架都能在不改调度语义的前提下接入。

## 3. 三轴解耦

```
轴一：框架差异 → 运行时数据
  请求池 / 块表 / 下标空间 / 布局 / 流编排
  手段：可空指针 + 标量（七个组件）

轴二：模型差异 → 编译期策略
  SelectionPolicy: Tokens | Blocks           （resolve 入口解码）
  CopyPolicy:      Linear | SplitKV | Dsv4C4 （gather 字节格式）
    Linear  = 一段连续（MLA）
    SplitKV = 两个基址各搬一次（MHA 的 K 与 V）
    Dsv4C4  = 页内两段分离寻址（value 段 + scale 段）

轴三：算法差异 → 划边界
  单步 LRU + 并集投机 → 契约 A
  暂存轮转投机        → 契约 B（独立）
```

**模板实例数只随模型策略与块大小特化增长，与框架数无关。** 这对 vLLM AOT 构建是硬要求（`csrc/AGENTS.md`：一个 `.cu` 每架构编译一次）。具体实例数拆解见 §14。

## 4. 统一主循环

骨架见《hisparse-基础知识.md》§8.1（含完整伪代码），本设计**原样采用**。只加一条约束：

**分叉只在阶段 1 的 `key_of` 与阶段 3 的 `host_row_of`，主循环完全共享。** 这两个钩子由 `AddressingPolicy` 的可空指针决定（§10），不进模板。

---

# Part II：分层架构

## 5. 四层结构

```
┌─ L4 框架适配层 ────────────────────────────────────────┐
│  请求池 / 批组织 / 调度语义 / CUDA graph / 生命周期        │
│  每框架一份，薄                                          │
└───────────────────────────────────────────────────────┘
┌─ L3 稀疏驻留层 ─────────────────────────────────────────┐
│  sparse_resolve + sparse_gather                        │
│  决定「哪些 token 该在 GPU」，产出 miss 计划               │
│  不关心字节从哪来、怎么搬                                 │
└───────────────────────────────────────────────────────┘
┌─ L2 KV 传输层 ──────────────────────────────────────────┐
│  把 miss 计划变成实际字节搬运                             │
│  传输原语 / 介质适配 / 流与同步                           │
└───────────────────────────────────────────────────────┘
┌─ L1 KVStore 层 ─────────────────────────────────────────┐
│  KV 持久化与寻址，通用 KV 接口                            │
│  host pool / Mooncake / NIXL / 3FS / LMCache / ...      │
└───────────────────────────────────────────────────────┘
```

## 6. 各层成熟度

| 层 | 现状 | 本设计提供 |
|---|---|---|
| L4 框架适配 | 两侧各有私有实现 | 统一 Protocol（§9） |
| L3 稀疏驻留 | 两侧核函数已存在 | 统一契约 + 7 实例（§14） |
| **L2 KV 传输** | **无统一抽象** | **新增 `KvTransport` 契约（§12）** |
| L1 KVStore | SGLang 已有十余后端 | 沿用，不重新设计 |

### 6.1 L1 已有成熟范本

SGLang `srt/mem_cache/hicache_storage.py:397` 的 `HiCacheStorage` 是通用 KV 抽象基类：

```python
class HiCacheStorage(ABC):
    def batch_get_v2(self, transfers: List[PoolTransfer], extra_info) -> dict[str, List[bool]]
    def batch_set_v2(self, transfers: List[PoolTransfer], extra_info) -> dict[str, List[bool]]
```

`storage/` 下有 mooncake / nixl / hf3fs / eic / lmcache / aibrix / flexkv / shm / mmap / file 等十余后端 + `backend_factory.py`。**L1 不需要重新设计。**

### 6.2 L2 是当前真正缺失的一层

vLLM 传输代码散在四处：`hisparse_kernels.cu`（token gather）、`cache_kernels.cu:110-260`（页级批量 DMA）、`vllm/v1/hisparse/coordinator.py`（生命周期）、`vllm/v1/hisparse/worker.py`（DMA 描述符/IPC）。

**没有统一抽象，换 RDMA/GDS 无路径。** 因此 L2 必须先有接口——若 `sparse_gather` 直接收 `Tensor`，等于把它钉死在 pinned host 上。

## 7. 层间契约

```
L3 → L2：miss 计划（源键 + 目的物理行 + 计数/mask）
         L3 说「搬这些」，L2 决定「怎么搬」
L2 → L1：源键 → 实际地址
         L2 说「我要键 g」，L1 答「在 host 第 g 行」或「在某 object」
```

**L3 不知道数据在哪；L2 不知道为什么要搬；L1 不知道谁在用。**

## 8. 排除在契约之外

KV 管理（块空间分配、写回事务、前缀缓存、跨进程共享、释放语义）属**框架职责**，不归一。

算子只负责「给定驻留状态，解析索引 + 产出计划」，**不决定谁该驻留**。统一这部分会把两个框架的调度语义耦死。

---

# Part III：API 设计

> 以下代码块为**契约伪代码**：`Tensor` / `Stream` / `Event` 指框架的对应对象，`Protocol` / `Literal` / `Sequence` 取自 `typing`，`dataclass` 取自 `dataclasses`，省略 import。

## 9. L4 框架适配 Protocol

**先定义 `GroupHandle`**——它是本文唯一的「组」句柄，由适配层构造：

```python
@dataclass
class GroupHandle:
    resolve_layers: Sequence[int]   # 共享同一份解析结果的层（vLLM leader+followers；
                                    # SGLang anchor+skip）。持久状态按这个集合归一。
    move_layers: Sequence[int]      # 本次 gather 要搬的层。可以比 resolve_layers 大
                                    # （C4 fused 一次搬全部层），也可以只取其中一层。
```

**两个层集合分开的原因**：解析共享的边界由「indexer 输出是否相同」决定，搬运合并的边界由「层基址能否一次表达」决定，两者不是同一件事（依据《hisparse-算子差异分析.md》§4.5）。

**`LayerView`** 是适配层提供的每层视图对象，契约只读三个字段：

```python
@dataclass
class LayerView:
    hot_cache: Tensor          # 该层热区张量视图 [num_blocks, B, row_width]
    stride0_bytes: int         # 该视图第 0 维的字节步长 = block_stride_bytes
    ready_event: Event | None  # 供计算流等待的事件槽，gather 完成后写入
```

它是框架私有对象的薄包装，不要求框架改变自己的存储结构。

**`BatchDesc`** 描述本 step 的批组织，供库内算 launch 配置与守卫：

```python
@dataclass
class BatchDesc:
    num_rows: int                  # query token 总行数 = grid 大小
    num_real_rows: Tensor          # 设备端 int32 标量：真实行数（graph 补齐时更小）
    max_rows_per_request: int      # 单请求最多占几行 = R 的上界
    top_k: int                     # K，单位 token（块选路径需先展开）
```

**`num_real_rows` 为什么是设备张量而不是 int**：CUDA graph 捕获后主机端数值被固化，而真实批大小每步都变。两侧都把它放设备内存让核函数运行时读（vLLM `num_valid_rows`、SGLang `num_real_reqs`），主机侧每步只更新这个标量。传 int 会让 graph 失效。

```python
class SparseResidencyAdapter(Protocol):
    # ---- 组与状态（按索引组，不是按层）----
    def group_of(self, layer_handle) -> GroupHandle: ...
    def persistent_state(self, group_handle) -> tuple[Tensor, Tensor]:
        """(identity[max_states, hot_capacity] int32,
           lru[max_states, lru_capacity] int16)
        ★ 按 resolve_layers 归一：组内 leader 分配一份，follower 引用同一份
        ★ hot_capacity 含保留槽（SGLang = HOT + page_size）
        ★ lru_capacity 不含保留槽（两侧都是 HOT）——保留槽不参与 LRU
          依据：SGLang lru_slots 第 2 维 = device_buffer_size
                （hisparse_coordinator.py:718-725）"""

    # ---- 寻址与批描述 ----
    def addressing_policy(self, group_handle, attn_metadata) -> AddressingPolicy: ...
    def batch_description(self, attn_metadata) -> BatchDesc: ...
    def layer_view(self, layer_id) -> LayerView:
        """该层的 hot_cache / stride0_bytes / ready_event（定义见上）"""

    # ---- I2 强制项 ----
    def invalidation_keys(self, written_slots, block_ids) -> Tensor:
        """必须与 identity 的键空间一致"""

    # ---- 投机与释放 ----
    def speculative_mode(self) -> Literal["union_rows","staged_rotation","none"]: ...
    def release_owned_slots(self, req) -> Tensor:
        """union_rows/none：直接返回绑定表
           staged_rotation：必须缓冲 ∪ 暂存区 + unique"""

    # ---- 流与同步 ----
    def compute_stream(self) -> Stream: ...
    def copy_stream(self) -> Stream: ...
    def record_layer_ready(self, layer_handle) -> Event: ...
```

**为什么按组而非按层**（完整论证见《hisparse-算子差异分析.md》§4.5）：

- **解析本身层无关**：两侧解析核函数都不含层循环，单步路径下槽位号全层通用（SGLang 核内注释 `hisparse.cuh:699`："locs are layer-independent"）。同一组内所有层的「选哪些 token、驱逐哪个槽」答案相同。
- **vLLM 已按组建模**：`device_global_indices`/`lru_slots` 只在组 leader 分配（`runtime.py:631-641`），follower 仅 append 引用；跨层 KV-sharing 通过 `bind_hot_cache(owner=...)` 别名 owner 张量（`:759-764`）。
- **SGLang 虽按层存但内容同步**：`[layer_num, max_reqs, HOT+page]` 每层一份，anchor 解析后 skip 层直接复用槽位表（`hisparse_coordinator.py:1552-1568`）。按组归一是把这份冗余去掉，不改变语义。

按层分配会导致显存翻倍且组内解析结果不一致。

**唯一例外**：SGLang 投机路径的所有权轮转让各层槽位分叉（`hisparse_coordinator.py:308-311`），这正是它划入契约 B 的原因之一。

## 10. AddressingPolicy

```python
@dataclass
class AddressingPolicy:
    # ① key_of：选择值 → SourceKey。None = 恒等
    source_block_table: Tensor | None = None
    source_block_size: int = 1
    # ② 常驻捷径。None = 无
    resident_block_table: Tensor | None = None
    resident_block_size: int = 1
    # ③ host_row_of：SourceKey → host 行。None = 恒等
    host_loc_table: Tensor | None = None
    # ④ 绑定表（必需）
    bind_table: Tensor = None
    bind_block_size: int = 1
    # ⑤ 布局（两个 stride，单位不同）
    attention_block_stride: int = 1        # token 槽位单位，resolve 用
    block_stride_bytes: int = 0            # 字节单位，gather 用
    row_bytes: int = 0
    # ⑥ 请求 → 持久状态。None = 恒等
    request_state_indices: Tensor | None = None
    # ⑦ 热区容量与保留槽
    hot_capacity: int = 0                  # 身份表末维实际长度（含保留槽）
    lru_capacity: int = 0                  # LRU 表末维长度（不含保留槽）
    newest_slot_index: int = -1            # -1 = 无保留槽
```

**`hot_capacity` 与 `lru_capacity` 为什么必须分开**：保留槽不参与 LRU 替换，两侧 LRU 表都只有 HOT 项，而身份表/绑定表有 HOT+page 项（SGLang `hisparse_coordinator.py:706-725`：前两者用 `padded_buffer_size`，`lru_slots` 用 `device_buffer_size`）。合成一个容量会让 LRU 扫描越界读到保留槽。

**两框架取值对照**：

| 字段 | vLLM | SGLang |
|---|---|---|
| `source_block_table` | 非空 | **None** |
| `host_loc_table` | **None** | 非空 |
| `resident_block_table` | 非空 | None（用保留槽） |
| `bind_block_size` | 64 | **1** |
| `attention_block_stride` | attn_stride | **1** |
| `request_state_indices` | 非空 | **None** |
| `hot_capacity` | HOT | **HOT + page_size** |
| `lru_capacity` | HOT | HOT（与 vLLM 同） |
| `newest_slot_index` | **-1** | **HOT** |

前六项里三组互为镜像（源页表 ↔ host 行表、常驻表 ↔ 保留槽、请求间接 ↔ 恒等）；最后三项是容量与保留槽机制，其中 `hot_capacity` 与 `newest_slot_index` 是 SGLang 独有的保留槽表达。

**约束**：`block_stride_bytes % row_bytes == 0`（继承 `runtime.py:104`），否则扁平行号静默错位。

**两个 stride 的感知点分离**（分析见《hisparse-算子差异分析.md》§4.1）：`attention_block_stride` 只被 resolve 的索引重编号读（`hisparse_kernels.cu:188-200`），`block_stride_bytes` 只被 gather 的字节寻址读（`:121-127`）。两者不可互相替代，也不需要在同一阶段同时出现。

## 11. MissPlan

```python
@dataclass
class MissPlan:
    layout: Literal["compact", "masked"]
    src: Tensor                      # 源行号
    dst: Tensor                      # 目的物理行号
    counts: Tensor | None = None     # compact：每行段长
    mask: Tensor | None = None       # masked：逐元素 0/1
```

**两种布局的形状与用途**：

| layout | src / dst 形状 | 第三张表 | 用在哪 |
|---|---|---|---|
| `compact` | `[num_rows, max_miss]`，前 `counts[row]` 项有效 | `counts[num_rows]` | decode 主路径（`hisparse_gather_compact_kernel`，`:871`） |
| `masked` | `[num_rows, K]`，与选择结果同形 | `mask[num_rows, K]` | prefill staging（`hisparse_gather_plan_kernel`，`:841-868`） |

**为什么 prefill 需要 masked**：staging 阶段没有驱逐决策，miss 与否由上游给的 mask 决定，位置与 top-k 一一对应，不需要紧凑重排。核内直接 `if (miss_mask[base+col] == 0) continue;`（`:860-862`）。

**只保留紧凑形式会漏掉 prefill 路径**——这是 §11 必须留两种布局的原因。

## 12. L2 传输契约

```python
@dataclass
class KvSource:
    medium: Literal["pinned_host", "rdma", "gds", "nvlink"]
    handles: Sequence[object]       # 每层一个：Tensor | NixlHandle | ...
    row_bytes: int                  # 一个 token 的载荷字节数
    row_stride_bytes: int = 0       # 相邻两个 token 起点的字节距离
                                    # 0 = 等于 row_bytes（层最外连续）
                                    # page_first 交错时 = 行宽 × 层数
    # ★ 仅 CopyPolicy.Linear / SplitKV 读这两个字段。
    #   Dsv4C4 的两段行距不同（576 / 8），无统一行距，
    #   寻址完全由该策略内部的页公式负责，不读此二字段。

@dataclass
class KvDestination:
    handles: Sequence[Tensor]       # 每层一个视图 [num_blocks, B, row_width]
    block_stride_bytes: int         # 相邻两个物理块起点的字节距离
    block_size: int                 # 一块含多少 token
    # ★ 同上：Dsv4C4 不读此二字段，页字节数由策略内部常量决定。

class KvTransport(Protocol):
    def gather(self, plan: MissPlan, src: KvSource, dst: KvDestination,
               *, copy_policy: CopyPolicy = CopyPolicy.Linear,
               layer_span: Literal["single", "fused", "batched"] = "single",
               grid_blocks: int = 64, stream: Stream) -> Event: ...
```

**为什么目的地是层序列而不是单个张量**（依据《hisparse-算子差异分析.md》§4.5）：

两侧的拷贝层遍历形态不同，契约必须都能表达，否则某一侧被迫退化：

| `layer_span` | 含义 | 对应现有实现 |
|---|---|---|
| `single` | 一次调用搬一层，`handles` 长度为 1 | vLLM `gather_compact`（`hisparse_kernels.cu:871-878`） |
| `fused` | **一次 launch 内循环所有层**，warp 绑定 token | SGLang `transfer_cache_dsv4_mla_kernel`（`hisparse.cuh:258-268`） |
| `batched` | 逐层填描述符，一次批量提交（CUDA 无上限；ROCm 分块） | vLLM 写回 DMA（`worker.py:676-710`、`cache_kernels.cu:93-107`） |

**若只保留 `single`**：SGLang 的 C4 路径在**不满整页**时只能 token 粒度拷贝（一个 token 的两段字节在页内分离），会从 1 次 launch 变成 L 次，失去省 launch 的收益。整页对齐时 SGLang 走页级快路径（`memory_pool_host.py:530-543`），该判断属 `CopyPolicy.Dsv4C4` 实现内部，不暴露给适配层。

**注意 `layer_span` 的层集合与 resolve 的组不必相同**：resolve 按「共享 indexer 输出的组」划分（可能只含几层），而 `fused`/`batched` 的搬运可以覆盖更多层——SGLang 的 `transfer_cache_dsv4_mla` 就是一次搬全部层（`memory_pool_host.py:518-523`）。因此 `KvDestination.handles` 的长度由**搬运需求**决定，不是由 `group_handle` 决定。

**为什么源侧也要 `row_stride_bytes`**：SGLang HiCache 的 `page_first` 布局把层交错在 token 内，行距 = `token_stride_size × layer_num`（`pool_host/mla.py:481`），不等于 `row_bytes`。原契约假设「pinned_host 一律层最外」是错的——它只是**默认**取值，不是唯一取值。SGLang 用运行时 `host_binding=[基址, 行距]` 表达这点（`hisparse_memory_pool.py:307-317`）。

**三种形态不是「加个 for 循环」的等价变换**：`fused` 是 warp 绑 token、层串行；`single` 是 warp 绑 miss 条目、层由外层 launch 并行。SM 占用与访存局部性不同，**属策略级差异，需实测选优**，不能先验规定。

**这是 L2 存在的意义**：介质可替换，pinned host 只是 `medium` 的一个取值。

**已有可纳入的传输原语**：

| 原语 | vLLM | SGLang |
|---|---|---|
| token 级 gather | `copy_row_warp`（uint4 循环） | `transfer_item_warp`（成对 64-bit ILP） |
| 页级 DMA | `swap_blocks_batch` | `transfer_kv_per_layer_*` |
| 批量 DMA | `cuMemcpyBatchAsync`（`cache_kernels.cu:136-192`，描述符可混合多层；上限见 `:93-107`） | 类似 |
| **核内多层循环** | **无**（四个核函数均无 `num_layers`） | `transfer_cache_dsv4_mla_kernel` / `transfer.cu:241` |

## 13. L3 算子调用 API

```python
# ---- 契约 A：单步 + 并集投机 ----
def sparse_resolve(selection, addr, identity, lru, *, R=1,
                   request_ids=None, num_valid_rows=None,
                   seq_lens=None,          # newest_slot_index >= 0 时必需
                   attn_indices, phys_indices=None, valid_counts=None,
                   plan: MissPlan | None = None, stats=None,
                   stream=None) -> None:
    """纯索引解析。不搬 KV 字节。CUDA graph 可捕获。"""

def sparse_gather(src: KvSource, dst: KvDestination, plan: MissPlan, *,
                  copy_policy=CopyPolicy.Linear,
                  layer_span: Literal["single", "fused", "batched"] = "single",
                  grid_blocks=64, stream=None) -> Event:
    """纯字节搬运。委托给 KvTransport 实现，参数与 §12 契约一一对应。
       layer_span 决定 handles 的消费方式：single 取 1 个，
       fused/batched 取全部（长度 = 本次要搬的层数，由 GroupHandle.move_layers 给出，
       不必等于 resolve 组的层数）。"""

# ---- 契约 B：暂存轮转投机（独立）----
def spec_gather(...) -> SpecWorkspace:
    """显式声明：本契约不保证 I1。"""
def spec_commit(workspace, ...) -> None:
    """绑定表在此被写入。释放必须走 adapter.release_owned_slots()。"""

# ---- 辅助 ----
def invalidate_written_slots(identity, keys, addr, *, stream=None) -> None:
    """keys 必须由 adapter.invalidation_keys() 提供（I2）。"""

def reset_hot_state(identity, lru, *, stats=None,
                    compute_stream: Stream, copy_stream: Stream) -> None:
    """★ 整组重置，不是 per-request
       ★ 内部双向流同步：
         compute.wait_stream(copy) → 重置 → copy.wait_stream(compute)
       依据 runtime.py:843-851。"""
```

**`reset_hot_state` 的三点设计要求**（对照 `runtime.py:843-851`）：
1. 整组 `fill_(-1)`，无 per-request 版本
2. 前后各一次流同步，否则与进行中的 gather 竞争
3. 同时清 `swap_stats`

**`SpecWorkspace`** 是契约 B 里 gather 与 commit 之间传递的状态句柄。它不是新设计，而是把 SGLang 现有的两个 POD 结构包起来（`hisparse_spec.cuh:35-52`）：

```python
@dataclass
class SpecWorkspace:
    # 对应 SpecCacheState（跨 launch 持久的热区映射与 CLOCK 状态）
    hash_primary: Tensor       # cuckoo 主候选位表
    hash_secondary: Tensor     # cuckoo 次候选位表
    ring_state: Tensor         # 打包的环形游标
    ref_epochs: Tensor         # 每槽的 CLOCK 引用纪元
    # 对应 SpecMissWorkspace（本 step 的暂存区）
    locs: Tensor               # 暂存区槽位 → 物理槽
    metadata: Tensor           # epoch 标签化联合哈希
    counters: Tensor           # 认领计数 / 命中计数 / epoch
```

**为什么必须显式暴露而不能藏在库里**：这些表跨 launch 持久、且请求释放时要参与并集去重（I1 被破坏的后果），生命周期只能由适配层管理。库不持有它们。

## 14. 核函数签名与实例数

```cpp
template <SelectionPolicy kSel, int kFixedBlockSize>   // 2×2 = 4 实例
__global__ void sparse_resolve_kernel(
    const int32_t* selection, int64_t sel_stride,
    AddressingPolicyRaw addr,        // POD：§10 七组字段的裸指针 + 标量形式
    int32_t* identity, int16_t* lru,
    int32_t hot_capacity, int32_t lru_capacity,
    int32_t newest_slot_index, int32_t R,
    int32_t* attn_indices, int32_t* phys_indices, int32_t* valid_counts,
    int32_t* plan_src, int32_t* plan_dst, int32_t* plan_counts,
    uint64_t* stats,
    const int32_t* request_ids, const int32_t* request_state_indices,
    const int32_t* num_valid_rows, const int32_t* seq_lens,
    int32_t max_union, int32_t hash_size);

template <CopyPolicy kCopy>                            // 3 实例
__global__ void sparse_gather_kernel(...);
```

**总计 7 实例 = resolve 4 + gather 3**。对比 SGLang 当前融合核的 **13 个模板参数**（`hisparse.cuh:362-375`：BLOCK_SIZE / NUM_TOP_K / HOT_BUFFER_SIZE / IsMLA / IsDsv4Layout / SPARSE_BLOCK_SIZE / TopKIsBlocks / RecordMissPlan / SkipIO / PassThroughDeviceLocs / LateBoundHostBase / SeqLensT / ReqPoolIndicesT），是数量级改善。

**13 个参数如何收敛到 3 个轴**：

| 原参数 | 归一后去哪 |
|---|---|
| `IsMLA` / `IsDsv4Layout` | 合成 `CopyPolicy`（gather 轴） |
| `TopKIsBlocks` | `SelectionPolicy`（resolve 轴） |
| `SPARSE_BLOCK_SIZE` | `SelectionPolicy=Blocks` 时的运行时块大小 |
| `HOT_BUFFER_SIZE` / `NUM_TOP_K` | 运行时标量 `hot_capacity` / `lru_capacity` / K。**注意块选路径下 `NUM_TOP_K` 计块，需先乘 `SPARSE_BLOCK_SIZE` 换算成 K**（`hisparse.cuh:413`） |
| `SkipIO` / `RecordMissPlan` | 由「传不传 plan 出参」决定，可空指针 |
| `PassThroughDeviceLocs` / `LateBoundHostBase` | 可空指针（常驻表 / host 绑定二元组） |
| `SeqLensT` / `ReqPoolIndicesT` | 统一 int32 |
| `BLOCK_SIZE` | 库内 launch 配置，不进用户可见模板轴 |

**只有 `TopKIsBlocks` 与块大小特化真正需要编译期分叉**，其余都是「某段代码是否执行」。

**三个轴的归属与实例数**：

| 轴 | 取值 | 属哪个核 | 实例贡献 |
|---|---|---|---|
| `SelectionPolicy` | Tokens / Blocks | resolve | ×2 |
| `kFixedBlockSize` | 0（通用除法）/ 64（移位特化） | resolve | ×2 |
| `CopyPolicy` | Linear / SplitKV / Dsv4C4 | gather | 3 |

**模型策略两轴不相乘**：`SelectionPolicy` 属 resolve、`CopyPolicy` 属 gather，分属不同核函数，故是 **2+3=5** 而非 2×3=6。再叠上 resolve 内部的 `kFixedBlockSize` 特化（2 种），resolve 变 4 实例，总数 **4+3=7**。

**`kFixedBlockSize` 为什么值得特化**：块算术在「全常驻快路径」上占主导，vLLM 已挑出最常见的 64 做特化（`csrc/hisparse_kernels.cu:1291-1301` 注释："Block arithmetic dominates the all-resident path; specialize the ubiquitous 64-row block"）。0 表示走运行时通用除法。

**特化的启用条件**（`:1294-1298`）：热区块大小必须 == 64；源块与常驻块**只在对应表存在时**才要求 == 64，表为空则跳过该项检查。

```cpp
const bool fixed_block_size = hot_block_size == kFixedBlockSize &&
                              (!source_block_table.has_value() ||
                               source_block_size == kFixedBlockSize) &&
                              (!resident_block_table.has_value() ||
                               resident_block_size == kFixedBlockSize);
```

即「**所有实际启用的块大小都等于 64**」，不是「三个数必须相等」。归一后这个判断由库内部做，适配层只传实际数值与表的存在性。

## 15. 库内部职责（不暴露给适配层）

```python
def _resolve_launch_config(hot_capacity, max_union, device_index):
    """依据 hisparse_kernels.cu:1258-1285,1302-1317：
       1. 算 fixed_smem_bytes 与 min_smem_bytes
       2. cudaDeviceGetAttribute 查 smem 上限
       3. min > max 时报出所需最小值（不静默降级）
       4. hash_size = (max - fixed) / (2*sizeof(int32))
       5. smem > 48KB 时 cudaFuncSetAttribute，带 per-device 缓存
    """
```

**多 GPU 不同架构时缓存必须按 device_index 分键**——现有代码 `static std::vector<size_t> configured_smem_bytes[2]` 正是此意。

---

# Part IV：分支策略

## 16. 不需要大量 if-else

### 16.1 vLLM 已在用正确策略

`csrc/hisparse_kernels.cu` 中 21 处 `!= nullptr` / `== nullptr` 判断（`:193,228,243,280,379,383,389,392,398,404,407,413,418,459,507,518,741,747,782,813,1141`），条件**全部是 kernel 参数是否为空**，整个 launch 恒定：

- warp 内 32 lane 走同一侧 → **零 divergence**
- 编译器可 loop unswitching 提到循环外
- 一次谓词判断保护的是数百 cycle 的内存访问 → 结构上开销可忽略（**未实测具体占比**）

且已把真正值得特化的挑出来（`:1291-1301`）：
> Block arithmetic dominates the all-resident path; specialize the ubiquitous 64-row block.

### 16.2 三层分流判据

**该差异是否改变最内层循环的指令序列？**

| 差异 | 放哪 | 理由 |
|---|---|---|
| `B=64` | 编译期模板 | 除法/取模变移位 |
| `CopyPolicy` | 编译期模板 | 拷贝循环结构完全不同 |
| `SelectionPolicy` | 编译期模板 | 入口解码 + 循环规模变化 |
| 七组件是否存在 | 运行时 nullptr | uniform，无 divergence |
| `R`、`hot_capacity`、`lru_capacity`、`num_tokens` | 运行时标量 | 每步都变 |
| `attention_block_stride` | 运行时标量 | 一次乘加，不是除法 |

**「七组件」指 §10 `AddressingPolicy` 的七组字段**：① 源页表 ② 常驻表 ③ host 行表 ④ 绑定表 ⑤ 布局（attention_block_stride / block_stride_bytes / row_bytes）⑥ 请求状态映射 ⑦ 容量与保留槽。

- **可空**：①②③⑥ —— 空即恒等或无该机制
- **必需**：④ 绑定表；⑦ 里的 `hot_capacity` / `lru_capacity`
- **有默认值**：⑤ 的三个量（退化取值 1 / row_bytes / row_bytes）；⑦ 的 `newest_slot_index = -1`

### 16.3 两个反例

```cpp
template <Framework kFw>          // ❌ 实例数随框架线性增长，新框架要改核函数
template <bool HasSourceBT, ...>  // ❌ 2^7 实例，而这些分支本无 divergence 代价
```

**解耦成功的标志**：核函数里没有 `if (framework == VLLM)`，剩余分支全是「某段代码是否执行」，不是「用哪套算法」。

---

# Part V：使用场景

## 17. 场景清单

| # | 场景 | 调用变化 |
|---|---|---|
| 1 | vLLM 普通 decode | 标准调用，`R=1`，`newest_slot_index=-1` |
| 2 | SGLang 普通 decode | **同一份二进制**，`hot_capacity=HOT+page`、`lru_capacity=HOT`、`newest_slot_index=HOT` + `seq_lens` |
| 3 | vLLM 投机 | **只改 `R=3`**，无新 API（须满足 `HOT ≥ R×K`） |
| 4 | SGLang 投机 | 走 `spec_gather/spec_commit` + 并集释放 |
| 5 | DSv4 接入 vLLM | **只换 `copy_policy=Dsv4C4`**，resolve 不变 |
| 6 | MHA 块选模型（MiniMax M3） | `SelectionPolicy=Blocks` + `copy_policy=SplitKV` |
| 6b | MHA token 选模型 | `SelectionPolicy=Tokens` + `copy_policy=SplitKV`（两轴独立） |
| 7 | 第三方框架 | 实现适配 Protocol，**不写一行 CUDA** |
| 8 | 传输介质替换 | 换 `KvSource.medium`，resolve/适配层不动 |
| 9 | prefill staging | `MissPlan(layout="masked")`，同一 gather 入口 |
| 10 | 组重置 | `reset_hot_state(..., compute_stream, copy_stream)` |

**场景 6 与 6b 说明两轴真正正交**：`SelectionPolicy` 由 indexer 输出的是块号还是 token 位置决定，`CopyPolicy` 由 KV 载荷怎么摆决定。MHA 模型两种选择方式都可能，不能把「MHA」当成一个整体开关。

## 18. 完整调用示例

沿用贯穿例子（《hisparse-基础知识.md》§0）：rid/state=42、p=100、j=7、K=2048、HOT=4096、bf16 row_bytes=1152；vLLM B=64、L_g=4、块41、phys=2631、attn_idx=10503；SGLang 物理槽位517。

```python
# ===== vLLM decode（组内 leader 解析一次）=====
# 本 step：batch_idx=3 的请求（req_state_idx=42），indexer 选中 p=100
# resolve 内部：SourceKey=5732 → 身份表命中 j=7 → phys=2631 → attn_idx=10503
group = adapter.group_of(layer)
addr  = adapter.addressing_policy(group, meta)   # bind_block_size=64,
                                                 # attention_block_stride=256,
                                                 # block_stride_bytes=294912
identity, lru = adapter.persistent_state(group)  # 组内共享一份

sparse_resolve(topk, addr, identity, lru, R=1,
               request_ids=meta.req_id_per_token,
               attn_indices=out, plan=plan, stream=adapter.copy_stream())

for layer_id in group.resolve_layers:            # 本例 L_g=4 层
    layer = adapter.layer_view(layer_id)         # 该层的热区视图 + 步长 + 事件槽
    src = KvSource(medium="pinned_host", handles=[host_pool_view(layer_id)],
                   row_bytes=1152)
    dst = KvDestination(handles=[layer.hot_cache],
                        block_stride_bytes=layer.stride0_bytes, block_size=64)
    layer.ready_event = sparse_gather(src, dst, plan, layer_span="single",
                                      stream=adapter.copy_stream())

# ===== SGLang DSv4 C4（一次 launch 覆盖全部层）=====
# C4 一个 token 分两段（576 B value + 8 B scale，页内分离），
# 无统一行距，寻址由 CopyPolicy.Dsv4C4 内部的页公式负责。
# row_bytes / block_stride_bytes 对该策略不生效，填标称值即可。
group = adapter.group_of(layer)                  # 搬运层集合可与 resolve 的组不同
move_layers = group.move_layers                  # 适配层给出本次要搬的层，C4 可为全部层
src = KvSource(medium="pinned_host",
               handles=[host_pool.kv_buffer[l] for l in move_layers],
               row_bytes=584)
dst = KvDestination(handles=[device_pool.kv_buffer[l] for l in move_layers],
                    block_stride_bytes=37440, block_size=64)
ev = sparse_gather(src, dst, plan, copy_policy=CopyPolicy.Dsv4C4,
                   layer_span="fused", stream=adapter.copy_stream())

# ===== SGLang decode（保留槽 + miss 时查表 + anchor/skip 分组）=====
# 同一贯穿例子：rid=42、p=100 命中 j=7 → 物理槽位 517（B=1，phys=attn_idx=517）
group = adapter.group_of(layer)                  # anchor 层与其 skip 层同组
addr  = adapter.addressing_policy(group, meta)   # hot_capacity=HOT+page,
                                                 # lru_capacity=HOT, newest_slot_index=HOT
identity, lru = adapter.persistent_state(group)
sparse_resolve(topk, addr, identity, lru, R=1,
               seq_lens=seq_lens,               # ★ 保留槽判定必需
               attn_indices=out, plan=plan)      # 只在 anchor 层解析一次
for layer_id in group.resolve_layers:            # skip 层只回放拷贝
    src = KvSource(medium="pinned_host", handles=[host_pool.kv_buffer[layer_id]],
                   row_bytes=1152,
                   row_stride_bytes=host_pool.layout_dim)  # page_first 时非零
    dst = KvDestination(handles=[device_pool.kv_buffer[layer_id]],
                        block_stride_bytes=1152, block_size=1)   # 连续 → 退化
    sparse_gather(src, dst, plan, layer_span="single",
                  stream=adapter.copy_stream())

# ===== 第三方框架接入 =====
class MyAdapter:
    def group_of(self, layer): ...                    # 返回 GroupHandle
    def persistent_state(self, group): return (my_identity, my_lru)
    def addressing_policy(self, group, meta): return AddressingPolicy(...)
    def batch_description(self, meta): ...
    def layer_view(self, layer_id): ...               # 返回 LayerView
    def invalidation_keys(self, slots, blocks): ...   # I2 强制
    def speculative_mode(self): return "none"
    def release_owned_slots(self, req): ...
    def compute_stream(self): ...
    def copy_stream(self): ...
    def record_layer_ready(self, layer): ...
```

---

# Part VI：落地与风险

## 19. 落地顺序

| 阶段 | 内容 | 风险 |
|---|---|---|
| **一** | 统一 gather 契约 + `KvTransport` 接口 | 低（两侧契约已几乎逐项对应） |
| **二** | 统一 resolve 契约 | 中（需实测扫描顺序 + I2 断言） |
| **三** | 模型策略互补（DSv4 / MHA） | 低（能力互补，解析不改） |

**L2 接口必须先于 L1 改动**，否则 `sparse_gather` 会成为新耦合点。

**不做**：投机路径归一、KV 管理归一。

## 20. 风险与缓解

| 风险 | 缓解 |
|---|---|
| **I2 键空间失配** | 适配层强制 `invalidation_keys` + 测试断言「写后必 miss」 |
| **保留槽被误驱逐** | `hot_capacity` / `lru_capacity` / `newest_slot_index` 三者必须成套提供；LRU 扫描只到 `lru_capacity` |
| **reset 与 gather 竞争** | 签名强制两条流，内部双向同步 |
| 构建爆炸 | 严守 2 轴 + 1 特化；一变体一 `.cu` |
| 参数化开销 | `B_bind` 编译期特化 1/64/0 |
| 快路径丢失 | 显式保留两个入口（`seq_len ≤ HOT` / `host_positions == 0`） |
| 查表放大 | SourceKey 宽松定义，不强制统一成 host 行 |
| **多层拷贝被迫退化** | `KvDestination.handles` 为层序列 + `layer_span` 三态，C4 路径可保持 fused |
| **host 行距被写死** | `KvSource.row_stride_bytes` 显式表达 page_first 交错，不假设层最外 |

## 21. 三项有意开放的决策

| 项 | 为何不定 | 决策方式 |
|---|---|---|
| 扫描顺序（单遍间接 vs 双遍合并） | 语义等价，优劣取决于命中率与 HOT | R=1 差分测试 + 性能对比 |
| 哈希值 dtype（i16 vs i32） | i32 功能更全但 smem 翻倍，挤压驻留 block 数 | 实测占用与带宽 |
| **拷贝 `layer_span`（fused vs single）** | **并行划分不同**：fused 是 warp 绑 token、层串行；single 是 warp 绑 miss 条目、层间 launch 并行。SM 占用与局部性各异 | 固定 miss 数扫层数，测 launch 开销与带宽 |

**不应提前拍板。** 统一实现先取更通用侧，回退显著再加特化。

## 22. 验证方式

实验台是**手段不是目的**，只回答两问：

1. **正确性**：归一后 R=1 路径与原实现逐元素一致？→ 差分测试
2. **无回退**：性能不低于原实现？→ 对比基准

已有 `benchmarks/kernels/benchmark_hisparse_gather.py` 直接调 `gather_compact`、绕开解析、参数化 `row_bytes/miss_ratio`，可直接用于 gather 层验证。

**测完即止**，不需要长期维护排行榜。

---

## 附录：设计依据的源码位置

| 设计点 | 依据 |
|---|---|
| **解析层无关（按组归一的前提）** | `hisparse.cuh:699` / `csrc/hisparse_kernels.cu` 全文无 layer |
| **三种拷贝 layer_span** | `hisparse.cuh:258-268`（fused）/ `hisparse_kernels.cu:871-878`（single）/ `worker.py:676-710`（batched） |
| **host page_first 行距非 row_bytes** | `pool_host/mla.py:481` / `hisparse_memory_pool.py:307-317` |
| **投机轮转打破层无关** | `hisparse_coordinator.py:308-311` |
| 两个 stride 单位不同 | `runtime.py:105,109` |
| block_stride 整除约束 | `runtime.py:104` / `sparse_utils.py:78-81` |
| 保留槽布局与两个容量 | `hisparse.cuh:346-347` / `hisparse_coordinator.py:373,706-725` |
| C4 两段行距不同（无统一 row_bytes） | `kvcacheio.cuh:17-24,31-40` |
| C4 整页对齐可走页级快路径 | `memory_pool_host.py:427-428,530-543` |
| 组内 leader 独持状态 | `runtime.py:631-641,759-764` |
| reset 整组 + 双向同步 | `runtime.py:843-851` |
| smem 预算 / opt-in / per-device 缓存 | `csrc/hisparse_kernels.cu:1258-1285,1302-1317` |
| B=64 特化 + 启用条件（表存在才检查） | `csrc/hisparse_kernels.cu:1291-1301` |
| SGLang 融合核 13 个模板参数 | `hisparse.cuh:362-375` |
| 21 处 nullptr 分支 | `csrc/hisparse_kernels.cu:193,228,243,280,379,383,389,392,398,404,407,413,418,459,507,518,741,747,782,813,1141` |
| prefill mask 形式 | `csrc/hisparse_kernels.cu:841-868` |
| gather grid 上限 | `csrc/hisparse_kernels.cu:1442-1446` |
| 批量 DMA | `cache_kernels.cu:136-192`（上限策略 `:93-107`） |
| L1 KVStore 范本 | `srt/mem_cache/hicache_storage.py:397-520` / `storage/` |
| 释放取并集 | `hisparse_coordinator.py:1351-1362` |
| vLLM 不支持 DSv4 | `vllm/v1/hisparse/layout.py:65-69` |