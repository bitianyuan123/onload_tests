# HiSparse 驻留解析与搬移算子如何解耦

推理框架适配器用驻留表决定哪些位置已经命中，搬运后端将剩余行写入框架预留的设备槽。阶段一先共用搬运接口，框架继续运行已有解析器。本文的 `MissPlan`、`AddressingPolicy` 和调用示例用于本地原型研究。DataSystem 池化接入使用带版本的读写绑定和可等待的完成对象。[阶段一 API](hisparse-onload-on-datasystem-详细设计.md#contracts) · [算子实现和失败处理](hisparse-onload-on-datasystem-算子设计.md#op-catalog)

| 维护者要解决的问题 | 从哪里开始 |
|---|---|
| 新接一个框架，需要提供哪些请求状态、层视图和编号？ | [框架适配器](#adapter-protocol) |
| 同一份计划在哪些布局和内存视图上能安全执行？ | [源、目的、传输和完成](#local-transport) |
| 普通 decode、共享层和 C4 页分别如何发起调用？ | [调用例子](#local-examples) |

两份本地检出的能力覆盖如下。核对原生索引、布局和投机分支时可参照[差异分析](hisparse-算子差异分析.md)、[vLLM 源码分析](vllm-hisparse-深度代码分析报告.md)和[SGLang 源码分析](sglang-hisparse-深度代码分析报告.md)。

| 能力 | vLLM | SGLang |
|---|---|---|
| DSA 稀疏 KV 卸载 | 已支持 | 已支持 |
| QSA（indexer_budget） | 已支持 | 当前路径未支持 |
| DeepSeek V4 C4 布局 | 当前路径未支持（`layout.py:65-69` 拒绝） | 已支持 |
| MHA 块选（非 MLA） | 当前路径未支持 | 已支持 |
| 小 HOT 跑多步投机 | 当前路径未支持 | 已支持 |

## 1. 最小契约

```
sparse_resolve : 选择结果 + 驻留状态 → 物理索引 + miss 计划   （纯索引）
sparse_gather  : miss 计划 + 两端地址 → KV 字节               （纯字节）
```

传输后端可用同一行计划切换本地映射读取和有界 staging。对远端页，框架在读取前另外申请物化与绑定。

## 2. 单步解析需要保持的条件

| 不变式 | 内容 | 为什么必须 |
|---|---|---|
| **绑定表核内只读** | 绑定表核函数内只读，驱逐只改身份表 | 不移动物理块，框架块管理器引用计数不被破坏 |
| **身份键与失效键一致** | 身份表存什么键，失效就用同种键 | 否则静默失配，热区读陈旧数据 |
| **计划与驱逐同时记录** | miss 计划在驱逐决策点记录 | 计划与身份表一致 |
| **计划容量固定** | 预分配固定地址与上界，另传真实长度 | 为可捕获设备片段提供前提 |

这些条件适用于本地单步解析。异步池化还要保证源页版本与寿命、目的槽写入前后的所有权、完整搬移和事件依赖。若解析已经预写身份而搬移失败，需冻结相关请求、失效受影响槽/组后再重算，详见[框架改造](hisparse-onload-on-datasystem-推理框架改造.md)。

## 3. 哪些差异由框架、模型或状态机决定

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
  单步 LRU + 并集投机 → 单步驻留接口
  暂存轮转投机        → 暂存轮转接口（独立）
```

**模板实例数只随模型策略与块大小特化增长，与框架数无关。** 这是控制编译体积的一种候选策略。具体实例数拆解见 §14。

## 4. 统一主循环

按真实请求过滤填充行，先解析可直接消费的常驻/热命中，再将需要换入的唯一源与目标槽配对，生成计划和 attention 下标。只有在当前路径的去重、快路径、保留槽和投机语义一致时，才可直接比较两个解析结果。

单步本地实验可以 `key_of` 和 `host_row_of` 表达两套源编号；独立的设备视图、返回事件与所有权约束仍须由适配器表达。

---

## 5. 六层目标架构中的位置

沿用[全链路分层](llm-kvcache-architecture.html#s14)与[目标架构](hisparse-onload-on-datasystem-设计总览.md)。L1 保存 HBM 工作集和驻留身份，L2 组织请求、选择结果和设备依赖。L3 管理池的位置、版本与租约，L4 选择合法搬移路线并执行，L5 提供对象目录、提交和可选持久化。设备端解析和行搬移的执行位置均可在 L0；它们的逻辑责任分别属于框架的 L1/L2 与传输服务的 L4。

## 6. 可复用的已有组件

- SGLang 的 HiCache 有 `HiCacheStorage` 和多个后端，接口可参考其批量读写；HiSparse coordinator 的私有 host pool、请求级热区和 DataSystem 的版本化对象属于不同接口。[HiCacheStorage](../sglang/python/sglang/srt/mem_cache/hicache_storage.py)
- vLLM 的 `HiSparseBackend` 已提供硬件后端抽象，`HiSparseRuntime` 可从 compact miss 计划按层发起 gather。SGLang 的单步 MLA wrapper 能记录计划，必须配上生产级搬移与完成处理才能用于外部 source。[vLLM 后端](../vllm/vllm/v1/hisparse/backend.py) · [SGLang wrapper](../sglang/python/sglang/kernels/ops/kvcache/hisparse.py)

## 7. 层间契约

| 搭接点 | 输入与输出 |
|---|---|
| 框架本地 resolve | top-k、请求身份、页表、热状态 → 目的行、attention 下标、带有效长度的 miss 计划 |
| L2 → L3 | 逻辑源键 → 对象版本/范围，批量 Resolve/Prefetch → AcquireRead 原子 pin 具体 extent |
| L3/L4 → 搬移 | Bind 得到本设备可用且受租约保护的源视图。GatherRows 消费计划、源/目的布局、依赖流；完成结果包含成功或错误及对应 fence |
| 字节完成 → attention | 框架确认本层全部必需行就绪后才发布/消费新索引。最后一个源读者完成后 Release；目标热槽需保留到其消费者完成 |

## 8. 资源所有者

框架负责调度和 HBM 槽，DataSystem 负责跨请求的前缀目录、host 内存额度、写入/发布、回收与恢复。算子只读其授权源范围、写授权目的范围。这里的 `sparse_resolve` 是本地解析算法；公共 `Resolve` 是 DataSystem 的位置提示。

> §9–§18 是研究统一解析器时的本机伪代码，类型名称无共享 ABI 含义。线上接口采用前述的 ReadLease、Bind、GatherRows 和 Completion。

<a id="adapter-protocol"></a>

## 9. 本地解析器的框架适配 Protocol

**先定义 `GroupHandle`**——它是本文唯一的「组」句柄，由适配层构造：

```python
@dataclass
class GroupHandle:
    resolve_layers: Sequence[int]   # 共享同一份解析结果的层（vLLM leader+followers；
                                    # SGLang anchor+skip）。持久状态按这个集合归一。
    move_layers: Sequence[int]      # 当前拷贝涉及的层，须有相容布局和实际有效计划
                                    # （C4 fused 一次搬全部层），也可以只取其中一层。
```

**两个层集合分开的原因**：各层的选行、绑定和驻留历史相同时才可共享解析。一次搬多层还需核实同一份计划适用于各层的源目映射，且每层数据和目的槽均已就绪。[层组与布局的源码对照](hisparse-算子差异分析.md)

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

    # ---- 写后失效 ----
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

- **解析本身核不遍历层**：两侧解析核函数都不含层循环。SGLang 单步绑定可跨层广播（SGLang 核内注释 `hisparse.cuh:699`："locs are layer-independent"）。在输入选择、身份与 LRU 初态、目的槽映射均相同时，逐层解析结果可复用。
- **vLLM 已按组建模**：`device_global_indices`/`lru_slots` 只在组 leader 分配（`runtime.py:631-641`），follower 仅 append 引用；跨层 KV-sharing 通过 `bind_hot_cache(owner=...)` 别名 owner 张量（`:759-764`）。
- **SGLang 的状态按层分配**：显式配置的共享 index 组可在单步路径复用 anchor 的结果，独立 index 层可选择不同的 token。只有历史驻留、绑定和选中位置都一致时，才能消除重复状态。

按层分配的内存开销随层数增长。能否按组复用取决于上述不变量及请求重置语义。

**需要单独处理的情况**：SGLang 投机路径可能在各层分别轮转槽位所有权。回收时须用每层实际持有的槽集合去重（`hisparse_coordinator.py:308-311`）。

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

**`hot_capacity` 与 `lru_capacity` 为什么必须分开**：保留槽不参与 LRU 替换，两侧 LRU 表都只有 HOT 项，SGLang 的身份表/绑定表还有保留页，共 HOT+page 项（SGLang `hisparse_coordinator.py:706-725`：前两者用 `padded_buffer_size`，`lru_slots` 用 `device_buffer_size`）。合成一个容量会让 LRU 扫描越界读到保留槽。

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
    src: Tensor                      # 当前逻辑源行；可为 i64，转局部 i32 前检查范围
    dst: Tensor                      # 目的物理行号
    counts: Tensor | None = None     # compact：每行段长
    mask: Tensor | None = None       # masked：逐元素 0/1
```

**两种布局的形状与用途**：

| layout | src / dst 形状 | 第三张表 | 用在哪 |
|---|---|---|---|
| `compact` | `[num_rows, max_miss]`，前 `counts[row]` 项有效 | `counts[num_rows]` | decode 主路径（`hisparse_gather_compact_kernel`，`:871`） |
| `masked` | `[num_rows, plan_width]`，与实际 staging 行计划同形 | `mask[num_rows, plan_width]` | prefill staging（`hisparse_gather_plan_kernel`，`:841-868`） |

**为什么 prefill 需要 masked**：staging 阶段没有驱逐决策，是否从 host 读由 staging 计划中的每个目标行及其 mask 决定，宽度可为打包后的页行数，不需要紧凑重排。核内直接 `if (miss_mask[base+col] == 0) continue;`（`:860-862`）。

**只保留紧凑形式会漏掉 prefill 路径**——这是 §11 必须留两种布局的原因。

<a id="local-transport"></a>

## 12. 本地搬移原型与 L4 的映射

```python
@dataclass
class KvSource:
    medium: Literal["pinned_host"]  # 本机实验后端；池化生产 API 使用 Bind 的有类型视图
    handles: Sequence[object]       # 每层一个：本地测试用源张量或映射视图
    row_bytes: int                  # 一个 token 的载荷字节数
    row_stride_bytes: int = 0       # 相邻两个 token 起点的字节距离
                                    # 0 = 等于 row_bytes（层最外连续）
                                    # page_first 交错时 = 行宽 × 层数
    # ★ 仅 CopyPolicy.Linear / SplitKV 读这两个字段。
    #   Dsv4C4 的两段行距不同（576 / 8），token 的两段在页内分离，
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

**对现有全层搬移任务**：SGLang 的 C4 路径在**不满整页**时只能 token 粒度拷贝（一个 token 的两段字节在页内分离），会从 1 次 launch 变成 L 次，失去省 launch 的收益。整页对齐时 SGLang 走页级快路径（`memory_pool_host.py:530-543`），该判断属 `CopyPolicy.Dsv4C4` 实现内部，不暴露给适配层。

**注意 `layer_span` 的层集合与 resolve 的组不必相同**：resolve 按「共享 indexer 输出的组」划分（可能只含几层），而 `fused`/`batched` 的搬运可以覆盖更多层——SGLang 的 `transfer_cache_dsv4_mla` 就是一次搬全部层（`memory_pool_host.py:518-523`）。因此 `KvDestination.handles` 的长度由**搬运需求**决定，不是由 `group_handle` 决定。

**为什么源侧也要 `row_stride_bytes`**：SGLang HiCache 的 `page_first` 布局把层交错在 token 内，行距 = `token_stride_size × layer_num`（`pool_host/mla.py:481`），不等于 `row_bytes`。原契约假设「pinned_host 一律层最外」是错的——它只是**默认**取值，不是唯一取值。SGLang 用运行时 `host_binding=[基址, 行距]` 表达这点（`hisparse_memory_pool.py:307-317`）。

**三种形态不是「加个 for 循环」的等价变换**：`fused` 是 warp 绑 token、层串行；`single` 是 warp 绑 miss 条目、层由外层 launch 并行。SM 占用与访存局部性不同，**属策略级差异，需实测选优**，不能先验规定。

生产接入由 L4 provider 选择设备和路线。仅更换介质标签无法建立合法访问、版本或完成保证；设备不可直接读远端 worker 地址时，先加载到受保护的本地窗口。

**已有可纳入的传输原语**：

| 原语 | vLLM | SGLang |
|---|---|---|
| token 级 gather | `copy_row_warp`（uint4 循环） | `transfer_item_warp`（成对 64-bit ILP） |
| 页级 DMA | `swap_blocks_batch` | `transfer_kv_per_layer_*` |
| 批量 DMA | `cuMemcpyBatchAsync`（`cache_kernels.cu:136-192`，描述符可混合多层；上限见 `:93-107`） | 类似 |
| **核内多层循环** | **无**（四个核函数均无 `num_layers`） | `transfer_cache_dsv4_mla_kernel` / `transfer.cu:241` |

## 13. 本地原型调用 API

```python
# ---- 单步和并集投机 ----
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

# ---- 暂存轮转投机----
def spec_gather(...) -> SpecWorkspace:
    """显式声明：暂存轮转模式可以改变绑定表。"""
def spec_commit(workspace, ...) -> None:
    """绑定表在此被写入。释放必须走 adapter.release_owned_slots()。"""

# ---- 辅助 ----
def invalidate_written_slots(identity, keys, addr, *, stream=None) -> None:
    """keys 必须由 adapter.invalidation_keys() 提供。"""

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

**`SpecWorkspace`** 在暂存轮转的 gather 和 commit 之间传递状态。原型将 SGLang 现有的两个 POD 结构封装在一起（`hisparse_spec.cuh:35-52`）：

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

请求适配器持有这些跨 launch 的表，结束时合并热区和暂存区的槽，再按唯一物理槽释放。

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
    int64_t* plan_src, int32_t* plan_dst, int32_t* plan_counts,
    uint64_t* stats,
    const int32_t* request_ids, const int32_t* request_state_indices,
    const int32_t* num_valid_rows, const int32_t* seq_lens,
    int32_t max_union, int32_t hash_size);

template <CopyPolicy kCopy>                            // 3 实例
__global__ void sparse_gather_kernel(...);
```

**此伪代码示例生成 7 个布局/选择特化（resolve 4 + gather 3）**。对比 SGLang 当前融合核的 **13 个模板参数**（`hisparse.cuh:362-375`：BLOCK_SIZE / NUM_TOP_K / HOT_BUFFER_SIZE / IsMLA / IsDsv4Layout / SPARSE_BLOCK_SIZE / TopKIsBlocks / RecordMissPlan / SkipIO / PassThroughDeviceLocs / LateBoundHostBase / SeqLensT / ReqPoolIndicesT）。模板参数数量与实际构建实例数口径不同，构建耗时和二进制体积要单独测量。

**13 个参数如何收敛到 3 个轴**：

| 原参数 | 归一后去哪 |
|---|---|
| `IsMLA` / `IsDsv4Layout` | 合成 `CopyPolicy`（gather 轴） |
| `TopKIsBlocks` | `SelectionPolicy`（resolve 轴） |
| `SPARSE_BLOCK_SIZE` | `SelectionPolicy=Blocks` 时的运行时块大小 |
| `HOT_BUFFER_SIZE` / `NUM_TOP_K` | 运行时标量 `hot_capacity` / `lru_capacity` / K。**注意块选路径下 `NUM_TOP_K` 计块，需先乘 `SPARSE_BLOCK_SIZE` 换算成 K**（`hisparse.cuh:413`） |
| `SkipIO` / `RecordMissPlan` | 由「传不传 plan 出参」决定，可空指针 |
| `PassThroughDeviceLocs` / `LateBoundHostBase` | 可空指针（常驻表 / host 绑定二元组） |
| `SeqLensT` / `ReqPoolIndicesT` | 按范围校验后选择局部 int32 或保留原位宽 |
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

## 16. 怎样选择运行时参数和编译期特化

### 16.1 vLLM 如何对可空张量分支

`csrc/hisparse_kernels.cu` 中 21 处 `!= nullptr` / `== nullptr` 判断（`:193,228,243,280,379,383,389,392,398,404,407,413,418,459,507,518,741,747,782,813,1141`），条件**全部是 kernel 参数是否为空**，整个 launch 恒定：

- warp 内 32 lane 走同一侧，该条件在一个 launch 内相同
- 编译器可 loop unswitching 提到循环外
- 一次谓词判断保护的是数百 cycle 的内存访问 → 具体开销随编译结果和硬件变化，需在基准中记录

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
template <Framework kFw>          // 实例数随框架线性增长，新框架要改核函数
template <bool HasSourceBT, ...>  // 2^7 实例，而这些分支本无 divergence 代价
```

适配器构造上述视图和设备能力描述。设备端按输入布局、计数及掩码选择工作，无需接收框架名。

---

## 17. 各调用场景需要更换哪些参数

| 场景 | 调用变化 |
|---|---|
| vLLM 普通 decode | 标准调用，`R=1`，`newest_slot_index=-1` |
| SGLang 普通 decode | 原型共用单步核的目标，`hot_capacity=HOT+page`、`lru_capacity=HOT`、`newest_slot_index=HOT` + `seq_lens` |
| vLLM 投机 | 传入 R 的实际值、请求行和并集输入，须满足 `HOT ≥ R×K` |
| SGLang 投机 | 走 `spec_gather/spec_commit` + 并集释放 |
| DSv4 接入 vLLM | 当前 vLLM 的 HiSparse 配置拒绝 DSv4；候选搬移策略可复用，但需新增模型/页布局、解析、写回与 attention 接线并验收 |
| MHA 块选模型（MiniMax M3） | `SelectionPolicy=Blocks` + `copy_policy=SplitKV` |
| MHA token 选模型 | `SelectionPolicy=Tokens` + `copy_policy=SplitKV`（两轴独立） |
| 第三方框架 | 已有布局/设备可复用内核，适配器接入生命周期与索引 |
| 传输介质替换 | 向 L4 注册具备相应访问与完成能力的 provider；框架按公共契约提交 |
| prefill staging | `MissPlan(layout="masked")`，同一 gather 入口 |
| 组重置 | `reset_hot_state(..., compute_stream, copy_stream)` |

在 MHA 场景中，`SelectionPolicy` 由 indexer 输出的是块号还是 token 位置决定，`CopyPolicy` 由 KV 载荷怎么摆决定。MHA 模型两种选择方式都可能，不能把「MHA」当成一个整体开关。

<a id="local-examples"></a>

## 18. 调用示例

沿用贯穿例子：rid/state=42、p=100、j=7、K=2048、HOT=4096、bf16 row_bytes=1152；vLLM B=64、L_g=4、块41、phys=2631、attn_idx=10503；SGLang 物理槽位517。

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
    host_layer_view = host_pool_view(layer_id)    # shape [tokens, ...]
    src = KvSource(medium="pinned_host", handles=[host_layer_view],
                   row_bytes=1152,
                   row_stride_bytes=host_layer_view.stride(0) * host_layer_view.element_size())  # page_first 时非零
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
    def invalidation_keys(self, slots, blocks): ...   # 使用身份表相同的键
    def speculative_mode(self): return "none"
    def release_owned_slots(self, req): ...
    def compute_stream(self): ...
    def copy_stream(self): ...
    def record_layer_ready(self, layer): ...
```

---

## 19. 接入顺序

先用双方已支持的线性布局对行计划和目标字节做差分。随后可以用命中率、热容量和请求行数衡量驻留解析是否适合合并。C4 或分离 K/V 需要独立的双端布局与对应模型的端到端验证。SGLang 的暂存轮转走单独的提交接口。工程阶段一采用原生解析器和通用搬移，具体硬件路径见[目标架构](hisparse-onload-on-datasystem-设计总览.md)。

## 20. 风险与缓解

| 风险 | 缓解 |
|---|---|
| **写后失效使用了错误的键** | 适配层强制 `invalidation_keys` + 测试断言「写后必 miss」 |
| **保留槽被误驱逐** | `hot_capacity` / `lru_capacity` / `newest_slot_index` 三者必须成套提供；LRU 扫描只到 `lru_capacity` |
| **reset 与 gather 竞争** | 签名强制两条流，内部双向同步 |
| 构建爆炸 | 严守 2 轴 + 1 特化；一变体一 `.cu` |
| 参数化开销 | `B_bind` 编译期特化 1/64/0 |
| 快路径丢失 | 显式保留两个入口（`seq_len ≤ HOT` / `host_positions == 0`） |
| 查表放大 | SourceKey 宽松定义，不强制统一成 host 行 |
| **多层拷贝被迫退化** | `KvDestination.handles` 为层序列 + `layer_span` 三态，C4 路径可保持 fused |
| **host 行距被写死** | `KvSource.row_stride_bytes` 显式表达 page_first 交错，不假设层最外 |

## 21. 根据哪些实测结果选择实现

| 项 | 为何不定 | 决策方式 |
|---|---|---|
| 扫描顺序（单遍间接 vs 双遍合并） | 语义等价，优劣取决于命中率与 HOT | R=1 差分测试 + 性能对比 |
| 哈希值 dtype（i16 vs i32） | i32 功能更全但 smem 翻倍，挤压驻留 block 数 | 实测占用与带宽 |
| **拷贝 `layer_span`（fused vs single）** | **并行划分不同**：fused 是 warp 绑 token、层串行；single 是 warp 绑 miss 条目、层间 launch 并行。SM 占用与局部性各异 | 固定 miss 数扫层数，测 launch 开销与带宽 |

候选实现应保存基线数据，分别记录编译体积、执行耗时和实传字节，再决定是否保留额外特化。

## 22. 验证方式

以相同的输入、热槽初态和计算流比较两个版本。单步逐项核对有效行、重复位置、LRU 和选中字节，分别记录 resolve 与 gather 的执行耗时。vLLM 的基准可直接调用 compact gather，独立测量行宽、miss 比例与带宽。[vLLM gather 基准](../vllm/benchmarks/kernels/benchmark_hisparse_gather.py)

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
| HiCache 存储后端接口范本 | `srt/mem_cache/hicache_storage.py:397-520` / `storage/` |
| 释放取并集 | `hisparse_coordinator.py:1351-1362` |
| vLLM 不支持 DSv4 | `vllm/v1/hisparse/layout.py:65-69` |
