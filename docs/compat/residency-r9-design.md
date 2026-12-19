# R9　vLLM HiSparse 外部页源、Indexer 与图执行

> 本文记录前一阶段基线。R9 的精准读取、可信易失对象和 owner v2 以[读路径设计](r9-exact-reads.md)和[现场任务](r9-exact-field.md)为准。原有 strict 配置继续有效。

本轮工程从 R8 现场版本独立分支。新功能和验收范围见本文，[现场任务](residency-r9-field.md)可直接交给测试 agent。[R8 架构与写回](../hisparse-r8-design.html)和[布局图册](../hisparse-r8-layout-atlas.html)继续定义存储协议、传输和地址格式。本文更新 vLLM 的接入方式、发布条件、元数据路径及 CUDA Graph 边界。

| 范围 | 基线 | 新分支 `codex/hisparse-r9-compat` |
|---|---|---|
| vLLM | `61f82a792b` | [异步封页修复](https://github.com/bitianyuan123/vllm/commit/4bb916a280834c956eb15b390d3fcfcd29dda4f6) → [源接口、两种 Indexer 策略与图执行](https://github.com/bitianyuan123/vllm/commit/2f33941603bd79ea542be621f704d76238fe2533) |
| onload_tests | `6f9b2a3b11` | [设备内搬移、编译与对照探针](https://github.com/bitianyuan123/onload_tests/commit/c90fd9f5da25113716aeda373c4095be27e10295) |
| DataSystem | B089 `237c4e4f1` 或主线 `17619dc46` | 保留现有 API。两版 SDK 在独立进程回归，同一次部署只使用一版 |
| SGLang、Ascend、Mooncake | 各自 R8 分支 | 本轮没有改变其运行时。设备算子只验证了 CPU 和 CUDA 编译路径 |

## 1　需求分析

长上下文请求在本机 DRAM 无法容纳全部 KV 时仍需连续 decode。每层 attention 只读取选中的历史行。最近两页、正在写入的页、仍被租用的物理块及多个请求共用的前缀均有不同寿命。外部存储只替换历史行的来源，沿用 vLLM 的调度、逻辑块、索引与注意力结果。

| 用例 | 正确性要求 | 成本与比较口径 |
|---|---|---|
| 共享完整前缀 | 所有源层和 Indexer 分片都可读，内容一致才可复用。首个缺页截断匹配 | 单独统计准入、封页等待、发布和回收 |
| 本机主 KV 仍有效，GPU 上 Indexer 被驱逐 | 原生 offloader 只恢复缺失区间。主 KV 中间出现空洞即截断 | 比较恢复字节、重算 token、TTFT 和本机占用 |
| 所有上下文页在 HBM | 仍由原生 resolver 生成物理索引和有效计数 | 缺行计划 D2H 为零，测设备断言的额外开销 |
| 混合驻留且历史行需要主机处理 | 当前步完成真 miss 后才能读热槽。失败时禁止消费部分结果 | 对比回传字节、同步次数、CPU 时间、层和步 p99 |
| 重放同一图桶 | 当前步的有效 token 数、槽和内容生效。padding 不得写回 | 分开报告编译、捕获、稳定回放、切分开销和未入图算子 |

### 全景与场景

```mermaid
flowchart TB
    R[请求] --> S[Scheduler]
    S --> C[HiSparseCoordinator]
    C --> H[主 KV 块表]
    C --> G[GPU 驻留表]
    S --> I[Indexer 组]
    H --> W[ConnectorWorker]
    G --> W
    I --> T[TopK]
    T --> F[GPU resolver]
    W --> F
    F -->|HBM 或热槽| A[Attention]
    F -->|miss| L[HiSparseSource]
    L --> P[PageTransfer]
    P -->|staged| D[本机有界窗口]
    P -->|required| U[直写 provider]
    D --> B[HBM 热槽]
    U --> B
    B --> A
    W -->|新增行| L
    P <--> K[DataSystem 对象池]
```

```mermaid
flowchart TB
    user((推理请求)) --> joint([跨 worker 导入完整前缀])
    user --> split([复用本机主 KV 并恢复 Indexer])
    user --> decode([逐步补齐稀疏行])
    joint --> manifest[PrefixScheduler / PrefixWorker]
    split --> off[OffloadingConnector]
    decode --> src[HiSparseSource]
    ops((开发与验收)) --> replay([同桶变长回放])
    ops --> fault([故障与租约回收])
    replay --> src
    fault --> src
```

## 2　实现思路与架构约束

### 模块与所有权

| 组件 | 对上游承诺 | 调用与资源边界 |
|---|---|---|
| `HiSparseCoordinator`、HostManager、块池 | 决定页面是否可读、可回收，保留写入中设备页 | 逻辑 block 可以继续存在。解除 GPU pin 后仍可命中，直到物理块被驱逐。驻留更新独立于追加式逻辑表 |
| `HiSparseConnector` | 生成每步命令、CoW、镜像候选、释放列表、驻留增量 | 绑定具备释放事件的主机块池。即使禁用前缀服务也必须消费释放列表 |
| `MultiConnector`、`OffloadingConnector` | 决定本次谁提供额外命中，申报实际恢复的组 | 主 KV 与 Indexer 取共同连续前缀。未配置 HiSparse 时原生 offloader 的组集合保持不变 |
| `PageSourcePool` | 每 worker 持有 PageTransfer、TransferGuard 和导出器 | 每层独立页表。共享层读取同一层源，禁止一个 worker 混用部分 pinned 与部分外部层 |
| `HiSparseSource` | 给 runtime 提供缺行、镜像、CoW、释放与失败状态接口 | 结构化 Protocol。当前外部实现是 `SourceLayer`。原生 pinned 保持直调 fused kernel。联合发布额外要求页对象能力 |
| `HostPlanExporter` | 组长一次取出当前计划，跟随层按本层页表读取 | 只共享行号和槽号。每层分别验证有效行和完成状态。每个提交线程独立复用 pinned scratch |
| `DeviceRowPlan` | 已经驻留的同设备来源可通过固定地址计划搬移 | 独立可选算子。R9 探针接入真实 `MissRows`，生产远端路径仍由 PageTransfer 调度 |

```mermaid
classDiagram
    class HiSparseSource {
        <<interface>>
        try_device_only(counts) bool
        prepare_misses(rows,req,state) pairs
        gather(dst,pairs)
        gather_mask(dst,src,target,mask)
        mirror(src,runs,stream)
        clone(copies)
        release(block)
        retry_releases()
        close()
    }
    HiSparseRuntime --> HiSparseSource
    SourceLayer ..|> HiSparseSource
    PageSourcePool --> SourceLayer : bind_layer
    PageSourcePool *-- TransferGuard
    TransferGuard *-- HostPlanExporter
    SourceLayer --> PageTransfer
    SourceLayer --> Page
    PrefixWorker --> SourceLayer : joint
    HiSparseConnector --> HiSparseCoordinator
    MultiConnector o-- HiSparseConnector
    MultiConnector o-- OffloadingConnector
    HostPlanExporter --> MissRows
    DeviceRowPlan ..> MissRows : probe
```

### 两种前缀策略

**联合发布 `joint`** 沿用 R8 单连接器。启用自动前缀缓存（APC）时，调度器按模型身份、布局、请求 salt 和连续前缀生成键。只对可发布的完整 prompt 页建立 manifest。`PrefixScheduler.match` 从首个缺页停止，`PrefixWorker` 在读入时复核，绑定每层主 KV 的逻辑引用并恢复 Indexer。要求恰好一组主 KV、一组设备 Indexer，拒绝额外可传输组。每个请求持有自己的绑定。共享对象、读租约和页表用户计数分别回收。

**分开管理 `offloader`** 使用 vLLM 默认的 MultiConnector 选择逻辑。若两个子连接器分别声称加载同一 token 区间的两个组，选择器无法保证两份数据同时到达。因此主 KV 由本机 APC 确认已有映射，HiSparse 不申报额外外部命中，卸载器只恢复 Indexer。主 KV 的对象仍可存放在远端。丢失本机逻辑映射后，这一模式不导入另一个 worker 的主 KV manifest。

设设备端两组共同已算长度为 C，本机连续主 KV 长度为 H，Indexer 可恢复到 I。在对齐块边界、末 token 和调度预算等约束生效前，额外加载上界为 `max(0,min(H,I)-C)`。例如块长 16，C=16，H=48，I≥48 时只加载 32 个 token。第 3 页缺失时最多加 16，首个主页缺失时不增加。正反两个子连接器顺序均有实测。`get_loaded_kv_cache_group_ids` 在分开管理时报告 Indexer 组，联合导入报告两个实际组，组号从配置取得。

**关闭 APC** 时单连接器只维护私有历史。`released_sources` 从前缀服务中独立出来，不会因关闭 manifest 而丢失。两种启用 APC 的策略都要求 `eager_host_mirror=true`，确保单 token prefill 块也先写后发布。参数、预算和可复制 JSON 见 [vLLM 使用说明](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/docs/design/hisparse.md#external-source-and-indexer-ownership)。

## 3　实现设计

### 跨组件字段和时序

| 调用者 → API | 输入 | 处理 | 输出和下一使用点 |
|---|---|---|---|
| 配置 → `source_options`、`validate_source_topology` | 父/子 connector、role、APC、预算、四个策略字段 | 在创建子配置副本前校验拓扑，解析父子选项 | 只将 `hisparse_source_store` 传入 `open_store`。联合模式才要求 `prefix_candidate` |
| 调度器 → `build_connector_meta` | 请求号、已算长度、调度长度、物理 block | 生成每步命令、CoW、按请求行镜像、已释放块、全驻留判定和稀疏增量 | `metadata.row_mirrors/released_sources/all_context_pages_on_device/residency_updates` → worker |
| worker → `start_step` | 当前请求顺序、物理 slot、调度命令 | 过滤本步镜像，必要时发起异步 D2H。处理旧操作、释放、CoW 和前缀导入 | `handle.all_context_pages_on_device`、每层 `pages`、镜像映射与事件 |
| indexer → `hisparse_resolve_residency` | `topk_indices`、`req_id_per_token`、`request_state_indices`、block table、LRU、有效行数 | 按请求消重，命中直接取有效位置，选择缺行热槽 | `physical_topk_indices/valid_topk_counts` 供 attention，`source/destination/counts` 供缺行处理 |
| runtime → `prepare_misses` | `MissRows` 与本 microbatch 的状态表切片 | 忽略列号超出 count 或负号占位的行，仅对选中行取稳定请求槽 | `[src,dst]` 或 `[src,dst,slot]`，每个共享组用一次 |
| 每层 → `gather` | 行对、目标热区、流 | 校验同槽冲突、页边界和 `Page.valid`。按对象与请求路由分组、读租约、搬移、完成 | 实际热槽填充和就绪事件。失败时禁止消费该步 |
| 每层 → `mirror` | 设备源行、`(src,dst,count_rows)`、流 | 按逻辑块聚合写入，按需 CoW、暂存尾页或提交对象 | `Page.ref/valid/users` → 后续读、封页或发布 |
| 卸载器 → `get_loaded_kv_cache_group_ids` | 被采纳的请求和组配置 | 根据角色筛选恢复范围 | 分配和 load job 只指向实际恢复的目标块 |

```mermaid
sequenceDiagram
    participant S as Scheduler
    participant W as Worker
    participant G as GPU
    participant L as SourceLayer
    participant D as DataSystem
    opt joint 且 APC
        S->>D: 连续前缀查询
        S->>W: prefix_loads
        W->>D: 复核并固定分片
    end
    loop 每个 decode 步
        S->>W: 驻留增量、释放、CoW、镜像候选
        W->>G: 更新状态表
        loop 每个共享索引组
            G->>G: TopK 与驻留解析
            alt 全部驻留
                G->>G: 校验 count 为零
            else 需要主机计划
                G-->>W: 每组一次导出
                loop 每个消费层
                    W->>L: 行对与热槽
                    opt 真实冷行
                        L->>D: acquire_reads 或 provider
                        D-->>G: staged 经窗口或 required 直写
                    end
                    L-->>W: 读完成
                end
            end
            G->>G: 等待本层就绪，执行 attention
        end
        W->>L: 新行 mirror
        opt 满页或主动封存
            L->>D: commit
            D-->>L: ObjectRef
        end
    end
    S->>W: released_sources
```

时序图将同组层合并展示。真实 prefill 可在更新后逐层 mirror，decode 通常在 `finish_forward` 处理。组长可在 copy stream 上先提交跟随层，attention 等待本层事件。没有逐层重新按 token 远程 resolve 的要求。新导入、重算或失效可重新查询。`prefetch` 是优化选项。冷读每次仍需有效租约、校验与完成。

### 元数据路径与内存布局

```mermaid
flowchart TD
    T[TopK] --> R[resolver]
    R --> A[attn_idx 与有效计数]
    R --> B{整批设备驻留}
    B -->|是| V[设备断言 counts=0]
    B -->|否| Q{计划大小与策略}
    Q -->|packed| P[连续三段缓冲]
    Q -->|compact| C[GPU 筛选]
    P --> D[一次 D2H]
    D --> N[CPU 按 count 过滤]
    C --> H[行对列表]
    N --> H
    H --> L[逐层 gather]
    V --> E[就绪]
    L --> E
    E --> X[Attention]
    A --> X
```

B 是当前组实际处理的 token 行数，K 是每行 top-k 上限，S 是请求状态表切片长度。每个 microbatch 只写其 `[start,stop)` 的连续区域。`MissRows.bind` 在该区域里按下图重解释 int32 视图，内核参数仍是三个连续张量。

```text
int32 slab[max_rows, 2*K+1]
        start*(2K+1)                                  stop*(2K+1)
              |---------- B*K --------|----- B*K -----|---- B ----|
              |  source physical ids  |  target slots |  counts   |
              |      [B,K]           |     [B,K]     |   [B]     |
                 src = g*P + off          dst = d
                 g,off = divmod(src,P)    blk,j = divmod(d,hot_rows)
                 pages[g].ref             hot_base + blk*block_stride + j*row_stride
```

`src` 已经是 resolver 根据请求的逻辑页表得到的物理源行。`slot = request_state_indices[first_request:][req_id_per_token[row]]` 只供请求亲和性路由。它与热槽 d、物理块 g 和请求在当前批内的位置均不同。组长以 microbatch 身份和行区间缓存计划，下一次 forward 丢弃本批旧值。跟随层不得复用前一层的页引用。不同层可有不同热区块步长。

- `hisparse_device_fast_path=true` 时还要有有效设备表和 view，并收到调度器的全上下文驻留证明。仍发射原生 resolver 并在设备端异步断言零 miss。若证明失真，按设备错误隔离 worker。局部热槽命中率 100% 与全上下文可驻留是不同条件，前者仍可能导出空计划。
- `packed` 在不带亲和性的 decode 直接复制连续缓冲，输入 `4B(2K+1)` 字节，避免为拼接再发算子。有亲和性时一次合并 B 个请求号及 S 个槽，混合 int64 会提升宽度。prefill 按源行、目标行、mask 快照过滤并排除 null block。D2H 完成后 CPU 才可读取。每线程缓存最多 128 KiB pinned scratch，强制大包模式的超额分配只在当次使用。
- `compact` 沿用 GPU 动态筛选和主机列表。小 miss 比例时返回字节少，动态形状和 `nonzero` 可能引发额外同步。`auto` 按输入计划大小在 128 KiB 处分流，超过阈值走 compact。该阈值尚未经过现场调优。例如 B=8、K=128、每行 4 个 miss、无亲和性时，packed 是 8224 B，compact 的有效结果是 256 B。比较同步与计算节省能否抵消 7968 B 的增量。有效结果字节不包含中间算子和同步开销。
- 当前步没有候选镜像时不复制 slot mapping。存在候选时仍异步回读实际槽并与调度候选求交。驻留增量 H2D、冷读计划 D2H 和真实写槽验证仍存在。不能在没有 residency 证明的情况下把零 miss 当作常量，也不能将一次打包写成零同步。


## 4　详细设计

### 写回、封页与回收

```mermaid
stateDiagram-v2
    [*] --> Reserved: begin_write
    Reserved --> Written: write_blocks / wait
    Written --> Tail: partial / private
    Tail --> Tail: append
    Tail --> Sealing: full
    Written --> Sealed: commit
    Sealing --> Sealed: poll / commit
    Sealing --> Failed: seal error
    Sealed --> Shared: publish or identical
    Sealed --> Private: different or decode
    Shared --> Retired: last user
    Private --> Retired: last user
    Tail --> Retired: last user
    Retired --> [*]: leases drained
    Failed --> Retired: safe cleanup
    Failed --> Quarantine: DMA not drained
```

1. `start_step` 先按当前 request_ids 展开候选。上一步写事件和释放队列仍须处理。旧块释放先于重用同一编号的 CoW 和新绑定。`_select_written_row_mirrors` 只接受实际写入区间。`mirror` 将新行归并成每个目标块的一组更新。CoW 保留其他用户的旧页。
2. 直接提交时，`begin_write` 预留窗口，`write_blocks` 提交 D2H，完成后才提交对象。提交成功才用 `ObjectRef` 替换映射并更新有效位。启用私有尾页时，先把新增行和有效位保存在有界尾页。读路径可读已完成的私有行。尾页物化为不可变对象和目录发布是两个独立时刻。
3. 冲突发生在已有同键 manifest、当前请求刚把 3+1 行写满且后台封页尚未完成时。`PrivateTail.complete` 只说明行已齐。`PrefixWorker._matches_local` 遇到完整私有尾页时先 `guard.poll_seals(drain=True)`，再读当前 `local.ref.digest/size`。大小、主 KV 和 Indexer 必须一致。差异保留私有，失败不公开。当前 drain 可能等待同 worker 其他排队封页，需计入发布尾延迟。没有把等待移到每次 decode。
4. `Page.users` 追踪物理页表的共享用户。`LogicalRef` 保护对象逻辑存活，`ReadLease` 保护具体读视图。最后一个用户释放后仍需确认封页和传输结束。`enqueued_counts` 给出预期参与 worker 数，所有 `completed_counts` 到齐才能释放设备租约。主机同步、可驱逐和可发布还依赖请求当前状态、活跃尾部与可读条件。
5. 正常读取失败清空共享热槽身份并中止本次消费。DMA 无法排空时 `TransferGuard` 保留待写对象，拒绝后续工作，交由现场隔离恢复。禁止把超时当完成或提前把目的区间分配给其他请求。

### CUDA Graph 切分

| 入口 | 条件 | 随回放更新的内容 |
|---|---|---|
| 原生 pinned | 上游原有支持范围 | 保留原生 resolver、热槽与 gather |
| 外部 eager | 默认，单 CUDA rank、MLA、无 speculative | 全流程由每步当前元数据驱动 |
| 通用 `DeepseekV2ForCausalLM`、`DeepseekV3ForCausalLM` | 内建类型、有 `index_topk`，`VLLM_COMPILE`，标准 Dynamo 切分点，关闭 breakable 和两种融合 | `sparse_attn_indexer`、`unified_mla_kv_cache_update`、`unified_mla_attention_with_output` 在未捕获区执行，前后纯计算段可回放 |
| 专用 `DeepseekV32ForCausalLM` | 内建 CUDA 模型、有 `index_topk`，breakable 开，编译模式 NONE，图模式 PIECEWISE | 外部源把 MLA 更新移入已有 `_sparse_indexer_and_attn` 的 eager break。重新取当前批次、有效行和槽，写入一次，调用 `finish_kv_update`。零行跳过，尾部输出清零。融合 Indexer 仍依赖持久槽表 |
| 已驻留窗口 | `DeviceRowPlan`，同设备、固定基址和形状、相同编码、行连续 | 图外建立引用和工作区，图内读取可变计数、行号和映射；每次可选择不同的行。只在验收探针中接通这一设备路径 |

两种模型的外部图路径都要求显式 `hisparse_graph_mode=piecewise`，禁用 DBO、模型类替换、Inductor graph partition 和多 rank。`enforce_eager=false`。外部全图、混合 FULL 桶和未经支持的模型组合拒绝启动。捕获期间检测到主机导出、gather 或 mirror 会抛错。策略校验与 CPU 回调重放无法证明真实 GPU 回放正确，现场必须检查最终生效的图桶、流、当前有效行、槽更新和 Indexer 内容。

```mermaid
sequenceDiagram
    participant P as 捕获的前段
    participant E as 未捕获的回调
    participant W as 本步 worker
    participant G as 设备热槽
    participant T as 捕获的后段
    P->>E: Q、KV、当前输出缓冲
    W->>E: metadata、slot_mapping、有效行
    E->>G: 更新实际 KV 行
    E->>W: resolver 缺行计划
    W->>G: 必要的 host 或 direct 读取
    G-->>E: 本层就绪
    E->>T: attention 输出
```

### 设备内计划接口与错误语义

```python
from hisparse_onload.device_plan import DeviceRowPlan

plan = DeviceRowPlan(src, dst, rows.source, rows.destination, rows.counts,
                     row_map=block_map, map_block_rows=64, logical_base=64)
# capture / replay
plan.run()
plan.mask_attention_(attn_idx)
# outside capture, after stream ordering
plan.check()
```

输入 `src/dst` 是同 dtype 的二维行张量或具有物理块步长的三维张量，单行最多 65536 字节。控制张量是连续 int32/int64。有效源行 x 先减去 `logical_base`。映射模式取 `q,r = divmod(x-base,map_block_rows)`，物理行为 `row_map[q]*map_block_rows+r`；连续模式直接用 `x-base`。目标 d 用目标视图自身的行与块步长换算。禁止目标区与来源、映射或计划区重叠。

| 内核 | 输入与处理 | 输出 |
|---|---|---|
| `_clear` | 只清理本轮有效目标的 owner 项 | 目标所有者初值 -1 |
| `_validate` | 校验 count、逻辑边界、映射和目标。原子交换目标所有者，相同源重复允许，不同源竞争报错 | 唯一写入者位置、累计设备错误位 |
| `_copy` | 前一内核整组成功才按所有者搬移 | 数据和完整保护区，失败不产生部分新值 |
| `_mask` | 对支持 -1 的消费者，在失败时屏蔽本批索引 | 健康时保留原索引，失败时禁止提交输出 |

状态位为 1 非法数量、2 源越界、4 无绑定、8 目标越界、16 目标冲突，可组合。`run` 返回借用的设备状态。`check` 只在图外读取，失败必须丢弃结果，排空所有消费流后才可 `reset`。每个计划单流有序使用，并发流需独立计划或显式依赖。图存活期间保持所有地址有效，重放前更新内容并建立流依赖。工作区为 `4*(目标行数+1)` 字节。额外的校验、原子与内核发射都有成本。它不负责远端取数、读租约或缓存替换。仅在整个源区间已预绑定时才可省去主机行计划。

### 代码审阅入口

| 关注点 | 固定提交或仓内源码 |
|---|---|
| 配置和执行边界 | [source_config.py](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/source_config.py) · [graph_policy.py](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/graph_policy.py) |
| 层适配与元数据 | [source.py](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/source.py) · [runtime.py](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/runtime.py#L987) · [plan_export.py](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/plan_export.py) |
| 写入与共享 | [external_source.py](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/external_source.py) · [external_prefix.py](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/v1/hisparse/external_prefix.py#L360) |
| 调度与执行 | [connector.py](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py) · [worker.py](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/distributed/kv_transfer/kv_connector/v1/hisparse/worker.py) · [V3.2 attention](https://github.com/bitianyuan123/vllm/blob/2f33941603bd79ea542be621f704d76238fe2533/vllm/models/deepseek_v32/attention.py#L585) |
| 共享算子与验证 | [设备计划](../../hisparse_onload/device_plan.py) · [Triton](../../hisparse_onload/_device_plan_kernels.py) · [回放探针](../../onload_tests/device_plan_probe.py) · [元数据探针](../../onload_tests/vllm_plan_probe.py) |

## 5　验证状态与推广边界

[开发机记录](r9-local-results.jsonl)中的 CPU 测试使用单线程计算库、禁用全局 pytest conftest 的源码环境和进程内 KV。B089 直接载入对应 Python SDK，主线用与目标版本相同的页存储实现。两次执行共享同一组用例，禁止把两次通过数相加。用完整移植补丁从原始 vLLM 基点 `9d96fcd576` 在独立索引执行 `git apply --check --cached` 后再应用并运行测试，原树和现场分支都保持独立。

| 检查 | 结果 | 边界 |
|---|---|---|
| 同一既有前缀，3+1 行异步封页 | R8 复现 `PrivateTail.digest` 异常，单独加入封页修复后通过 | 比较同内容和不同内容，核对引用释放 |
| 新分支主线与 B089 | 每版 428 通过，11 子测试通过，2 项已有 XFAIL | 草稿层测试替身缺 `max_swap_rows`，上游 #64240。未启用投机解码 |
| 移植至 `185ea34ad6`、`e57cd7a034` | 每个快照 431 通过，11 子测试通过，同 2 项 XFAIL | 源码 CPU 测试，未编译整个 vLLM CUDA 发行包 |
| 共享库相关回归 | 58 通过、27 子测试通过、2 跳过 | 使用本地 UMDK 头文件和 C 测试替身。跳过 CUDA Graph 及异步 D2H |
| 设备内核 | Triton 3.9，sm_89 运行 16 次离线编译检查，解释器 6 通过、1 个真 GPU 跳过 | 四个内核，含映射、int32/64、584/1152 字节拷贝。编译成功只证明可生成目标代码 |
| 元数据探针 | 3 组形状 × 亲和性开关 × 3 策略共 18 组 CPU 一致 | 比较原始 compaction、物理行列表和设备计划 CPU 参考结果。未测 GPU p99 |
| 静态检查 | vLLM pre-commit、Ruff、ty、Markdown 和未用代码检查通过 | 共享库新增 Python 文件独立执行 Ruff 和差异检查 |

建议向社区分开讨论封页正确性、实际恢复组、行来源协议和受限图路径。设备计划先保留在框架外部，结合现场相同轨迹的同步次数、传输字节和尾延迟决定是否接入生产。原生路径的性能约束包含无额外同步和内核发射。外部路径当前存在主机参与及设备断言开销，不能据 CPU 结果宣称已满足原生预算。未来若要让多个 connector 各提供同一段的不同组，需要明确按组一次性采纳、原子失败、租约取消和调度端共同前缀的协议。跨 worker 拆分发布、通用 FULL CUDA Graph、真实双机直写与整模时延验收尚未完成。
