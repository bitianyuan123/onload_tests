# R9　精准读取与内容校验

> 本轮只验收 URMA 主存中转时，请使用[更新后的现场任务](r9-staged-field.md)和[合批与缓存设计](r9-staged-design.md)。

[现场任务](r9-exact-field.md) · [框架兼容改造](residency-r9-design.md) · [生态与读放大回放](hisparse-ecosystem-read-design.md)

## 需求分析与根因

A 为推理节点，B 为历史 KV 所在节点。长上下文并发 decode 在 A 的 DRAM 不足时仍要完成本步 attention。最优化目标是在给定内存上限和正确性约束下减少暴露给消费者的等待。先独立测冷源读取量，再按实测判断能否用少量多读换取更少的提交、等待和校验。

| 发生点 | 放大机制 | 应对 |
|---|---|---|
| 框架 | TopK 中有命中、重复、无效位置。同一源可扇出到不同目的 | 先求真实缺行，按不可变源对所有物理段求并集。保留目的清单，不改原生槽和注意力索引 |
| 元数据 | 把每行建成对象会增加目录、租约和发布负担。每行 SHA-256 需要额外 32 B 和编码 | 页级 manifest，角色对象级保活。本地行地址计算，校验和取数分开决策 |
| 校验 | 旧无表对象只能整页验。带表对象扩到完整校验块。C4 的 scale 比校验块小 | 在受信、不可变、易失的内存池中显式选择按原始字节段读。旧对象保留原有保证 |
| 规划 | 区间上限迫使补洞，成本阈值再触发整读。自动热页准入和读改写也可能整读 | 严格区间策略保留所有真实空隙，与按成本合并的 auto 独立。把尾页写回和读分开量 |
| 后端 | 同键反复定位、分轮读取、整页副本、落盘回填、紧凑拼接 | 同键多区间，owner 提示或快照，记录原生调用、实际物化和额外复制 |
| 设备 | 分散目的增加 WR 数，源段聚合受 SGE 和目标连续性约束。RH2D 写量小仍可能在 B 整读 | 独立核对 B 读、链路、A 目标和等待。门铃、CQE 和端口流量以硬件证据为准 |

[R4 现场](residency-r4-review-and-r5.md)中，运行 4 按冷行计 SDK 物化约 13.85×。运行 6 的直通目标写量为 1×，触达对象逻辑体积比为 180.74×，没有 B 的物化证据。R4 四个 staged 计时轮的 `read_checksum_ns / (read_native_ns + read_checksum_ns)` 分别为 2.07%、1.02%、2.99%、1.05%。该比例不代表端到端收益。校验的重要间接成本在于校验表、对齐和回退。

## 实现思路

写入和读取各有一个独立的选择。默认维持 strict + page。`HISPARSE_INTEGRITY_MODE` 决定新对象格式、局部内容的验证条件，`HISPARSE_READ_POLICY` 决定物理段如何聚合。先不改变框架或公开后端接口。用同一 SDK 的引用与租约协议对接两个 DataSystem 基线和 Mooncake。

```mermaid
flowchart TB
  A[Resolver] --> B[MissingRows]
  M[Manifest] --> R[ObjectRef]
  B --> S[Physical spans]
  R --> V[Integrity mode]
  V --> G[Read granularity]
  S --> P[ReadPolicy]
  G --> P
  P --> D[DataSystem]
  P --> C[Mooncake]
  D --> L[Lease + coverage]
  C --> L
  L --> T[RangeMap]
  T --> H[Staged H2D]
  T --> W[RH2D WRITE]
  W --> E[Visibility]
  H --> E
```

共用不变量为授权域、不可变对象身份、版本与读保护、偏移边界、精确长度、完整覆盖、目的槽代次及设备完成。新格式对受信内存的局部读不承诺发现提交后静默损坏；要求检测此类错误时使用 strict 或保留端到端独立校验。一个来源的 SHA 值不能证明最终设备目的地址和内容正确。


### 算例、成本和读放大的分母

对每次请求先去掉 HBM 命中、空项与无效位置，单独处理未封页尾行和已命中的 A 端 DRAM。对剩余缺行保留每个目的地，在同一授权域和一次可合并的计划内按不可变对象求物理区间并集。计量采用以下定义。

| 符号 | 定义 | 用法 |
|---|---|---|
| U | 本步各对象有效源区间去重字节，跨目的扇出只算一次 | 受控探针 `unique_source_bytes` |
| R | 各次冷取数组内去重字节之和 | `read_sparse_raw_cold_bytes` 或 `owner_raw_cold_bytes`。跨组重复、窗口拆批可能使 R > U |
| P | 计划从冷源读取的字节 | `read_sparse_planned_bytes` 或 `owner_planned_bytes`。P/R 度量规划放大 |
| M | 本次新物化的字节 | staged 统计 SDK，required 统计 B 的 `owner_materialized_bytes`。搭乘在途读可能使 M < P |
| D | 各目的的有效写入量 | `read_selected_bytes`。扇出时 D 可以大于 U |
| W | 实际链路字节 | 来自设备、端口计数和协议跟踪。与 M、D 分开报告 |

全未命中、无并发合并、无显式预取的单组试验中，希望 U = R = P = M。应用侧放大可分解为 `M/U = (R/U) × (P/R) × (M/P)`。分母为零时不报比率。页表、索引、授权、写确认、尾页读改写均另记。正式回放中未采集的计数不能当作零流量，页模式的 staged 不进入稀疏规划器。跨进程和非同一租约的重复流量需要靠轨迹关联。

* 线性页每行 1,152 B，每个对象 64 行，4 个对象各选第 2、59 行。整读 294,912 B，所需 9,216 B，32×。按 576 B 校验块恰好也能读到 1×。此处换校验协议的直接好处是减少索引，不再节省数据字节。
* C4 源页 37,440 B。value 位于 `[0,36864)`，scale 位于 `[36864,37376)`，末尾 64 B 为 padding。选择 16 行时，value 9,216 B 加 scale 128 B 共 9,344 B。仅按 value 作分母为 4.0625×，实际同时消费两段时为 4.00685×。每隔 4 行读一行时，默认上限 8 的 auto 可能回到整页。strict 配 576 B 块和 exact 为 9,792 B、17 段，standard 配 exact 为 9,344 B、32 段。若只合并相距 24 B 的 scale，读取 9,704 B、17 段。最后 448 B 的节省需要和小段数量一起评价。
* 576 B 分块的 C4 页有 65 个摘要，原始索引 2,080 B，Base64 2,776 B。数据对象保持一个版本。`data3` 的分块表为零，整对象摘要、操作身份、布局和保活记录仍存在。写入确认额外读取 37,440 B，若每次比整页省 28,096 B，单按字节、相同代价且不计缓存和写元数据，需要至少两次这样的读取才能摊回。若每次仅比严格分块少读 448 B，要 84 次。A、B、网卡实际代价不同，不能据此直接判时延。

决策的近似模型为 `T = T定位 + T排队 + N批 × t提交 + N段 × t描述 + 字节数 / 有效带宽 + T校验 + T重排 + T可见`。有流水时沿关键路径取暴露时间。测同一负载下增加一段所增加的服务时间，再乘有效带宽，得到可容忍间隙字节。`auto` 使用整数阈值，packed 以 SGE 成本、非 packed 以额外区间成本估计。先合并低于阈值的间隙，再保留最大的间隙以满足段数上限，比较总成本、峰值窗口和整读比例。`exact` 不应用这些启发式。没有在线自学习或硬件自调参，实际阈值由独立轨迹校准。

## 实现设计

### 元数据、所有权和共享

| 生命周期 | 保存位置与内容 | 更新与约束 |
|---|---|---|
| 写入 | 写者持有 `op_id`、大小、对象摘要和可选分块表。数据与收据分离 | 同操作重试必须使用相同数据、格式和域。格式变化要重建对象和 manifest |
| 前缀准入 | `PageSchema` 描述布局、角色、模型与 TP 兼容性。前缀键解析到完整页 manifest，再取 `role → ObjectRef` | `resolve` 只查已发布前缀。`retain` 或 `retain_group` 取得逻辑保活，`AdmittedPrefix` 持有授权范围，逐层读取不重新解析公共前缀 |
| 每步每层 | 框架驻留表、逻辑页索引、行号、目标槽及代次 | 仅对真实 miss 编译地址。私有新页替换请求自己的映射。不同调用者对同一共享前缀各自持有引用 |
| 位置与版本 | DataSystem worker 可缓存有限的 owner 提示。Mooncake 客户端可缓存受限的原生位置快照 | 提示或快照只减少重复定位。鉴权、对象版本、源读保护、完成和目的授权仍要执行。不能在框架存放可重用的裸远端地址 |
| 一次物化 | `ReadLease.view` 对应原始 `ranges` 的紧凑拼接，独立租约引用同一在途结果 | 同进程同作用域才可复用。每个使用者单独释放。完成不明时保留缓冲区和目标区间，禁止重用 |

不把每个 token、每个 scale 或每个 SGE 升级成目录键。逻辑页可以有多个层、TP 分片、角色对象。每个角色在物化时独立选段，只有完整前缀页可对外发布。多个请求可以经同一 manifest 获得同一不可变版本；多进程只共享后端明确定义的引用和版本语义。Python 进程内的引用计数、读合并和缓存不能替代跨进程协调。Mooncake 适配器的逻辑持有与删除保护受当前客户端作用域限制，跨机删除需外部分布式所有权协议或等所有消费者退出后离线清理。

`ObjectRef(key, size, digest, durable, op_id, chunk_bytes, chunk_digests)` 仍可序列化。`_binding` 是本地派生值。新键形式为 `hs1.<域摘要>.m.data3.<操作摘要>.<长度>.<内容摘要>`，操作和内容均以 SHA-256 绑定。计数、版本和授权均不能由字节摘要替代。若只读区间、不能接受静默损坏又不能携带分块校验材料，应保持严格整读，或引入经评审、能按区间提供完整性证据的后端。当前没有实现这种独立证明。

### 写入时序与可见性

```mermaid
sequenceDiagram
    participant F as Framework
    participant T as PageTransfer
    participant S as Store
    participant B as Owner
    F->>T: mirror / seal(rows)
    T->>S: begin_write(size)
    S-->>T: window
    T->>T: write_blocks + wait
    T->>S: commit(op_id)
    S->>B: intent NX + payload NX
    opt data3
        S->>B: get_commit_buffers / get_read_only_buffers
        B-->>S: immutable bytes
        S->>S: size + digest
    end
    S->>B: receipt if configured
    S-->>F: ObjectRef
    F->>F: replace Page + update valid
    opt complete reusable prefix
        F->>S: publish_manifest(roles)
    end
```

窗口只承载字节。`commit` 成功后新版本才能替换页表，`publish_manifest` 决定跨请求可见性。私有尾页可延后到封页，异步完成要先对账，禁止把尚在写入的槽作为远端准备完成的对象。现有 NX 成功返回可能包含同键已存在，`data3` 在发布前按写端窗口与 64 MiB 批次上限读取整对象确认，单个超大对象必须单独读。失败时不发新收据。私有数据充当收据的路径在结果不明或交接时也要确认。记录 `write_confirm_calls/bytes/ns`，确认属于写入端开销，不能再次加到包含它的 `write_owner_ns`。若写端在异机，确认可能跨网络，应优先测量。后续只有后端原子返回可验证的创建结果或既有对象身份时才可省下这次读回。

### Decode 执行与寻址

```mermaid
flowchart TB
    P[token p] --> I[page / row]
    I --> R[ref + layout]
    R --> V[value span]
    R --> S[scale span]
    V --> U[union]
    S --> U
    U --> Q[align / merge]
    Q --> L[lease.ranges]
    L --> M[RangeMap]
    M --> O[compact offsets]
    J[slot j] --> T[dst offsets]
    O --> C[copy]
    T --> C
    C --> A[attention]
```

1. 准入一次，进入各步各层。框架解析 HBM 驻留、有效行和目标代次，排除已有命中。`page, row = divmod(p, B)`。`B` 是布局字段，64 只用于示例。角色可由压缩后的逻辑坐标确定，不能再次对物理槽号做同一转换。
2. 每个段求 `start = object_page * page_bytes + segment.offset + row * segment.stride`，取 `segment.length`。单页对象的 `object_page=0`。目的块和槽由框架分配。C4 目标为 `584*j` 和 `584*j+576`。MHA 双平面分别按 K/V 的布局编译，两个独立对象不可跨键合并。
3. 按同一版本合并重复和相邻字节，保留目的列表。`standard + exact` 的精度是字节。`strict + data2` 必须扩到覆盖的校验块再合并。按原始区间顺序组装租约。若原始偏移 `x` 落在第 i 段，紧凑偏移为 `Σ length[0:i] + x - start[i]`。缺段、越界、短读或目的重叠冲突在提交前失败。
4. staged 使用 `lease.view + compact_offset`，原目标行不变。RH2D 在 B 将源地址投影到同一份紧凑视图，再写 A 的授权子区间。成功后建立设备流可见性才允许 attention。失败不得消费已部分写入的目标。以原生框架的槽回滚、失效和错误传播作为最后一道保护。
5. 写入本层新增 KV 行，按框架的尾页和封页策略更新私有状态。重复以上过程。推测预取是可选优化，`exact` 不触发 `PageTransfer` 整页预取或自动热页提升。其他调用者显式执行 SDK 整页 GET 仍会产生整读。没有自动镜像 RH2D 结果到 A 的 DRAM。


## 详细设计

### 配置、格式和兼容矩阵

| 参数 | 取值 | 解释 |
|---|---|---|
| `HISPARSE_INTEGRITY_MODE` | `strict/0`、`standard/1`、`sample/2` | 默认 0。显式 `integrity_mode` 取字符串。1、2 仅限允许信任提交后内存和传输的易失对象 |
| `HISPARSE_INTEGRITY_SAMPLE_BPS` | 1 到 10000，默认 100 | 按操作摘要前 16 位十六进制数对 10000 取模，低于阈值的对象整读。固定对象每次一致，重复操作名会相关。抽查不等同于逐次验证 |
| `HISPARSE_SPARSE_CHUNK_BYTES`、`HISPARSE_CHUNK_INDEX_MAX_BPS` | 字节、万分比 | 仅 strict。写入时可在预算内放大校验块或退回无表对象。读取以实际引用为准 |
| `HISPARSE_READ_POLICY` | `page/0`、`sparse/1`、`auto/2`、`exact/3` | 默认 0。1 可设间隙和段上限，2 再比较成本，3 保持校验允许的最小并集。3 只配显式 staged 或 required |
| `HISPARSE_PACKED_INTERVALS` | 0 或 1 | DataSystem 的同键多段提交。1 需要 Python、绑定、两端 worker 都支持。Mooncake 使用其原生 ranges 能力 |
| `HISPARSE_READ_MAX_RANGES`、`HISPARSE_READ_MAX_PERCENT` | 默认 8、65 | 段数、允许相对整页成本。不是 exact 的截断阈值 |
| `HISPARSE_READ_MERGE_GAP_BYTES`、`HISPARSE_READ_FIXED_COST_BYTES`、`HISPARSE_READ_RANGE_COST_BYTES`、`HISPARSE_READ_SGE_COST_BYTES` | 非负字节 | gap 为显式合并距离，另三项分别估计固定成本、按调用分轮的边际成本、同批段的边际成本。按链路分别校准 |
| `rh2d_multirail.device_gather_limit`、`HISPARSE_DIRECT_DEPTH` | 1 至 64、1 | 设备批读协议。并发度由队列、连接和批内 WR 控制。旧逐对象 provider 不具备 exact 能力 |

| 现有对象 | 默认 SDK 和 strict | standard / sample | 上层 exact |
|---|---|---|---|
| `data` | 整页校验 | 整页校验 | 缺少可局部读取能力，拒绝 |
| `data2` | 分块校验 | 分块校验 | 在已对齐段上保留空隙。所选校验块若覆盖全页则整页校验 |
| `data3` | 整页校验 | 未抽中时按字节读，整读取完整摘要 | standard 可按字节读。sample 命中显式整验。strict 读取该对象需使用允许整读的策略 |

上表针对 R9 SDK。R8 worker 的 packed 路径不识别 `data3`，旧 SDK 不承诺能解析新键。回滚时先停新格式写入，排空在途请求，保留 R9 读者处理旧会话，再在独立命名空间用旧协议重建。禁止换前缀标签、覆盖已发布对象或仅修改 manifest 来降级。任何会话中需要严格校验时先用严格策略重新读取源，排除历史上以较低保证物化的缓存。

### 组件间字段与处理过程

| 调用方 → API | 输入 | 处理 | 输出与下游 |
|---|---|---|---|
| 框架 → `admit_prefix` / `retain_group` | 源和目标 schema、连续前缀键、消费设备 | 核对角色集合、布局兼容性和引用，选择可用前缀并保活 | `AdmittedPrefix.reference(page,role) → ObjectRef` |
| 框架 → `AdmittedPrefix.gather` | `MissingRows(page,role,pairs)`、各角色设备张量 | 将页内行与目的槽匹配到同一版引用，过滤空请求 | `(ref,dst,src_layout,dst_layout,pairs)` |
| `PageTransfer` → `compile_spans` | 两侧布局、行对、源大小与目的上界 | 校验行、角色、边界和目的冲突 | `(source_offset,destination_offset,length)` |
| `acquire_staged` 或 B 的 `_owner_requests` → `choose_ranges` | 源段、`ref`、策略、`sparse_read_granularity(ref)` | 按实际能力对齐、合并。exact 同源求并集，auto 考虑额外空间 | 每个引用的 `(offset,length)[]` |
| SDK → `acquire_sparse_reads` | `[(ref,ranges)]` | 检查引用和授权，归一化，预留窗口，共享在途读取，提交后端 | `(leases,stats)`。`leases[i]` 独立释放。直接调用 SDK 应检查实际 `ranges`，精准保证由上层策略执行 |
| SDK → `KVClient.read_intervals` 或 Mooncake ranges | `(key,offset,length)[]` | 定位、按键或批次分组、读取，恢复原顺序 | 只读 view、调用数、每段长度或经后端核验的紧凑总长 |
| staged → `RangeMap`、`gather_rows` | `lease.ranges`、原始 spans、实际 view 长度 | 先验证覆盖，复用本次提交的地址计划，映射到紧凑源；按目的重排和复制 | 保持原始槽位，完成后释放源。使用 packed H2D 时独立核对拷贝字节 |
| RH2D → `gather_device_batch` / `OwnerGatherService` | `key,size,digest,spans`、目标授权、策略、连接列表 | 校验并固定对象，B 获取紧凑源，注册，生成 WR，处理 CQE 并回执 | 完成字节、分段计时、B 读量和可见性。合同不一致时拒绝 |
| 写者 → `begin_write / write_blocks / commit` | 操作 ID、有效行、设备行及基页 | 预留窗口、异步写字节并等待，NX 确认，生成引用 | 封页后替换逻辑页，公共页另行发布。按实际调用者区分框架镜像、尾页与 SDK 提交 |

```mermaid
sequenceDiagram
    participant A as A / PageTransfer
    participant G as B / OwnerGatherService
    participant K as Store
    participant D as A / GPU
    alt staged
        A->>K: acquire_sparse_reads(ref,ranges)
        K-->>A: view + ranges
        A->>D: gather_rows(mapped spans)
        D-->>A: visible
        A->>K: release
    else required
        A->>G: v2 + refs + spans + grant
        G->>G: match / claim / authorize
        G->>K: acquire_sparse_reads
        K-->>G: compact leases
        G->>D: WRITE / SGE
        D-->>G: completions
        G->>K: release after drain
        G-->>A: bytes + counters
        A->>D: visibility fence
    end
```

### 对象和完成状态

```mermaid
classDiagram
    class AdmittedPrefix {
        reference(page, role)
        gather(misses, destinations)
    }
    class PageTransfer {
        read_policy
        gather_batch(items)
    }
    class HiSparseStore {
        integrity_mode
        sparse_read_granularity(ref)
        acquire_sparse_reads(items)
    }
    class ReadLease {
        view
        ranges
        release()
    }
    class OwnerGatherService {
        gather_device_batch(request)
    }
    AdmittedPrefix --> PageTransfer
    AdmittedPrefix --> ObjectRef
    PageTransfer --> ReadPolicy
    PageTransfer --> HiSparseStore
    HiSparseStore --> ReadLease
    HiSparseStore ..> ObjectRef : validate
    HiSparseStore ..> OwnerGatherService : provider
    OwnerGatherService --> HiSparseStore : owner
```

```mermaid
stateDiagram-v2
    [*] --> Planned
    Planned --> Reserved : budget
    Reserved --> Readable : coverage
    Reserved --> Released : pre-submit failure
    Readable --> Submitted : DMA
    Submitted --> Visible : drain + fence
    Submitted --> Quarantined : unknown
    Visible --> Released : last user
    Quarantined --> Released : confirmed drain
    Released --> [*]
```

状态图表示资源何时允许复用。处于隔离状态的目的不能视为命中。即使网络已完成，仍须等消费流看见写入，才能提交对应注意力。代码没有为所有驱动实现通用的故障恢复器，可信排空或进程恢复由现场后端提供。

### 实现边界、并发与恢复

**DataSystem B089 与主线。** 共享实现见 [page_store.py](../../hisparse_onload/page_store.py)，两个 SDK 各保留其存在性查询方式。Python 识别两种内存键，worker 只扩展合法键解析。沿用现有 packed v1 RPC、长度和版本检查，每键单段默认走普通 ReadIntervals。当前 R9 支持同时开启 `HISPARSE_PACKED_INTERVALS=1 HISPARSE_PACKED_SINGLETONS=1` 让全单段批也进入 packed，详见[读路径与计量](r9-decode-read.md)。位置提示与完整副本分开。一次原生调用可以包含多个键，跨分区仍可能拆成多个元数据 RPC。单键超过 256 段或多段超过 64 MiB 时按原有空隙切批，批总数还受 10,000 段限制。分批允许多次定位和读保护，不能承诺全程只有一把原生锁。

**空间。** 顺序拆批时保留紧凑结果，复用当前分片临时空间，按最大分片预留。512 个相隔一字节的单字节段需要 512 + 256 B，两个原生批次，一个最终视图。`sparse_split_bytes` 已含于 `sparse_copy_bytes`。未开启 packed 的分轮拼装还要计入分散源。B 端对授权预算独立保守检查。SDK 窗口是逻辑物化预算，进程 RSS 还包括原生 SHM、队列、注册区和元数据。容量不足时可在提交前拆分独立需求，单项不足则显式拒绝，不补洞也不扩大本地池。

**并发。** 每次批读内部按不可变引用和同一份区间元组复用规范化结果与哈希，不缓存可变列表。`_ReadPool` 在短锁内预留、增加使用者，锁外执行网络操作。每个调用者取得独立 view。最后一个使用者释放窗口，私有请求的活动计数单独扣除。`RangeMap` 按同一作用域、同一实际覆盖复用。紧凑源和编译好的目的范围只属于当前提交。对齐或校验失败在拷贝之前释放整批。异步提交后的不确定失败保留资源直至可信排空。未新增轮询、后台常驻线程或全局 token 热表。

**Mooncake。** [适配层](../../hisparse_onload/mooncake.py)采用原生 `get_into_ranges`，有快照时用 `get_into_ranges_from_snapshot`。对已授权键集排序复用快照，地址数组保持原始次序。返回长度与窗口必须完全满足请求，写确认使用独立缓冲。单键 600 段的单次原生提交在模拟客户端验证，不能将其解释为 600 个物理 SGE 共用一个 WR。真实 TCP 证据见验证记录。B 的注册绑定和设备授权沿用[传输后端](mooncake-transports.md)，不修改 Mooncake 原生协议。

**RH2D。** 旧 strict 且非 exact 的 owner 消息沿用 v1。新策略使用 v2，比较 `integrity`、抽样率和 `read_policy` 完整签名，B 再核对实际 SDK 策略。连接共享一次已授权的源绑定，各授权和设备消费者保持独立。相邻目标可聚合 SGE，受连接能力与 WR 大小约束；不连续目标仍需独立描述。按实际完成长度、状态及连接核对 CQE，关联目标区间。接收端必须核对 `owner_verified_bytes + owner_exact_bytes = owner_materialized_bytes`。若未收到明确终态，保留失败上下文，不自动回退和重发。GPU 可见性和设备保护字节必须单独验证。旧 provider 只支持整页时禁止宣称精准 RH2D。

**部署与观测。** 本次只在独立 R9 工作树开发。没有改线上验收分支、框架模型代码、驱动或内核。strict 是默认，不切换现有存量对象。`read_checksum_ns` 仍沿用历史计时边界，含响应检查、view 装配和验证，不能解释成纯摘要耗时。`read_exact_bytes` 是无需分块摘要的局部物化字节，auto 合并也可能计入。是否真正精准要看 `P/R`、实际物化、后端计数及最终设备内容。

[开发机验证与版本](r9-exact-results.md) · [98 组原始回放](r9-exact-reads.csv) · [现场 agent 完整任务](r9-exact-field.md)
