# HiSparse 在本地与远端 DataSystem 上的多步回载

**开发与验收范围**　[代码 66a6b87](https://github.com/bitianyuan123/onload_tests/commit/66a6b874cbc89f159358dae812300a71f9958643) · [归档 01 复核](lab-archive-01.md) · [本地验证数据](lab-worker-validation.json) · [现场执行任务](lab-direct-field.md) · [初版协议与 UMDK 源码依据](lab-metadata-registered-reads.md)

## 1　需求分析与已有证据

长上下文并发推理中，A 的 HBM 只能保留热行，A 的主存也可能存不下全体请求的历史 KV。让 B 保管冷页，同时避免每层按页同步查询远端。按相同选择序列、相同热槽、相同注意力输出比较以下部署。主指标为持续 decode 的含写回整步 p99、请求结束排空和各端 CPU 成本。历史写入、首次授权、回收及容量另计。

| 场景 | 读时执行 | 要回答的问题 |
|---|---|---|
| `hbm` | 全历史 HBM 直接 attention | 当前回放中除回载以外的时间下限受哪些因素影响 |
| `native` | 框架持有完整 pinned 历史，Lab 原始 CUDA resolve 和 copy | 现有 GPU 直读主存的代价。`pinned` 与 `mapped` 是共享算子对照 |
| `local` | A 的 DataSystem 只读租约表 → 精准 CPU pack → pinned slab → GPU | 取消重复 SDK 获取后还剩多少本机搬运、索引和同步开销 |
| `read` 或 `write` | B 已授权页 → URMA → A 的同一块 CUDA pinned slab → GPU | 单边拉取与 owner 聚合推送谁更适合本轮缺行分布 |

`read`、`write` 是同一个远端场景的两种取数实现。文中 WRITE 表示 B 往 A 写回载数据。新增 KV 持久化走独立的镜像和封页流程。本分支只研究经 A 主存中转的 staged 路径。

### 原现场结果能说明什么

| 归档 01 的关键证据 | 对设计的影响 |
|---|---|
| 定点 108 行分散在 28 页。精准读取 63,072 B，整页 1,048,320 B，相差 16.62 倍 | 保留页对象与版本，以行规划传输。只比较实际源位置一致的冷读 |
| 本地整页平均每步 14 次原生 SDK 调用，合计 5.291 ms，单次平均 377.91 µs。PageTransfer 全段 17.596 ms | 同时压缩获取次数、Python 装配、提交与等待。没有逐次调用样本，无法把 3 ms 长尾归因到某把锁 |
| 远端整页的 A 副本数从 0 到 28 | 这个组包含本地命中。判断远端性能要验证 A 副本和端口流量 |
| 定点 READ exact 计划与描述符平均 317.42 µs，取到本地可读平均 233.55 µs | 原生规划、连续数组和预绑定段描述符比只调队列深度更值得先试 |
| 直连组增量写占活跃层工作量的 52.3%～66.9%。连续 READ adaptive 平均每步 1.318 ms，加上写回为 3.982 ms | 对同步提交、异步逐版本、周期检查点、仅末尾封页分别计费。禁止从 p99 直接减去平均写耗时 |

现场原流程已使用真实 CUDA resolver、搬运和 SM89 FlashInfer，直接调用 SourceLayer，绕过了 Worker 的注册、镜像和换入。本轮显式加入这些调用。**当前是单请求、单层的源代码回放**。HS-023 捕获两组真实选择，HS-083 交替回放并按步生成最新行。没有运行 vLLM 调度服务、加载模型权重或采集 128 步独立线上 TopK。全量 HBM 参考数据在所有验证组中都保留，用于正确性检查。该测试不能证明 10 GB 以上 KV 的容量收益、真实 TTFT 或 TPOT。

## 2　实现思路与架构

```mermaid
flowchart TB
  T[HS-083 / C4] --> R[Dsv4Resolve]
  R -->|miss pairs| W[Worker / _swap_rows]
  W --> S[SourceLayer]
  S -->|ObjectRef| P[plan_c4]
  P --> L[LocalSession]
  P --> D[DirectSession]
  B[(B DataSystem)] -->|prepare| O[Owner / arena]
  A[(A DataSystem)] -->|ReadLease| L
  O -->|READ / WRITE| D
  L -->|pack| H[A pinned slab]
  D -->|DMA| H
  H --> G[C4Consumer]
  G --> V[HBM hot slots]
  V --> F[V4 / FlashInfer]
  T -->|append| M[Worker / row mirror]
  M --> S
  S -->|private| X[SnapshotWriter]
  X -->|put| K[(KV object)]
```

[Worker 适配](../../onload_tests/lab_worker.py)沿用 Lab 的源码清单、AST 提取及补丁 overlay。`35beec23` 对应 Lab 的 Worker 源码，`31c9d6cc` 提供本分支使用的 R9 SourceLayer 与计划接口。`45fe4a1` 固定 Lab 脚本、补丁和采样输入。三者职责不同。独立入口只加入个人 Lab 分支，原始轨迹、上游框架仓库和 DataSystem 服务端保持原样。

- **DataSystem 组**通过 `register_kv_caches` 取得 Worker 自己的缓存、索引和 SourceLayer。主机池是 meta tensor，读写绑定同一个 store。最新 C4 行通过保留的设备暂存块写入，避免覆盖活跃热槽。`_swap_rows` 消费当前批次的计划，调用 `private_batch`。完成后清理计划。
- **所有组**在 `--worker` 下经过 V4 的 `_forward_decode`。内存基线保留原始数据通路，不安装 DataSystem connector。CUDA 必须加载两个指定的 Lab 库，CPU 仅用参考选择和 Torch attention。每一步同时核对完整上下文结果、热区字节、索引槽、标签及 LRU。记录实际调用次数、源文件摘要、库摘要和关闭状态。
- **回放边界**由测试夹具装配配置、调度元数据与块表，并把缺行计划注入 Worker。暂不支持 CUDA Graph、进程间并发调度、抢占恢复、多租户设备授权或在线模型服务。GPU 主路径仍将缺行计划导出到 CPU。`native` 组在计时后导出供验证。

### 测试入口与部署边界

[版本表](lab-archive02-versions.md) · [页块和控制流图册](lab-archive02-atlas.md) · [归档 02 性能分析](lab-archive02.md)

```mermaid
flowchart LR
  U[实验人员] --> L[Lab direct02]
  L --> Q[复核归档]
  L --> C[配对回放]
  L --> P[慢步采样]
  C --> H[HBM]
  C --> F[框架 pinned]
  C --> D[本地 DS]
  C --> R[远端 DS]
  P --> X[阶段与符号]
```

**新增同机 owner 对照。** `loop-read` 和 `loop-write` 把 owner 放在 A，与 A 的数据客户端使用两套独立端点、证书和进程。`local` 直接读 A 的共享内存租约。`read/write` 使用 B 持有的页。区分这三条路径后，才能分别评价授权、URMA 栈和跨机传输。`lab_campaign` 的 `local_owner_sessions` 和 `remote_owner_sessions` 分开计数。开发机 CPU 模拟只证明流程与字节正确性。

### 新实现的参数与状态

| 入口 | 输入、装配和输出 | 生命周期及约束 |
|---|---|---|
| `lab_source.source_tree` | 校验两个提交和注入点，`HISPARSE_LAB_HOIST_SHAPE=1` 将热区容量读取移到遍历前，仍逐对校验 | 只在本次受控加载生效。改为 0 恢复原逻辑，不修改 vLLM 工作树 |
| `plan_tiles` | 页索引、选行、目标槽、页数上限及批次预算 → 原生去重、桥接、分片 → 每片 refs、紧凑区间和 scatter | 原生 tiled 默认启用。先按全批计算再切片，不能给每片重发一份预算。线程临时区用前移出，重入创建新实例，输出独立 |
| `_BindingCache.resolve` | A 的有序 ObjectRef 或 B 的 ticket 序列 → 当前会话授权表 → 只读源向量 | 配置 `binding_cache_entries=0..16`，两端独立，默认 0。只复用元数据，换序、换版本不得误命中，退役按绑定身份失效 |
| `LocalSession.transfer` | 有序 ref → `ReadLease.view` 指针表 → 原生范围检查与 pack | `HISPARSE_LAB_LOCAL_BINDINGS=0..64`，默认 0。未命中从已有表装配，不触发新的 SDK Get。退役移除所有包含该版本的项 |
| `C4Consumer.bind_slot / submit` | 已完成 DMA 的 pinned 槽，payload 末端追加 `(src,dst,length)` 三个 64 位字段 → 单次 H2D → 设备基址加 payload 作为描述符地址 | `HISPARSE_LAB_FUSE_H2D=1` 仅供显式复制对照。非 8 B 对齐、超槽、源首地址不符则拒绝。默认 0。mapped 保持独立路径 |
| `lab_review / lab_phase_samples` | 输出摘要、轨迹、阶段边界、perf 单调时间与主 TID → 交叉验证 → 进程配对统计及分阶段热点 | 预热和步骤外样本单列。时钟不符、解码缺失或丢样不算完整证据 |

```mermaid
flowchart TB
  R[ObjectRef 序列] --> M{已绑定}
  M -->|否| P[批量 prepare]
  P --> T[会话授权表]
  M -->|是| T
  T --> B{有序批命中}
  B -->|否| A[装配段表]
  B -->|是| V[校验本次范围]
  A --> V
  V --> X[pack / post]
  X --> E[完成与消费]
  E --> D[drain]
  D --> I[清表与退租]
```

元数据分三层。框架页表管理逻辑身份、有效行和共享引用。会话表限制可以使用的物理版本。可选的有序表只避免反复装配段描述符。固定版本上的读不需要每步到目录同步，版本首次导出、写入、撤销和失效仍需协调。没有在客户端永久复制物理地址，也没有用全局读写锁锁住整个 KV。大规模部署需要限制源页数、远端 arena 拷贝和已注册内存总量，并建立跨进程租期、故障隔离和全局额度。当前是受控实验会话，未实现多租户分布式协调。

### 组件协作及字段级 IPO

| 位置及 API | 输入 | 处理 | 输出与消费者 |
|---|---|---|---|
| [回放入口](../../onload_tests/lab_staged.py) `_arm` | 4096 个历史 C4 行、选区、queries、placement | 注册、镜像 64 页、验证位置、批量 prepare，预计算全量参照 | `source.pages`、授权表和每步 attention 参照 |
| `resolve`、`export` | 当前选择、长度、旧标签、LRU 与最新行 | 保留命中热槽，计算普通 miss，最新槽单列 | `(src_row,dst_slot)`、`tags/order/output` 分别供换入、下步解析和 attention 使用 |
| `Worker._swap_rows`、`SourceLayer.gather` | 带保留块偏移的源和热槽、块表 | 拆为每页 `(offset,slot)`，检查有效位，去除目标保留块 | `(transfer,request,(ref,dst,src_layout,dst_layout,pairs))` 交给 DirectGather |
| [DirectGather.prepare](../../hisparse_onload/lab_ranges.py) | `Page.transfer.store`、`Page.ref` | 获取本地生命周期保护，按作用域批量借读或向 B 授权 | `bindings[ref] = (scope,guard)` 及会话表。任一失败回退未完成的保护 |
| `plan_c4` | `[(ObjectRef,pairs)]`、目标容量、策略、间隙预算 | 按页去重，检查目标唯一，合并相邻源，计算连续目的偏移 | `refs`、`ranges:uint32[N,4]`、`scatter:int64[M,3]`、payload/useful/selected |
| [LocalSession.transfer](../../hisparse_onload/lab_local.py) | 页引用、区间、槽起点和容量 | 以持有的只读视图生成页基址表，原生 `hisparse_pack_pages` 逐段复制 | pinned 子视图，保留到 GPU 完成 |
| [DirectSession.transfer](../../hisparse_onload/lab_direct.py) | 相同区间与槽边界、已安装的 Binding | READ 本机 post，WRITE 发送 ticket 和区间给 B，核对完成并建立主存可见性 | 同一格式的 pinned 子视图，无 A 端整页 CPU 中转复制 |
| `C4Consumer.submit / finish` | 子视图、`scatter`、目标热区、当前 stream | H2D 载荷和描述符后 scatter，或映射读取，记录 event | 目标热槽就绪，事件确认后归还源槽。`output` 仍索引原热槽 |
| `_forward_decode` | query、SWA、热区、`output`、长度、sinks | 调用原始 Lab bridge 或复用同流 scratch 的启动器 | 输出与全量 HBM 逐项相同后接受该步 |

```mermaid
classDiagram
  class SourceLayer {
    pages
    mirror()
    gather()
  }
  class DirectGather {
    bindings
    prepare()
    gather()
    retire()
    drain()
  }
  class Session {
    transfer()
    release_buffer()
    close()
  }
  class C4Consumer {
    submit()
    finish()
  }
  SourceLayer --> DirectGather : private_batch
  DirectGather --> Session
  Session <|.. LocalSession
  Session <|.. DirectSession
  DirectSession --> Owner : mTLS
  DirectGather --> C4Consumer : 1 or 2
  SourceLayer --> PrivateTail
  SnapshotWriter --> PrivateTail
```

图中的 Session 是结构接口，两种实现分别提供 `prepare_scoped` 和 `prepare`。每会话一个提交线程。后台封页线程只操作独立的私有请求，不调用 Jetty。

## 3　页、物理地址与元数据

每 4 个原始 token 生成一个压缩行。256 个原始 token 对应 64 行、一个物理块及本例一个 37,440 B 对象。逻辑历史页使用 1～64，尾页使用 65。热页使用 1～9，0 是 Worker 保留块。512 个普通热槽外有一个最新槽。以下地址均相对于去掉保留块的视图，`p` 是压缩后的行号。

```text
p → (g,r) = divmod(p,64) → pages[1+g] → ref → session.table[ref]
  value = src_base + r*576           length 576
  scale = src_base + 36864 + r*8     length   8

page  [0,36864) value  [36864,37376) scale  [37376,37440) padding
range [ref_index, page_offset, compact_offset, length]
                         ↓
slab  [slot_base + compact_offset, +length)
                         ↓ scatter [compact_offset, hot_offset, length]
j → (b,s) = divmod(j,64)
  value = hot_base + b*37440 + s*576
  scale = hot_base + b*37440 + 36864 + s*8
```

例如行 65 属于第二页，页内行 1，读偏移 576 和 36,872。若只取这一行，紧凑槽中的偏移是 0 和 576。写到热槽 3 时落在热区偏移 1,728 和 36,888。紧凑槽不再用原始页步长寻址。相同源可分发到多个目标。相同目标指向不同源、越界和空计划在传输前失败。

### 元数据副本与物理租约的作用域

| 对象 | 保存什么 | 更新和释放 |
|---|---|---|
| 逻辑页 | `Page.ref / valid / users / transfer`，对象的 `key,size,digest,durable,op_id` 以及可选分块摘要 | 镜像提交成功替换版本，私有尾页只对独占请求按行置位。逻辑引用计数不证明物理地址可读 |
| A 本地复本 | 仅本请求活跃页的 `ref → guard + Binding(ticket,region,offset,size)` 或 `ref → (ReadLease,host_ptr)` | 一次 prepare 安装历史集合，新版本增量安装。重复命中只查本机表，不按 token 向目录查询 |
| B 端物理视图 | `borrow` 持同一只读 lease 并注册。`arena` 借读、验证、复制一次，随后释放 DS lease，保留会话专属注册区和版本票据 | retire 先排空，注销借读或清空 arena 对应槽，最后释放关联保护。旧票据不可再次请求 WRITE |
| 短期计划 | 当前真实缺行、连续区间、目标槽与事件 | 每步重算，GPU 完成前禁止复用源槽。无需持久化逐 token 的物理地址 |

本实验通过镜像直接得到私有 ObjectRef，没有在准入时实际发起公共前缀 manifest 的 `resolve`。这里每步的 `Dsv4Resolve` 是 HBM 驻留解析。读时消除的是已安装、不变版本的 SDK 查询，SDK 页组和精准区间组仍按批 acquire。新对象、重新授权、撤销和回收仍有控制成本。READ 的稳态数据批没有应用控制消息。WRITE 每个子批有一次 owner 往返。两者都仍要提交 WR 和确认完成。

**容量约束**　本地常驻对照按 64 页准备 2,396,160 B 读租约，最小窗口 66 页，矩阵给 68 页。授权和 pinned 槽、索引及设备暂存各自占用资源。共享视图也会阻止对象被回收，不能按零成本计费。本机版本的工作集必须装得下，超限明确拒绝。大规模本机缓存可以另测 `lease` 有界保留组。远端路径 A 只为数据面保留 1 MiB 的注册 slab，B 的 96 页 arena 为 3,594,240 B 再按系统页对齐，另计 DS 原件和短期借读。验证用完整参照、鉴权数据、CUDA 临时区及运行时内存均在此之外。

**分布式一致性选择**　整条请求加读锁会使迁移、回收和每次尾页追加互相等待，故当前限定不可变输入与单写者。没有全库副本或通用分布式锁。对共享前缀，建议目录按 `(tenant,model,TP,layer,prefix)` 发布不可变版本集合，以 `expected_epoch` 比较交换 manifest。冲突者丢弃未发布候选并重读，读者持快照和有期限的物理授权。迁移先将旧代次标为 draining，拒绝新增借读，排空在途读，撤销硬件权限，再回收。新代次先验证映射再切换，失联时隔离旧区。仅靠乐观版本检查不能阻止 DMA 写入已复用地址。当前单会话 arena 依赖可信的同一租户，ticket 不隔离已导入的整段 READ 权限。跨租户撤销、自动续期、全局 CAS、断线迁移恢复均未实现。

## 4　多步 decode 与流水

```mermaid
sequenceDiagram
  participant W as Worker
  participant A as A / Session
  participant B as B / Owner
  participant G as GPU
  participant S as SnapshotWriter
  W->>A: mirror history · prepare
  A->>B: authorize refs
  B-->>A: tickets / regions
  loop t = 1 .. 128
    opt t mod 4 = 0
      W->>A: mirror newest
      opt checkpoint due
        A->>S: freeze version
        S->>S: put · retire previous
      end
    end
    W->>G: resolve tags / LRU
    G-->>W: current misses
    W->>A: swap rows
    loop current tiles
      A->>A: lookup · wait reusable slot
      alt READ
        A->>B: URMA READ
        B-->>A: DMA
      else WRITE
        A->>B: tickets / ranges
        B-->>A: DMA · completion reply
      end
      A->>G: scatter · event
    end
    W->>G: attention on same stream
    G-->>W: output · drain
  end
  W->>S: finish
  S-->>W: acknowledged version
  W->>A: close
  A->>B: retire / drain
```

图中远端授权只用于远端组。本地组把 owner 操作替换为本地 SDK 批量借读和 pack。READ 的对端由设备完成。每步先写本轮已经生成、这一层可见的新 C4 行，再运行这一层回载与 attention。没有假定能从未完成的 attention 预测下一步 TopK。

### 只重叠没有依赖的工作

1. `sync` 复用一个 slab，每批 GPU 完成才返回。`event` 将同一 slab 分成两段，各有独立 pinned 描述符、GPU 暂存和完成事件。生产者可在第一个槽的 GPU 消费进行时填第二个槽，每个槽复用前等待自己的事件。
2. `tiled` 先按整个真实 miss 集合决定预算，再按页分片，分别重定位 ref 索引、紧凑源和 scatter 偏移。保持原目标热槽和一对多分发。下一片 URMA 或本地 pack 可重叠上一片的 GPU 消费。第 2 步 28 页按 8 页拆成 4 批。WRITE 的控制请求也从 1 增到 4。分片不一定更快。
3. 网络单次 transfer 仍同步等本批所有 CQE。CUDA 端同一 stream 保序，attention 不能越过未完成的 scatter。回放逐步做输出校验和排空，没有跨步网络预取或多 Jetty 并发。`--diagnose` 提供 GPU 事件，`--fence` 强制在 attention 前同步，只作归因。
4. `HISPARSE_LAB_REUSE_ATTENTION=1` 在同流、固定形状下复用 FlashInfer 工作区并由外层统一等待。保留原输入合法性检查，检查中的 GPU 布尔规约仍可能产生同步。比较时各场景使用相同开关。

```mermaid
stateDiagram-v2
  [*] --> Free
  Free --> Filling: reserve
  Filling --> Visible: all CQEs or local pack
  Visible --> Reading: scatter submit
  Reading --> Free: event confirmed
  Filling --> Quarantined: unknown DMA
  Reading --> Quarantined: unknown CUDA
  Free --> Closed: release and drain
  Quarantined --> [*]: isolate
  Closed --> [*]
```

出现错误禁止消费未完成热槽。失败且可以确定没有在途访问时释放。未知 DMA、GPU event 或注销状态保留缓冲、注册和守护引用，标记隔离，人工确认设备排空。测试进程不尝试沿用已变更的热槽状态继续服务。

### 尾页与持久化边界

[写入实现](../../onload_tests/lab_tail.py)只处理本例的独占第 65 页。`_enqueue_row_dma` → `SourceLayer.mirror` → 本机可读行 → 按策略提交。热槽读取最新行不需要从 B 读取旧整页。每次追加先验证 `users=1`、`valid=mask=(1<<count)-1`、连续计数和同一作用域。验证失败终止，避免对共享页原地写入。

| 选项 | 写入、可见与确认 | 128 步的代价与恢复边界 |
|---|---|---|
| `--tail commit` | 旧绑定退役，镜像、同步提交新对象，安装新授权 | 32 次新版本，下一步可从 DS 读取。保留为基线 |
| `--tail private --seal-every 1` | 当前行在 A 可读，每次追加冻结整页，后台 put，下一次提交前确认前一版本 | 32 次后台提交，有一个在途上限。返回本步时可能未获确认 |
| `--tail private --seal-every 4` | 每四次 **C4 追加** 冻结。末尾补齐未提交部分 | 每 16 个 decode 步一次，共 8 次。只能依赖已确认版本 |
| `--tail private --seal-every 0` | 最后统一提交并等待成功 | 1 次。过程中没有远端尾页恢复点，适合可重算私有数据 |

`SnapshotWriter` 使用独立请求作用域和单后台线程，冻结不可变字节后再提交，成功后丢弃上一个私有检查点。当前线程每步检查已结束任务，提交前做有界背压，结束时等待最终确认，按有效行重建每个版本的期望摘要并核对。`retired`、`retire_ns`、`ready_at_reap`、`service_ns`、`unhidden_wait_ns` 与 `drain_ns` 分别报告。等待和最终排空存在包含关系，不能全部累加。检查点只用于本次实验，最终随私有作用域回收。没有发布共享 manifest，也不提供持久磁盘、跨进程恢复或事务交接保证。要求每步已被远端确认时只可选同步基线。

## 5　区间读取与 URMA 实现

- [C++ 规划器](../../hisparse_onload/native/lab_c4_plan.cpp)以最多 513 个目标槽为界，消除重复映射，按页行排序，生成两平面区间和 scatter 表。`HISPARSE_LAB_PLAN=auto|native|python` 控制选择。明确指定 native 时缺库就失败。Python 路径保留为差分参照。
- `exact` 分别合并连续 value、scale。`adaptive` 仅填补同页 scale 间隙，按间隙由小到大使用 `unique_rows × 584 × overread_bps / 10000` 的全批预算，默认 500 即 5%。`scale-span` 取每页首尾 scale 间整段。数据完整性依赖授权时校验的只读快照、边界检查、传输完成和应用逐字节参照，未对每个区间另发摘要 RPC。
- [协议 v2](../../hisparse_onload/lab_direct.py)两端协商 `tp_type`、`compact_io`、槽容量、队列限制和源模式。现场先用 CTP 和 arena，库默认仍为 RTP 和 borrow，必须显式配置。`compact_io=true` 让连续整数表进入原生核验，减少逐区间构造 ctypes 对象。WRITE 发送大端 ticket、目标窗口和区间表，B 复核 ticket、范围、源/目标边界后才 post。两端需一起升级。
- [URMA 批量提交](../../hisparse_onload/native/lab_batch.c)依据本次 UDMA 实现约束，每个 WR 的远端侧在同一段内连续。READ 用多个 WR 覆盖离散远端源，WRITE 将 B 多个源 SGE 拼到 A 连续目标。该约束不从通用 API 参数形状推导，也不外推至所有 provider。受设备、队列、传输上限与显式预算约束。链式 post 减少提交次数，批量 poll 降低每条完成的处理成本。每个已接受 WR 仍需独立完成，按序号和槽跟踪乱序结果，处理部分接收。post 次数不能直接当作硬件 doorbell 计数。
- 在 ARM 上，使用同一提交者和私有队列，序号批量预留，避免每个 SGE 争用一个全局计数器。轮询检查截止时间并统计空轮询。现阶段没有引入独立常驻轮询核。CPU 相邻放置、抢占、缓存行竞争和跨 NUMA 访问留给专机确认，按实际 UDMA/GPU 拓扑选择亲和性。只有确认主存 DMA 一致性后才允许开启，完成前不得读 slab。

## 6　测量与取舍

```text
history │ open │ prepare │ step 1 │ step 2 ... step 128 │ drain │ release │ reclaim audit
step    = incremental_write + wall
wall    = resolve_submit + plan_export + onload + attention_and_drain
cost    = sum(step) + final_snapshot_drain
```

| 成本 | 向下追踪的字段 | 解释 |
|---|---|---|
| 元数据与计划 | `direct_setup_profile`、`read_direct_plan_ns`、`direct_lookup_ns`、`read_tile_split_ns`、`framework_outside_direct_ns` | setup 单列，归档 02 的 lookup 包含输入校验，新版拆出 direct_validate_ns。计划导出和框架开销要同时保留 |
| 主存预读 | SDK 的 `acquire_ns/read_native_ns`，或 `read_direct_visible_ns` 内的 `direct_local_copy_ns`、`direct_marshal_ns`、`direct_native_ns`、`direct_post_ns/direct_poll_ns` | 可读总时间包含子段。WRITE 的 `direct_write_rpc_ns` 包含 B 解包、提交与完成，不能再加一次 |
| 主存到热槽 | `read_direct_descriptors_ns`、`gather_submit_ns`、`gather_drain_release_ns`、`direct_slot_wait_ns`、`read_scatter_gpu_ns/direct_scatter_gpu_ns` | 常规每批 2 次 H2D，融合 1 次，映射组按 GPU 访存。GPU 事件与 CPU 时间分开 |
| attention 与写入 | `attention_and_drain_ns`、`stream_*_ns`、`incremental_write_ns`、`direct_update`、`tail_write` | 异步后等待可移到后段。按含写整步和结束排空裁决。`sequence_wall_ns` 还包括回放校验 |

[lab_review](../../onload_tests/lab_review.py)从逐步日志重算统计、输入和输出指纹。冷首步另列，定点剔除预热。`sdk_reads` 来自诊断采样，非诊断轮的 0 不单独构成证据。把 `read_native_calls`、准备/退役数、数据位置、WR/CQE、控制次数与两个节点的流量放在一起。`direct_bytes / read_direct_useful_bytes` 衡量传输放大。按实际选中总字节归一时，私有最新行和一源多发会使比值低于 1。

[lab_campaign](../../onload_tests/lab_campaign.py)交替反转组序，每组每轮独立进程。`paired.json` 的 `pooled_p99` 使用活跃步顺序统计量，按匹配的整条序列重采样 2,000 次。`per_run` 则是逐轮统计的配对差。候选减基线为负表示更快。8 轮、每轮 127 步才达到 1,016 个活跃样本。重放相同轨迹可验证系统扰动下的稳定性，无法证明对其他模型负载的泛化。`thread_cpu_ns` 只覆盖前台 wall 区间，后台线程和两台 Worker 的 CPU 要另测。

## 7　开发机验证与尚待现场回答的问题

**归档 02 后的验证**　[新结果](lab-archive02-dev.json)包括 4,000 组现场规划器差分、8 组 B089 回环、CPU 微基准及 perf/BPF。B089 与主线 SDK 的目标回归各 231 项通过、6 项需 CUDA、83 个子测试通过。CMake CTest、UMDK 头文件下的批处理和端点替身测试通过。四组 CPU 消融已运行，合并 H2D 需现场验收。

### 上一版 v2 开发机对照

[验证记录](lab-worker-validation.json)使用 CPU 参考计划和注意力。B089 的两个 Worker、etcd、真实 KVClient、TLS、批量提交及完成处理参与回环。硬件 provider 为替身，无物理 URMA 或 CUDA 性能结论。

| 128 步，远端 exact | 传输批数 | 请求字节 | READ WR / post | WRITE WR / post | 版本 / 已回收键 |
|---|---:|---:|---:|---:|---:|
| event，同步提交 | 161 | 8,254,256 | 23,975 / 1,583 | 4,103 / 292 | 96 / 288 |
| tiled，每 4 行检查点 | 513 | 8,235,568 | 23,911 / 1,742 | 4,199 / 515 | 72 / 216 |
| tiled，末尾封页 | 513 | 8,235,568 | 23,911 / 1,742 | 4,199 / 515 | 65 / 195 |

三套各执行 READ 和 WRITE × exact 和 adaptive 共 12 组。全部与 HBM、框架 pinned 和本地租约组的 128 步摘要相同，SDK 读阶段无新借读，回收残留为零。私有组少传 `32 × 584 = 18,688 B`。第二行改为 adaptive 后，传输字节增至 8,627,240，READ WR 减到 16,746，WRITE WR 减到 2,963。此表中分片和尾页策略同时变化，只用于证明覆盖与计数，现场按单变量比较速度。

| 开发机微测 | 原 p50 | 新 p50 | 覆盖边界 |
|---|---:|---:|---|
| 计划与描述符 | 182.58 µs | 14.79 µs | 161 批 × 10 轮，Python 列表与原生连续数组，顺序目的槽，普通主存 |
| READ 调用 | 208.54 µs | 34.26 µs | 第 2 步预建计划，回环替身，按 ABBA 顺序，每配置 800 次 |
| WRITE 调用 | 392.41 µs | 120.23 µs | 同上，含本机回环 mTLS 和 B 命令处理 |

- B089 和主线配套 Python SDK 各 207 项通过、79 个子测试通过、6 项 CUDA 跳过。主线未进行真实双 Worker 联测。Release 主机测试 1/1 通过。原生批处理和端点用四套 UMDK 头文件做 AArch64 模拟运行，不能据此推断设备可用。
- CPU 回放另跑 10 组连续轨迹和 7 组定点诊断。故障覆盖错版本、非法区间、部分提交、乱序、超时、未完成的 GPU 槽、异步写失败以及错误输入阻断 attention。
- 真实 B131 CTP、双注册和显存可见性、两条新流水的重叠量、SM89 适配及上游 CUDA 搬运差距均待复验。单独运行 [C4 搬运实验](../../onload_tests/lab_c4_copy.py)测 Lab 原始 `bound.copy` 与共用 scatter。另用 [线性对照](../../onload_tests/lab_h2d.py)检验可用的 vLLM compact 算子，禁止把 576 B 线性行的结果当成 C4 双平面性能。

### 复现开发机验证

在独立环境中指定 `PY`、`LAB`、`VLLM`、`HISPARSE_UMDK_INCLUDE_DIR`、`URMA_LIBRARY` 与新的临时目录 `TMP`。Lab、R9 和两套 SDK 的版本见[现场任务](lab-direct-field.md)。分别选择与各 SDK 对应的 Python 包路径，不能在同一进程混用。开发机没有设备，使用目标头文件和测试链接库，测试进程由隔离的 CPU provider 接口完成操作，不能将该构建拿到现场。

```bash
export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
cmake -S hisparse_onload/native -B "$TMP/build" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_LAB_PLAN=ON -DPython3_EXECUTABLE="$PY" -DHISPARSE_WITH_URMA=ON \
  -DURMA_INCLUDE_DIR="$HISPARSE_UMDK_INCLUDE_DIR" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build "$TMP/build" --parallel 1
ctest --test-dir "$TMP/build" --output-on-failure
export PYTHONPATH="$TMP/build:$PWD${PYTHONPATH:+:$PYTHONPATH}" LAB VLLM
export HISPARSE_OPS_LIBRARY="$TMP/build/libhisparse_copy.so"
bash onload_tests/lab_urma_check.sh
HISPARSE_LAB_PLAN=native "$PY" -B -m pytest -q -rs onload_tests/test_lab*.py \
  onload_tests/test_{packed_reads,private_tail,scoped_reads,batch_transfer,write_pipeline,staged_ranges,staged_c4_probe,staged_c4_sweep,cache_groups,cache_overlap,cached_transfer,system_observe}.py
HISPARSE_LAB_PLAN=python "$PY" -B -m onload_tests.lab_campaign --fixture --steps 12 \
  --cases hbm pinned local-page-2 local-exact-28 local local-event local-tiles local-private local-checkpoints local-async \
  --out "$TMP/fixture"
"$PY" -B -m onload_tests.lab_plan_bench --lab-root "$LAB" --rounds 10
"$PY" -B -m onload_tests.lab_fabric_bench --lab-root "$LAB" --warmup 20 --iterations 400
```

只有在已经部署一次性 B089 双 Worker 回环环境后才运行下面的实验。每个命令需要两端真实 ID 和指向两个不同 loopback 端口的配置。脚本拒绝外部节点。Python 原生扩展必须按该 SDK 的解释器重新构建。`lab_direct_loopback` 会替换 URMA provider 和 CUDA consumer，只用于开发回归。

```bash
run_loopback() {
    "$PY" -B -m onload_tests.lab_direct_loopback --config "$DS_BASE" \
      --lab-root "$LAB" --vllm-root "$VLLM" --owner-id "$B_ID" --consumer-id "$A_ID" \
      --worker --site-shape --steps 128 "$@"
}
run_loopback --pipeline event
run_loopback --pipeline tiled --tail private --seal-every 4
run_loopback --pipeline tiled --tail private --seal-every 0
```
