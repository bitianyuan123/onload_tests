# HiSparse onload on DataSystem 跨模块详细设计

staged 缓存填充可选择 SDK 整页复制或 B 直接写入 A 的双注册槽。[实现和配套版本](compat/staged-dualreg-design.md) · [持续 decode 的 p99、CPU 对照及现场 agent prompt](compat/staged-dualreg-field.md)

持续 decode 时，框架先消化 HBM 热槽，余下需求可按不可变分片进入消费进程的有界 pinned 缓存。跨步命中的授权、尾页 COW、staged/RH2D 选路和预取时序见[本地缓存详细设计和 API](compat/hisparse-host-cache.md)。

同一页 KV 在三个时刻分别可用：清单发布后别的请求能够发现它，读租约生效后本进程能够绑定它，搬运完成且对计算流可见后 attention 能够消费它。下面的接口与时序说明每一步由谁确认、失败时谁保留最后一份数据。接口为阶段一拟增的逻辑契约。[写回和复用](#publish-reuse) · [本层稀疏换入](#sparse-onload) · [decode 尾页和实例交接](#private-handoff)

## 一页 KV 在各组件中的表示

| 类型 | 生产者 → 消费者 | 必需信息与有效期 |
|---|---|---|
| CompatibilityId | 框架 → DataSystem（作为不透明标识保存） | 授权域、模型权重/revision、影响 KV 的适配器、位置编码/attention mask 语义、布局/量化方案、页大小、切分方式及必要辅助状态版本。多模态/嵌入输入须有稳定内容身份，否则关闭该部分复用 |
| PageKey / Manifest | 框架构造，DataSystem 存取 | 前缀哈希链包含父哈希、规范化 token 和语义输入。manifest 编码格式版本、兼容域、有效 token 数、必要层组/分片/平面/辅助状态的对象引用、长度和校验。示意键为 `p.<域摘要>.<链摘要>`、`o.<写入标识>.<分片号>`，实际编码使用合法字符；服务端从已认证会话取租户 |
| PrivatePage | 框架 → DataSystem | 请求实例 UUID、attempt/分支代次、页序号、shard、已确认行数和写入序号；只有所有者及明确授权的 PD 接手方可访问 |
| ObjectRef / LocationHint | DataSystem → 框架适配器 | 不透明键 + 内容版本；位置提示可标示本机、远端、需恢复、缺失/未知。放置可变，定位成功只表示查询时看到一个候选 |
| ReadLease / WriteLease | DataSystem worker → 推理进程内绑定器 | 指定内容版本、worker 实例代次、区域/分配代次、合法区间、访问权限、lease id。读取原子校验并固定具体物理区间（extent）；写者独占未提交区间 |
| Binding / LayoutPair | 绑定器与框架 → 搬运插件 | 绑定只在当前进程/设备/上下文和租约下有效，可持有映射、staging 或设备传输实体。两端分别给出页容量、页字节跨度、各段起点/行步长/长度、可访问字节数。C4 的 value 和 scale、MHA 的两个平面都要覆盖 |
| GatherPlan / Completion | 框架 → 搬运插件 → 框架与 DataSystem 客户端 | 将原生计划归一为源绑定索引与行、目的槽与行，带有效条目数、容量及计划代次。保留重复输入到输出位置的映射。完成包含操作结果和消费侧可等待的 fence |

设备 VA、文件描述符和 MR 凭证只在绑定有效期内使用。进程或 worker 重启后重新解析与绑定。越界计划在执行前拒绝，无法直接执行的布局由适配器显式选择转换路径。

<a id="domain-model"></a>

### 对象关系与所有权（UML）

```mermaid
classDiagram
  direction TB
  class Manifest {
    pageKey
    compatibilityId
    validTokens
  }
  class ObjectRef {
    key
    contentVersion
  }
  class LogicalRef {
    requestEpoch
    manifestVersion
  }
  class ReadLease {
    leaseId
    extentGeneration
    allowedRange
  }
  class WriteLease {
    opId
    exclusiveRange
  }
  class Binding {
    deviceContext
    access
    readyDependency
  }
  class GatherPlan {
    planEpoch
    sourceRows
    reservedSlots
  }
  class Completion {
    status
    consumerFence
  }
  LogicalRef --> Manifest : Retain 固定清单及其依赖
  Manifest "1" --> "1..*" ObjectRef : 引用必需分片版本
  ReadLease --> ObjectRef : AcquireRead 固定本次实读区间
  Binding ..> ReadLease : 读绑定
  Binding ..> WriteLease : 写绑定
  GatherPlan ..> Binding : 本波源行索引已绑定的页
  Completion ..> GatherPlan : GatherRows 的计划代次
  Completion ..> Binding : 本次搬运的访问寿命
  WriteLease ..> ObjectRef : Commit 后返回已封存版本
```

新请求从共享清单导入前缀，随后开始 decode。框架为活动请求持有 LogicalRef，DataSystem 可以换掉本机缓存中的物理页。本层实际要读时，DataSystem 为某个 ObjectRef 固定具体分配，框架取到本进程的 Binding，再将页内行与预留目的槽交给搬运插件。搬运成功后可以释放本波源租约，HBM 槽由框架继续持有至 attention 末次读结束。私有尾页走同一写绑定与提交接口，其版本仅在获授权的请求及 PD 接手方之间传递。

<a id="contracts"></a>

## 谁调用接口，怎样判断完成

以下是拟议的逻辑签名。每次调用的 `ctx` 包括已认证会话、请求或操作标识、截止时间和协议版本。批量接口按输入位置返回独立的值或错误。SDK 可按键数、报文大小与剩余预算分批。同键请求即使在服务端合并，返回时也要恢复原顺序和重复位置。DataSystem 区分逐项成功、权威目录确认不存在和查询超时未决，框架据此决定缩短前缀、等待或重试。

```text
框架适配器调用，DataSystem 实现
Resolve(ctx, keys)                          -> Item<LocationHint>[]
Prefetch(ctx, refs, byteBudget)             -> Ticket<Item<MaterializedRef>[]>
AcquireRead(ctx, ref, expectedVersion, range) -> Item<ReadLease>
Retain(ctx, manifestRef, requestEpoch)       -> Item<LogicalRef>
DropLogicalRef(ctx, logicalRef)               -> Status
BeginWrite(ctx, intent, size, policy, opId) -> Item<WriteLease>
Commit(ctx, writeLease, validBytes, digest, requiredAck, opId) -> CommitReceipt
Abort(ctx, writeLease, opId)                -> Status
QueryCommit(ctx, opId)                      -> ReceiptOrPending
PublishManifest(ctx, pageKey, manifest, requiredAck, opId) -> ManifestReceipt
Release(ctx, readLease)                     -> Status

框架适配器调用，DataSystem 在推理进程内的客户端实现
Bind(lease, deviceContext, access)                  -> Binding

框架适配器调用，设备搬运后端实现
GatherRows(boundRead, layouts, plan, hotView, stream, deps) -> Completion
WriteBlocks(boundWrite, layouts, ranges, deviceView, stream, deps) -> Completion
```

- **写入与发布。** 框架在 `BeginWrite` 声明分片、共享或私有范围、确认策略，DataSystem 选择 owner。每个 TP 分片、PP 层组或 K/V 平面由实际单写者提交，已证明字节等价且在部署中共享的副本可选代表写者。框架收齐所需等级的收据后，交付带角色和版本引用的 manifest。DataSystem 校验依赖并按页键条件发布。
- **逻辑保活与物理取数。** `Resolve` 返回候选键和版本。`Retain` 原子保活指定清单及其必要依赖，返回含有效 token 数和各分片 ObjectRef 的只读清单视图。`Prefetch` 逐项报告物化结果，完成与获取读租约之间仍可能淘汰。`AcquireRead` 原子校验版本并固定实读区间，省略范围时取有效对象全长，失败则重查。本机就绪可直接申请租约。
- **完成与回收。** 框架与 DataSystem 的本地客户端核验搬运插件的 Completion 成功终态，以同流顺序或显式 wait 建立消费依赖。写目标须在 D2H 及必要的 host scatter 后可读，才能 Commit。绑定、计划和地址表保留到末次访问结束才可释放，HBM 目的槽还须保留至 attention 末次读。worker 接收租约及操作标识，本地后端持有设备 stream 和 event。
- **重试与撤销。** opId 在重试中稳定且绑定内容摘要。等价提交返回既有结果，冲突显式失败，未知提交按原 opId 查询权威记录。取消或失联时先停止新操作并隔离在途分配，取得完成或驱动撤销且已排空的证据后才能复用。未取得证据时另配新区间。

**写入结果未决。** `Commit` 或发布操作可能已生效但响应丢失。客户端保留原操作标识及可恢复源，用 `QueryCommit` 查分片或清单发布结果。只有权威记录能证明未提交时才按同一意图重试。仅用内存收据的首个跨机实现也要能对账，耐久后端可以独立接入。

**内容版本与绑定代次。** 同一内容在迁移、重载后仍可由原 ObjectRef 引用。每次获取读租约时逐分片核验内容版本、worker 实例和实际分配代次。某个分片换代即重建该分片的绑定，仍在途的旧操作继续使用隔离区间直至排空。[单分片换代的验收输入](hisparse-onload-on-datasystem-阶段一并行任务清单.md#gate-g2)

能力协商覆盖端点、拓扑、读写方向、可导入内存或 peer DMA、对齐、长度、图捕获、在途量、完成与撤销语义及 ABI 版本。DataSystem 选路，搬运插件执行。注册失败时可在预算内退回 staging。各接口逐项 IPO 及算子约束分别见[DataSystem API 的输入、处理与输出](hisparse-onload-on-datasystem-DataSystem改造.md#ds-api)与[逐项算子设计](hisparse-onload-on-datasystem-算子设计.md#op-catalog)。

| 对外结果类别（逻辑） | 谁处理 | 对当前请求的影响 |
|---|---|---|
| READY / PENDING | DataSystem 返回逐项结果，框架串接 fence | 必需项 PENDING 时挂起该层，可调度其他就绪请求 |
| NOT_FOUND / STALE | 框架缩短候选前缀或重查，DataSystem 拒绝旧绑定的新提交，排空既有操作 | 已进入 decode 的请求从权威副本恢复；若丢失，从已确认输入与生成历史精确重建，无法重建则报错 |
| NO_CAPACITY / TIMEOUT | DataSystem 返回预算或未完成子集，框架限流、分批或重算 | 保留当前计划代次，不把仍有效的 top-k 行填默认值后继续 |
| UNSUPPORTED | 客户端或搬运插件在探测或绑定时返回 | 转本机 staging/已验证后端，或在启用前报告配置不支持 |
| CORRUPT / CONFLICT / UNKNOWN_COMMIT | DataSystem 校验并查证，框架不登记受影响页 | 不完整前缀与写入中的分支对共享读者不可见 |

<a id="publish-reuse"></a>

## Prefill 写回与跨请求前缀复用

最小的单分片写回可以先核验一份线性 KV 的读写。对真实模型申报前缀命中前，框架须声明并验证实际要恢复的 KV、切分分片、K/V 平面及必要 indexer 状态。某个依赖能另行可靠导入或按框架规则重建时，将该依赖及其完成条件记入导入流程。其余情况在缺口处缩短复用长度。

```mermaid
sequenceDiagram
  participant P as Prefill 框架实例
  participant C as 进程内 DataSystem 客户端
  participant W as DataSystem 池与目录
  participant X as WriteBlocks 后端
  participant D as 发起复用的框架实例
  P->>W: BeginWrite（页和物理分片、写意图、确认等级）
  W-->>P: 选定 owner，授予私有写租约
  P->>C: Bind 当前设备、本代写租约与范围
  C-->>P: 受限写绑定
  P->>X: 持写绑定，等待 KV 生产事件后 WriteBlocks
  X-->>P: 绑定目标完整可读（含必要的 host scatter）
  P->>W: Commit（有效长度、摘要、幂等标识）
  W-->>P: 逐分片 owner 或配置的耐久确认
  P->>W: PublishManifest（全部必要分片和辅助状态）
  W-->>P: 条件发布结果与版本
  D->>W: Resolve（授权域中的有序候选清单）
  W-->>D: 逐页候选与清单版本
  D->>W: 按有序候选 Retain 清单及必要依赖
  W-->>D: 保活结果与成功项的清单视图
  D->>D: 取连续完整区间，归还缺口之后的引用，恢复必要辅助状态
  D->>W: 按消费需要预取并取得读租约
```

1. Prefill 可按层重叠计算与 D2H。源 HBM 页保留到 D2H 完成。如果本地 ingress 是活动请求唯一的正确副本，则保留到远端 owner 确认、达到目标耐久等级，或取得精确重建来源。页所需对象均成功后，**最后一次条件发布不可变 manifest**使整页对共享读者可见。正常落选的候选在关闭时回收。写者中途退出时按下文日志对账。部分页按私有尾页处理。
2. 框架从首 token 按页计算候选，DataSystem 批量查精确键。取首个缺页、版本不符、授权失败或必要分片/辅助状态不可恢复之前的区间。例：四页候选中第 3 页缺一个 TP 分片，即使第 4 页齐备，也最多复用前两页。全命中仍服从框架对最后一个 token/logits 的重算规则。“最长掩码匹配”在此按**相同 mask/位置语义下的最长连续 token 前缀**设计。
3. 用逻辑保活确保请求能找回命中前缀的字节，准入时恢复必须常驻的 indexer 等依赖。历史 KV 可随层按需读取。仅支持整前缀导入本地的实现属于兼容路径，计入预算；超额走有界 provider 或缩短命中重新 prefill。

<a id="upstream-publication"></a>

### 三个上游合入前必须满足的条件

同一个 prompt 和兼容域可以产生相同的目录键。两个执行实例算出的 KV 或 indexer 字节仍可能有差异，例如不同批次的数值舍入。旧写法让两个实例先抢占各角色的写意图，再争同一个目录键。这样即使双方都能算出完整页，也可能因对方的一次部分写入而无法发布。阶段一采用下表作为三个仓独立开发和联调的契约。

| 责任方 | 必须满足的行为 | 可以独立验证的入口与通过条件 |
|---|---|---|
| DataSystem SDK | 每次首次发布使用独立候选。每个角色获得属于本候选的写操作 ID，页目录以不可变条件写在完整候选之间裁决。提交返回目录中实际胜出的整套引用。正常落选清理只涉及本候选，响应是否生效尚不明确时保护可能已发布的对象。保留旧清单的格式与读取方式。 | 两个客户端对相同页提交相同内容、不同内容、部分写入后中断。冷读只得到一位写者的所有角色，确认落选者清理后胜者仍可读。服务错误、缺分片和内容差异能分别处理。 |
| vLLM | 使用 DataSystem 共享外部前缀时要求即时 host 镜像。调度器只发完整 prompt 单元，worker 在所有行及 indexer 就绪后比较或发布。先前查询为 miss 只表示当时的目录状态，每次发布以池返回的胜者为准。 | 末尾单 token prefill 的 3+1 分步、同批重复键、两个 worker 首次发布同一页都须通过。所有角色的大小和摘要一致才能绑定胜者；出现分歧时保留本请求的私有页，并停止发布依赖该历史的后续页。 |
| SGLang | 使用同一个 SDK 候选契约。公共发布冲突时保留活动请求 KV 和索引语义，独立的冷 prefill 写回只报告已确认的连续前缀。分块 prefill 在本机已有前页且外部命中后页时，先核对已有前页的 KV 和 indexer，再延长命中。decode 当层仍由设备热槽 miss 驱动，完成所选行后才允许 attention 消费。 | 中止其中一位写者后另一位仍可发布，只有 indexer 不同也能隔离。已有前页分歧或缺少必要分片时继续本地计算。选择全部已驻留行时不读 DataSystem；冷行按计划填充。本机用框架入口及设备计划替身验证这些分支。 |

**接口与失败处理。** 框架向 `store.prefix_candidate(page_key)` 申请候选，使用 `candidate.shard_id(role)` 调原有分片写入，最后用 `candidate.publish(shards, required_roles=...)` 获取公共清单。框架比较角色集合和逐角色的 `(digest, size)`。相同内容可出自不同的写操作 ID。SDK 验证归属和提交收据，目录条件写是唯一的可见性切换点。普通传输错误、清单损坏和未排空的 DMA 继续按各自的失败路径处理。单进程里的锁无法仲裁两个 worker，无需在 decode 行读取热路径增加全局锁或轮询。

**进程被终止时怎样定位残片。** 需要回收崩溃写者遗留对象的部署可配置 `candidate_journal_dir`，每个写者使用自己的持久目录。两个框架在首次公共分片写入之前一次登记页键、候选 UUID、存储域和计划角色，正常结束后移除记录。此开关只作用于公共候选。运维确认该写者及其 RPC 已排空后，在同一存储域用日志对账，保留公共目录实际引用的分片，回收本候选未获选的分片。不能仅凭日志年龄判断操作已终止。未配置日志的调用者也可自行保管 UUID 和角色，再调用 `reconcile_candidate_offline`。

**分批交付。** DataSystem 可以先合入候选协议及测试，框架保持原生路径默认可用，启用池化时才依赖配套 SDK 和算子。vLLM 和 SGLang 的配置、块号与热槽继续由各自框架管理。每层将有效 miss 计划取回 CPU、逐页等待搬运和部分页写时复制都会占用关键路径。跨页合并和多流重叠需要实测收益。先通过可选 PROF 分别记录更新有效字节、提交对象字节与读旧页字节，在目标机器上取得尾延迟后再决定是否引入可变尾页缓存。阶段一的正确性合入不依赖 GPU 直通、NPU 拓扑或完整大模型。[双机及本地验证](hisparse-阶段一开发与双机测试.md#framework-publish-review)

框架仓独立运行 CPU 适配测试时使用已安装的 SDK，并由独立搬运包的测试模块提供内存 KV 客户端。这样两个上游的测试可在各自检出内运行。切换到真实 worker 时仍由 `HISPARSE_DS_CONFIG` 指定 SDK 连接。

<a id="sparse-onload"></a>

## Decode 怎样补齐当前层的有效行

下图说明在一次调用中会用到哪些算子。框架的驻留解析使用框架身份和热区状态。DataSystem 的 `Resolve` 则查询对象版本与位置。设备侧的 `reach` 是框架按 DataSystem 提示维护的可达性快照，实际提交搬运仍需与当前版本匹配的绑定。

```mermaid
flowchart TB
  Entry["Indexer 给出本层有效选择"] --> Hit{"已在 HBM 有效驻留？"}
  Hit -->|命中| Keep["保留该位置的 attention 下标"]
  Hit -->|真实 miss| Route{"本次采用的计划来源"}
  Route -->|原生分段 miss 计划| Split["按 reach 分出本地与待物化项 · 可用 ByReach"]
  Route -->|可选框架优化| Native["框架驻留核在驱逐配对前分流"]
  Split --> Wave["保存本步有效选择与已分配的槽"]
  Native --> Wave
  Wave --> Ready{"本波源版本已本地就绪？"}
  Ready -->|否| Fetch["客户端 Prefetch，从 owner 物化或从持久层恢复"]
  Ready -->|是| Lease["客户端 AcquireRead 与 Bind"]
  Fetch -->|成功| Lease
  Lease --> Copy["目的槽就绪，搬运插件执行 GatherRows"]
  Copy -->|仍有本步未搬项| Ready
  Copy -->|全部成功| Join["框架按原始选择顺序回填，等待消费流就绪"]
  Keep --> Join
  Join --> Attn["运行本层 attention，末次读后归还目的槽"]
  Copy -->|失败或取消| Recover["隔离旧代次并排空，失效受影响槽，重试或报错"]
```

prefill staging 有单独的计划入口。框架给出 host 拷贝 mask，`ByMask` 压紧该分支的有效拷贝条目，绑定后复用 `GatherRows`，交回 prefill 的目标视图。全热 decode 可直接使用原生 attention 下标。采用先写身份的旧解析实现时，框架须先隔离其计划和目的槽，可用 `rollback_remote_identity` 失效待取项的推测身份，并在本步补齐后再发布。算子的字段、回滚前提与可选钩子逐项列在[七项算子的调用与实现](hisparse-onload-on-datasystem-算子设计.md#op-catalog)。

**本机就绪与跨机取页共用的时序**

```mermaid
sequenceDiagram
  participant F as 框架工作集和 indexer
  participant C as DataSystem 客户端和本机 worker
  participant R as 远端池 owner
  participant G as GPU 搬运后端
  F->>F: 本层 top-k 产生热命中与待取行，保留计划
  F->>C: Resolve 批量定位真实 miss 涉及的不同页
  loop 按预算分波物化与换入
  opt 当前窗口缺少对象
    F->>C: Prefetch 本波对象及预算，取得 ticket
    C->>R: 预留本地预算，按对象向 owner 请求
    R-->>C: URMA 写入本地 DRAM，完成并校验
    C-->>F: ticket 逐对象报告就绪或失败
  end
  F->>C: AcquireRead 校验版本并固定本波源区间
  C-->>F: 读租约或逐项失败
  F->>C: 在本进程 Bind，验证目标设备能读取该区间
  C-->>F: 设备绑定或有界 staging 路径
  F->>G: 按窗口 GatherRows 至预留 HBM 槽
  G-->>F: 成功状态与可见 fence
  F->>C: 本波末次源读结束，Release 并回收窗口
  end
  F->>F: 全部有效行成功后发布驻留映射，执行 attention
```

- **热命中与预测失误。** 已驻留行保留原生下标。预测遗漏了本层真实 miss 时，框架在图外导出必要页 ID 并合并重复页，以原计划代次按预算分波补取。单层有效工作集超过可用热槽时减小批次，或选择框架支持的等价计算路径。
- **映射发布。** 框架以未发布的计划或隔离槽保护提前更新的身份与 LRU。部分写入后失败，须待旧 DMA 排空再失效、重建受影响槽和共享计划。[两框架的驻留语义](hisparse-onload-on-datasystem-推理框架改造.md#framework-resolver)
- **回放与预算。** 只在容量、地址和设备依赖均稳定时捕获计算段。回放之间更新地址表须靠有序事件或双缓冲，当步出现未知远端 miss 时走 eager 或分段执行。DataSystem 给需求读和写回保留进展余量，优先削减预测预取。单个最小物化单元超出窗口时减小物化单元或拒绝该配置。[窗口生命周期](hisparse-onload-on-datasystem-DataSystem改造.md#ds-window)

<a id="private-handoff"></a>

## Decode 尾页写回与实例交接

| 时点 | 写入、可见性、回收 |
|---|---|
| 新 token 完成计算 | 保留 producer 事件、逻辑位置和原生设备槽，将已接受的新 token 追加到当前请求/分支的未满页。推测 token 使用独立代次，接受后才能推进有效长度 |
| D2H 仍在途 | 请求从原生 HBM 读该行，或等待备份完成；保留源槽 |
| D2H 完成 | 记录本机尾缓冲中已写的有效区间。当前写者可在保护下读取，追加写避开在读区间。该范围仍受本机缓冲的生命周期约束 |
| 私有版本提交成功 | 取得覆盖必要层与平面的收据后，推进可从池找回、可供授权接手方使用的已提交水位。提交未决时保留最后一份有效副本并查证 |
| 满页、PD 交接或请求结束 | 满页封为私有对象并转至池 owner。PD 可密封尾页有效长度与状态。正常结束或取消后撤销新读、排空事件，再显式删除或从结束时起短 TTL 回收 |
| 多轮选择复用 | 默认不扫描其它请求的私有输出。产品显式启用且获授权时，由所有者把已密封、已验完整的页条件发布到共享清单；仅延长 TTL 不授予共享读权限 |

```mermaid
sequenceDiagram
  participant P as 当前写者实例
  participant O as WriteBlocks 后端
  participant W as DataSystem 池与客户端
  participant D as 接手的 decode 实例
  P->>W: BeginWrite 私有分片，绑定本代写窗口
  P->>O: WriteBlocks 已接受范围，依赖 KV 生产完成
  O-->>P: 成功，绑定目标有效字节已就绪
  P->>W: Commit 私有版本、有效长度和要求的确认等级
  W-->>P: 已确认的私有 ObjectRef
  alt 继续本请求
    P->>P: 记录已提交水位，后续层按需读取
  else 交接或迁移请求
    P->>P: 停止推进该分支写入，密封末页
    P->>D: 请求代次、授权、末位置、分片及辅助状态引用
    D->>W: Retain 共享前缀与获授权的私有清单
    W-->>D: 可恢复版本及有效范围
    D->>D: 准备必须常驻的状态
    D->>W: BeginWrite 按交接授权及旧写者代次条件接手
    W-->>D: 新代次写租约或同一交接的原结果
    D-->>P: 同一交接代次 ACK
    P->>W: 归还本方引用，排空本方在途访问
  end
```

交接记录保存请求身份、授权接手方、旧/新写者代次、已封存范围和稳定的交接操作标识。DataSystem 可用请求私有清单承载分片引用，接手方调用 `Retain / DropLogicalRef` 保活或归还。接手方首次 `BeginWrite` 携带交接授权，DataSystem 条件检查旧写者代次、原子登记新写者，重试按同一操作标识返回原结果。之后的 `Commit` 校验当前写者代次。接手实例取得新写权后继续该分支，原实例收到匹配 ACK 后归还本方引用。ACK 丢失时原实例保留源和交接记录，查询或重发同一代次。交接发生在 prefill 结束时，私有尾段也可以是尚未凑成完整共享页的 prompt 行。

<a id="faults"></a>

## 持久化、超时与故障恢复

| 策略 | 发布与故障后承诺 |
|---|---|
| 临时/可重算 | owner 收到并校验对象即可返回池提交。单节点 DRAM 与 worker spill 的故障域需明示；丢失后缩短前缀或精确重建。活动 decode 唯一历史另有保护 |
| 异步写回 | 分别报告池内提交与后端写入完成。只有所有 payload 取得后端确认后才能耐久发布 manifest；缺少确认接口的组合只返回池内提交 |
| 同步持久 | 对已启用且能在约定故障域恢复的后端，先按同步策略写 payload，再条件发布同级耐久 manifest；两者校验通过才报告可恢复。后端离线时返回失败，或由调用方显式选择较弱等级 |
| 重启/驱逐 | 重建目录或按确定性 key 读取 manifest，校验兼容域、版本、长度、摘要与分片；旧设备绑定作废。先移除索引可见性，等逻辑引用及物理租约释放后才清理 payload |

**两个容易混淆的失败时刻。** Prefill 写分片时设备已完成，owner 提交超时，框架用同一 opId 调用 `QueryCommit`。得到满足要求的收据才把该分片计入发布，未决则保留可恢复副本。Decode 读分片时 URMA 已完成，H2D 中途取消，框架阻止旧计划放行 attention，DataSystem 保留读租约，直到搬运插件的最后一次访问已排空。已经被改写的目的槽须失效并重建，收到旧请求代次的成功通知也不能恢复其可见性。

<a id="test-vector"></a>

## 用两个源页核对字节、下标和完成时刻

本用例使用两页、每页两行、每行两字节。将已提交的本机页 A 填为十六进制 `10 11 | 12 13`，远端页 B 填为 `20 21 | 22 23`；逻辑行依次为 0–3。本层选择 `[3, 0, 3, padding]`，初始热区为空。本例给行 3 分配槽 7、行 0 分配槽 2，源页窗口只容纳一页。

| 检查时刻 | 框架看到什么 | 池与搬运后端看到什么 |
|---|---|---|
| A 已完成，B 尚未到达 | 本层仍待取，不发 attention | 槽 2 为 `10 11`；A 的末次读完成后可释放窗口，保留 HBM 槽 |
| B 的 URMA 已完成，PCIe 尚未完成 | 仍未就绪 | 可以读租约绑定 B；槽 7 仍不可消费 |
| B 的 PCIe 已成功且计算流可见 | attention 下标为 `[7, 2, 7, padding]`；重复选择保留两次 | 槽 7 为 `22 23`；两个未选中的行和目的区哨兵不变 |
| 用取消替换最后一次成功 | 请求不能消费这次计划；新的 request epoch 不接受其迟到回执 | 回收前排空旧写，原租约与预算归还一次 |

同一页 B 若缺少必要辅助分片，另一个请求对 A/B 的前缀命中应截在 A；只有完整 B 的共享 manifest 已发布才可延长命中。各模块可按自身 fixture 格式编码上述输入和断言。

各模块独立走查后，单 GPU 与双机的验证条件见[阶段一联调验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md#integration-gates)。阶段二至四新增后端时，用同一输入比较新路径与强制退回阶段一的结果，分别验证各设备流、事件和图的完成语义。
