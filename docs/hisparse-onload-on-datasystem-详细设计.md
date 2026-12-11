# HiSparse onload on DataSystem 跨模块详细设计

三方按下述拟议契约交换对象版本、绑定、计划和完成状态。先查[共同 API](#contracts)，再按请求路径看[共享前缀](#publish-reuse)、[稀疏 onload](#sparse-onload)或[私有写回与交接](#private-handoff)。各方用[同一份字节样例](#test-vector)核对读写结果。

## 1. 逻辑标识、物理位置和计划

| 类型 | 生产者 → 消费者 | 必需信息与有效期 |
|---|---|---|
| CompatibilityId | M1 → M2（不透明） | 授权域、模型权重/revision、影响 KV 的适配器、位置编码/attention mask 语义、布局/量化方案、页大小、切分方式及必要辅助状态版本。多模态/嵌入输入须有稳定内容身份，否则关闭该部分复用 |
| PageKey / Manifest | M1 构造，M2 存取 | 前缀哈希链包含父哈希、规范化 token 和语义输入。manifest 编码格式版本、兼容域、有效 token 数、必要层组/分片/平面/辅助状态的对象引用、长度和校验。示意键为 `p.<域摘要>.<链摘要>`、`o.<写入标识>.<分片号>`，实际编码使用合法字符；服务端从已认证会话取租户 |
| PrivatePage | M1 → M2 | 请求实例 UUID、attempt/分支代次、页序号、shard、已确认行数和写入序号；只有所有者及明确授权的 PD 接手方可访问 |
| ObjectRef / LocationHint | M2 → M1 客户端 | 不透明键 + 内容版本；位置提示可标示本机、远端、需恢复、缺失/未知。放置可变，定位成功只表示查询时看到一个候选 |
| ReadLease / WriteLease | M2 → M2 binder | 指定内容版本、worker 实例代次、区域/分配代次、合法区间、访问权限、lease id。读取原子校验并固定具体物理区间（extent）；写者独占未提交区间 |
| Binding / LayoutPair | M2 binder、M1 → M3 | 绑定只在当前进程/设备/上下文和租约下有效，可持有映射、staging 或设备传输实体。两端分别给出页容量、页字节跨度、各段起点/行步长/长度、可访问字节数。C4 的 value 和 scale、MHA 的两个平面都要覆盖 |
| GatherPlan / Completion | M1 → M3 → M1/M2 | 将原生计划归一为源绑定索引与行、目的槽与行，带有效条目数、容量及计划代次。保留重复输入到输出位置的映射。完成包含操作结果和消费侧可等待的 fence |

设备 VA、文件描述符和 MR 凭证只在绑定有效期内使用。进程或 worker 重启后重新解析与绑定。越界计划在执行前拒绝，无法直接执行的布局由适配器显式选择转换路径。

<a id="domain-model"></a>

### 1.1 UML 对象关系与所有权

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

以“复用连续前缀”进入“按本层 top-k 补齐热槽”为例，M1 为活动请求持有 LogicalRef，M2 可以换掉本机缓存中的物理页。本层实际要读时，M2 为某个 ObjectRef 固定具体分配，M1 取到本进程的 Binding，再将页内行与预留目的槽交给 M3。搬运成功后可以释放本波源租约，HBM 槽由 M1 继续持有至 attention 末次读结束。私有尾页走同一写绑定与提交接口，其版本仅在获授权的请求及 PD 接手方之间传递。

<a id="contracts"></a>

## 2. 接口与完成边界

以下为逻辑签名。ctx 包括已认证会话、请求或操作标识、截止时间和协议版本。每个参数的字段、类型、单位与失败取值见[推理全流程与接口明细](hisparse-onload-on-datasystem-推理全流程与接口明细.md)。批量接口按输入位置返回独立的值或错误。SDK 可按键数、报文大小与剩余预算分批。同键请求即使在服务端合并，返回时也要恢复原顺序和重复位置。M2 区分逐项成功、权威目录确认不存在和查询超时未决，M1 据此决定缩短前缀、等待或重试。

```text
M1 适配器调用，M2 实现
Resolve(ctx, keys)                          -> Item<LocationHint>[]
Prefetch(ctx, refs, byteBudget)             -> Ticket<Item<MaterializedRef>[]>
AcquireRead(ctx, ref, expectedVersion, range) -> Item<ReadLease>
Retain(ctx, manifestRef, requestEpoch)       -> Item<LogicalRef>
DropLogicalRef(ctx, logicalRef)               -> Status
BeginWrite(ctx, intent, size, policy, opId) -> Item<WriteLease>[]
Commit(ctx, writeLease, validBytes, digest, requiredAck, opId) -> CommitReceipt
Abort(ctx, writeLease, opId)                -> Status
QueryCommit(ctx, opId)                      -> ReceiptOrPending
PublishManifest(ctx, pageKey, manifest, requiredAck, opId) -> ManifestReceipt
Release(ctx, readLease)                     -> Status

M1 适配器调用，M2 的执行进程内客户端实现
Bind(lease, deviceContext, access)                  -> Binding

M1 适配器调用，M3 的设备后端实现
GatherRows(boundRead, layouts, plan, hotView, stream, deps) -> Completion
WriteBlocks(boundWrite, layouts, ranges, deviceView, stream, deps) -> Completion
```

- **写入与发布。** M1 在 `BeginWrite` 声明分片、共享或私有范围、确认策略，M2 选择 owner。每个 TP 分片、PP 层组或 K/V 平面由实际单写者提交，已证明字节等价且在部署中共享的副本可选代表写者。M1 收齐所需等级的收据后，交付带角色和版本引用的 manifest。M2 校验依赖并按页键条件发布。
- **逻辑保活与物理取数。** `Resolve` 返回候选键和版本。`Retain` 原子保活指定清单及其必要依赖，返回含有效 token 数和各分片 ObjectRef 的只读清单视图。`Prefetch` 逐项报告物化结果，完成与获取读租约之间仍可能淘汰。`AcquireRead` 原子校验版本并固定实读区间，省略范围时取有效对象全长，失败则重查。本机就绪可直接申请租约。
- **完成与回收。** M1 与 M2 的本地客户端核验 M3 的 Completion 成功终态，以同流顺序或显式 wait 建立消费依赖。写目标须在 D2H 及必要的 host scatter 后可读，才能 Commit。绑定、计划和地址表保留到末次访问结束才可释放，HBM 目的槽还须保留至 attention 末次读。worker 接收租约及操作标识，本地后端持有设备 stream 和 event。
- **重试与撤销。** opId 在重试中稳定且绑定内容摘要。等价提交返回既有结果，冲突显式失败，未知提交按原 opId 查询权威记录。取消或失联时先停止新操作并隔离在途分配，取得完成或驱动撤销且已排空的证据后才能复用。未取得证据时另配新区间。

**内容版本与绑定代次。** 同一内容在迁移、重载后仍可由原 ObjectRef 引用。每次获取读租约时逐分片核验内容版本、worker 实例和实际分配代次。某个分片换代即重建该分片的绑定，仍在途的旧操作继续使用隔离区间直至排空。[单分片换代的验收输入](hisparse-onload-on-datasystem-阶段一并行任务清单.md#gate-g2)

能力协商覆盖端点、拓扑、读写方向、可导入内存或 peer DMA、对齐、长度、图捕获、在途量、完成与撤销语义及 ABI 版本。M2 选路，M3 执行。注册失败时可在预算内退回 staging。各接口逐项 IPO 及算子约束分别见[M2 API 表](hisparse-onload-on-datasystem-DataSystem改造.md#ds-api)与[M3 算子目录](hisparse-onload-on-datasystem-算子设计.md#op-catalog)。

| 对外结果类别（逻辑） | 谁处理 | 对当前请求的影响 |
|---|---|---|
| READY / PENDING | M2 返回逐项结果，M1 串接 fence | 必需项 PENDING 时挂起该层，可调度其他就绪请求 |
| NOT_FOUND / STALE | M1 缩短候选前缀或重查，M2 拒绝旧绑定的新提交，排空既有操作 | 已进入 decode 的请求从权威副本恢复；若丢失，从已确认输入与生成历史精确重建，无法重建则报错 |
| NO_CAPACITY / TIMEOUT | M2 返回预算或未完成子集，M1 限流、分批或重算 | 保留当前计划代次，不把仍有效的 top-k 行填默认值后继续 |
| UNSUPPORTED | M2/M3 在探测或绑定时返回 | 转本机 staging/已验证后端，或在启用前报告配置不支持 |
| CORRUPT / CONFLICT / UNKNOWN_COMMIT | M2 校验并查证，M1 不登记受影响页 | 不完整前缀与写入中的分支对共享读者不可见 |

<a id="publish-reuse"></a>

## 3. Prefill 写回与跨请求前缀复用

```mermaid
sequenceDiagram
  participant P as Prefill 实例 / M1
  participant W as M2 池与目录
  participant X as M3 写算子
  participant D as 复用前缀的新请求 / M1
  P->>W: BeginWrite（页和物理分片、写意图、确认等级）
  W-->>P: 选定 owner，授予私有写租约
  P->>W: 本地客户端 Bind 写窗口
  W-->>P: 受限写绑定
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

1. Prefill 可按层重叠计算与 D2H。源 HBM 页在 D2H 完成前保留；若本地 ingress 是活动请求的唯一正确副本，须保留到远端 owner/目标等级确认或另有精确重建来源。页所需对象均成功后，**最后一次条件发布不可变 manifest**使整页对共享读者可见。失败产生的未引用对象后台回收。部分页按私有尾页处理。
2. M1 从首 token 按页计算候选，M2 批量查精确键。取首个缺页、版本不符、授权失败或必要分片/辅助状态不可恢复之前的区间。例：四页候选中第 3 页缺一个 TP 分片，即使第 4 页齐备，也最多复用前两页。全命中仍服从框架对最后一个 token/logits 的重算规则。“最长掩码匹配”在此按**相同 mask/位置语义下的最长连续 token 前缀**设计。
3. 用逻辑保活确保请求能找回命中前缀的字节，准入时恢复必须常驻的 indexer 等依赖。历史 KV 可随层按需读取。仅支持整前缀导入本地的实现属于兼容路径，计入预算；超额走有界 provider 或缩短命中重新 prefill。

<a id="sparse-onload"></a>

## 4. 阶段一精确 onload

下图说明在一次调用中会用到哪些算子。M1 的驻留解析使用框架身份和热区状态。M2 的 `Resolve` 则查询对象版本与位置。设备侧的 `reach` 是 M1 按 M2 提示维护的可达性快照，实际提交搬运仍需与当前版本匹配的绑定。

```mermaid
flowchart TB
  Entry["M1 · 当前层有效选择"] --> Hit{"已在 HBM 有效驻留？"}
  Hit -->|命中| Keep["保留该位置的 attention 下标"]
  Hit -->|真实 miss| Route{"本次采用的计划来源"}
  Route -->|原生分段 miss 计划| Split["按 reach 分出本地与待物化项 · 可用 ByReach"]
  Route -->|可选框架优化| Native["vLLM 或 SGLang 的驻留核在解析时分流"]
  Split --> Wave["保存本步有效选择与已分配的槽"]
  Native --> Wave
  Wave --> Ready{"本波源版本已本地就绪？"}
  Ready -->|否| Fetch["M2 · Prefetch，从 owner 物化或从持久层恢复"]
  Ready -->|是| Lease["M2 · AcquireRead 与 Bind"]
  Fetch -->|成功| Lease
  Lease --> Copy["目的槽就绪，M3 执行 GatherRows"]
  Copy -->|仍有本步未搬项| Ready
  Copy -->|全部成功| Join["M1 · 合并原始选择顺序，等待消费流就绪"]
  Keep --> Join
  Join --> Attn["运行本层 attention，末次读后归还目的槽"]
  Copy -->|失败或取消| Recover["隔离旧代次并排空，失效受影响槽，重试或报错"]
```

prefill staging 有单独的计划入口。框架给出 host 拷贝 mask，`ByMask` 压紧该分支的有效拷贝条目，绑定后复用 `GatherRows`，交回 prefill 的目标视图。全热 decode 可以跳过 M2/M3。采用先写身份的旧解析实现时，M1 须先隔离其计划和目的槽，可用 `rollback_remote_identity` 失效待取项的推测身份，并在本步补齐后再发布。算子的字段、回滚前提与可选钩子逐项列在[算子设计中的七项操作](hisparse-onload-on-datasystem-算子设计.md#op-catalog)。

**远端真实 miss 的正常时序**

```mermaid
sequenceDiagram
  participant F as M1 工作集和 indexer
  participant C as M2 本地客户端和 worker
  participant R as 远端池 owner
  participant G as M3 设备算子
  F->>F: 本层 top-k 产生热命中与待取行，保留计划
  F->>C: 批量定位所需的不同页
  loop 按预算分波物化与换入
  opt 当前窗口缺少对象
    C->>R: 预留本地预算，按对象向 owner 请求
    R-->>C: URMA 写入本地 DRAM，完成并校验
  end
  C->>C: AcquireRead 并 Bind，固定源与代次
  C-->>F: 本地可消费绑定或逐项失败
  F->>G: 按窗口 GatherRows 至预留 HBM 槽
  G-->>F: 成功状态与可见 fence
  F->>C: 本波末次源读结束，Release 并回收窗口
  end
  F->>F: 全部有效行成功后发布驻留映射，执行 attention
```

- **热命中与预测失误。** 已驻留行保留原生下标。预测遗漏了本层真实 miss 时，M1 在图外导出必要页 ID 并合并重复页，以原计划代次按预算分波补取。单层有效工作集超过可用热槽时减小批次，或选择框架支持的等价计算路径。
- **映射发布。** M1 以私有计划或隔离槽保护提前更新的身份与 LRU。部分写入后失败，须待旧 DMA 排空再失效、重建受影响槽和共享计划。[两框架的驻留语义](hisparse-onload-on-datasystem-推理框架改造.md#framework-resolver)
- **回放与预算。** 只在容量、地址和设备依赖均稳定时捕获计算段。回放之间更新地址表须靠有序事件或双缓冲，当步出现未知远端 miss 时走 eager 或分段执行。M2 给需求读和写回保留进展余量，优先削减预测预取。单个最小物化单元超出窗口时减小物化单元或拒绝该配置。[窗口生命周期](hisparse-onload-on-datasystem-DataSystem改造.md#ds-window)

<a id="private-handoff"></a>

## 5. 私有尾页写回与 PD 交接

| 时点 | 写入、可见性、回收 |
|---|---|
| 新 token 完成计算 | 保留 producer 事件、逻辑位置和原生设备槽，将已接受的新 token 追加到当前请求/分支的未满页。推测 token 使用独立代次，接受后才能推进有效长度 |
| D2H 仍在途 | 请求从原生 HBM 读该行，或等待备份完成；保留源槽 |
| D2H 完成 | 按必要平面/层的实际可见范围推进私有有效水位。读取已写行时持有读保护；追加区间不能与读者冲突。可用有界独占尾缓冲或密封只读分片实现 |
| 满页、PD 交接或请求结束 | 满页封为私有对象并转至池 owner。PD 可密封尾页有效长度与状态。正常结束或取消后撤销新读、排空事件，再显式删除或从结束时起短 TTL 回收 |
| 多轮选择复用 | 默认不扫描其它请求的私有输出。产品显式启用且获授权时，由所有者把已密封、已验完整的页条件发布到共享清单；仅延长 TTL 不授予共享读权限 |

```mermaid
sequenceDiagram
  participant P as M1 当前请求所有者
  participant O as M3 写算子
  participant W as M2 池与客户端
  participant D as M1 接手实例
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

交接记录保存请求身份、授权接手方、旧/新写者代次、已封存范围和稳定的交接操作标识。M2 可用请求私有清单承载分片引用，接手方调用 `Retain / DropLogicalRef` 保活或归还。接手方首次 `BeginWrite` 携带交接授权，M2 条件检查旧写者代次、原子登记新写者，重试按同一操作标识返回原结果。之后的 `Commit` 校验当前写者代次。D 可在取得新写权后继续该分支，P 收到匹配 ACK 后归还本方引用。ACK 丢失时 P 保留源和交接记录，查询或重发同一代次。交接发生在 prefill 结束时，私有尾段也可以是尚未凑成完整共享页的 prompt 行。

<a id="faults"></a>

## 6. 持久化与故障语义

| 策略 | 发布与故障后承诺 |
|---|---|
| 临时/可重算 | owner 收到并校验对象即可返回池提交。单节点 DRAM 与 worker spill 的故障域需明示；丢失后缩短前缀或精确重建。活动 decode 唯一历史另有保护 |
| 异步写回 | 分别报告池内提交与后端写入完成。只有所有 payload 取得后端确认后才能耐久发布 manifest；缺少确认接口的组合只返回池内提交 |
| 同步持久 | 对已启用且能在约定故障域恢复的后端，先按同步策略写 payload，再条件发布同级耐久 manifest；两者校验通过才报告可恢复。后端离线时返回失败，或由调用方显式选择较弱等级 |
| 重启/驱逐 | 重建目录或按确定性 key 读取 manifest，校验兼容域、版本、长度、摘要与分片；旧设备绑定作废。先移除索引可见性，等逻辑引用及物理租约释放后才清理 payload |

**两个容易混淆的失败时刻。** Prefill 写分片时设备已完成，owner 提交超时，M1 用同一 opId 调用 `QueryCommit`。得到满足要求的收据才把该分片计入发布，未决则保留可恢复副本。稀疏换入读分片时 URMA 已完成，H2D 中途取消，M1 阻止旧计划放行 attention，M2 保留读租约，直到 M3 的最后一次访问已排空。已经被改写的目的槽须失效并重建，收到旧请求代次的成功通知也不能恢复其可见性。

<a id="test-vector"></a>

## 7. 三方共同测试向量

本用例使用两页、每页两行、每行两字节。将已提交的本机页 A 填为十六进制 `10 11 | 12 13`，远端页 B 填为 `20 21 | 22 23`；逻辑行依次为 0–3。本层选择 `[3, 0, 3, padding]`，初始热区为空。本例给行 3 分配槽 7、行 0 分配槽 2，源页窗口只容纳一页。

| 检查时刻 | M1 可观察结果 | M2 / M3 可观察结果 |
|---|---|---|
| A 已完成，B 尚未到达 | 本层仍待取，不发 attention | 槽 2 为 `10 11`；A 的末次读完成后可释放窗口，保留 HBM 槽 |
| B 的 URMA 已完成，PCIe 尚未完成 | 仍未就绪 | 可以读租约绑定 B；槽 7 仍不可消费 |
| B 的 PCIe 已成功且当前流可见 | attention 下标为 `[7, 2, 7, padding]`；重复选择保留两次 | 槽 7 为 `22 23`；两个未选中的行和目的区哨兵不变 |
| 用取消替换最后一次成功 | 请求不能消费这次计划；新的 request epoch 不接受其迟到回执 | 回收前排空旧写，原租约与预算归还一次 |

同一页 B 若缺少必要辅助分片，另一个请求对 A/B 的前缀命中应截在 A；只有完整 B 的共享 manifest 已发布才可延长命中。各模块可按自身 fixture 格式编码上述输入和断言。

各模块独立走查后，单 GPU 与双机的验证条件见[阶段一联调验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md#integration-gates)。阶段二至四新增后端时，用同一输入比较新路径与强制退回阶段一的结果，分别验证各设备流、事件和图的完成语义。
