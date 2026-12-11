# DataSystem 怎样保存 KV、按需取回并安全复用本地内存

一份 prefill 页由 KV、索引器等必需分片组成。推理框架将分片交给本机 worker，worker 按策略放到池中的负责节点（owner）。全部分片取得要求的确认后，目录发布不可变清单（manifest）。下一请求因此可以保活这段前缀，等本层选中行时才取字节。新生成的 decode 页写入请求私有域。

开发 DataSystem 时要分别判断三个时刻。**可发现**发生在目录发布完整清单时，**可绑定**发生在 worker 固定本次访问的实际内存后，**可回收**发生在最后一个设备或传输使用者排空后。以下按调用次序、数据路径和故障恢复描述这三处检查。源码定位基于 `5b4a04f83eda`。[客户端与 worker 的接口](#ds-api) · [源码修改点](#ds-changes) · [并行开发与验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md#pool-tasks)

<a id="ds-components"></a>

## 组件部署与 KV 数据路径

框架适配器在推理进程内调用 DataSystem 客户端。本机 worker 负责缓存放置、取回、配额和租约（架构中的 L3）。传输层按设备验证物理区间（L4）。池 worker 与主元数据服务保存和发布对象、清单及收据，按策略写入持久后端（L5）。DataSystem 源码里的 *L2 cache* 指这里的二级存储后端。

细线表示控制调用和确认，粗线表示 KV 字节实际经过的链路。

```mermaid
flowchart LR
    subgraph APP["推理进程"]
        F["框架适配器"]
        S["DataSystem 客户端会话"]
        B["本进程设备绑定器"]
        K["行搬运算子 / GPU 热槽"]
        F -->|读写意图| S
        S -->|租约与访问方向| B
        B -->|框架转交 Binding| K
        K -->|Completion| F
    end
    subgraph LOCAL["本机 DataSystem worker"]
        Q["配额、位置选择与物化队列"]
        L["分配表与租约表"]
        H["有界 ingress / 读窗口"]
        Q -->|预留字节| L
        L -->|固定物理分配| H
    end
    subgraph POOL["DataSystem 池"]
        D["对象目录、manifest 与收据"]
        R["远端 owner 内存"]
        P["持久化后端"]
    end
    S -->|查询、保活、发布或查证| D
    S -->|预留或取回| Q
    S -->|获取或归还租约| L
    Q -->|登记并确认放置| D
    D -->|条件发布与恢复校验| P
    H ==>|写回分片 / host URMA| R
    R ==>|读取对象 / host URMA| H
    H ==>|选中行 / PCIe| K
    K ==>|有效范围 / PCIe| H
    R ==>|按策略保存载荷| P
    P ==>|恢复指定内容版本| R
```

读窗口和写 ingress 共用本机字节预算。远端 owner 是图示部署的一种放置结果，本机 owner 直接使用本机副本。目录与收据是逻辑职责，可以映射到已有主元数据服务和 worker 发布流程。持久恢复的实际目标由 DataSystem 按恢复策略选择，图中给出恢复到 owner 再物化的一条路径。硬件地址、设备事件和行搬运计划只在推理进程解释。worker 接收对象版本、分配代次、操作标识和可查证的完成确认。

<a id="ds-api"></a>

## 框架与 DataSystem 如何调用这 12 个 API

框架适配器调用客户端会话。客户进程在设备上下文内执行 `Bind`，对象操作由 worker 或目录执行。每个表按触发时机列出输入、执行中的状态变化，以及调用方能据此作出的判断。批量调用保留重复输入的位置，逐项返回成功、权威缺失或查询未决。[完整调用签名与状态码](hisparse-onload-on-datasystem-详细设计.md#contracts)

### 写入、确认与条件发布

| 调用与触发时机 | 调用方传入 | 执行者与状态变化 | 返回值和失败处理 |
|---|---|---|---|
| `BeginWrite`，prefill 分片或私有尾页需要写回 | 会话、写入身份与范围、大小、放置/确认策略、opId | worker 放置逻辑选择 owner，配额账本预留 ingress，分配表登记独占区间 | 返回 WriteLease。预算不足返回 NO_CAPACITY，框架限流或延后写入，保留原始数据 |
| `Commit`，搬运算子确认有效字节到达绑定的 host 目标后 | WriteLease、有效字节数、摘要、确认等级、opId | worker 封存该分片，按要求将内容交给 owner、登记可找回的位置或写入持久层，将实际等级写入操作记录 | 返回分片 CommitReceipt。超时且结果未知时查同一 opId，框架保留可恢复来源和未决状态 |
| `QueryCommit`，提交或条件发布应答遗失 | 已认证会话、原 opId | 目录按原 opId 读取权威记录，核对操作内容、状态和实际确认等级 | 返回原收据、已中止或待决。待决分片不能计入已满足的 manifest 依赖 |
| `Abort`，写入失败或调用方取消 | WriteLease、opId | worker 关闭未提交写入的新访问，客户端和 worker 等待所有旧写排空，再归还 extent 及配额 | 返回中止或该操作的既有终态。Commit 与 Abort 竞争时以同一操作记录查证，已提交内容仍受引用关系保护 |
| `PublishManifest`，完整 prefill 页的所有必需分片有收据时 | 页键、兼容域、必需角色及带版本/长度/摘要的引用、所需确认等级、opId | 目录验证完整性和确认等级，按页键条件发布，建立 manifest 到分片的引用。耐久发布还需同级 manifest 保存成功 | 返回可发现的清单版本及其收据。必需项失败则保留未发布状态，重复等价发布可复用，不同内容报冲突。私有 decode 尾页不调用此入口 |

**阶段一 SDK 的并发发布入口。** 上表中的条件发布由 `HiSparseStore.prefix_candidate(page_key, roles=...)` 提供。每次候选取得独立 UUID，每个角色分别完成写入，最后一次目录条件写选出完整清单。两个内容相同的写者可以得到同一个公共版本，即使各自写入时的对象 ID 不同。写者通过 `candidate.matches` 和返回的胜者引用决定是否继续共享。写失败、未确认和候选内容分歧各有独立处理。[三方输入、判定与验收](hisparse-onload-on-datasystem-详细设计.md#upstream-publication) · [DataSystem SDK](../yuanrong-datasystem/python/yr/datasystem/hisparse.py)

当服务要求在生产者进程退出后收回孤立分片时，为各写者配置持久的 `candidate_journal_dir`。SDK 在写入前登记角色，为正在访问目录的写者保留候选，在确认发布或落选后完成清理。运维确认原写者及已提交的远端操作结束后，可用同一存储域的 `reconcile_journal_offline(path)` 对账单条记录。恢复过程保留目录中胜者的分片，可在中断后再次执行。[SDK 配置与恢复操作](../yuanrong-datasystem/docs/source_zh_cn/best_practices/hisparse_host_pool.md)

### 查找并保活前缀

| 调用与触发时机 | 调用方传入 | 执行者与状态变化 | 返回值和失败处理 |
|---|---|---|---|
| `Resolve`，请求准入查有序页键或层内定位对象 | 认证域、有序 keys | 目录读取当前位置、内容版本、可取性，区分本地、远端、需恢复和缺失 | 返回逐项 LocationHint，候选页包含 manifestRef。缺失的前缀由框架在首个缺口截断。已接受的活动历史按恢复路径处理 |
| `Retain`，框架准备接纳候选页时 | 指定键和版本的 manifestRef、请求 epoch | 目录原子取得清单及所有必需依赖的逻辑引用，保护活动请求获得同版本字节的能力 | 返回 LogicalRef 和只读清单视图。任一依赖不可保活时本页不计入命中，若并行检查了后续页，应归还未接纳页的引用 |
| `DropLogicalRef`，请求完成、丢弃候选或 PD 接手已确认 | 会话、LogicalRef | 目录幂等归还该请求的保活引用，继续核算其他请求、清单和物理租约的引用 | 返回释放状态。私有数据在结束后按策略清理，仍被其他使用者引用的共享分片继续可用 |

### 物化、绑定和归还本次搬运使用的字节

| 调用与触发时机 | 调用方传入 | 执行者与状态变化 | 返回值和失败处理 |
|---|---|---|---|
| `Prefetch`，当层所需对象在远端或持久层 | 带版本的 refs、字节预算、截止时间 | 物化队列按租户、内容版本与目标合并在途请求，预留窗口，远读/恢复后核对版本和完整性，再标记本地已物化 | 返回 Ticket 及逐项 MaterializedRef 或错误。排队、超额或取消订阅都不使该项变为可读，其他订阅者继续等同一次传输 |
| `AcquireRead`，本机已有候选副本且即将搬运行 | 对象引用、预期版本、有效范围、读取会话 | worker 原子校验授权、身份、版本、可读范围并固定该物理 extent 的分配代次 | 返回 ReadLease。失配或本机已驱逐时重查/物化。成功后再调用 Bind |
| `Bind`，读或写租约交给搬运算子前 | 活租约、设备/context、权限与区间 | 客户端绑定器校验分配代次及授权，验证该设备的直接映射或建立有界 staging，保留局部资源 | 返回受限 Binding 和就绪依赖。映射不适用可转 staging，均不可用时返回 UNSUPPORTED 或容量错误 |
| `Release`，本波末次访问绑定字节已结束 | ReadLease，客户端核实搬运算子的完成/排空证据 | 客户端归还映射引用，worker 解除本次物理 pin，其他读者仍持有各自的保护 | 幂等返回状态。最后一个使用者退出后窗口才可复用。框架的 HBM 槽另需保护至 attention 最后一次读 |

首次支持远端写回就需要处理应答遗失。调用方保留原 opId 和可恢复的源，查到已提交的同内容收据后再发布。若该部署只承诺 owner 内存确认，仍需处理这样的未决提交，后续可独立增加耐久后端收据。

每次 worker 重启均产生新的会话代次。设备地址仅在绑定的进程和设备上下文有效。若导出的 fd/MR 涵盖其他租户数据，应按租户或信任域分配，或改走受控复制。算子内范围检查不足以隔离持有整个 fd 的进程。

## 远端写回与按需读取怎样共用本地 DRAM

### 写入、远端放置与本地释放

1. 框架提交待 offload 的 prefill 分片或 decode 私有快照。worker 根据数据放置配额、各 worker 可用容量和队列深度确定 pool owner，在本机给本次 D2H 预留有限的写入窗口。进入高水位即提前转移封存对象，达到硬上限拒绝新预留，向框架返回可重试的背压及 deadline。
2. GPU 在生产事件之后将有效字节经 PCIe 写入该窗口。搬运算子的完成事件可观测后才允许封存。传输失败或请求取消保留最后一个可读版本，禁止复用在途目标区域。
3. owner 在远端时，可将本机封存的页通过 DataMigrator 的目标节点路径交给远端。目标 worker 先取得配额、接收同一代完整载荷并验证，目录确认已经换主或已登记符合策略的可恢复位置。记录远端接收和目录提交两个结果。若策略要求持久化，再等待相应的持久化确认。各分片可并行转移，失败重试以操作 ID 限定在同一代。
4. 本机 worker 收齐策略要求的确认并核对在途读写已结束，降级或回收本机副本，再归还配额。搬移成功但目录结果未知时保留源，恢复时核对 owner、内容代际与凭据。远端 DRAM 接收只扩充可用内存，其故障域取决于副本策略。持久化确认需要单独的 L5 收据。

**按物理字节计费。** 本机副本、写 ingress、读 staging、图回放 pin、残缺页和待排空区间共享硬上限，每个 extent 计一次。另计已注册的全部锁页字节，包括后台分片 pin。每批和每租户设在途上限，给阻塞读预留空间，先削减预测预取。迁移停滞时降低并发或暂停准入，保留唯一权威副本。多页 miss 可分波填入本步预留的 HBM 槽。若当前步工作集已超过 HBM，框架负责等价分块或调整调度。

**物化多大的对象。** 先以“单层、单逻辑页、单分片一个载荷对象”作为容量测量基线。131,072 个 token、每页 64 个 token、61 层时，单请求就有 124,928 个载荷对象，辅助状态和独立分片另计。可对照测量两种粒度：

| 备选粒度 | 可能节省什么 | 如何保持可寻址和可恢复 |
|---|---|---|
| 页内连续行组成更小的对象 | top-k 很分散时，一次物化携带的未选行较少。对象数、目录查询与传输请求可能增加 | 清单记录分片的内容键、预期内容版本和页内覆盖范围。必需范围全部封存并校验后才能共享整页 |
| 同一层和分片的连续页聚合为一个对象 | 减少目录项、批量查询与对象建链的固定开销，一次取回可供相邻多页复用 | 每一逻辑页引用聚合对象的键、版本和字节范围。命中判断仍逐页校验，稀疏读取可能为了单行取回整个聚合对象 |

两种布局都用相同 top-k、并发与容量预算比较，记录 master/worker 元数据峰值、每步唯一对象数、RPC 数、URMA 实传字节和 PCIe 有效行字节。阶段一的 URMA 以真实物化单元计费，行范围描述本身不会缩短网络传输。最大必需物化单元须放得进需求读可用窗口，超过时缩小单元或在准入时报告配置不支持。各层本地副本在已有可恢复来源且访问排空时可分别回收，跨层共享可见性由清单保证。[双机容量验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md#gate-g2)

### 远端稀疏读取与本机绑定

```mermaid
sequenceDiagram
    participant F as 框架适配器
    participant C as DataSystem 客户端
    participant W as 本机 worker
    participant R as 远端 pool owner
    participant K as GPU 搬运算子
    F->>C: Resolve 对象与版本
    C->>W: 批量位置查询
    W-->>C: 本地可取或需物化
    opt 本地无完整副本
        C->>W: Prefetch 限额窗口
        W->>R: 申请同一版本的远读
        R-->>W: URMA 写入预留的本地 SHM
        W-->>C: 传输完成、版本校验、页可读
    end
    C->>W: AcquireRead 核对并 pin
    W-->>C: ReadLease
    C->>C: Bind 至本进程和 GPU
    C-->>F: 绑定表及可读项
    F->>K: GatherRows 经 PCIe 取指定行
    K-->>F: 完成事件与状态
    F->>C: 本波末次访问 host 源已结束，Release
    C->>W: 解除物理引用
```

阶段一按对象经 host URMA 取回，多行同页只需物化一次。稀疏读取只需要所选行的有效载荷，PCIe 实传量还取决于 staging 和布局。两跳分别记录实际字节和完成状态。部署允许 TCP 回退时，应记录实际协议，双机 URMA 验收只采计确实使用 URMA 的样本。

<a id="ds-storage"></a>

## 哪些数据可跨请求共享，哪些承诺在重启后仍有效

| 对象 | 可见性与索引 | 生命周期与写入策略 |
|---|---|---|
| prefill 完整分片 | 存于租户隔离的不可变对象键，未发布的分片对前缀索引不可见。框架在 manifest 中声明父前缀、页边界/有效行、版本、摘要、布局、必需层组/平面/并行分片及依赖 | 按策略保存在池中，或用 OBS/SFS 的同步写穿。异步写回期间只承诺当前缓存级别。只有依赖和 manifest 都取得指定级别后才报告可持久恢复 |
| decode 当前尾页 | 以请求、分片、页号与代际隔离。框架让同一步或后一步优先读本请求 HBM 尾页，或在生产事件后读私有有效区间。未初始化的行不得出现在读计划 | 活跃请求保留逻辑引用并续期。需提前释放 HBM、跨 worker 交接或被抢占时，按有效行封存请求私有快照，确认可读后回收旧 HBM。继续追加使用独立写入区或新代，旧代保留到读者完成 |
| decode 完整私有页 | 允许同请求页表和经授权的 PD 接收方查询。跨请求前缀索引默认不收录 | 默认内存策略。结束/取消后清理，TTL 作为失联清扫兜底。若业务要求可恢复，选用与 prefill 相同的显式持久化确认 |
| 可复用前缀 manifest | 框架计算含前序哈希、精确 token、掩码/位置、模型和权重版本、adapter、布局/量化、分片和租户共享域的兼容键。特殊输入还须纳入影响 KV 的内容。从首块向后验证，第一次缺失、版本或兼容性冲突即截断 | 目录执行不透明键查找、版本校验和条件发布。索引与数据对象采用相同租户和确认策略。业务显式启用多轮复用并授权共享时，发布经同域、全分片校验的共享清单 |

PD 接手方只可 `Retain` 获授权的私有清单。首次 `BeginWrite` 核验交接授权，以旧写者代次为前置条件原子切换到新写者代次，之后每次 `Commit` 都复核当前写者代次，使旧实例的迟到写入失效。[私有尾页与 PD 交接时序](hisparse-onload-on-datasystem-详细设计.md#private-handoff)

客户端传递的对象键应满足 Validator::IsIdFormat 的字符集和 1024 字节上限。该函数使用 objKeyFormat，键中不能含斜杠。例如 `kv1.p.<兼容摘要>.<前缀摘要>.<分片号>` 的各动态字段用定长十六进制或允许的数字编码。租户身份由服务端会话鉴权，键名不承担授权。前缀键确定语义身份，载荷校验另存于 manifest，防止不兼容序列化或竞争写者被当成已有的相同内容。[实际键校验](../yuanrong-datasystem/src/datasystem/common/util/validator.h)

`KVClient::Expire(keys, ttlSeconds, failedKeys)` 是已有批量接口。正 TTL 可用于已结束私有页的延迟清理，0 表示后续需手动删除。立即清理走撤销可见性、排空、删除的顺序。续期本身不会创建共享清单或授予跨请求读权。活动 decode 的唯一历史应保活到交接或精确重建有保障。[Expire 的接口约定](../yuanrong-datasystem/include/datasystem/kv_client.h)

**条件发布与回收。** 例如一页依赖 KV 和 indexer 两个分片，indexer 回执超时后先按原 opId 查证。两份收据齐全才进入发布流程。

1. 先对清单指定的分片版本取得临时引用，再条件登记页键和清单版本。成功后由清单持有依赖引用。等价发布可返回既有版本，冲突或失败时按操作记录归还多余引用。登记中断时先查权威记录。
2. 清单可见且依赖完整时，`Retain` 为请求保活指定清单版本，从而保护这一组不可变分片。多个清单可引用同一分片，目录按引用或可达性回收。
3. 重启后先对账清单与子对象，失效的依赖从索引剔除，再开放查询。按清单指定的版本、长度和摘要恢复。`PersistenceApi::Get` 在指定版本缺失时可返回现存最大版本，故须复核身份，可为每个不可变版本分配独立物理键。损坏或缺失时缩短前缀或精确重算。[持久化读取与删除](../yuanrong-datasystem/src/datasystem/common/l2cache/persistence_api.h)
4. 未发布暂存写在写租约到期、操作对账和设备排空后清理。超配额的私有快照须另有可恢复来源，或由框架确认能精确重算。

## 取消、驱逐和进程异常退出

<a id="ds-window"></a>

### 一个本地读窗口怎样换代

下图跟踪一次只容一页的读窗口。分片的持久确认、manifest 可见性和请求的 LogicalRef 分别由写入与目录操作维护，窗口轮换只改变物理可读位置。图中的“再次分配”要求该页另有符合策略的可恢复副本。

```mermaid
stateDiagram-v2
    state "可分配" as Free
    state "已预留，传输入窗" as Filling
    state "物化完成，可申请租约" as Local
    state "已固定，进程可绑定" as Pinned
    state "撤销新访问，隔离旧区间" as Draining
    [*] --> Free
    Free --> Filling : 预留预算并记录分配代次
    Filling --> Local : 传输结束且版本和字节校验通过
    Filling --> Draining : 超时或取消时旧传输尚在途
    Local --> Free : 预算驱逐且已无使用者
    Local --> Pinned : AcquireRead 原子校验并 pin
    Pinned --> Pinned : 新读租约或其他读者仍持租
    Pinned --> Local : 最后一次访问完成且最后读者 Release
    Pinned --> Draining : 取消或失联且排空状态未知
    Draining --> Free : 所有旧使用者退出且传输已排空
```

**取消恰好发生在 PCIe 读取期间。** 请求乙持有远端页 B 的 LogicalRef。本机将 B 物化到窗口 W 的第 17 代，框架取得读租约并启动 GatherRows。此时请求取消，但 PCIe 仍在读 W。框架使本次槽位计划失效，worker 拒绝该操作的新绑定并将旧读计入预算。迟到的成功回调按操作和租约代次归还一次，只用于排空旧访问。确认所有访问已退出后，worker 才能把 W 的第 18 代给另一页。乙的 LogicalRef 可独立归还，其他请求保有的页 B 仍由 owner 供给。若取消发生在 URMA 已受理、尚未完成时，W 同样保持隔离，调用方没有可用于 GatherRows 的读租约。

### 如何处理失联和在途传输

- **客户端失联。** 超时先关闭新提交。正常客户端用设备完成事件交还绑定，异常退出需取得上下文销毁并已排空、或驱动撤销并已排空 DMA 的证据。其间所有旧区间继续隔离并计入预算。
- **并发迁移或删除。** `AcquireRead` 前变化时逐项重试或报告不存在，已获租约的读者继续访问旧代。逻辑删除先屏蔽新读，排空后再回收物理区间。
- **图回放。** Bind 为设备表预留稳定槽位，在表更新前等待上一轮读完成。客户端逐项上报传输结果。框架决定等待或回退，在字节就绪后发布 HBM 驻留状态。
- **新设备。** 后端按源/目的内存、读写方向声明对齐、段数、最大在途量、可见性及撤销排空机制。映射式绑定提供受限地址，队列式绑定提供注册描述符与完成令牌。A5 的 MR 导入、权限与撤销需随相应硬件阶段验证。框架持有可迁移的对象身份，区域与 MR 由绑定器维护。[分期边界](hisparse-onload-on-datasystem-设计总览.md#phases) · [穿刺设计](gpu_ub_puncture_design.md) · [kvaf URMA 实现](../kvaf_boostkit/access_operator/algorithms/get/direct/urma_aiv/kernel/execute_batch_get_aiv.asc)

<a id="ds-changes"></a>
<a id="ds-cross-review"></a>

## 修改哪些 SDK、worker 和目录代码

| 待修改组件 | 现有实现 | 需要补齐的行为 |
|---|---|---|
| 公共协议与 SDK | [KVClient](../yuanrong-datasystem/include/datasystem/kv_client.h)、[ObjectClient](../yuanrong-datasystem/include/datasystem/object_client.h)、[客户端协议](../yuanrong-datasystem/src/datasystem/protos/object_posix.proto)、[worker 协议](../yuanrong-datasystem/src/datasystem/protos/worker_object.proto)、[主元数据协议](../yuanrong-datasystem/src/datasystem/protos/master_object.proto) | 通过可选会话扩展现有 KV API，普通 KV 调用者仍可 Set/Append。客户端协议增加逐项结果、租约、提交与查询消息，目录记录内容版本、opId 和确认等级。跨 worker 沿用批量远读，补齐预期版本和放置确认。与旧端协商其支持的整块路径。 |
| 公共客户端与设备边界 | [C++ 客户端](../yuanrong-datasystem/src/datasystem/client/kv_cache/kv_client.cpp)、[pybind](../yuanrong-datasystem/src/datasystem/pybind_api/pybind_register_kv.cpp)、[Python SDK](../yuanrong-datasystem/python/yr/datasystem/kv_client.py)、[数据传输接口](../yuanrong-datasystem/src/datasystem/client/object_cache/transport/data_plane/i_data_transporter.h) | 沿用租户身份、状态传播与 Buffer 生命周期，Python 包装持有租约和完成依赖。GPU 地址和设备库封装在 DataSystem 绑定器和算子插件中。整块兼容路径可用 `MGetH2D`，逐 key 检查设备 Blob 的结果，外部 CUDA stream 模式须持有返回的 ReadOnlyBuffer 至完成。 |
| 版本化提交、条件发布 | [worker 发布](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_publish_impl.cpp)、[KV 批量契约](../yuanrong-datasystem/include/datasystem/kv_client.h) | 在 `PublishObject` 路径增加按 opId 查询的分片收据，再由目录条件发布清单。`MSet(buffers)` 的部分成功可返回 OK 且没有失败明细，`MSetTx` 已废弃，NX 遇已有键也可成功。因此须逐项查证版本、生产标识、摘要、布局和长度。各收据及临时引用的处理见[封存与恢复](#ds-storage)。 |
| 目录定位 | [Exist 与 GetObjMetaInfo](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp)、[键与批量校验](../yuanrong-datasystem/src/datasystem/common/util/validator.h) | 复用认证与租户命名空间，先查本机，再查元数据 owner。保留输入下标，键去重后按原序回填。只有同版已提交且载荷完整才算本地就绪，区分远端、spill、权威缺失与查询未决。`GetObjMetaInfo` 可提供大小和 worker 位置，SHM 偏移在持租后取得。现有 Exist 上限 100,000，定位 RPC 按协商的键数与报文字节拆批，10,000 可用于首轮测量。 |
| 远端放置与有界物化 | [远读声明](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.h)、[远读与副本登记](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp)、[空 GetRequest 调用示例](../yuanrong-datasystem/src/datasystem/worker/object_cache/device/worker_device_oc_manager.cpp)、[迁移发送](../yuanrong-datasystem/src/datasystem/worker/object_cache/data_migrator/data_migrator.h)、[迁移接收与换主](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_migrate_impl.cpp) | `PrepareGetRequestHelper` 为远端 URMA WRITE 准备本机 SHM。`ProcessObjectsNotExistInLocal` 支持空 GetRequest，可复用其批量锁、重查、远读及重试，本机 spill 可走 `KeepObjectDataInMemory`。本机 worker 在发起前登记 ticket、预算与预期版本，返回前校验长度与完整性并通知各订阅者。元数据 owner 不可达时，副本登记可标记 NeedToDelete 后返回 OK，正常登记也可异步入队。远端放置须通过 `MigrateToTargetNode`、`ReplacePrimaryForMaster` 等路径核实目录提交。 |
| 物理租约与回收 | [SHM 编码与引用](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_query_and_get_impl.cpp)、[分配对象](../yuanrong-datasystem/src/datasystem/worker/object_cache/obj_cache_shm_unit.h)、[淘汰](../yuanrong-datasystem/src/datasystem/worker/object_cache/worker_oc_eviction_manager.cpp)、[过期](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_expire_impl.cpp)、[删除](../yuanrong-datasystem/src/datasystem/worker/object_cache/service/worker_oc_service_delete_impl.cpp) | `GIncreaseRef` 按 key 计数，部分成功须检查失败项。`EncodeShm` 已调用 `SharedMemoryRefTable::AddShmUnit`。在对象锁内固定实读分配，登记授权会话、worker 代次和有效范围。SHM ID 用不透明字符串，内容版本无损承载现有 64 位字段。同一内容迁移或 reload 后保留内容版本，复用 extent 时提升分配代次。所有回收路径共用[窗口状态机](#ds-window)。 |
| 进程内设备绑定 | [客户端 mmap 与分片注册](../yuanrong-datasystem/src/datasystem/client/mmap_manager/shm_mmap_table_entry.cpp)、[CUDA 注册](../yuanrong-datasystem/src/datasystem/common/device/nvidia/cuda_host_memory.cpp) | 沿用 fd-passing/mmap。RegionBinder 从 `offset + metadata_size` 定位载荷，按 `data_size`、`mmap_size` 验证租约范围与加法溢出，只向本波设备表交付已验证的可访问别名。现有 64 MiB 分片注册可关闭或部分失败，Portable 标志和 pinCompleted 均不足以证明目标设备可读写。跨未注册分片时使用有界 staging。整区预热须同时满足图捕获前注册、锁页预算和导出权限。 |
| 持久确认与恢复 | [写回任务](../yuanrong-datasystem/src/datasystem/worker/object_cache/async_send_manager.cpp)、[持久化 API](../yuanrong-datasystem/src/datasystem/common/l2cache/persistence_api.h)、[写入模式](../yuanrong-datasystem/include/datasystem/object/object_enum.h) | 复用同步 write-through、异步 write-back 的完成状态和按版本 Save/Get/Del。新增同故障域的分片与清单收据，重启按已确认版本查证。 |

## 在接入推理框架前验证 worker 和 SDK

用普通字节分片、预设设备完成事件和逐项结果驱动下表。开发前置条件见[DataSystem 任务清单](hisparse-onload-on-datasystem-阶段一并行任务清单.md#pool-tasks)，接入真实框架和算子后的验证见[集成验收](hisparse-onload-on-datasystem-阶段一并行任务清单.md#integration-gates)。

| 环境和起点 | 故障/负载 | 可判定的通过条件 |
|---|---|---|
| CPU，基于现有 [SHM UT](../yuanrong-datasystem/tests/ut/client/mmap_manager_test.cpp) 与 [淘汰 UT](../yuanrong-datasystem/tests/ut/worker/object_cache/worker_oc_eviction_test.cpp) | AcquireRead 与迁移、删除、TTL 交错。模拟设备事件未完成或重复回调 | 旧读者字节不变，过期后新绑定失败，无重复释放，旧代地址不会交给下一写者 |
| CPU，扩展 [批量写 ST](../yuanrong-datasystem/tests/st/client/kv_cache/kv_client_mset_test.cpp) | 单分片失败、重复 NX、同前缀并发发布、元数据应答丢失、尾页交接与请求取消 | 无半成品前缀，结果逐项可查，最长连续命中正确。请求自己的有效行立即可读，其他请求看不到私有页 |
| 两 worker，现有 [迁移 UT](../yuanrong-datasystem/tests/ut/worker/object_cache/migrate_data_service_test.cpp) + [URMA mock](../yuanrong-datasystem/tests/support/datasystem/common/urma_mock) | 小本地配额，权威数据集大于本地 DRAM 预算。远端变慢、换主 ACK 丢失、缓存压力与读并发 | 写入能持续排到远端，源只按 ACK 和读租约释放。本地物理总量不越硬限，无双主/提前释放，背压能恢复 |
| worker + 配置 SFS 或 OBS | 注入写穿失败、写回延迟、worker 重启、manifest 子件缺失或校验失败 | 缓存可见与持久确认分别断言。对已确认的持久前缀重启恢复逐字节一致，损坏或缺失有确定的截断/重算结果 |
| 批量定位与分波物化 | 按顺序提交本地 A、远端 B、重复 A、归属目录暂不可达的 C，读窗口仅容一页 | 四项结果保留原序，两处 A 指向同一内容版本，C 待重试。多个订阅者请求同一 B 时只发一次该版本的物化。一方超时不会取消另一方读。远端延迟完成前，窗口仍占预算且 B 无可用读绑定 |
| 物化与绑定能力 | 同一版本被多次预取，模拟注册部分失败、跨注册片段或设备映射不可用 | 相同目标合并为一个在途任务。映射失配改走有界 staging 或返回明确状态，分别记录窗口、锁页和隔离内存峰值 |
| 会话与兼容性 | 跨租户同摘要、旧 SDK/worker、预算超限 | 服务端隔离租户，旧端使用其已声明的能力。容量拒绝与等待可观测，释放窗口后有进展 |
