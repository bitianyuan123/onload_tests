# P/D 分离下的物理读授权、紧凑页表和私有尾页

**D 在 ACK 前以自己的身份批量绑定历史主 KV。** 此后，即使某个对象的内容从未进入 D 的 DRAM，只要授权、连接和注册仍有效，受信 Client 就能直接对 B 的原池发起单边 URMA READ。新封存私有页可以在写回复中取得授权。代理路径仍通过 A Worker。新协议已接入两个框架，真实硬件收益需在 B089 复测。

本章沿用单页示例，启用私有分组后物理键改为父对象。详见[请求租约、Extent 和故障恢复](pd-extents.md)。

## 1　需求分析与架构

对于单请求 10 GiB 以上的历史 KV，D 不能预先把所有 payload 搬入本地。相同的 top-k 轨迹可能长期只看少数页，也可能每层都第一次碰到几个远端页。后者即使缓存了完整逻辑页表，仍会在首读等待 BIND。需求是把可预计的控制成本移出逐层读取，在准入耗时、锁页规模、读长尾和写回可见性之间提供可测的选择。

| 4+1 视图 | 组件与责任 | 约束 |
|---|---|---|
| 逻辑 | 请求根定位有序分片。角色关联不可变 `ObjectRef`。另由 `Session` 维护物理来源 | 跨进程只交接逻辑身份。物理能力绑定当前租户、会话和 Worker 实例 |
| 开发 | 框架负责有效行、逻辑块和槽位。`hisparse_onload` 负责区间、缓存和算子。DS SDK 和 Worker 负责对象、授权、回收 | 框架不构造远端地址。Lab 仅提供轨迹和测试 |
| 进程 | P、D 可在不同机器。D 内嵌 DS Client。A 是 D 的本机 Worker，B 为对象所在的远端 Worker | 无独立 owner 或 issuer。配置字段 `owner` 指 B 的 DS 服务端点 |
| 部署 | A 代理走共享内存。受信 Client 以自己的 URMA 窗口接收。GPU 读取本地窗口 | 两种模式均为 staged。原池注册不意味着 CUDA 已注册，也不意味着直写 GPU |
| 用例 | P 发布历史，D 领取并接管，读热点和新冷页，追加、封页、取消或回收 | 支持单 rank 配套路径。多 rank 原子交接、自动故障转主和跨租户硬件隔离仍受限 |

```mermaid
flowchart LR
  P["P · PrefixWorker / DataSystemPDHandoff"] -->|"publish_request(ticket, entries, metadata)"| B["B · DS Worker"]
  D["D · request_handoff.install / accept"] -->|"claim_request · adopt"| S["HiSparseStore"]
  S -->|"Get pd-root / pd-index · gate NX"| B
  D -->|"prepare_native_reads(roles)"| S
  S -->|"KVClient.prepare_native_reads"| C["ObjectClientImpl"]
  C -->|"client · BIND / DROP"| B
  C -->|"worker · PREPARE / READ / TRIM"| A["A · WorkerOcServiceGetImpl"]
  A -->|"QueryMeta · BatchGetObjectRemote"| B
  C -->|"PullNativeRanges · URMA READ"| R["B · registered arena"]
  A -->|"UrmaReadRanges"| R
  C -->|"Window.data · compact_view"| T["PageTransfer"]
  T -->|"gather_rows · wait"| H["HBM / attention"]
```

## 2　实现思路与数据结构

### 请求、页、授权和窗口

```mermaid
classDiagram
  class RequestClaim {
    MappingProxyType shards
    dict metadata
    adopt()
    ack()
    abort()
  }
  class Adoption {
    list _holds
    str _grant_set
    prepare_native_reads(roles)
    close()
  }
  class ObjectRef {
    str key
    int size
    str digest
    str op_id
    bool durable
    int chunk_bytes
    bytes chunk_digests
  }
  class Session {
    string id
    uint64 sequence
    map bindings
    set proxyKeys
    set pendingDrops
  }
  class GrantSets {
    map groups_
    map refs_
    Add()
    LastHolders()
    Remove()
  }
  class NativeReadGrantPb {
    UrmaRemoteAddrPb urma_info
    uint64 version
    uint64 size
    string instance_id
  }
  RequestClaim "1" --> "*" ObjectRef : shards by role
  RequestClaim --> Adoption : adopt
  Adoption --> Session : KVClient
  Session *-- GrantSets : grants
  Session --> NativeReadGrantPb : bindings by key
```

图中省略 Python 内部类名的下划线。`_RequestClaim.shards` 是 D 进程内只读映射，`_GrantedStore._allowed` 为受限 reader 的不可变集合。`ObjectRef` 是可验证的身份，不能用作 URMA 凭证。`PageTransfer` 是运行时对象，包含本地 store、布局操作和缓存策略，不序列化到 DS。

| 所在位置 | 键和容器 | 值、修改时机与生命周期 |
|---|---|---|
| DS 内存对象 | namespace 派生的 `pd-root(ticket)`、`pd-index(ticket,i)` | 根有 digest、parts、sources，分片对已提交 KV 建依赖。P 先写分片再写根。D 成功接管后 P 可标记退役，索引保留到 D 退出 |
| DS 控制记录 | `pd-reservation / pd-gate / pd-end / pd-released` | 预留摘要，领取者与会话，终态，D 清理记录。NX 加读回核对，重复同一结果可恢复，冲突拒绝 |
| D 的 SDK | `shards[role]`、`_holds` | role 可指同一对象。一个请求根 GRef 和 pd-live 保护完整依赖，按物理键批量复核存活。跨机器并发靠 DS gate 与对象引用控制 |
| D 的框架 | vLLM `pages[block]` 或 SGLang `state.pages[layer,page]` | D 重新分配本机块和槽。保存 reader 与 ref 或本机 tail。有效行和本机别名由框架维护 |
| 发起 READ 的进程 | `unordered_map<string,NativeReadGrantPb> bindings` | 键为当前会话中的对象键，值含段信息、大小、版本和实例。代理模式中 D 只保留 `proxyKeys`，实际地址在 A |
| SDK 客户端会话 | `groups_[group]`、`refs_[key]` | 哈希集合及计数，绑定相同页的请求共享同一会话内的有效描述符。只有最后一个集合退出才通知物理释放 |
| B Worker | 原生导出表按 principal、session、对象区分 | 原池对象的 pin 保护段内地址。服务端校验租户、实例与操作序号。释放不等于立即撤销硬件整段访问能力 |
| 发起方与算子 | `Window.owner / mapping / base / length / data / sizes` | 本批的目的内存及所有权。`ReadLease.view` 的有效期覆盖算子消费，完成后释放。与 B 的物理租约分开计数 |

### HSP2 紧凑页表

`python/yr/datasystem/hisparse.py::_RequestIndex` 使用大端定长头和变长内容。简化的是线上的请求索引。D 解码后仍有 Python 字符串、哈希表和对象开销，进程 RSS 必须另测。

| 区段 | 二进制字段，按写入顺序 | 读端处理 |
|---|---|---|
| 头 `>4sIII` | HSP2、metadata 字节数、私有域数、role 数 | 先解析布局和请求元数据 JSON。旧的 format 1 JSON 仍可读 |
| 每个私有域 `>B32s` | receipt 类型、来源摘要 | 0 号域保留给公共对象，私有域从 1 起。按当前 namespace 重建 scope |
| 每个 role `>IBQQII32s` | 域序号、data/data2/data3 编号、对象大小、校验块长、role/op 字节数、内容摘要 | 随后读取 UTF-8 role、op_id 和 data2 原始分块摘要。按原来的标识和完整性算法重建键 |
| 外层分片 | 每片不超过 1 MiB，且每片至多依赖 10,000 个不同对象 | 根核验所有片拼接的摘要。检查长度、类型、重复角色、尾随数据、来源和重新生成的引用 |

`request_index_format="compact"` 为默认写法。无切片时才可使用旧单页 `"json"` 方案。存在切片时默认 HSP4，旧 Extent 读者须让新写端用 `"hsp3"`。先升级 D 及回收端，最后切换 P。元数据使用紧凑格式不改变原来的授权协议，不能用旧 Worker 验证新增预绑定或封页回授。


## 3　实现设计与接口协作

### 从 P 发布到 D 开始第 1 步

```mermaid
sequenceDiagram
  participant P as Prefill
  participant D as Decode
  participant C as DS Client
  participant A as A Worker
  participant B as B Worker
  P->>B: publish_request · NX(index parts) then NX(root)
  P-->>D: ticket, generation, computed length
  D->>C: claim_request(ticket, nonce, expected_metadata)
  C->>B: Get(root, parts) · NX(gate)
  D->>C: claim.adopt() · increase_refs + validate
  D->>C: restore indexers · prepare_native_reads(roles)
  alt trusted client
    C->>B: Get.native_read(BIND, session, sequence, cold keys)
    B-->>C: grants[urma_info, version, size, instance_id]
    C->>C: InstallNativeGrants · WarmNativeGrants
  else worker proxy
    C->>A: Get.native_read(PREPARE, keys)
    A->>B: QueryMeta then BatchGetObjectRemote(BIND)
    B-->>A: NativeReadGrantPb[]
    A-->>C: hits + binds
  end
  D->>C: claim.ack()
  C->>B: NX(pd-end, acked)
  P->>B: finish_request(ticket)
```

代理模式图中 `QueryMeta` 由 A 向目录查询位置，随后才访问相应 B。图中多个 RPC 按阶段合并绘出。已知位置和已有绑定不会重复查询。D 的 `adopt` 是逻辑引用交接，`prepare_native_reads` 是同步预绑定，`prefetch` 策略名指提前固定部分来源，不会把页内容复制进 D 的读窗口。

| 调用者和入口 | Input | Process | Output 与下游用途 |
|---|---|---|---|
| P · `publish_request` | ticket、`role → (store,ref)`、metadata | 检查持有者、在用借用及意图，冻结来源，写分片和根 | ticket 通过原生框架的交接通道给 D |
| D · `claim_request` | ticket、领取 nonce、预期布局和代次 | 校验根、分片摘要和期望元数据，竞争领取 gate | `claim.shards[role] → ObjectRef`。输家不能排队执行 |
| D · `claim.adopt` | 完整 shards | 按对象键去重、持有、校验，保留私有清理责任 | `_Adoption`，也是受限读端。主 KV 无需重新上传 |
| 框架 · `prepare_native_reads(roles)` | 未在 D 前缀复用的主 KV 角色，近页优先 | 角色查表、去重、累计 ref.size，按预算选择，每组最多 10,000 键 | 本次选择键数。`all` 要求框架提交的角色集合全部准备成功才允许 ACK |
| SDK · `KVClient.prepare_native_reads(mode, grant_set, keys, trusted=...)` | D 的本地随机组名、键列表 | `PrepareNativeReads → CheckNativeCapacity → ReserveNativeGrants`。已有授权增加持有，未绑定部分按模式调用 BIND 或 PREPARE | 本地集合引用与有效来源。组名用于本地共享计数，跨网使用 session 和 sequence |
| D · `claim.ack` | 已安装页表和准备结果 | `_check_prepared` 检查后写终态，允许 P 退役。未 ACK 可 `abort` | 之后仍由框架保证设备状态就绪，再让请求参与调度 |

vLLM 使用 `vllm/v1/hisparse/request_handoff.py::install → _prepare`。D 验证 `HandoffPlan`，对 Indexer 做校验或恢复，`gather_scoped(reads)` 完成后按 q 递减、层名内循环，向 `binding.adoption` 提交 `source/{name}/{q}`。`plan.local_tokens` 覆盖的块不重复预绑。`_InstalledSnapshot` 随本地源页别名存活。

SGLang 使用 `hisparse_datasystem_handoff.py::DataSystemPDHandoff.accept → _install_pages`。`adopt` 模式先用 `_index_reads` 和 `gather_batch` 恢复索引，随后通过 `state.inherited.store` 预绑 `{q}/kv{layer}`，最后安装 `state.pages[layer,q]=(transfer, ref)`。`copy` 会重新物化私有数据，不作为免复制接管的验收路径。

### 控制成本和容量

| 选择 | 进入 decode 之前 | 持续读取 | 适用场景 |
|---|---|---|---|
| `lazy` 默认 | 不预绑 | 首次访问的键合成一个冷批 | 短请求、大量对象从不访问 |
| `prefetch` | `native_read_prebind_bytes > 0`，按角色顺序尝试装入完整对象。放不下的对象跳过 | 预算外的键仍按需绑定 | 近期页集中、锁页预算有限 |
| `all` | 0 表示不额外限制单请求字节，正值必须足够。硬窗口始终有效 | 授权有效时，任意已选历史页不再产生首读 BIND | 稳定信任域、持续首次触页且可预留足够资源 |

令 `U` 为会话所有显式集合的不同键数，`F` 为尚未回收的新封页，`L` 为 Indexer 和按需读必须同时容纳的键数。规划时保证 `U + F + L ≤ DS_NATIVE_READ_WINDOW_KEYS`，相同键按并集计算。还要核对 B 的原池容量、真实 pin 的数据字节和 A/D 的目的窗口。预算按对象全长计价，只读一行也会固定该对象。以 37,440 B 的页计算，10 GiB 约需 28.7 万键，明显超过默认 32,768 键。优先用部分预绑，不能盲目将全量策略用于所有并发请求。

没有显式持有时，原生窗口允许整会话轮换。有显式持有时，只能回收未持有且不在本批中的按需键。显式集合占满后 READ 可能报容量不足，不能静默丢弃其他请求的授权。`prefetch` 也应预留空位。控制开销按 `准入增量 + 各步读取增量 + 封页增量 + 释放增量` 比较，另测锁页峰值。收益取决于能避免的冷批数和关键路径上等待的时间。

## 4　详细设计与源码路径

### 第 1 至 128 步，先判断 HBM 命中

```mermaid
flowchart TB
  K["top-k · p"] -->|"lookup residency"| H{"HBM hit"}
  H -->|"hit · attn_idx"| A["attention"]
  H -->|"miss · divmod(p,64)"| P["q, i → D block / state.pages"]
  P -->|"valid bit · source"| T{"PrivateTail"}
  T -->|"gather_batch · mask"| G["gather_rows · wait"]
  T -->|"ObjectRef.key · intervals"| C["acquire_scoped_sparse_reads"]
  C -->|"ReadNativeIntervals · worker"| W["NativeReadRpc(READ)"]
  C -->|"PullNativeRanges · client"| B{"bindings[key]"}
  B -->|"missing · NativeReadRpc(BIND)"| I["InstallNativeGrants"]
  I -->|"grant"| R["native_read::Execute"]
  B -->|"hit · grant"| R
  W -->|"A · HandleNativeRead"| R
  R -->|"UrmaReadRanges · WaitNativeReads"| L["ReadLease.view"]
  L -->|"RangeMap.offset"| G
  G -->|"commit residency · attn_idx"| A
```

每层先从真实缺行取 `p`。vLLM 用逻辑块表定位本机源块 a，`src=a×64+i`，再查 `SourceLayer.pages[a]`。SGLang 经 `req_to_token`、`req_to_host_pool` 和本机请求页表定位源页，`req_to_device_buffer` 选择热槽。`p=213` 得 `q=3,i=21`。线性布局读 `[12264,12848)`。C4 页读 `[12096,12672)` 与 `[37032,37040)`，跳过未选行及末尾 padding。压缩模型先将 token 位置换算为组内行号。授权的对象基址加区间偏移定位 B 的实际来源。D 的紧凑缓冲由 `RangeMap` 寻址，不能继续套用整页偏移。GPU 目标由热槽号、目标块步长和行布局独立计算。

```text
SourceLayer.gather / SGLang page source
  → gather_scoped(disjoint=True) → PageTransfer → compile_spans / choose_ranges
  → acquire_scoped_sparse_reads → KVClient.native_read_intervals
  → ObjectClientImpl::ReadNativeIntervals
    client → PullNativeRanges → state.bindings.find(key)
             cold → NativeReadRpc(BIND) → B.HandleNativeRead → InstallNativeGrants
             hit  → native_read::Execute
    worker → NativeReadRpc(READ) → A.HandleNativeRead → BindNativeSources(cold)
             → BatchGetObjectRemote(BIND) on cold keys → native_read::Execute
  → UrmaReadRanges → PostNativeReads → WaitNativeReads
  → compact_view → gather_rows → Completion.wait → release
```

`GetAvailableWorkerApi` 选择当前注册上下文并检查租户、主备和实例，正常命中不发 Get。在途失败、连接需要 Refresh、窗口轮换和超时隔离必须单列。只允许未投递、确认排空的连接缺失路径重试。无法确认已完成时隔离目的窗口，禁止复用或放行 attention。批量 WR、连续远端源与离散目的 SGE、完成组继续使用原实现。`completed` 表示已确认完成的 WR 数，不能直接当作硬件 CQE 数。


### 私有尾页、封页与 commit_and_bind

```mermaid
sequenceDiagram
  participant F as D · framework
  participant T as PageTransfer
  participant S as PrivateStore
  participant C as ObjectClientImpl
  participant B as B Worker
  F->>T: write(src, pairs, base_store)
  opt inherited partial page
    T->>S: acquire_read(base ref) via inherited reader
    S-->>T: base bytes for CoW
  end
  T->>T: append_tail · write_blocks · Completion.wait
  alt valid mask incomplete
    T-->>F: PrivateTail + valid
  else full or flush
    T->>S: put / put_batch(op_id, bytes)
    S->>B: NX(intent)
    S->>C: set_immutable_batch_and_bind(entries, grant_set)
    C->>B: Publish(NX, commit_grant)
    B->>B: verify data3 · pin · export
    B-->>C: status + optional NativeReadReplyPb
    C->>C: InstallNativeGrants · WarmNativeGrants
    C-->>S: installed per object
    opt unconfirmed
      S->>B: get_commit_buffers · verify length and digest
    end
    S->>B: receipt when configured
    S-->>F: ObjectRef after completion
  end
```

1. D 继承未满页，首次修改按原 reader 读取旧内容并写时复制。不可修改 P 的原对象。`HISPARSE_PRIVATE_TAIL_BYTES` 为进程内可变页预算，容量不足走原路径。未满页只允许按有效位读取。全页未确认写回前，读者继续由有效 tail 或旧映射服务。
2. `private_tail.append_tail` 和 `PrivateTail.gather_batch` 分别写入本机尾页和读取已写行。`HISPARSE_ASYNC_SEAL_DEPTH` 限制异步封页深度。同步写回通过 `begin_write → write_blocks → wait → commit`，尾页路径可直接以已组装的字节 `put`。只有提交得到可用引用后才替换源页，公用前缀还必须满足完整角色和有效行要求并发布 manifest。
3. 混合批中，本机尾页原来会截断相邻的远端读取。两个框架验证目的行不重叠后调用 `gather_scoped(..., disjoint=True)`。`_partition_tail` 仅在同一个受保护的传输域内稳定拆分本机与远端，保留组内顺序。无法证明目的独立时保留原顺序。`HISPARSE_MERGE_TAILS=0` 可复现未合并版本。
4. `native_commit_bind=true` 只用于受信 Client 的私有内存对象，要求 `standard` 或 `sample` 对应的 data3。`_PrivateStore._commit_with_grants` 在发布前记录待回收 op_id 和 key。同一私有域连续封页共用一个集合。`SetImmutableBatchAndBind` 一次接收最多 256 个独立对象，底层仍逐对象执行 NX Publish，不能按一次网络往返或原子事务计费。
5. `ObjectClientImpl::PublishAndBind` 将绑定请求放入 `PublishReqPb.commit_grant`。B 在发布成功后用 `nativeExports_->Apply` 校验对象、长度及内容摘要并尝试授权。D 还要校验返回会话、序号、长度、实例、版本与导入状态。只有安装确认的条目可以省去原来的整对象读回确认。绑定失败且主写成功时保留普通确认，后续按需 BIND。写结果不明时按同一 op_id 查询或核对，不能换新 ID 重写。`commit_and_bind` 是现有私有提交内部的可选协议，不要求框架另调用一个同名函数。
6. 同一原生会话的发布和 READ 受互斥锁保护。异步线程可以重叠部分 CPU 和设备工作，发布在锁内等待时仍可能拖慢读者。应测锁等待、发布、校验、连接预热和封页排空。`commit_bind_publish_ns` 单项不能解释整个封页长尾。

### 增量回收和并发失效

```mermaid
stateDiagram-v2
  [*] --> Prepared: adopt and retain
  Prepared --> Bound: prepare_native_reads
  Bound --> Owned: ack confirmed
  Prepared --> Owned: lazy ack
  Prepared --> Draining: abort
  Bound --> Draining: abort
  Owned --> Draining: last alias released
  Draining --> Pending: DROP or TRIM unconfirmed
  Pending --> Draining: retry same group
  Draining --> Closed: release holds and private keys
  Draining --> Quarantine: undrained DMA
  Closed --> [*]
```

- `release_native_grants(group, keys)` 只移除给出的成员。省略 keys 或空列表代表整组。`release_native_keys(keys)` 只处理无显式持有的按需键。`discard` 按 op_id 找到键，确认撤销后再删除对象。请求结束先检查活动的读取、缓存借用和写回，再释放剩余集合。每个控制批最多 10,000 键。一个请求退出不关闭共享会话。
- 独占组覆盖完整会话时发送 `CLEAR` 或 `CLEAR_PROXY`。增量释放时直读为 `DROP`，代理为 `TRIM → DROP`。本地先撤地址再发送，未确认的键记入 `pendingDrops`。控制请求的 `sequence` 在本会话单调增加，过期操作被拒绝，pin 后复查以防旧绑定覆盖新撤销。两端应同步升级。整会话 `release_native_reads` 对仍有持有者的会话拒绝执行。
- 请求 gate 负责选择唯一接管者，物理序号约束单会话的控制顺序。多个 D 可以用不同票据共享同一不可变公共对象。它们独立持有 DS 引用和物理授权，私有尾页各自写时复制。无需在整个请求生命期持有分布式写锁。ACK 状态不确定时只允许原会话重试。进程崩溃和未排空 DMA 需要隔离与人工核验，不能仅凭 TTL 无条件复用地址。
- B 的原池可能被作为整段导入。对象级 DROP 管理合作方的生命周期，不能提供恶意客户端隔离。仅在批准的独立信任域打开 `native_read_trusted_client`。硬件撤权、异常进程清理、会话终止记录的长期容量仍需部署评估。

## 5　验证口径

每步只包围 `acquire_scoped_sparse_reads` 采集 `read_wall_ns`，与原生 `read_ns` 分列。控制 RPC 统计只覆盖 `NativeReadRpc`。连接刷新、NX 发布、普通 Get、引用、ACK 和后台回收需另测。`all` 加回授组的验收条件为持续冷读期间 `binds=0`、`rpc_calls=0`、`refreshes=0`，且两次新封页均安装成功。Worker 组允许每批一次本机 READ RPC。

128 步的硬件任务、分组对照和失效场景见[现场执行指南](field.md)。开发机对两个 SDK 的索引大小、CPU 框架轨迹和无法由本机证明的结论见[性能与验收记录](pd-results.md)。请求声明、P 和 D 的完整调用关系见[请求页表和框架交接](pd-runtime.md)。

## 6　固定版本源码入口

以下链接指向实测脚本固定的 B089 和两个框架的代码。

| 模块 | 入口 |
|---|---|
| 紧凑索引序列化与键重建 | [hisparse.py · L4074](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/python/yr/datasystem/hisparse.py#L4074) |
| ACK 前按角色选择对象 | [hisparse.py · L3952](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/python/yr/datasystem/hisparse.py#L3952) |
| 同一私有域的封页与撤销 | [hisparse.py · L3428](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/python/yr/datasystem/hisparse.py#L3428) |
| NativeReadRequestPb 和 NativeReadGrantPb | [object_posix.proto · L167](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/src/datasystem/protos/object_posix.proto#L167) |
| PrepareNativeReads 与 PullNativeRanges | [object_client_impl.cpp · L3396](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/src/datasystem/client/object_cache/object_client_impl.cpp#L3396) |
| PublishAndBind 确认与补偿 | [object_client_impl.cpp · L4651](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/src/datasystem/client/object_cache/object_client_impl.cpp#L4651) |
| A 代理冷键定位 | [worker_oc_service_get_impl.cpp · L292](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/src/datasystem/worker/object_cache/service/worker_oc_service_get_impl.cpp#L292) |
| B 对已提交内容做校验并尝试导出 | [worker_oc_service_publish_impl.cpp · L431](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/src/datasystem/worker/object_cache/service/worker_oc_service_publish_impl.cpp#L431) |
| 原池 pin 与序号复核 | [native_read_exports.h · L50](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/src/datasystem/worker/object_cache/native_read_exports.h#L50) |
| vLLM 过滤本机前缀和已恢复的索引 | [request_handoff.py · L415](https://github.com/bitianyuan123/vllm/blob/bd5b020ec4763d8e6ee299d4000a66f0d974cf3b/vllm/v1/hisparse/request_handoff.py#L415) |
| SGLang 按层安装继承页 | [hisparse_datasystem_handoff.py · L472](https://github.com/bitianyuan123/sglang/blob/e04e3d70f92330e53c614b4f0da3801b29819687/python/sglang/srt/managers/hisparse_datasystem_handoff.py#L472) |
