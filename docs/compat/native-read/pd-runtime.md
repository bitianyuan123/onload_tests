# P/D 分离下的请求页表与原生 READ

私有写入确认以[Extent 首次创建与封页](pd-write.md)为准。P/D 快照仅接收可交接的内容引用。终态页必须先转成带摘要的对象。

**本版在 Prefill 端发布不可变请求索引，Decode 端一次领取并在本机安装。** 主 KV 的独占已封存页可直接移交清理责任。D 可在 ACK 前批量预绑定。首次触及已授权冷页也可由受信 Client 直接读取，预算外对象才按需绑定。详见[请求租约与 Extent](pd-extents.md)和[物理读授权与封页](pd-grants.md)。A Worker 代理模式每个实际读取批仍有本机 RPC。本文描述 `codex/hisparse-extent-lease` 配套代码，旧版未交接私有页的结论仅适用于 NR 基线。

## 1　需求与适用范围

P 已算完长上下文，D 的主机和显存都无法容纳所有请求的完整历史。D 必须获得全部**可用行的索引和访问权**，并能在 P 确认退役后继续生成。传送完整历史、提前固定全部数据页、每步遍历远端目录都会增加准入或稳态成本。

| 对象 | 本版保证 | 限制 |
|---|---|---|
| 请求交付 | 公共角色、未公开整页、私有尾页、索引页一起校验。根最后发布 | 一次票据、单写入 Worker、单 rank。路由必须唯一分配票据，无跨节点共识选主 |
| vLLM | 真实 HiSparse 调度、Connector、Worker、联合 indexer、页源 | 文本 MLA，staged、joint、eager host mirror，失败策略 fail。无推测解码，CUDA 索引导出支持 128+4 |
| SGLang | 真实 disaggregation 回调、DSA 页表与追加，`pd_handoff_mode=adopt` | 默认 copy。单 rank、非池化索引、不使用 draft 或 CUDA Graph，保留原生传输辅助通道 |
| 物理读取 | B 端 DS 原池，A 端注册窗口。区间批读，真实缺行才进 SDK | 受信 Client 限单一信任域。原池硬件授权范围可以大于逻辑页的授权范围 |
| 故障恢复 | 同会话同操作重试，取消和领取互斥，未排空禁止回收 | 失联后不自动抢占，不提供跨 D 任意一步续跑、采样器或输出恢复 |

## 2　4+1 视图

### 逻辑视图与部署视图

`P/D` 是推理角色，`A/B` 是存储和传输角色。两对角色可独立放置。固定写入端 B 由配置 `owner` 指定，运行的是正常 DS Worker。测试框架不持有权威数据，也无需独立 owner 或 issuer 进程。

```mermaid
flowchart TB
  subgraph PP["Prefill"]
    P["Connector / Coordinator"] -->|"publish_request"| C["DS SDK · P"]
  end
  subgraph DD["Decode"]
    D["HiSparse"] -->|"claim_request · adopt"| S["DS SDK · D"]
    D -->|"top-k miss"| T["本机页表"]
    T -->|"acquire_scoped_sparse_reads"| S
    W["A 端注册窗口"] -->|"gather_rows"| G["GPU 热槽"]
  end
  C -->|"SetImmutable · NX"| B["B Worker · 索引与原池"]
  S -->|"Get · claim gate"| B
  S -->|"worker · Get READ"| A["A Worker"]
  A -->|"QueryMeta · 冷键"| M["DS Master"]
  A -->|"BatchGetObjectRemote · BIND"| B
  S -->|"client · BIND"| B
  B -->|"URMA READ · A 发起"| W
```

| 视图 | 源码入口与职责 |
|---|---|
| 开发 | vLLM `vllm/v1/hisparse/request_handoff.py` 封装计划、导出和安装。SGLang `python/sglang/srt/managers/hisparse_datasystem_handoff.py` 绑定原生请求。DS `python/yr/datasystem/hisparse.py` 负责索引、领取、授权及回收。共享层 `hisparse_onload` 处理区间、写流水和设备映射 |
| 运行 | 调度器持有请求与逻辑块。执行 Worker 持有张量、PageTransfer 和读授权。DS Client 在推理进程内执行，A Worker 可代理 READ，B Worker 固定来源。目录只提供 DS 对象位置与分布式对象管理 |
| 部署 | 同租户、同命名空间、同一固定写端。D 在本机新建读窗口、CUDA 地址和本地块表。禁止序列化 Python 句柄、跨进程地址、GPU 热槽或 jetty |
| 场景 | 首次交付、重复前缀、两个 D 竞争、P 取消、ACK 丢失、部分尾页继续追加、D 最后一个别名释放、Worker 失联 |

### 用例和执行边界

```mermaid
flowchart LR
  P["P"] -->|"publish_request"| U(["交付已计算的 KV"])
  R["路由"] -->|"票据 · 代次"| U
  D["D"] -->|"claim_request"| V(["领取并安装"])
  D -->|"SourceLayer.gather / _apply_plan"| L(["按真实缺行读取"])
  D -->|"mirror / _eager_backup_previous_token"| A(["本机追加"])
  P -->|"cancel_request / finish_request"| F(["取消或退役"])
  D -->|"adoption.close"| F
```

## 3　请求根、页索引与本地副本

### 数据结构和字段关系

```mermaid
classDiagram
  class RequestOffer {
    ticket
    root
    gate
    publish(entries, metadata)
    finish()
  }
  class RequestClaim {
    metadata
    shards
    adopt()
    ack()
    abort()
  }
  class ObjectRef {
    key
    size
    digest
    durable
    op_id
    chunk_bytes
    chunk_digests
  }
  class Adoption {
    reader(role)
    acquire_sparse_reads(items)
    close()
  }
  class Page {
    ref
    transfer
    valid
    binding
    users
  }
  RequestOffer --> RequestClaim : claim_request
  RequestClaim "1" --> "*" ObjectRef : shards
  RequestClaim --> Adoption : adopt
  Page --> ObjectRef : ref
  Page --> Adoption : transfer.store
```

图中省略 SDK 内部类名前导下划线。DS 的对象键是字符串。请求根、分片、领取记录都是普通 DS 对象，Master 不维护 Python 页表。D 的 `claim.shards` 是只读映射，`_GrantedStore._allowed` 为整页引用集合或 HSP3/HSP4 切片权限目录。HSP2 按域编码对象键，存在切片时默认加 HSP4 目录。支持旧版 JSON。安装后按逻辑编号本地查表，无须再次解析索引。

| 级别与位置 | 键 | 值、用途及生命周期 |
|---|---|---|
| 请求路由 | 推理请求、尝试 | 一次性 ticket。vLLM 用 `kv_transfer_params` 传递，SGLang 从 bootstrap room、prompt、布局和共享 secret 派生。相同 prompt 可对应不同私有进度 |
| DS 写入端 | `pd-reservation(ticket)` | `{digest,parts,sources}`。一次发布内容约束。同一票据改内容会冲突 |
| DS 写入端 | `pd-index(hash(ticket)/i)` | 分片上限 1 MiB。拼接后为 HSP2、HSP3、HSP4 或兼容 JSON。JSON 形式为 `{format:1,metadata,roles}`。`roles[role]=[source_scope或null,ref.to_dict()]`。各分片登记依赖的不可变数据键 |
| DS 写入端 | `pd-root(ticket)` | 摘要和分片数，依赖所有分片。先写数据、冻结私有域、校验索引，再发布这一可见入口 |
| DS 私有域 | `handoff(source)` | 禁止复用的私有来源，记录票据摘要、该域 op 清单、索引摘要。仍在写、已有其它持有者的域不能直接交付 |
| DS 写入端 | `pd-gate / pd-end` | 取消与领取共用一个 NX 键。领取者含随机会话与 claimant 摘要。终态绑定同一身份 |
| DS 写入端 | `pd-retired / pd-released` | P 已完成收尾及 D 已关闭转入的引用。保留防重放信息，静默且票据及源 secret 永不复用时可离线清理 |
| vLLM 本地 | 请求块序号、层、D block ID | `SourceLayer.pages[block]` 为字典，Page 持有引用、传输器、有效位、绑定和 users。私有追加转入本机 owner |
| SGLang 本地 | `(layer,page)` 与请求槽 | `state.pages` 持有传输器及引用，`state.length` 限定有效尾行。`req_to_token` 给逻辑位置，`req_to_host_pool` 和设备表属于 D |
| A 代理或受信 Client | session 内对象键 | `bindings` 缓存 B 的物理授权和实例。受窗口容量、连接和对象生命周期约束。与请求逻辑持有权分开回收 |

对象键由 SDK 按 namespace、持久化策略、种类和标识摘要构造。单页配置中每个已封存主 KV 对象通常是一个层、一个分片的一个源块。私有 Extent 可容纳多个同层源块。一个请求逻辑块可能还覆盖多个 indexer 对象。物理授权不写入请求根。`ObjectRef` 仅描述身份和完整性，不授予任意读权。

### 接口与 IPO

| API | 输入 | 内部处理 | 输出 / 失败 |
|---|---|---|---|
| `publish_request(ticket,entries,metadata)` | `role → (store,ref)`、框架描述 | 依作用域固定次序加本地锁，校验回执与对象存在性，NX 预留，批量写 fence，写分片和根。排他的私有域整体冻结 | `_RequestOffer`。成功后原 owner.close 只脱离本机。未确认的写入沿用原输入重试 |
| `claim_request(ticket,claimant,expected_metadata=...)` | 票据、随机操作身份、可选期望描述 | 读根、分片、摘要及作用域，检查描述，再竞争唯一 gate。失败不安装 | `_RequestClaim.metadata / shards`。同进程活会话可重试，同 nonce 不跨会话继承 |
| `claim.adopt()` | 已校验的引用集合 | 建立 pd-live 对根的嵌套引用，持有一个根 GRef，再批量校验父对象，在 D 创建同一受限 reader | `_Adoption`。合法角色可共享批次，越权引用、跨会话混用均失败 |
| `adoption.prepare_native_reads(roles)` | 主 KV 角色列表 | 按对象去重并根据预算选择，调用 Client BIND 或 Worker PREPARE | 已准备的键数。all 未就绪时拒绝 ACK |
| `ack / abort` | 决定和领取身份 | 成功安装所需准备后确认，失败时先排空并撤销。ACK 结果不明重试原决定 | 已 ACK 的 D 可继续读，P 可退役。旧 `claim_handoff.store` 在 ACK 后仍关闭，只有显式 adopt 的独立持有者可继续读 |
| `finish_request(ticket)` | 已确认终态 | 处理未移交操作，写 pd-retired。ACK 后保留根和分片到 D 也确认退出 | P 可重试。仍在领取时拒绝 |
| `adoption.close()` | 已 ACK 且无本地别名、DMA 和借用 | 先撤物理授权与根 GRef，写 pd-released。双方确认后按依赖次序回收私有对象 | 不删除公共对象。失败可重试。显式集合和非共享私有按需绑定增量回收。公共按需绑定可以留在受限窗口 |
| `purge_requests_offline(tickets)` | 已静默、不会复用的票据 | 核对 P 退役及 D 释放，清除控制记录和原私有域 fence | 不允许在线超时清扫。旧 secret、票据及其命名空间必须从业务路由永久撤销 |


## 4　一次请求的控制流与数据流

### 从发布到第 128 步

```mermaid
sequenceDiagram
    participant P as P Worker
    participant B as DS B
    participant D as D Worker
    participant A as SDK / A
    participant G as GPU
    P->>P: poll_seals(drain=True)
    P->>B: put_batch(indexer) · publish_request
    P-->>D: ticket · generation · length
    D->>B: claim_request · Get(root, index)
    D->>B: SetImmutable(pd-gate)
    D->>B: adopt · pd-live NX
    D->>A: increase_refs(root)
    D->>G: gather_scoped(indexer)
    D->>A: prepare_native_reads(roles)
    opt all or budgeted
        A->>B: BIND · install grants
    end
    D->>B: ack · pd-end
    D->>D: pages[block] = Page
    P->>B: finish_request
    loop 128 steps × layers
        G->>G: top-k · residency
        opt real misses
            G-->>D: source and slot pairs
            D->>A: acquire_scoped_sparse_reads
            opt key without grant
                A->>B: BIND
            end
            A->>B: URMA READ
            B-->>A: compact rows
            A->>G: hisparse_copy_registered
        end
        G->>G: attention
        G-->>D: mirror / backup
        D->>D: CoW · valid · length
        opt private seal
            D->>B: Publish(NX, optional commit_grant)
            B-->>D: result and optional grant
        end
    end
    D->>B: adoption.close
```

P→D 的箭头由原生路由交付。图将 Client 与代理读合并表示。`ack` 确认接管，框架侧仍须完成设备恢复才能调度 attention。D 获取快照索引的阶段不搬主 KV 历史。Indexer、必须恢复的末页、基于水位的预热和本机前缀内容核验可能发生真实传输。

### vLLM 调用链

```text
P  RequestSnapshot.parse → PrefixScheduler → HandoffPlan
   HiSparseConnectorMetadata.prefix_saves
   PrefixWorker.flush → publish → poll_seals → _index_batches
   write_blocks(...).wait → put_batch → publish_request
D  PrefixScheduler.match → update_state_after_alloc
   HiSparseConnectorMetadata.prefix_loads → PrefixWorker → install
   claim_request(expected_metadata) → adopt → _prepare
   gather_scoped(indexer) → ack → SourceLayer.pages
   finished_recving → HiSparseCoordinator → restore
   SourceLayer.gather → gather_scoped → PageTransfer._gather_selected
```

`HandoffPlan.sources/indexers` 存放**当前引擎**的编号，跨机仅发送票据、代次和长度。`source/{name}/{q}` 和 `index/{name}/{q}` 分别按各自组的行数编号。`metadata` 包含 schema、generation、computed_tokens、输入及布局摘要、两组块行数、各层字节和索引形状。不同 generation 或 prompt 在领取前拒绝。允许 D 携带 P 已采样的第一个输出，该 token 尚未生成 KV。重放原 prompt 时 vLLM 会重算末位置，不能将两个请求的输出直接相加。

公共源页和可用的公共索引复用原引用。P 可独占且已封存的私有页转移原引用。本地前缀仍可能引用的私有整页需隔离复制，`PrivateTail` 需首次物化。未公开的索引按窗口分批写回，不满页分别清零 value 和 scale 无效区。D 对本机重叠页先核对有效行和不可变源身份。无法确认时按需比对内容。Indexer 校验本地打包结果。见 [HSP4 重叠页流程](pd-extents.md)。错误、过期和缺失角色均不能生成可执行的部分映射。

### SGLang 调用链

```text
P  publish_pd_snapshot → DataSystemPDHandoff.publish
   _write_rows → _private_pages → write_entries → publish_request
D  prepare_pd_receive → accept_pd_snapshot → _claim
   claim_request → _install_pages → claim.adopt → gather_batch(index)
   _confirm → ack → requests[slot]
   admit_request_direct → _apply_plan → PageTransfer
   _eager_backup_previous_token → _write_rows → write_layers(base_store=...)
P  poll_pd_snapshot → _settle → finish_request
```

`metadata.public` 列出连续公共前缀。`sglang_dsa` 给出兼容 ID、行数、字节、角色、私有起点和末页有效行。`{q}/kv{layer}` 和 `{q}/index{layer}` 覆盖整个历史。D 检查每个角色、长度、逻辑行、槽代次和预期布局。`copy` 保留原单域交接与私有对象重写，`adopt` 指向原对象。原生 NIXL 或 Mooncake 仍承担 bootstrap 和辅助结果，对齐时可跳过历史，非对齐时最多保留一页兼容流量。

### 地址例子与传输批

```mermaid
flowchart TB
  Q["p = 213"] -->|"divmod(p,64)"| M["q = 3 · i = 21"]
  M -->|"D block table"| B["a = 9"]
  B -->|"src = a × 64 + i"| L["src = 597"]
  L -->|"pages[9] · valid bit 21"| R["ObjectRef"]
  R -->|"linear · offset = 21 × 584"| U["12264 .. 12848"]
  R -->|"C4 · value and scale"| C["12096 .. 12672 · 37032 .. 37040"]
  C -->|"acquire_sparse_reads"| S["compact 584 B"]
  U -->|"acquire_sparse_reads"| S
  S -->|"RangeMap.offset · gather_rows"| H["dst_layout · hot slot"]
```

示例有 214 个已计算行。`q=3` 有效位仅低 22 位，读取第 214 行会失败。C4 示例一页 37,440 B，前 36,864 B 为 64 行 value，后 512 B 为 scale，剩余 64 B 为 padding。线性布局一页为 37,376 B。两种布局均只读取 584 B。真实压缩组先把 token 位置转换为组内行号。

```text
D top-k → 先判驻留 → 只提交真实 miss
  gather_scoped → acquire_staged → compile_spans → choose_ranges
  acquire_scoped_sparse_reads → _reserve_scoped_reads → _read_interval_batch
  KVClient.native_read_intervals → ObjectClientImpl::ReadNativeIntervals
  worker    NativeReadRpc(READ) → WorkerOcServiceGetImpl::HandleNativeRead
            冷键 QueryMeta → BatchGetObjectRemote(BIND)
  client    PullNativeRanges → 仅冷键 NativeReadRpc(BIND)
  共用      native_read::Execute → UrmaReadRanges → ReadWork::Prepare
            PostNativeReads → WaitNativeReads → compact_view → RangeMap
            gather_registered → ticket.wait → release
```

`standard + exact` 对 data3 按字节取数，仍有身份、范围、长度、完成和可选抽样校验，不能宣称逐行完成整页摘要验证。严格分块校验可能向校验块边界扩张。相同源的多个目的可以共享精确区间并集。比较放大时分别报告逻辑对象大小、唯一请求字节、提交传输字节、回填字节与 H2D 字节。

### 追加、可见性和回收

```mermaid
stateDiagram-v2
    [*] --> Offered: publish_request
    Offered --> Cancelled: cancel_request wins
    Offered --> Claimed: claim_request wins
    Claimed --> Adopted: adopt
    Adopted --> Acked: ack
    Claimed --> Aborted: abort
    Adopted --> Aborted: drain and abort
    Acked --> Retired: P finish_request
    Acked --> Released: D close
    Released --> Both: P finish_request
    Retired --> Both: D close
    Cancelled --> Both: P finish_request
    Aborted --> Both: P finish_request
    Both --> Collected: collect by dependency order
    Collected --> [*]: purge_requests_offline
```

每步新增行在 D 自有域追加。第一次改写继承的私有尾页时，`base_store` 从受限 reader 获取旧行，`begin_write` 预留窗口，`write_blocks` 写入字节，完成确认后 `commit` 生成新引用。使用本机延迟封页时，追加先进入本机 tail，在封页完成时再替换为对象引用。只有写入成功才更新本机映射与有效位。公共 manifest 只发布完整的联合单位。历史请求根不因本机每次追加而改写。

每个角色有独立的读租约。`Page.users` 和本地绑定计数保护别名，`LogicalRef` 保护跨进程持有，原生读授权保护物理来源，CUDA 映射 guard 保护目标窗口。最后一个别名退出时清理缓存借用、等待完成、释放租约，再关闭接管者。不要为单请求释放整个共享 native session。控制记录消失不等于原池锁页立即减少。显式集合退出时仅撤销最后一份持有，未受保护的私有按需键另做 DROP 或 TRIM。公共按需绑定仍可驻留到轮换或会话结束。

## 5　并发控制与失败语义

P 发布后冻结本代页表。D 的本地副本对这一代只读，后续追加使用 D 的私有页。两端无需为每次读取执行分布式读锁、查询版本号或广播失效。真正竞争的操作只有发布、领取与取消、终态确认和移交后的清理。以整请求读写锁覆盖 128 步会把锁的存活时间绑定到网络和解码进度，锁失效还不能证明设备停止访问。这里使用不可变版本、条件创建与显式释放。它能处理一次交接的竞争，不承担持续多写事务。

**两个 D 同时接受同一张票据。** 即使 D1 和 D2 都已读出索引，只有成功写入 gate 或确认 gate 为本会话所写的一方可接管。失败者不能仅凭缓存中的 ObjectRef 装入页表。P 的取消也写入这个 gate。若 P 先成功，两个 D 都必须退出。若 D1 先成功，P 应等待 D1 的终态。ACK 丢包时从同一会话查询或重试，禁止 D2 接续 D1 的随机操作标识。


| 竞争或故障 | 本版处理 | 不允许的动作 |
|---|---|---|
| 两个 P 使用同一票据 | 固定写入端 NX 加内容回读，同摘要可重试，不同内容冲突 | 将相同 prompt 当同一个私有请求 |
| D1、D2、P 取消竞争 | 同一 `pd-gate`，一次决定。不同存活会话不能共用同一 nonce 抢占 | 每个 token 加分布式锁 |
| D 尚在导入，P 超时 | P 只可取消尚未领取的票据。已领取需确认对端状态 | 靠时钟推断 DMA 已停止 |
| ACK 响应丢失 | 幂等重试原决定。未确认时禁止发布本机半张页表，保留隔离资源 | 改成 abort，或者让新的 D 重复采样 |
| 部分 WR 失败或超时 | 逐 WR 核对成功和失败。未确认排空时隔离连接、目标和源引用 | 消费部分结果或复用仍在写入的槽 |
| 崩溃发生在分片写完之前 | 无根则不能领取，保存原发布输入重试。丢失发布上下文会留下未发布对象，需离线核对 | 将控制记录的存在视为数据齐全 |
| D 在 ACK 后进程消失 | 先停止旧会话并核对写权、物理授权和未回收对象。只有外部完成隔离与物理回收，维护端才可用 recover_request_offline 恢复释放记录 | 认为 DS 自动具备故障接管或自动回收全部孤儿 |

控制粒度是一次票据。固定写入端 `ObjectClientImpl::SetImmutableOnWorker` 使用 CAUSAL 和 NX，同一版本的领取是单次条件创建。没有跨 Worker 的通用 CAS。若引入同一请求跨代自动接管，需要强一致记录 `(request_uid, revision, owner_epoch, session, snapshot_id)`。以期望 revision 发布下一代，服务端拒绝旧 epoch 的进度、输出和删除。当前实现没有该故障转移能力，禁止跨写入端自动重试。

## 6　关键源码与交接顺序

### B089 在领取入口检查身份并竞争唯一领取权

[hisparse.py · L4505–4514](https://github.com/bitianyuan123/yuanrong-datasystem/blob/d13f645082f257d4c2467372a55782cf32f54b15/python/yr/datasystem/hisparse.py#L4505-L4514)

```python
            if self._private is None:
                if self._offer.status() in ("cancelled", "acked", "aborted"):
                    raise CommitConflict("request no longer claimable")
                metadata, shards, private = self._offer.load()
                if expected_metadata is not None and metadata != expected_metadata:
                    raise ValueError("HiSparse P/D prompt, generation or layout mismatch")
                self._offer.parent._checked_record(self._offer.gate, self._gate)
                self._private = private
                self.metadata = metadata
                self.shards = shards if isinstance(shards, _SliceTable) else MappingProxyType(shards)
```

这是控制面的一次性操作。_checked_record 在固定 Worker 上条件创建并读回核实，成功后才生成进程内只读表。主线对应实现为 _RequestClaim._open。

### vLLM 从 D 的分配结果构造角色到块号的对应关系

[request_handoff.py · L100–115](https://github.com/bitianyuan123/vllm/blob/bd5b020ec4763d8e6ee299d4000a66f0d974cf3b/vllm/v1/hisparse/request_handoff.py#L100-L115)

```python
@dataclass(frozen=True)
class HandoffPlan:
    snapshot: RequestSnapshot
    request_id: str
    local_tokens: int
    sources: tuple[int, ...]
    indexers: tuple[int, ...]
    nonce: str

    def roles(self, worker: PrefixWorker):
        for name in worker.layout.sources:
            for q, block in enumerate(self.sources):
                yield f"source/{name}/{q}", name, q, block, True
        for name in worker.layout.indexers:
            for q, block in enumerate(self.indexers):
                yield f"index/{name}/{q}", name, q, block, False
```

source 与 indexer 的编号属于不同块组。q 是跨引擎一致的顺序号，block 属于当前引擎。D 在领取时用 expected_metadata 校验身份和布局。

### vLLM 确认接管并发布本地映射

[request_handoff.py · L457–469](https://github.com/bitianyuan123/vllm/blob/bd5b020ec4763d8e6ee299d4000a66f0d974cf3b/vllm/v1/hisparse/request_handoff.py#L457-L469)

```python
    try:
        claim.ack()
    except Exception:
        # Retry the same decision. An ambiguous ACK must never turn into abort.
        try:
            claim.ack()
        except Exception:
            worker.pd_quarantine.append((claim, binding))
            raise
    for layer, block, page in pages:
        page.users = 1
        binding.readers += 1
        layer.pages[block] = page
```

若 ACK 结果不明，先重试同一个决定，仍无法确认时隔离本地资源。完成确认后再用本机块号更新页表。

### SGLang 区分接管引用与物化私有副本

[hisparse_datasystem_handoff.py · L442–486](https://github.com/bitianyuan123/sglang/blob/e04e3d70f92330e53c614b4f0da3801b29819687/python/sglang/srt/managers/hisparse_datasystem_handoff.py#L442-L486)

```python
    def _install_pages(self, receipt, logical, first):
        if not receipt.claim.shards:
            return
        c = self.coord
        claim, state = receipt.claim, receipt.state
        if self.mode == "adopt":
            transfer = state.inherited = c.transfer.for_store(claim.adopt())
        else:
            transfer = c.transfer.for_store(claim.store)
        receipt.cache_transfer = transfer
        starts = range(first, len(logical), c.page_size)
        for start in starts:
            page = start // c.page_size
            for layer in c.kv_layers:
                ref = claim.shards[f"{page}/kv{layer}"]
                if ref.size != c.row_layout.page_bytes:
                    raise ValueError("incompatible handoff KV page")
                if state.inherited is not None:
                    state.pages[layer, page] = transfer, ref

        transfer.gather_batch(
            self._index_reads(claim, logical, first),
            request_id=state.request_id,
        )
        transfer.discard_host_cache()
        receipt.cache_transfer = None
        if state.inherited is not None:
            if getattr(c.store, "native_read_prebind", "lazy") != "lazy":
                transfer.store.prepare_native_reads(
                    f"{start // c.page_size}/kv{layer}"
                    for start in reversed(starts)
                    for layer in c.kv_layers
                )
            return

        for start in starts:
            page = start // c.page_size
            for layer in c.kv_layers:
                name = f"{page}/kv{layer}"
                with claim.store.acquire_read(claim.shards[name]) as lease:
                    payload = bytes(lease.view)
                state.pages[layer, page] = (
                    state.transfer,
                    state.owner.put(name, payload),
                )
```

SGLang 领取后校验 public、length、sglang_dsa 和本地槽，再调用 _install_pages。adopt 将同一个受限传输器和原引用写入 state.pages。copy 读取并写到当前请求域。此时 state 仍属于 receipt，_confirm 成功后才向调度侧暴露。
