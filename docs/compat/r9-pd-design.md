# R9 · P/D 分离时交接请求的 KV 页表

[私有分区与偏移读取](r9-pd-extent.md) · [v15 现场复核](r9-v15-review.md) · [大请求准入、接口与规模数据](r9-pd-scale.md) · [验收与性能任务](r9-pd-field.md) · [可复核的 CPU 计数](r9-pd-cpu.jsonl) · [原池注册](r9-v15-design.md) · [Client READ](r9-v14-design.md) · [增量写回](r9-v12-design.md)

## 1　需求分析与结论

**采纳请求级快照。** DataSystem 保存交接时完整、不可变、可验证的逻辑历史。D 在准入时解析自己负责的历史，直接安装到框架自己的页表，在本地推进生成。P、D 表示推理角色。A 表示发起 READ 的客户端所在机器，B 表示持有 KV 的数据 Worker。P 和 B 可以分开，D 和 A 通常同机。

只用最长公共前缀恢复另一进程的请求，会遗漏三个部分。其一，形成公共清单后还可能有未发布的完整主 KV 页。其二，结尾可能只有半页。其三，Indexer 和主 KV 的块长与有效范围可能不同。只传 P 的 block ID 还会把 D 的空槽或其他请求误当成历史。反过来，若把每次驻留调整和每层增量都同步到 DS，元数据操作数将随生成步数和层数增长。

本轮选择一次交付、单个 D 继续执行。分布式控制的单位为一次交接和各私有源，公共页仍可被多个独立请求复用。一份历史分叉为多个写者、任意 TP 重分片、换机续跑和故障后重新选主需要额外协议，当前接口拒绝重复领取。新逻辑在独立分支，原 v15 入口与默认使用方式保留。

| 场景 | 输入与约束 | 可观察的成功条件 |
|---|---|---|
| 同一 prompt 的两个用户 | 公共前缀相同，票据、尾页、生成状态不同 | 主 KV 可以引用同一版本，释放一个请求后另一个仍能读 |
| P 完成交付后回收本地槽 | D 分到不同 block ID 与 Indexer 位置 | D 通过自己的页表继续生成，P 不能再删除已转让源 |
| 两个 D 同时领取，P 同时取消 | 一个租户、命名空间、固定 owner、唯一未复用票据 | 同一 gate 最多一个决定。输家没有可运行页表 |
| 不足整页后继续生成 | 移交的所有源只读 | 旧行不变，新行由 D 持有，未写行不参加 attention |
| 高并行长上下文 | A 的窗口和 HBM 远小于整个请求 | 准入核算元数据、引用、授权、MR 和窗口。固定历史只按 miss 搬字节 |
| 授权、传输或回收不确定 | 接收者中断、回执丢失、单口失败 | 不使用未验证行，不依据超时复用槽或另选 D |

### 1.1　架构和用例

```mermaid
flowchart LR
    R[Router] -->|prompt| P[P / Prefill]
    P -->|ticket, length| R
    R -->|prompt, ticket| D[D / Decode]
    P -->|seal, offer| S[(DS 固定 owner)]
    S --> M[公共 manifest]
    S --> H[私有源与请求根]
    D -->|claim, retain, adopt| S
    D --> T[本地逻辑页表]
    T --> I[Indexer / HBM]
    I --> X[驻留判定]
    T --> X
    X -->|miss| C[A Client issuer]
    C -->|READ| B[B 原池只读分区]
    B -->|staged| W[A 双注册 DRAM]
    W -->|gather| G[GPU 热槽]
    B -->|RH2D| G
    X -->|hit| A[Attention]
    G --> A
    A --> U[D 私有增量]
    U --> T
    U -->|封页| S
```

```mermaid
flowchart TB
    P((P)) --> Publish([冻结私有源])
    Publish --> Offer([交付请求根])
    P --> Cancel([取消未领取请求])
    D((D)) --> Claim([领取并校验角色])
    Claim --> Install([绑定本地块与读授权])
    D --> Read([读取实际缺行])
    D --> Append([追加新行])
    D --> Release([排空并退役])
    O((运维)) --> Purge([静默后清理控制记录])
    R((Router)) --> Route([保管一次性票据与采样状态])
```

### 1.2　保留哪些元数据

| 索引 | 归属和生命周期 | 精确含义 |
|---|---|---|
| `prefix_key → manifest[role]` | DS 公共域，跨请求 | 兼容模型、前缀与完整联合单位。联合角色含主 KV 及 Indexer。私有尾永不混入 |
| `namespace + ticket → offer` | DS 固定 owner，单次交接 | 有序公共键、身份摘要、长度、框架布局、私有角色与源。vLLM 组合根有独立 generation，SGLang 用一次性 room 派生票据、单源清单 |
| `ObjectRef` | 不可变值 | `key,size,digest,durable,op_id` 及可选 `chunk_bytes,chunk_digests`。分块摘要序列化成 Base64。引用和值摘要不授予读权限 |
| `LogicalRef / AdoptedHandoff` | D 进程，按依赖存活 | 前者持有公共版本，后者承担私有源最终删除责任。都不能替代物理读授权 |
| `scope,ref → guard,grant,MR` | D Client、A/B Worker、设备 | 受约束读者校验集合和版本。Worker 固定物理对象，Client 持有已导入的分口授权，退出时撤销 |
| `block → Page` 或 `(layer,q) → transfer,ref` | D 框架 | 有效行、读源、设备位置和写入版本。`Page.users` 计本进程别名，框架 block 引用、DS 逻辑持有和物理授权各自计数 |

请求根引用已有清单。D 首次解析清单并验证其摘要，后续直接使用本地条目。DS 不保存 P 的地址、热槽、GPU 事件、LRU、连接、设备凭据或 Python 实例。应用的请求 ID 与票据分开。票据是保密的单次能力索引，不能用相同 token 摘要充当票据。命名空间、模型和租户需从受信配置获得。

## 2　实现思路

### 2.1　发布、领取、持续 decode 和退出

```mermaid
sequenceDiagram
    participant P as P Worker
    participant S as DS owner
    participant D as D Worker
    participant K as DS Client / B
    participant G as GPU
    P->>P: mirror 完成并排空历史封页
    P->>S: retain 公共页，seal 私有源
    P->>S: 最后写请求根和依赖
    P-->>D: 路由或 bootstrap 交票
    D->>S: claim 根，解析公共清单和私有角色
    D->>D: 校验顺序、布局、长度、目的块与预算
    D->>K: 分批 prepare_direct_reads
    D->>G: 装入 Indexer
    D->>S: adopt 私有源，确认根
    D->>D: 发布完整本地表
    P->>S: poll，finish_handoff
    loop 每个生成步的各层
        G->>D: top-k，驻留解析
        opt 历史缺行
            D->>K: 本地版本和授权，精确 READ
            K-->>G: staged 加 H2D 或直接落 HBM
        end
        G->>G: 确认完成与可见性，attention
        G->>D: mirror 新行
        D->>D: 更新有效范围或排队封页
    end
    D->>K: 等待在途 DMA，撤销物理授权
    D->>S: 释放引用并退役私有源
```

图中展示共同依赖。vLLM 可以联合准备公共组、私有组和临时 Indexer，并按各自寿命释放。SGLang 默认先导入 Indexer，再准备主 KV。两者可选主 KV 分块授权与 Indexer 在途搬移重叠。只有全部检查及确认成功才允许调度使用结果。`ack` 表示接收方已承担责任，不能直接推断推理成功。若最终框架安装失败，回滚已经装入的块并由 D 退役，不能将已转移的对象重新交给 P 删除。

### 2.2　方案取舍

* 持有期间保持源不可变。用同一个固定 owner 的不可覆盖写入和回读确认裁决竞争。普通历史读无需请求级读写锁、逐步版本广播或轮询。动态迁移应另建下一代完整快照，配合服务端写权代次与旧授权撤销。
* vLLM 既有私有页可来自多个独立作用域。按批冻结多个独立源并按原引用交接，在根中保存子票据和内容身份。这样省下重新汇集 KV 的字节成本，但准入控制开销随源数增长。SGLang 现有 P/D 协议已经使用单个私有源，沿用它能减少改造。
* 主 KV 的公共复用、私有引用转移、B 端无快照注册和 A 端设备直达是四个独立判断。逐项记录证据。D 接管源仍需真正装入 Indexer。P 首次创建公共页、共享私有页的保守复制、未封尾页首次写入、后续 CoW 和增量封存都可能搬字节。
* 分布式历史按逻辑页组织，传输可以按行、按段。设历史行数 N、每页 R、层数 L，简化模型需要 `ceil(N/R) × L` 个主 KV 条目。131072 行、64 行/页、60 层即 122880 项。即便只按每项 64 B 预算也有 7.5 MiB，Python 对象、字符串、摘要、授权、Indexer 和注册记账还需另算。8192 个注册名额覆盖不了这样的全量预授权。容量不足必须拒绝或显式换策略，不能宣称整个工作集始终免 RPC。

## 3　实现设计和接口协作

### 3.1　组件及字段级 IPO

| 入口与调用方 | 输入 | 处理 | 输出与下一跳 |
|---|---|---|---|
| P 调 `publish_request` | `store,ticket,metadata,public_keys,private[role]=(PrivateRequest,ref)` | 验同一 P 会话，按源归组，解析并持有公共键，生成 generation，批量封存子域，最后可见根 | `RequestSender` 负责 poll、cancel、close。根的 `public,manifests,metadata,parts` 交 D |
| DS `seal_handoff` | `ticket,shards,metadata,parent_ticket?` | 校验源归属、在途读和冻结状态，写 fence、owner 预留、offer 与依赖。子域绑定父票据摘要 | `handoff-offer` 包含 source、角色引用、元数据。无主 KV 重写要求 |
| D 调 `claim_request` | `store,ticket,nonce` | 同会话相同 nonce 可重试。先根后子，核对公有清单、generation、part、角色不重复和引用摘要 | `RequestClaim.metadata/public_keys/public/shards/store_for(role)`，`detach_public(key)` 转交单页持有者 |
| DS `claim_handoff` | 根或单源票据、claimant、可选父票据 | 固定 owner 校验预留和 offer，竞争 gate。子域只接受同会话同 claimant 且尚未结束的根 | `ClaimedHandoff.store` 仅允许其白名单。`ObjectRef` 必须来自对应域 |
| `resolve_snapshot(keys)` | 请求根有序公共键 | 批量解析，`retain_group` 同时释放，`retain_independent` 支持独立释放，跨页依赖重叠时分开持有 | `LogicalRef[role] → ObjectRef`，公共条目进入 D 页表，独立持有者可脱离请求 |
| `PageTransfer.retain_scoped_reads` | `[(scope,ref)]` | 校验会话与引用归属，去重，按 scope 保留 guard，已有版本增加使用者，新版本批量授权，注册回滚顺序 | 返回可重试的 release 函数，按反序释放，锁保护并发归还，失败保留未完成项 |
| `ClaimedHandoff.adopt()` | 已领取的同一源 | 核对冻结操作清单，分批持有对象，写 adopted 回执。保留原读者以继续使用已经准备的授权 | `AdoptedHandoff` 和释放责任。vLLM `RequestClaim.ack()` 批量 adopt，再对空根 ack。SGLang 直接 adopt |
| `PageTransfer.begin_read_groups` | `[[(scope,ref)]]` | 同会话预检、去重、按序分块同步或后台准备，临时组与常驻组可共享版本 | `finish()` 返回与输入组同序的释放函数。`close()` 停止和回收未接管批次 |
| `gather_scoped` | `(transfer,request_id,(ref,dst,src_layout,dst_layout,pairs))` 序列 | 复用授权，校验域，将同一目标的相邻批合并，保留各自的行对 | 目标热槽字节，完成失败屏蔽后续消费。无 miss 时跳过 |
| `finish_handoff / release` | P 看见终态，D 引用归零 | P 对已接管源撤销本地责任。D 排空、返还授权、释放逻辑持有，清理已封源的对象和操作记录 | 退役记录，`handoff_status` 可观察 released。静默并确认没有重试者后才可离线清记录 |

```mermaid
classDiagram
    class RequestSender {
        poll()
        cancel()
        close()
    }
    class PrivateRequest {
        seal_handoff()
        finish_handoff()
    }
    class RequestClaim {
        store_for()
        detach_public()
        ack()
        abort()
        release()
    }
    class ClaimedHandoff {
        adopt()
        ack()
        abort()
    }
    class AdoptedHandoff {
        release()
    }
    class PageTransfer {
        begin_read_groups()
        retain_read_groups()
        retain_scoped_reads()
        for_store()
        write()
    }
    RequestSender "1" o-- "1..*" PrivateRequest
    RequestClaim "1" o-- "1..*" ClaimedHandoff
    ClaimedHandoff --> AdoptedHandoff
    RequestClaim o-- LogicalRef
    LogicalRef --> ObjectRef
    AdoptedHandoff --> ObjectRef
    PageTransfer --> PullTransport
    PullTransport --> DirectControl
    Page --> PageTransfer
    Page --> ObjectRef
```

### 3.2　竞争与异常恢复

```mermaid
stateDiagram-v2
    [*] --> Frozen
    Frozen --> Offered: 依赖齐备
    Offered --> Cancelled: P 赢得 gate
    Offered --> Claimed: D 赢得 gate
    Claimed --> Aborted: 安装失败并排空
    Claimed --> Adopted: 持有成功和 adopt 回执
    Claimed --> Acked: 空根或旧复制协议
    Adopted --> Released: D 排空并退役
    Cancelled --> Retired: P 清理
    Aborted --> Retired: P 清理
    Acked --> Retired: P 清理原源
    Released --> Retired: 校验退役记录
    Retired --> [*]: 隔离环境离线清理
```

`handoff-gate` 的值包含 claimant 摘要和 SDK 会话标识，或取消决定。`set_immutable` 后从同一 owner 读回确认。前提是该 owner 的不可覆盖写语义和部署身份一致。SDK 会话锁和源锁防本进程重入，跨进程竞争由 DS 裁决。父子约束还依赖双方按新 SDK 协议访问，不能用于防范持有同租户原始写权限的恶意调用者。它不提供通用多键事务或跨主故障线性一致的选举。

| 失败位置 | 必须执行的动作 |
|---|---|
| 首次冻结写入丢失或响应不明 | 原句柄以相同内容重试，核实 fence、预留和退役记录。不得凭本地标志重建已退役源 |
| 子域准备完但根未发布 | D 不能独立领取子域。P 逐个撤销。`HandoffPending.handle` 必须保留并调 poll 或重试 |
| gate 冲突、claim 响应丢失 | 明确冲突停止，未知结果沿同会话同 nonce 续办，禁止改 nonce 抢占。P 仅能取消未领取请求 |
| 已接管部分子域 | 明确失败时，D 释放已接管部分，对其余部分 abort。若 adopt 回执不明，先完成同一次 adopt。根确认已开始只能继续确认并 release |
| DMA 超时、CQE 错误、注销未确认 | 隔离目的区间、源、注册与会话。禁止提前回收，记录待处理字节，确认排空后再释放 |
| D 进程死亡 | 已领取源禁止 P 超时回收。保留证据，停止接入该实例。恢复需要服务端 owner_epoch、旧会话失效和硬件撤权证明，本轮没有自动接管 |

## 4　详细设计与代码入口

### 4.1　vLLM

开启分组时，P 端增加调度到 worker 的 `pd_extents` 计划。`HISPARSE_PD_PUBLIC_PAGES` 限制请求的本地前缀命中、延迟发布和外部候选。`HISPARSE_PD_EXTENT_PAGES` 控制完整私有主 KV 的合并上限。D 根据可选的 `source_extents` 目录恢复逻辑页，并按组内偏移取行。块池仍按页跟踪引用，硬件授权与归还按对象处理。见[目录校验和 CoW](r9-pd-extent.md)。

`vllm/distributed/kv_transfer/kv_connector/v1/hisparse/connector.py` 在匹配、分配、构造元数据和请求结束时调用 `vllm/v1/hisparse/pd.py` 的 `HandoffScheduler`。`worker.py` 消费 `pd_offers / pd_receives`。不修改全局调度算法和 CUDA 算子的行号约定。

1. P 使用 `HiSparseConnector`、`kv_both`、启用联合前缀、`eager_host_mirror` 和显式 host 预算。在 `kv_connector_extra_config` 的 `hisparse_source_store` 同级设 `hisparse_pd_handoff=true`。P 只生成一个 token，给请求设置 `kv_transfer_params.hisparse_pd.role=prefill`。路由将返回的 `kv_transfer_params` 原样交给 D，含 role=decode、ticket、length。D 传同一 prompt 和 cache_salt。若 P 的首 token 已发出，D 追加该 ID 并扣减剩余生成预算。原 prompt 不变时 D 重算末 token 获取 logits。路由负责采样状态及首 token 去重。
2. `RequestSnapshot.fingerprint` 覆盖 layout.identity、盐、长度和原 prompt 的小端 uint32 序列。`Handoff.bind` 按主 KV 与 Indexer 各自块长检查目的块非空、非零、无别名。`HandoffWorker.publish` 等历史封页结束，使用已验证的连续公共键，其余逐层按 `source/{name}/{i}` 和 `index/{name}/{i}` 编排。尾部 Indexer 仅支持已知的 FP8 128+4 双平面，未写行清零。
3. P 的主 KV 需 `Page.users == 1`、存在 page.owner、调度侧 `ref_cnt == 1` 且无 block_hash 才直接移动已有独占源。已共享或缓存拥有的块保留原引用并显式复制。`PrivateTail` 只封存有效部分并补零。`moved_source_bytes / copied_source_bytes / sealed_tail_bytes` 分开统计。写入专供交接的 Indexer 时关闭写后 READ 准备。
4. D 的 `_plan` 校验公共键顺序、已命中范围、shape/dtype、角色全集、页长和目标是否占用。合批准备，按公共页、私有绑定和临时索引独立保留授权。`gather_scoped` 写 D 的 Indexer，确认私有转让后 `SourceLayer._replace` 安装 `Page`。失败撤回已安装条目。已命中的公共页避免重复搬入。别名和 CoW 通过 `Page.users`、binding 和块回收路径管理，最后一份引用才触发物理退役。
5. `mirror → _write` 合并新有效位。面对移交来的不可变非整页，vLLM 首次修改沿用原 CoW，可能需要读取基页。独占本地尾可在不覆盖旧行时原位追加、满页异步封存。P 的后台线程每 250 ms 轮询尚未结束的票据，120 s 只尝试取消未领取项。与 D 的逐层读取分开计费。

当前限同构单 rank、可缓存文本、独立 joint connector、非 mapped_history。多模态、推测解码、恢复请求、适配器与 MultiConnector offloader 组合不在这一交接入口。关闭开关仍保留已有独立功能。见 vLLM 分支 `docs/design/hisparse.md`。

### 4.2　SGLang

下表默认沿用逐页协议。adopt 指定公共上限或合并私有整页后采用 `sglang-dsa-extents-v3`，绑定宽度与上限。`state.pd_extents` 将逻辑页关联到锚点和同层布局。Indexer、公共页和尾页不并入完整私有页组。

代码沿用 `python/sglang/srt/disaggregation/prefill.py` 与 `decode.py` 的交接时机。新增逻辑集中在 `managers/hisparse_datasystem_handoff.py` 和 `hisparse_datasystem.py`。通过原生 bootstrap 传控制信息、采样状态及至多一页入口数据。P/D 的 `datasystem` 配置使用同一 compatibility_id、命名空间和 `pd_handoff_secret_env` 指定的 32 字节十六进制密钥。启用 `pd_handoff_mode=adopt`。配置密钥但未选模式时使用 copy 对照。

| 过程 | 装配与产物 |
|---|---|
| `prepare / ticket` | 以新 room、token 身份、模型兼容 ID、布局、角色、索引步长等计算 HMAC。adopt 与 copy 域不同。预约 D 的本地入口 |
| `publish` | 密封私有 KV 与 Indexer。附 `schema=sglang-dsa-adopt-v2,length,public,page_rows,tail_rows,public_digest`。SGLang 使用单源 ticket，和 vLLM 的多源根不能互换 |
| `_admit_history` | 校验 `req_to_token` 目的位置唯一且完整。`resolve_snapshot → retain_group`，校验公共摘要和私有角色。构造 `state.pages[layer,page]=(transfer,ref)`，未满页记录 `state.pd_tail[layer]` |
| `_load_indexes` | 按字节预算和 `HISPARSE_PD_INDEX_BATCH`（默认 128，上限 1024）拆批，将 Indexer 导入 D 的本地位置，释放临时物理授权。历史主 KV 按来源联合准入，收到确认前不向运行请求暴露 |
| `_write_rows` | 保证 start 等于 state.length。原尾行由 pd_tail 持有，新增行写 D 私有版本。按 `source < pd_prefix_len` 选尾部读源。首次追加不重读原基页。完成后更新 state.pages、有效长度和本地映射 |
| 驻留与释放 | `req_to_host_pool` 保存本地历史定位，`req_to_device_buffer` 管 GPU 热槽，二者不能跨机重用。只为真实 miss 生成行对，失败时禁止进入 attention。清理先排空和还授权再还源，取消或响应不明使用 detached/reap 路径 |

支持单 rank、单步、无状态 token prompt、CUDA DSA、关闭 Graph 的 P/D，使用 NIXL 或 Mooncake bootstrap。完整限制、参数和命令见 SGLang 分支 `docs/docs/advanced_features/hisparse_guide.mdx`。现有非 P/D Graph 和原生发起能力保留，不能据此宣称两框架已支持整段交接捕图。

### 4.3　寻址、分段读与写入可见性

```mermaid
flowchart LR
    N[token p] --> Q[divmod p,R]
    Q --> V{valid}
    V -->|0| E[拒绝]
    V -->|1| H{HBM hit}
    H -->|1| A[attn_idx]
    H -->|0| F[scope + ObjectRef]
    F --> M[grant + segment offset]
    J[slot j] --> T[block + dst offset]
    T --> W[WR list]
    M --> W
    W --> C[CQE + visibility]
    C --> A
```

`p → q,offset → 本地块或层页 → scope,ref → grant.source + segment.base + offset × stride`。普通 SDK 整页路径的源基址来自 `ReadLease.view`。`j → block,slot → d → dst_base + segment.base + d × stride`，只有写入完成并可见后才能发布 attn_idx。设备命中直接用原映射，按请求位置判定有效位。

以 [214 行探针](../../onload_tests/r9_pd_probe.py) 为例，2 个公共页、1 个私有整页和 22 行私有尾。C4 的每页 37440 B 含 `64×576` B value、`64×8` B scale、64 B padding。token 213 落在页 3 的行 21，读取 `[12096,12672)` 和 `[37032,37040)`，合计 584 B。token 214 非法。不同布局通过 RowLayout 的 segment 定义编译，不能把 C4 常数套到线性 MLA 或独立 K/V 平面。

1. `HISPARSE_READ_POLICY=3` 和 `HISPARSE_INTEGRITY_MODE=1` 对应此次精确读取与 standard 诊断组合。校验身份、范围和完成语义，standard 不能证明每次 DMA 后完整 payload 摘要相同。严格校验、分块覆盖、缓存整页提升及同源多目的 fan-out 可改变物理字节。分别报告唯一源、选中目标、真实链路和额外复制字节。
2. `HISPARSE_PD_JOIN_READS=1` 默认启用。[batch_groups.py](../../hisparse_onload/batch_groups.py) 只合并相邻、同一传输会话、同一目标张量的列表或元组。仅当前台为已准入 Client READ、具有跨域能力、没有按需授权与 host_cache 时生效。行缓存继续走其冷热拆分。不同目标、普通生成器、私有本地尾等保留原顺序。设 0 复现逐域提交。按域验证权限，不拼接空隙。
3. [pull_transport.py](../../hisparse_onload/pull_transport.py) 与原生 issuer 沿用多 UDMA、分流和大块切片。连续源可写多段目标 SGE。源有间隙则分别建 WR，再组 WR list。链表减少 post 次数，实际 doorbell 要看 provider。按批轮询 CQ，逐 WR 核对身份、状态、长度和归属口。CQE 批取不能省略完成确认。乱序、短完成或超时保留目的区间直至可证明排空。
4. B 选择 `partition`，授权直接引用原对象隔离页并只读注册，`prepared` 再打开预注册预算。`snapshot` 作为复制对照。A staged 直接 READ 至预注册主存窗口再 H2D，RH2D required 直接 READ 至 GPU 映射。BAR1、注册额度、焦点流可见性、双口归因都须现场核实。B WRITE、Worker READ 和缓存路线保留各自开销模型。
5. `begin_write → write_blocks → completion → commit → ObjectRef → Page 替换` 是生成新不可变版本时的路径。begin 只预留本机窗口，算子只写字节，确认提交后才可对外引用。`publish_manifest` 另行发布完整公共单位。增量尾先由本机持有，新授权、满页封存、撤销和退出可能有通信。交接确认不替代写回协议。延迟发布不可削弱同一步读己之写。

### 4.4　成本边界及扩展

`T_admit = T_claim + T_manifest + T_bind + T_index + T_grant + T_receipt` 适用于串行片段，重叠时按时间线取关键路径。`T_first_use` 还要包括首次建链、映射、CUDA 可见性。`T_decode` 分为驻留、计划、提交、完成等待、设备可见性、attention 和增量写回。按生命周期额外报告 P 写入与交付、最终排空和清理。

同一活授权覆盖的历史在稳定读取时无逐层 SDK 元数据查询或传输 RPC。不能外推到 D 全进程零 RPC、零 CPU 或无同步。P 的轮询、D 新页授权、显式写回、异常恢复另计。多源 vLLM 的冻结、认领、回执和退役按最多 256 个私有域合批，仍需逐源保护 offer 的依赖。物理授权按去重后的对象批量申请，具体对象仍要单独固定和导入。可按框架顺序分块并与 Indexer 流水，交接完成前不开放部分模型层。见[10 GiB 预算与现场消融](r9-pd-scale.md)。

## 5　工程版本与验证

| 仓库 | 分支 | 验证源码 |
|---|---|---|
| onload_tests | codex/hisparse-r9-pd | 648803262c6a05eaa41d206082e6a3df721846d8 |
| yuanrong-datasystem | codex/hisparse-r9-pd-b089 | 73424cdcbaca4fb370b2b8b644374521e8b4526b |
| yuanrong-datasystem | codex/hisparse-r9-pd-mainline | f951a45566ee647c0040f5696da02c46f0315c61 |
| vllm | codex/hisparse-r9-pd | e308078cf68e265738ef8d5aa575ef0298cca073 |
| sglang | codex/hisparse-r9-pd | 6ac928ab08ecaebfc77db249b69cf6d551bd8b00 |

新版兼容线合入上游 `43f1bce60`，保留最新 MultiCreate 容量预检和单独分配隔离分区。两个分支保留 v15 原池和 Client READ，补充 `kv_client.py` 的独立 NX 策略、计数、测试与指南。B089 修复 Worker 物理租约的服务地址。新版合并保留 R9 READ，适应旧 NPU RemoteH2D 接口退场。B089 使用 query_object_sizes，新版对易失对象使用 exist。共享镜像 [page_store.py](../../hisparse_onload/page_store.py) 与新版 SDK 逐字节比对。正式部署要核对真实加载的 SDK，不能用镜像代替。只在 B089 现场验收。

| 开发机 CPU 回归 | B089 | 新版 | 范围 |
|---|---:|---:|---|
| SDK 与 [交接测试](../../onload_tests/test_pd.py) | 215 | 214 | 含[规模与失败测试](../../onload_tests/test_pd_admission.py)、[分区测试](../../onload_tests/test_pd_extent.py)和 GPU 准入模拟，另各 85 子测试 |
| onload_tests 全套 | 1457 | 1457 | 每组另 1200 子测试、28 跳过、1 warning，含交接与分区回归 |
| vLLM HiSparse 连接器与 prefix caching | 448 | 448 | 每组另 34 子测试、1 跳过、2 预期失败，CPU 平台替身，未载入模型 |
| SGLang DataSystem | 77 | 77 | 每组在 JOIN/PIPELINE 同为 0 或 1 时各另 38 子测试。TRITON_INTERPRET=1 |

* [新分区的 32 组回环](r9-pd-extent-cpu.jsonl)覆盖双版 SDK、两种布局、两种读目标和四组域与宽度配置。每个布局选择相同行，检查摘要、哨兵和授权退役。测量口径见[分区设计](r9-pd-extent.md)。
* 两版 `KVClient` 专项 30 / 31 项。B089 使用本机已有原生客户端及 Worker、etcd 双 Worker CPU 集群验证独立 NX 和 8 私有域交接等 6 项。没有用旧二进制证明新 C++ 修复；B089 地址修复与新版合并涉及的关键 C++ 文件通过 x86 和 ARMv9 的 USE_URMA 语法检查。未全量链接。新版缓存库的 HiXL 与线程池符号不匹配，未验证新版原生集群。
* 另有 [24 组规模回放](r9-pd-scale-cpu.jsonl)，包括多域与单源 10,001 个依赖、合批、提交验证复用和分块准备。解释见[准入成本](r9-pd-scale.md)。
* [进程竞争](../../onload_tests/r9_pd_process.py) 使用 spawn 启动两个独立接收进程和一个模拟存储服务。只有一个 D 获胜，P 取消失败，P 结束交接后 D 读取 8192 B 并释放。真实 Worker 可加 `--base`，只验控制面。
* 两个 SDK、两种目标、两种合批设置共 8 条 [CPU 记录](r9-pd-cpu.jsonl)。128 次单行和一次四行混合共 77088 B，Indexer 单列 2048 B。4 份原引用、1 次模拟准备、1 次模拟释放，稳定段被观测的 5 个 SDK 接口调用均为 0。最后的混合批逻辑 READ 从 4 次变为 1 次，总调用 132 → 129，模拟双口 posts 264 → 258，模拟 WR 396 → 392。校验摘要相同，模拟注册余量归零。探针每步回读目的用于断言，不可报告为性能。
* SGLang 测试单独覆盖 214 行后追加 128 步，以及两口模拟的 128 批三行混合读。后者 adopt 每批逻辑调用 3 → 1，copy 为 2 → 1。两者目标字节保持相同。vLLM 在模拟双口 staged 与 required 下验证独立 D 导入 Indexer、私有源转移、CoW 后旧别名仍可读、7 份物理授权全部释放。另覆盖共享页、尾部、接收与冲突，需单独实测每种模型布局。
* 本机没有 UB 和 GPU。现场 Worker 的多进程并发、GPU 映射与可见性、实机双口和 RDMA/DMA 字节、完整模型 token、TTFT、TPOT、p99、功耗及 B 端原池无复制尚无本轮实测。现场任务已拆开功能、性能、故障和优化复验。
