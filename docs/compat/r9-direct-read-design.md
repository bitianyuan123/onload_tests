# R9 · B 发起 WRITE 与 A 发起 READ

> 更新　p2r23 已验证 A 主动 READ 至 GPU 的单口硬件路径。R9 新增同上下文 non_pin 注册与有界窗口复用。[详细设计和验证范围](r9-bar1-read.md) · [封页验收后执行](r9-bar1-field.md)

> 本文保留此前基线。当前融合分支已接通主动 READ 换入与后台回填，参见[最新设计与验证边界](r9-pull-design.md)和[当前现场执行任务](r9-pull-field.md)。沿用本文工具时使用新任务固定的提交。

[两级聚合与多源接口](r9-urma-aggregation.md) · [现场任务](r9-lease-field.md) · [双 Worker 记录](r9-metadata-events.jsonl) · [精确读取](r9-exact-reads.md) · [租约与冷读合批](r9-leases.md) · [UB 环境](rh2d-environment.md)

## 需求分析

A 是推理节点，B 是持有不可变历史 KV 的节点。目标是在本机 DRAM 不能容纳全部历史的前提下，降低每步每层从发现真实缺行到 attention 可消费的 p99。把首次准入、注册、预热、续租、回收、失败恢复成本单列，另算请求全生命周期。两条数据路径可以有相同的 B→A 数据方向，指令提交者不同。

| 数据路径 | 发起数据操作 | 实际目的 | 已掌握的证据 | 在 R9 中的用途 |
|---|---|---|---|---|
| B WRITE | B 的 Jetty 向导入的 A GPU 段发 WRITE | A GPU BAR1 映射对应的 HBM | 现场交付 v2，`10_urma/01_feasibility_and_architecture.md` 第 7 节及 `05_testing_and_results.md`，A 侧 CUDA 验证。具体 provider 和新协议还需重验 | `required` 的现有方向。保留 v1–v3，跨对象聚合用可选 v4 |
| 历史反向 READ | B 发 READ，远端源是 A GPU | B DRAM | 同一交付中的 rread | 验证了相反的数据流，无法据此认定 A 的 GPU 能当本地 READ 目的 |
| A READ 主存 | A 发 READ，远端源是 B DRAM | A 注册主存 | 有通用主存 READ 先例。本轮只有 CPU 模拟与 C ABI 验证 | 独立探针。可进一步接双注册窗口，再 H2D |
| A READ GPU | A 发 READ，远端源是 B DRAM | A 本地 GPU 映射 | p2r23 在 A 上用 BAR1 用户映射完成单口 non_pin 注册和 D2H 验证。R9 实际消费流待验 | 独立实验，不允许自动替换 WRITE 或降级到主存 |

现场包中的物理机编号只用于现场核对。请按动作识别角色。UB.MEM 的可映射能力、主存间性能、DMA-BUF 可导出、远端 GPU 可写，均不能单独证明本地 GPU 可作为 UDMA READ 的目的。历史数据和版本依赖见 [环境复原](rh2d-environment.md)。严禁将 BAR1/MMIO 路径当作普通主存尝试 pin 后再回退。

### 需要消除的是哪一次查询

| 层次 | 获得什么 | 什么时候再次发生 |
|---|---|---|
| 框架页表与 SDK | 准入按连续前缀的 page key 批量 `resolve_snapshot`，从 manifest 的 role 取 `ObjectRef(key,size,digest,durable,op_id,chunk_bytes,chunk_digests)`。引用不携带可 DMA 的地址 | 调度、工作进程可能各自解析或验证，跨请求、前缀扩展、重装、版本失效另计。长期视图命中可少查 manifest。稳定 decode 重用本地页表 |
| 逻辑到物理 | `p → divmod(p,B) → layer/role → ObjectRef → layout.spans`，目标按热槽和块步长单独计算 | 每步每层先判 HBM 命中。每个真实 miss 计算行与 offset。每行无需独立目录项或对象 |
| A Worker 的位置提示 | 可缓存部分读取的不可变内存对象的 owner 路由，不含物理租约 | A 的 staged 本地租约或选区命中可跳过 Get。冷批仍经客户端到 A Worker，提示命中只省 QueryMeta。跨机仍需找 B 取字节 |
| B 的对象表与读租约 | `OwnerMetadata` 关联可信 scope、SDK、ref 和版本。`OwnerLeaseCache` 留住只读 Buffer 或紧凑选区 | 元数据命中时本地复核 permit。复用租约才可能跳过 B 本地 Worker。WRITE 仍须收到最新 miss 及目标授权 |
| 设备能力 | A 持有 B 只读源段的导入、B 已固定源、A 本地目标和专用队列，均在同一代次内有效 | 只有已就绪的 A READ 会话能在稳态绕过逐批 B 应用 RPC。新对象、新授权、回收、迁移、失效、换连接仍要控制面 |

B089 和主线共用这些 SDK 语义。`python/yr/datasystem/hisparse.py` 的 `_read_records`、`resolve_snapshot`、`retain_snapshot` 可能分别做长度查询、分批读和版本确认。一次高层解析不能换算成一次物理 RPC。`HISPARSE_LIVE_MANIFEST_BYTES` 控制进程内活动 manifest 预算，默认 0。发布与解析分开。新增私有 KV 由 commit 的新 ref 更新页表，完整且可复用的公共前缀才发布 manifest。诊断 placement 自身的查询不得计入稳态。

两版的 `worker_oc_service_get_impl.cpp` 都在 A 的 packed 部分读路径按 owner 合批。`hisparse_owner_hint_entries` 默认 0，`hisparse_owner_hint_ttl_ms` 默认 10000、上限 60000。已知位置失效按现有规则刷新一次，未确认的 DMA 不能据此重放。整页、溢出和持久化对象不自动享有相同语义。B 的 `worker_worker_oc_service_impl.cpp` 对源对象固定、检查范围，条件满足才向 A 的接收区做 DMA。DataSystem 自带的 `UrmaManager::UrmaRead` 用于其他数据搬运路径，缺少上述面向推理客户端的授权、长期源租约和 GPU 本地目的协议。主线其他原生 RH2D 接口也需独立核对，R9 未改 Worker 协议。

### 开发机的双 Worker 反证

用 B089 两个真实 Worker、独立进程和本机回环。两种提示容量各跑四种 24 步轨迹。宽度 4，seed 917，每项选一行，C4 每行 576 B value 加 8 B scale。`exact + standard`，无 URMA 或 GPU。由 [r9_packed_trace](../../onload_tests/r9_packed_trace.py) 给每步加独立 trace，核对 SDK、A 的 `DS_POSIX_GET`、A packed 的 hits/cold、master 查询中的 object_count 和 B 的 packed source。每个冷步只允许一个 B，拒绝日志缺失、重复、刷新与计数矛盾。A 的缓存预算以页大小为单位，实际缓存的是选区。

| 轨迹及 A 选区预算 | 查询键次 0 → 4096 槽 | A Worker Get 批 | B 源批 | 全热步 | 两组各物化 |
|---|---:|---:|---:|---:|---:|
| shift，0 | 96 → 4 | 24 → 24 | 24 → 24 | 0/24 | 56,064 B |
| mixed，0 | 96 → 6 | 24 → 24 | 24 → 24 | 0/24 | 56,064 B |
| mixed，4 页 | 8 → 6 | 3 → 3 | 3 → 3 | 21/24 | 4,672 B |
| repeat，4 页 | 4 → 4 | 1 → 1 | 1 → 1 | 23/24 | 2,336 B |

[逐组摘要](r9-metadata-events.jsonl)中的 `query_keys` 是查询对象总数，`query_events` 是日志事件数，受分片影响。两个量都不能替代网络往返计数。所有组 `dma_batches=0`，配对输入与输出摘要一致、窗口清零、私有键回收。由此可以解释为何只做位置缓存常常无法消除冷读固定成本。表中没有真实网络或 GPU 时延结论。

## 实现思路

`WRITE` 的当前协议每个所有者批次有一次同步控制请求和回执，批量上限、多个 owner、多个设备窗口会使一步出现多个批次。可用持久连接、共享命令队列或通知替代传统 RPC，但当选择结果只在 A 时，B 仍需要知道最新源区间和目标。B 的读取和发 WR 可以与其他组重叠。`READ` 在已有不可变且可达的源授权下，由 A 直接发起，设备读请求和数据响应仍有往返。两者比较应测量以下依赖关系。

```mermaid
sequenceDiagram
    participant A as A planner
    participant S as B owner
    participant B as B Worker
    participant Q as UDMA
    participant G as A target
    A->>S: admit(scope, versions)
    S->>B: acquire_read(s)
    B-->>S: ReadLease
    alt B WRITE
        S-->>A: describe(handles)
        loop miss batch
            A->>S: grant, handles, spans
            S->>Q: WRITE WRs
            Q->>G: payload
            Q-->>S: CQEs
            S-->>A: receipt
            A->>G: visibility fence
        end
    else A READ
        S-->>A: read-only segment, generation
        loop live grant
            A->>Q: READ WRs
            Q->>G: returned bytes
            Q-->>A: CQEs
            A->>G: visibility fence
        end
        A->>S: release after drain
        S->>B: revoke MR, return lease
    end
```

图中 WRITE 的准入取数仅在预借命中时成立。未预借时，B 在收到计划后对冷集合执行本地 Get。只测热态会漏掉准备成本。按批估算时，WRITE 的关键路径含导出、请求到达、B 排队和授权、冷读、绑定、提交、完成、回执与可见性。READ 含本地计划与安全检查、提交、在途读往返、完成与可见性，另按可复用次数摊销初始固定和撤销。重叠段按依赖取关键路径，不把所有子计时相加。即使 READ 少一次软件请求，远端碎片和未饱和的读队列也可能抵消收益。

## 实现设计

### 一份本地副本分三种寿命

```mermaid
flowchart LR
    P[page + role] --> R[ObjectRef]
    R --> V[scope + revision]
    V --> H[handle]
    H --> X{route}
    X -->|WRITE| O[owner permit]
    O --> L[ReadLease]
    L --> W[WRITE to A]
    X -->|READ setup| E[isolated source MR]
    L --> E
    E --> I[import on A]
    I --> U[READ from A]
    W --> F[visibility]
    U --> F
```

| 缓存内容 | 复制位置与代价 | 失效条件 |
|---|---|---|
| 逻辑页表、不可变版本、角色、布局、handle | A 请求表按对象记录，B 可信对象表按授权域记录。行索引由布局计算。可覆盖所有活跃对象，无需复制 KV 字节 | 新版本用新 key。提交后追加增量，退役旧 key 时撤旧授权。缺增量、会话重连或换主重新安装 |
| 可选位置提示和 SDK ReadLease | A 路由提示只给候选 owner。B 可借住少量完整页或精确选区。长期 pin 会消耗窗口并阻止淘汰，未必新增同量 RSS | 窗口压力、trim、scope 退役、迁移。逻辑命中只说明身份存在 |
| 物理只读段和目的注册 | 每条 READ 会话绑定 1–64 个不可变只读源段、指定连接和一个 A 目标。A 本机查代次和授权有效性，B 固定原对象与许可。按真实 MR 粒度和跨连接重复费用计费 | 撤销、过期、进程重启、拓扑或映射变化。必须排空与撤销 DMA 后才能复用原内存 |

**一致性选择。** 已实现的协议使用不可变对象、请求代次、顺序增量、局部许可和显式释放。公共前缀按整页发布，各请求保持独立逻辑引用、scope 与结束时间。未满尾页和分叉写用私有版本，封存后才替换页表。共享相同字节不传播其他请求的权限。整段 KV 的分布式读写锁会使长 decode 读者阻塞增长、迁移和无关层，慢消费者还会延长全局锁周期。仅在版本切换时同步，按不可变对象固定底层存储，更符合读多写新版本的访问模式。

若未来跨节点维护完整目录副本，建议以 `(tenant, model/layout, TP, prefix, role, version)` 为身份，owner 启动代次与逻辑版本分开。读取一致快照后按单调 revision 订阅本请求相关的 append/retire。写入端比较前一版本，发布成功再原子交换本地根，旧视图等待读者退出。缺号立即停用受影响范围并重取快照。物理迁移先准备新副本，再发布新位置，停止旧授权、排空并撤销旧 MR 后才归还旧槽。乐观校验能检测陈旧目录，无法撤回一次已经抵达复用地址的 DMA。全局订阅、跨机 CAS、续期服务与宕机自动回收不在当前实现中。

### WRITE 的热路径

| 接口 | 输入与处理 | 输出如何继续使用 |
|---|---|---|
| [OwnerMetadata.install / append / describe](../../hisparse_onload/owner_metadata.py) | B 从受信准入或 commit 得到 `scope_id, generation, store, refs, is_live`，保存本地版本。`describe(token, refs)` 只为已授权的存活版本分配 63 位编号 | [OwnerGatherService.describe](../../hisparse_onload/owner_gather.py) 返回 `(number,key,size,digest)[]`，经受信会话交给 A。编号不含指针，也不授予读取权 |
| [OwnerHandleTable](../../hisparse_onload/owner_handles.py) | A 以与框架相同的非空 `request_id` 安装记录。`update` 必须紧跟 revision，删除需与旧记录完全匹配。旧代次、同批别名和超预算拒绝 | `snapshot` 固定本地 token 和 revision，排队后再 `lookup`。身份或版本不符时在导出目标前失败。已进入传输的批次仍由 B 许可和排空协议管理 |
| [OwnerGatherService.prime_read_leases](../../hisparse_onload/owner_gather.py) | 可选，一次 1–64 个同域可信 ref，按历史热度选择。按 SDK 窗口、留白、字节和项数准入，已有整页优先，不主动驱逐其他项给预借腾位 | B 端完整只读视图可覆盖后续变化的行。单列 `admitted_bytes, native_calls, materialized_bytes, verified_bytes, deferred, skipped`。紧预算下允许放弃过大的命中，重新按精确冷批检查工作空间 |
| [RegisteredRailTransport](../../hisparse_onload/registered_transport.py) | 显式传 `owner_handles=table` 才启用批量 v3。保留 `call, grant, destination_bytes, integrity, read_policy`，把每项身份缩成 `(number,spans,rails)` | 整批 `binding_tag` 对有序编号和原身份作 16 B 摘要，检测错配。它不替代鉴权或 KV 校验。B 本地展开、比对、重算计划，claim 后逐项验证授权、存活与版本，借源、绑定并提交 |
| A 检查回执 | `call, handles, objects, rails, reads, accounting` 和目标字节一致，等待消费流可见性，释放目标 | 缺项或结果未知隔离，禁止把同批自动降到旧协议。未启用聚合与短编号的站点沿用 v1/v2 |

A 表按条数、活跃请求数和历史请求号数限制。默认最多 4096 个活跃请求、65536 个不同请求号，`max_entries` 由部署者指定。用完历史空间时轮换认证会话，避免丢弃代次水位后旧请求复活。B 表仍保留请求水位和当前请求的退役记录，按会话轮换并监控 RSS，不能无限累积。编号用 64 位整数无损传送，经过 JavaScript 等中间层需用无损编码。`owner_handle_bytes=8N` 只算逻辑编号，不含 tag、回执、JSON、grant 和 spans。必须实测编解码字节及 CPU。`owner_handle_lookup_ns` 含排队后查表与标签计算，`owner_handle_queue_ns` 只含等待 A 串行段的时间，B 的展开、标签检查和规划在 `owner_check_ns` 内。

### READ 的实验接口

```mermaid
stateDiagram-v2
    [*] --> Authorized
    Authorized --> Pinned: issue
    Pinned --> Ready: import
    Ready --> InFlight: validate / post
    InFlight --> Visible: CQEs + fence
    Visible --> Ready: consumer done
    Ready --> Revoking: close
    Revoking --> Released: revoke + drain
    InFlight --> Quarantine: unknown or timeout
    Revoking --> Quarantine: unconfirmed
    Released --> [*]
```

1. B 的 [OwnerReadExports.issue](../../hisparse_onload/owner_read_exports.py) 接受本地可信 `token,ref,handle,registered_bytes`。先验证 handle 对应的对象、授权、版本，保留 permit，首次 `acquire_read` 获取完整对象，注册只读隔离段。`register(view, generation=..., registered_bytes=...)` 必须返回 `read_only=True, isolated=True, registered_bytes, descriptor, revoke_and_drain()`。已知未注册才可抛 `BindRejected/BindUnsupported`。注册结果未知即保留许可和视图。预算同时限制源对象字节、实际注册费用、对象数和 SDK 窗口留白。
2. B 只通过受信连接发送 `generation,handle,source_bytes,descriptor`。A 核对握手对象、代次、授权期限和连接，导入只读源。`hso_urma_binding.source` 是导入的 B 段，`destination` 是 A 注册段，`local_jetty_id` 属于 A，peer 指向 B。底层注册若覆盖其他对象且无法硬件隔离，禁止将整池能力交给 A。代码无法自行证明提供方的隔离承诺。可用专属对齐分配做验证，若需先复制到隔离区，须计入准备和占用。
3. A 用 [open_read_session](../../hisparse_onload/urma_pull.py) 一次接管站点注册。`is_live(generation)` 是本地布尔检查，覆盖本次连接、授权截止时间和关闭状态。`wait_reusable(timeout_s=...)` 确认上一消费者已退出。`reg.confirm_drained` 在 CQ 完成后确认本地 DMA 可见性，GPU 另需正确的流排序和平台可见性保证。不能用空回调模拟硬件确认。
4. `session.read([(remote_offset,local_offset,nbytes),...], generation=g)` 检查两端界限和不重叠，合并双端相邻段。单批最多 4096 段、65536 WR。重复源扇出先在上层去重再本地散写，当前探针不接受重叠源。按连接的共同能力下限选择 `max_wr_bytes, max_dst_sge, queue_depth`，先尝试保留完整 WR 平衡字节，必要时跨连接分条。每连接按信用提交，独占 CQ，按 WR ID、连接、状态、精确长度回收乱序完成。无完成时有限轮询后由 `wait_activity` 等待，须先布防再复查以免丢唤醒。
5. 已知只接受前缀时，等已发部分完成并确认可见性，整批报错，不消费部分结果。未知接受、CQE 缺失、重复、失败或可见性不明则隔离会话和目标。当前 READ 对成功零长度 CQE 仍拒绝。`session.close()` 阻止新读、等待本地消费者、交给 `reg.release` 清理导入和目的注册并协调 B 撤销。B `revoke(generation)` 先确认硬件拒绝新访问及旧 DMA 排空，再退 SDK 租约和 permit，最后回收对象。重用地址前必须完成全部步骤。A 消失时需由 B 的站点控制器主动执行硬件撤销，单纯 TTL、进程退出或本地表删除无效。
6. READ 使用与 WRITE 分离的显式入口。尚无透明的多对象 READ 推理 provider、统一跨节点续约和现场注册器。已支持显式传入同一授权会话内的多段只读绑定。每个 READ WR 只读一段，跨源使用 WR list，现场须联合管理各段代次与撤权。多个独立目标不能重叠使用同一目的分配。默认 `required` 不发起实验 READ。

## 详细设计与成本边界

[原生实现](../../hisparse_onload/native/urma_writes.c) 与 [Python 绑定](../../hisparse_onload/urma_read_queue.py) 复用已有结构，WRITE 以多个本地源 SGE 汇入一个连续远端目标，READ 为一个连续远端源散入多个本地 SGE。当前核对的 UMDK `src/urma/hw/udma/udma_u_jfs.c` 与配套包限制 READ 的本地目的 SGE 最多 6，实际取设备、版本、JFS 配置和现场验证值的最小值。旧字段 `lane.max_src_sge` 和 `lane.max_write_bytes` 在 READ 绑定中表示本地方向的 SGE 与字节上限。C 层预检方向、EID、UASID、权限、边界和同链目的冲突。当前每 WR 都要求 CQE，最多 32 WR 一链，批量 poll 可取多条 CQE。提交函数调用数不能直接代替硬件 doorbell 数，批量取 CQE 也不意味着只生成末条 CQE。

### 为什么结果可能反转

[计划对照测试](../../onload_tests/test_r9_read_probe.py) 固定单连接、8192 B/WR、每 WR 最多 4 个本地 SGE，C4 选 8 行共 4672 B。guarded 保留行间保护，compact 将 value 与 scale 分别紧排。两种规划都不读间隙。下表仅是首步 WR 数，布局决定能合并的方向，实际 p99 仍由现场测量。

| B 源分布 | A 目标 | A READ | B WRITE |
|---|---|---:|---:|
| 连续 8 行 | guarded | 4 | 16 |
| 两组各 4 行 | guarded | 4 | 16 |
| 8 个间隔行 | guarded | 16 | 16 |
| 连续 8 行 | compact | 2 | 2 |
| 两组各 4 行 | compact | 4 | 2 |
| 8 个间隔行 | compact | 16 | 4 |

### 读放大与复制

- 逻辑页管理、完整发布和物理读取可以分开。64 行 C4 以 `value=576*r`、`scale=36864+8*r` 寻址，页长 37440 B 含尾部 padding。单行有效 584 B，整页读约 64.11×。紧凑视图由 `RangeMap` 重定位，不能在压缩结果上继续用原页基址直接加偏移。相同请求的多段无需拆成多个行对象。
- `exact + standard` 在受信且支持精确区间的路径可跳过未选字节，`strict` 可能扩到校验块或整对象。服务端批量接口仍有区间数、字节和对象数上限。分别报源物化、校验覆盖、B→A 有效载荷、A 主存复制、H2D、最终目的并集和物理端口字节。定义按同一生命周期累计的各项字节除以唯一缺行字节，零 miss 单列。预借整页、重读重叠范围、缓存预热均计入相应分子。
- B 预借或 READ 授权首次保留完整对象，目标是省去后续本地 Get 与反复打包，不保证首次读放大为 1。整页视图可能就是 Worker 共享内存。通过可用窗口、真实物理 pin、注册粒度和对象延迟回收限制预借。新覆盖的整页只在 B 持有，未在 A 镜像整个 KV。
- staged 的普通 packed 读取仍可能经过 B 本地紧凑拷贝、A 临时接收区或分片拼接、CPU pack 到 pinned 区以及 H2D。`host_cache_transport.py` 和 `native/urma_host_cache.c` 已有整页双注册窗口，B 写入同一个 A 槽后再 H2D，可避免 A 再复制整页。当前精确冷读不会自动走整页双注册。精确区间直写持久双注册槽需另接范围分配、代次和 CUDA 消费归还。双注册只消除对应中间复制，数据仍穿过 PCIe。
- B WRITE 和 A READ GPU 目标在受支持设备上可避开 A 主存数据面。B 是否原位发出取决于真实源租约和注册器，没有广播副本。CPU 零拷贝、无主存中转、无二次打包和链路有效载荷 1× 是四个独立指标。

### 本地验证与放行条件

共享 SDK、B089 SDK、主线 SDK 三组各 951 项通过、719 个子测试通过、19 项跳过。跳过项需要 CUDA 或独立 Mooncake 测试服务。vLLM 缺少构建版本号出现一条警告。两套 UMDK 头文件均通过 C mock 严格编译。15 个策略的 smoke 与正式计划均能生成。B089 另有上面的真实双 Worker 结果，主线未起真实双 Worker。

[WRITE 集成测试](../../onload_tests/test_owner_gather.py) 中 B 预借后连续 4 批变更行选择，B 原生读取 0 次、提交 128 B、A→B 控制调用 4 次。[READ 集成测试](../../onload_tests/test_urma_read_queue.py) 用单个真实 SDK 接口的模拟存储、C mock 和两条乱序队列，首次 1 次 SDK 取数，预热后 64 批各 4672 B，稳态新增 SDK Get 为 0，结束后窗口归零。模拟源导出和硬件撤销不能证明设备实效。验收必须同时具备 A 原生 READ、B 只读隔离注册、两侧计数、目标无隐式中转、消费流正确性和故障回收证据。
