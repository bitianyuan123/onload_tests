# Extent 首次创建确认与私有 Decode 封页

适用版本为[配套提交表](pd-results.md)中的两个 DataSystem 分支。现场只部署 B089。请求根、PageSlice 和多步读取见[Extent 设计](pd-extents.md)，部署、配对和故障实验见[现场任务](field.md)。

## 1　需求和边界

P 写入数 GiB 历史时，重复扫描整个父对象会抢占 CPU 和内存带宽。D 每 64 步封页时，Get、内容扫描、提交授权和消费队列可能同时阻塞下一步。要求普通新建跳过多余的读回，同时保持 NX 幂等、异常可恢复、先提交后发布、同一步只读已就绪内容，且不能影响既有 KV 客户端。

| 视图 | 实现约束 |
|---|---|
| 逻辑 | 一个数据对象有独立 intent 与 receipt。普通 data3 带内容摘要。data4 的随机代次只标识私有封页 |
| 进程 | P、D 内嵌 SDK，固定写入 B Worker，Master 判定首次插入。A Worker 代理 READ 或受信 D 直接 READ。没有新增服务进程 |
| 开发 | 框架确定有效行和可见时机。共享适配器完成 D2H、冻结及排空。SDK 协调各次 NX，Worker 和 Master 生成回执 |
| 部署 | 先升级 Master 与全部 Worker，再更新同一构建的 C++、pybind、Python。新旧混合时关闭 data4。旧 SDK 不发起新请求 |
| 场景 | P 聚合历史、P/D 交接、D 第 64/128 步封页、已有键、丢答、窗口不足、异步失败、私有请求回收 |

**标准模式的信任边界。** DataSystem 必须正确传输、存储和发布调用者已经冻结的字节，私有作用域禁止其他写入者用普通覆盖接口改写。在此假设下，新建回执足以区分新数据与已有对象。回执无法检测等长静默损坏。要求独立内容验证时使用原校验策略或关闭新建优化。公共前缀、持久化、strict、sample 均不采用本轮快速确认。普通 Set/Get 的返回类型和默认 NX 策略不变。

## 2　实现思路

上一版 HSP4 在 B089 的 CPU 实验中，38,338,560 B 的写入中位数为 70.68 ms。父摘要和确认分别为 25.30 和 25.32 ms，两项中位数之和约占写入中位数的 71.6%。原始记录位于 `docs/compat/pd-snapshot/seal_cpu.json`。这个比例描述内存替身上的重复扫描，不代表真实 DS 每次 Set 都有这项成本。

| 改动 | 怎样减少工作量 | 启用与恢复 |
|---|---|---|
| P0 · 首次创建确认 | 复用 NX 的插入结果，省去新建项的确认 Get 和第二次摘要，提交时绑定复用同一证据 | 符合条件的私有写入默认启用。已有键、丢答、证据不足仍须复核 |
| P1 · 复用冻结缓冲 | SDK 和原生绑定保留源引用，封页、Indexer 和写时复制各自消除一次可避免的中间复制 | 仅在写者排空且生命周期受控时借用。预算不足或旧接口使用原路径 |
| P1 · 私有终态页 | 对明确不发布的 D 页，唯一代次替代内容摘要，省去最后一次载荷扫描 | 单独开关，默认关闭。若转为需要跨进程交接的页，先恢复内容身份 |

以 E=64、每页 37,440 B 为例，单个父对象为 2,396,160 B。原路径先后扫描 4,792,320 B，P0 后只扫描 2,396,160 B。P/D 页表仍用这一次摘要识别父对象。D 的单页私有封存开启终态身份后，两次载荷扫描都可省去。以上只算摘要覆盖的字节，不能等同于网络流量或物理内存读写量。

旧的 standard 路径先对输入求 SHA-256，构建 data3 的键和 ObjectRef，依次写 intent、数据、receipt。NX 已存在也可成功，所以每个阶段还会 Get。数据阶段再次扫描整个对象。旧的 commit_and_bind 把第二次摘要移动到 B 上的 VerifyCommit。

新的默认路径保留第一次内容摘要。每次 Publish 在原响应里携带一个肯定证据。false 同时覆盖已有、无法确认和老版本，无需区分这些原因就能安全回退。读回与否按每项决定。对启用 commit_and_bind 的写入，是否确认新建和是否安装授权分别记录。

```mermaid
sequenceDiagram
    participant F as P / D
    participant S as HiSparse SDK
    participant C as KVClient
    participant B as Worker B
    participant M as Master
    F->>S: commit(write) after Completion.wait
    S->>S: _payload_ref or lease.decode_ref
    loop intent / payload / receipt
        S->>C: set_immutable_batch_confirmed(entries)
        C->>B: Publish(NX, want_created, grant?)
        opt Local NX candidate
            B->>M: CreateMeta(want_created)
            M-->>B: firstOne, version or EXIST
            B->>B: PublishObject, check size + generation
        end
        opt Trusted commit grant
            B->>B: Pin(version), match unit or VerifyCommit
        end
        B-->>C: created, commit_grant?
        C-->>S: ordered (created, installed)
        opt No positive evidence
            S->>B: Get only unresolved keys
            S->>S: compare record or verify payload
        end
    end
    S-->>F: ObjectRef or PageSlice[]
    F->>S: publish_request or install private page
```

图中每次循环代表一个阶段。绑定只适用于数据对象。Master 响应线上字段为 created 和 version，firstOne 是内部判断。批量接口减少 Python 进入原生层的次数，底层仍逐键提交。只对已启用旧式私有数据回执的域省略 receipt，此时禁止 data4。

## 3　接口和字段协作

| 调用点 | Input | Process | Output 与下一步 |
|---|---|---|---|
| `PageTransfer.write_extent` | page_pairs、布局、page_bytes、目标 lease | 按页基址修正行号，write_blocks 后等待完成 | 连续父对象交给 commit_extent，调用者不再改写缓冲 |
| `_commit_group` | op_id → memoryview | 普通对象用摘要、大小、域和操作 ID 构键。终态页复用同一 lease 的唯一身份 | intent 记录完整引用。数据确认后才写 receipt |
| `KVClient.set_immutable_batch_confirmed` | 1–256 个不同键的 (key,value)，durable、frozen、grant_set、trusted | 固定 owner，验证只读且连续的字节视图。pybind 持有导出缓冲，释放 GIL 后逐键写 | 等长有序的 (created,installed)。错误抛出并保留逐项恢复能力 |
| `PublishReqPb → CreateMetaReqPb` | NX、want_created=103、data_size、可选 commit_grant | Master 在元数据表的既有插入临界区读取 firstOne。Worker 仅在发布成功、非重试、实际长度、SHM 范围与版本一致时肯定 | 两种响应均使用 created=41。缺失默认为 false。新请求字段排在旧签名字段之后 |
| `nativeExports_->Apply` | key、version、ShmUnit、session、sequence | 释放对象锁后再 Pin。代次与同一分配都匹配才可跳过内容扫描，避免删除重建时串用授权 | NativeReadReplyPb。Client 校验并安装后 installed=true |
| `_write_group / _commit_with_grants` | 有序双布尔回执 | 只对未确认项复核。并行任务按输入顺序汇总，返回或抛错前排空已提交任务 | 已确认 refs 或异常。缺少绑定的对象在后续首次 READ 时按需 BIND |
| `publish_request / claim_request` | 带摘要的角色、来源和引用 | 核对回执、逻辑页表、依赖、索引根。D 领取、安装、ACK | 更新框架可见页表。对象新建成功不代表整个请求已发布 |

| created | installed | 操作 |
|---|---|---|
| true | true | 无需数据 Get，复用随提交安装的授权 |
| true | false | 无需数据 Get。未请求授权或授权失败，保留按需 BIND |
| false | true | 仅接受已通过 Worker 校验的 data3 授权。data4 禁止该组合 |
| false | false | 元数据按真实字节比较。data3 校验大小与摘要。data4 对比冻结源的完整字节 |
| 错误、数量或类型异常 | — | 不从错误推断成功，不提前更新框架页表 |

B089 最初会为跨 Worker 的同键 NX 追加 location。新请求在 Master 冲突时返回 EXIST，Worker 回滚候选再给出否定回执。原有请求保持旧逻辑。主线沿用自身的远端冲突回滚。B089 通过 ClientWorkerRemoteApi，主线通过 BuildSetRequest 和 TransportLayer。重试不复用第一次响应。对象 version 无法证明内容相等，普通成功码也不能代替 created。

## 4　详细设计

### 缓冲所有权和复制

- `begin_write` 的可写窗口在算子完成后归提交方独占。`begin_sealed_write` 借用已经排空写者的只读连续缓冲。只读视图不能阻止其他别名修改，直到提交、失败排空或 abort 前禁止复用底层存储。
- SDK 对冻结批次走 frozen=True；普通可变输入仍先稳定快照。vLLM 对已完成的连续 Indexer 缓冲按 Extent 切片借用，省去第二次拼装。SGLang 原本就直接写入窗口。两者都复用共享封页队列。
- 私有写时复制在窗口能同时容纳源和目标时直接从读租约复制到目标窗口。竞争导致预留失败时，先快照并释放读租约再预留写窗口。保留预算和 CoW 边界。这里仍有必要的数据迁移，不能由此推断 D2H、DS Client 到 B 或页面组装全部零复制。
- `HISPARSE_SEAL_BORROW` 未设置时随可用的新建接口借用。设 0 强制原复制路径，设 1 显式借用。异步工作线程不安装页表，调用线程 poll 或 drain 后才替换。失败必须排空并屏蔽后续消费。

### 私有 Decode 页

```text
data3   hs1.<scope>.m.data3.<hash(op_id)>.<size>.<SHA256(payload)>
data4   hs1.<scope>.m.data4.<hash(op_id)>.<size>.<random generation>
```

`HISPARSE_DECODE_IDENTITY=1` 默认关闭。只适用于已升级的 standard 私有原生 READ、可用的新建接口、独立 receipt 与明确的冻结终态页。适配器从 DeferredSeals 调用 begin_decode_write。普通 put、聚合 Extent 和索引根不因该开关改用 data4。SDK 探针直接用冻结页模拟相同提交边界。

- 生成 32 字节随机代次，十六进制编码。ObjectRef.digest 为 None。代次不表示内容。新 lease 不得以相同 op_id 冒充旧操作。重试保留原 lease，若收不到 receipt 响应，query_commit 的引用必须等于本 lease 的完整预期引用。
- 在 data4 中，精确 READ 与完整 READ 都要求长度和授权正确。缓存身份绑定作用域、唯一键、大小和读代际。无内容摘要的整页不计入 read_verified_bytes。保留偏移、范围、完成与撤销检查。仅在发生不确定提交时取回字节和冻结源比较。
- 不允许直接将终态身份写进 HSP4、旧快照或公共前缀。vLLM 分块 Prefill 也可能经过同一队列。若随后需要交接，重新取得该页并构造成带摘要的私有对象。比较无摘要的重叠页时按授权读取内容，禁止把两个空摘要视为命中。SGLang 的公共清单仍要求摘要。
- 禁用该能力的读取方拒绝 data4。离线清理仅校验作用域、对象键和操作身份，在确认读者、设备和 DMA 排空后才允许执行。不能通过清理接口取得数据。

```mermaid
stateDiagram-v2
    [*] --> Mutable: begin_write
    Mutable --> Frozen: Completion.wait
    [*] --> Frozen: begin_decode_write
    Frozen --> Intent: NX intent
    Intent --> Pending: Publish payload
    Pending --> Confirmed: created or verified grant
    Pending --> Verify: no proof
    Verify --> Confirmed: exact match
    Verify --> Failed: conflict
    Confirmed --> Visible: receipt confirmed
    Pending --> Recover: lost reply
    Confirmed --> Recover: lost receipt reply
    Recover --> Visible: query_commit matches
    Recover --> Failed: missing or mismatch
    Visible --> Retired: drain and release
    Failed --> Retired: abort and reclaim
```

### 并发、回收与回滚

复用原有对象锁、元数据分片锁、原生读会话序号和授予集合。没有新增轮询、常驻线程、远端协调器或每页计数表。新建 ACK 与 ACK 后是否还可访问对象分开处理。任何 D 都必须取得自己的逻辑引用和物理授权。封页前登记可能产生的授权，丢答不丢失回收范围。部分写成功时按原操作核查，保留 intent 直到数据和 receipt 清理完成。超时不能证明 DMA 结束，异常会话继续遵循[隔离与回收](pd-extents.md)的规则。

回滚时先停止新请求并排空 data4 活跃页、异步任务和物理授权，再关闭 HISPARSE_DECODE_IDENTITY，最后设置 HISPARSE_CONFIRM_CREATED=0、HISPARSE_SEAL_BORROW=0 并重建会话。旧协议没有 data4 解析能力。SDK 能检测本机绑定，不能检测整个集群的升级状态。

## 5　验证与性能口径

历史对照、当前 CPU 原始数据和验证范围见[测试结果](pd-results.md)。使用[现场执行指南](field.md)验证真实时延、两端 CPU 和高并发。按 write_checksum_bytes、write_confirm_bytes、write_data_created_bytes、commit_bind_verified_bytes、commit_bind_created_bytes 区分首次扫描、确认读取、权威创建、旧式 Worker 复核和新建授权。最后两项只统计已安装的授权；失败尝试的 Worker 扫描需要单独跟踪 VerifyCommit。写入 Get、Publish、Master RPC 与 native_read_stats.rpc_calls 的统计范围不同。
