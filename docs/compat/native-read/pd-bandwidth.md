# 高并发稀疏 KV 读取与 URMA 带宽

**范围**　B089 `9acaef6a3` 和主线 `73a71aed1`。部署及配对命令见[现场指南](field.md)。[原生 WRITE 与历史实现对照](native-write-reference.md)固定在本次改造前的源码，说明普通 BatchGet、既有 packed intervals 及 UMDK 的限制。本章说明本轮新增的共享窗口、调度与观测。

## 1　业务吞吐和端口速率

`delivery-b089-c0ae.log` 的 SHA-256 为 `212ee3a6b99de92d8b68dcba202da094027e29713b555da98065be6e1a97e9b2`。第 446–455 行记录双设备初始化失败，第 478–483 行列出容量、模型等未测项。四请求组没有证明多口并行，也没有测出饱和吞吐。按一次 decode 的一层计算，4 个请求每个缺 64 行，共 256 × 584 = 149,504 B。4 已包含在分子中。

| B089 c0ae 实测组 | 512 批 READ 累计时间，正序 / 逆序 | 累计字节 ÷ READ 累计时间 | 批次有效字节 ÷ SDK wall p50 |
|---|---:|---:|---:|
| A Worker，交错 C4，模式 2 | 175.033 / 181.388 ms | 0.437 / 0.422 GB/s | 0.235 / 0.232 GB/s |
| D Client，交错 C4，模式 2 | 176.849 / 168.906 ms | 0.433 / 0.453 GB/s | 0.338 / 0.350 GB/s |

可用 `audit_c0ae.sections(path)["single-variable-trials"]` 复核。过滤 `shape=4x64` 和 `group=worker-events-2b / client-events-512`，取 `b.counts.bytes=76546048`，分别除以 `b.total_ns.read_ns` 及 `b.n × b.wall_ns.p50`。字节/ns 等于十进制 GB/s。第一列速率只对该组串行测量成立，包含原生计划、提交、CQE 与等待。第二列是典型时延折算。历史同会话四线程约 53–54 MB/s 属于分平面、非 indexed 的另一组。均未计 GPU 算子和 attention。

历史验证的跨机对等链路为两条 400 Gbit/s，单向 B→A 上限 100 GB/s。现场 `RH2D-final-delivery-v2-20261217/10_urma/00_usage_perf_summary.md` 第 2.2.2 节记录了 2 MiB READ 的两口读数 47933 和 44300，按报告标签合计约 92.2 GB/s。若按本地 UMDK `perftest_parameters.c` 第 86、394 行默认 MiB/s 计算，则为 `(47933+44300)×1048576/1e9 ≈ 96.7 GB/s`。同一批数据的单位应按现场工具表头复核。最新环境需重核双方物理口速率。200 GB/s 单向要求独立可达路径合计至少 1.6 Tbit/s。对称收发相加值、多个 EID 或额外的 bonding 节点均不能增加单向上限。

同份现场资料第 2.7 节记录 1 MiB READ。单流裸口及 bonding 分别为 48.7、49.7 GB/s。双流共用裸口约 49.0 GB/s，双流 bonding 约 67.9 GB/s，提升约 38%。另一个测试时段双流 bonding 只有 27.8 GB/s。因此优先做同窗 A/B 对照。以上为历史工具原报告口径，和 DataSystem 稀疏回放分别报告。

按 100 GB/s 序列化 149,504 B 只需 1.50 µs。现场 READ p50 为 330–353 µs，post 113–120 µs，wait 196–222 µs。三者是独立分位数，不能相加。每 WR 只有一行时，100 GB/s 需要约 1.71 亿 WR/s；该组实际为约 72–78 万 WR/s。优先测相同粒度的裸设备 WR/s 和 User→provider→CQE 固定开销。用大块带宽评估链路上限，用同粒度上限判断软件还有多少空间。

## 2　同一次缺行计划的三个执行位置

```mermaid
flowchart TD
  I["D · acquire_indexed_rows"] -->|ReadNativePlan| P{"native_read_mode"}
  P -->|client| C["D · PullNativeRanges"]
  P -->|worker · Get RPC| W["A · ReadNativeWindow"]
  W -->|GrantedSpans.PreferWrite| S{"runs ≥ T 且 T > 0 · 紧凑目标"}
  C -->|UrmaReadRanges| R["D · PostNativeReads"]
  S -->|否 · UrmaReadRanges| A["A · PostNativeReads"]
  S -->|是 · FetchPacked RPC| B["B · ReadPackedSources"]
  B -->|UrmaGatherWrite| M["A · ShmUnit"]
  A -->|WaitNativeReads| M
  M -->|AddShmUnit / GetRspPb| V["D · 映射窗口"]
  R -->|WaitNativeReads| L["D · ReadLease"]
  V -->|SetShmObjectBuffer| L
  L -->|GatherRows / completion| H["HBM"]
```

| 数据路径 | 准入后每个源分组的控制面 | 数据面 | 限制 |
|---|---|---|---|
| D 直接 READ | 已预绑定且连接有效时无 A/B 读 RPC | B 原池 → D 注册窗口 | 受信任的独立部署。变化代际和冷绑定另计 |
| A 代理 READ | D→A 每个 SDK 计划一次，A→B 读 RPC 为零 | B 原池 → A 共享窗口 → D 映射 | A 维护物理绑定，D 持有逻辑授权 |
| A 请求 B 聚合 WRITE | 复用 D→A，同一 B 连续分组增加一次 A→B RPC | B 原池多个 SGE → A 同一共享窗口 → D 映射 | 仅 Worker、整池注册、紧凑目标。B 重新校验和固定源 |

三种模式复用 P/D 页表、对象版本和 `ReadNativePlan`。独立 owner 或 issuer 服务均不需要。RPC WRITE 的方向指取回历史 KV 的数据流，和 decode 新 token 写回是两项操作。RPC WRITE 没有引入 A 端中间整页缓冲，不再经旧 packed 入口的 `SendPayload(output)` 交给 D。仍需分别核实 A 的设备注册、D 映射的 CUDA 注册及后续 H2D。Client 不隐式切换为 Worker。

## 3　调度、队列和完成语义

```mermaid
flowchart LR
  A["SessionAccess"] -->|已绑定 · Io 解锁| B["Build / SelectDepth"]
  B -->|分 rail 与 chain| C{"队列有额度"}
  C -->|TryTake / AcquireSendLane| P["PostNativeReads"]
  P -->|接受前缀| Q["在途 WR"]
  Q -->|还有空间 · refill| C
  C -->|窗口满| D["Ready / WaitNativeReads"]
  Q -->|CQE · CompleteMask| D
  D -->|释放已确认额度| C
  D -->|全部成功| V["bytes / wrs / completed"]
  D -->|超时或缺完成| F["Quarantine"]
```

- `DS_NATIVE_READ_CONCURRENCY=1..8` 控制同一会话可并发的已预绑定调用数。BIND、TRIM、CLOSE 和回收等待在途任务。普通 forward 单线程也能一次提交多链。并发上限本身不创建提交线程。SDK 普通分片可用 `HISPARSE_NATIVE_READ_SHARD_BYTES>0` 配合 2–8 路，indexed 本轮通过 C++ 链窗口并发，压测脚本另显式创建调用者。
- `DS_NATIVE_READ_PIPELINE=1..64` 为每个调用每条逻辑 rail 的在途链上限，默认 1，AUTO 未指定时仍为 4。BW9 单链 `DS_NATIVE_READ_CHAIN=1..128`，默认 32，按 32 项一段汇合完成和错误。大请求在有界窗口内滚动发出。小窗口用栈，大窗口按实际计划上界一次分配。AUTO 依据首轮真实 WR、并发调用数和可用 rail 缩小上限。
- `DS_NATIVE_READ_READY_FIRST=1` 需要 `GROUP_WAIT=1` 和 `REFILL=1`。各 rail 独立推进。没有提交空间时检查队首，若尚未完成，先收割已完成的其他链。没有就绪链时等待队首，避免持续忙轮询。单 WR 使用普通事件。该策略无法消除所有队首等待。每个 WR 仍请求 CQE。软件聚合与硬件选择性通知分开验证。
- B089 `DS_NATIVE_READ_JFS_DEPTH` 默认 256。可显式试 256 至 65536 的二次幂，超过设备 JFS、实际共享 JFC 深度直接拒绝。扩容时以实际创建值约束每 Jetty 配额，并对共用 JFC 的全部原生 READ 同时记账，各最多用 75%。普通 WRITE 等仍使用原生机制，预留额度无法保证其他业务永不占满队列。该参数改变该进程所有发送 Jetty。主线沿用发送 lane、许可和超时保留机制。
- `DS_UB_DEV_NAME=bonding_dev_0` 对应一个逻辑设备。若构建包含相应接口，初始化请求 BALANCE/PORT。检查回执及真实端口计数。显式多设备用 `DS_HISPARSE_UDMA_RAILS`，D 的直接 READ 单独用 `DS_HISPARSE_CLIENT_UDMA_RAILS`。握手核对注册实体、实例、设备数、各路不同 EID 并在断开时解除附加连接。默认单路兼容。两端需要按可达平面对齐，单机上下文成功无法证明跨机可读。

### 从多个提交者到多条硬件队列

B089 基线 `9acaef6a3` 及当前默认单队列配置下，`UrmaManager::PostNativeReads → GetJettyFromConnection → UrmaConnection::GetJetty` 复用连接上的发送 Jetty。一个进程向同一个 B、同一 rail 提交的 8 个线程仍可能争用同一 SQ。主线有独立的发送 lane 池。当前 B089 另支持在同一连接内配置[多 Jetty 并发提交](pd-jetty.md)。多线程是否有效，取决于 CPU 准备、共享发送锁、硬件队列和 CQ 处理的占比。

`indexed_bandwidth.py --processes N` 在同一台机器使用 spawn 创建 N 个 D 进程。每个 D 在自己的命名空间发布相同规模的 KV，独立连接、预绑定和读取。各进程准备完成后同步起跑，所有调用完成后才校验，只有进程 0 读取物理端口计数器。直读时据实检查不同连接与 Jetty。代理时多个 D 仍可能共用 A→B 的发送资源。不要把 D 进程数解释成 A→B 连接数。

合计速率取所有进程传输字节之和除以逐窗 `max(end) - min(start)` 的总和。`common_windows` 表示各进程请求时间段存在公共交集的窗口数，`start_skew_ns` 表示各进程首次进入 SDK 的偏差。前者不能证明 WR 同时在硬件执行。多进程实验复制每个进程的负载，表征扩展性。相同总工作量的单批时延另用 `--schedule split --burst 1` 验证。

### 64K 的五种不同含义

| 资源 | 本轮边界 |
|---|---|
| 一条逻辑请求 | CPU 复核 65,536 行交错 C4，共 38,273,024 B。默认回放拆成 16 个计划。连续、重复、无间隙来源可减少实际 WR |
| SDK 单计划 | 10,000 个区间、256 个区间/父对象、64 MiB。回放器按布局、父对象和预算拆分 |
| 传输计划 | 每路最多 65,536 个 piece。C++ 模拟 65,536 个离散 WR，链长 32 共 2,048 次 post |
| 一次 post | BW9 READ 软件链上限 128，历史版本 32。历史特定裸设备探针 2048 成功、4096 在第 2048 处失败。bonding 和不同 SGE 形状另有约束 |
| 同时在途 | BW9 每路每个调用按配置最多 64 × 128 = 8192 个未收割 WR，旧版最多 2048，还受 Jetty、JFC、共享额度和 WQEBB 约束。64K 队列深度不保证 64K WR 可同时提交 |

## 4　远端聚合 WRITE 的接口与错误边界

```mermaid
sequenceDiagram
    participant D as D · SDK
    participant A as A · Worker
    participant B as B · Worker
    participant Q as B · URMA
    D->>A: GetReqPb(READ, keys, counts, offsets, sizes)
    A->>A: AllocateMemoryForObject(total + meta)
    A->>A: GrantedSpans.Append / PreferWrite(T)
    A->>B: BatchGetObjectRemote(versions, intervals, source_instance, target)
    B->>B: Validate / Pin / PlanRails
    B->>Q: UrmaGatherWrite(src[], dst[0], blocking=false)
    Q-->>A: WRITE(seg_va + seg_data_offset + batch.offset)
    B->>Q: WaitGather / WaitGatherEvents
    Q-->>B: 完成或失败
    B-->>A: read_interval_version + responses + NativeReadReplyPb
    A->>A: ConfirmPackedWrite / AddShmUnit
    A-->>D: GetRspPb(objects[0], native_read)
```

| 输入字段 | 处理 | 输出与约束 |
|---|---|---|
| `Session.bindings[key]` | 按实例、主机与端口划分相邻源组。每个区间检查 `off+len≤grant.size` | `GrantedSpans` 借用绑定，整个 I/O 期间禁止回收 |
| `DS_NATIVE_READ_RPC_WRITE_MIN_RUNS=T` | 对同一对象中首尾相连的区间只计一次。达到 T 才在提交前选 WRITE | 0 关闭，1 强制符合条件的组。双平面目标保留 READ。估计按逻辑源段，实际 WR 受 SGE 与条带切分影响 |
| `grant.version/size/instance_id` | A 设置 item 版本、对象长度、EOF 哨兵和 `packed_source_instance`。B 以当前实例、版本、只读对象与长度校验并固定源 | 不重查 Master。B 每次仍需本地对象查表与 Pin |
| `ShmUnit.GetOffset + meta + 已完成组字节` | A 检查本次写入完全落在分配范围，用 `FillRequestUrmaInfo` 计算 arena 地址及段内偏移 | 只允许整池注册，B 每个 WR 的目标连续，不能把各行写到不连续 GPU 槽 |
| `interval_offsets/sizes` | B 复用 `AppendGatherSpan → PlanRails → SubmitRailWaves` | 默认 13 源 SGE、20 WR/链、每链最多 256 个 SGE。理想的 256 行只需 20 WR，单路 1 次 post，实际看计数 |
| `responses[] / NativeReadReplyPb` | 校验版本、长度、DMA 来源、无返回 payload、WR 全完成、每路字节和 | 校验通过才发布 SHM。部分提交、断连、迟到完成不在原窗口切换重试。未确认目标隔离并停止该会话，按原有故障流程恢复 |

`rpc_write_batches` 表示 A→B 的成功分组数，和 `rpc_calls` 统计的 D→A 调用分开。A 的 `rpc_write_ns` 包含 FetchPacked、往返与应答校验。B 的 `rpc_write_plan_ns` 覆盖源代际检查、Pin 和源 span 构造；PlanRails 的执行另含在总 RPC 中。`post_ns/wait_ns` 在 WRITE 时来自 B，`rpc_write_spans` 为交给聚合入口的源段数。不能将嵌套时间相加。模式混合时先分别强制两臂再分析阈值，单一门槛不是通用最优值。

## 5　验证状态

| 测试 | B089 | 主线 |
|---|---:|---:|
| C++ 传输计划，含慢 rail、部分 post、乱序、65,536 WR 和故障 | 39 | 37 |
| C++ 会话与 protobuf，含 WRITE 回执、连续区间计数、排空与计数归并 | 34 | 34 |
| Python SDK 选择测试 | 209 | 208 |
| 并发回放及原有行读取测试，含两个独立进程 | 29 | 29 |
| 实际 SDK 与 C++ 行计划、内存传输替身 | 65 组 | 65 组 |
| AArch64 Neoverse N2，USE_URMA 语法检查 | 7 个生产单元 | 7 个生产单元 |

两版均做新旧 protobuf 消息往返与未知字段检查。主线双进程 mock 新用例仅做交叉语法检查。没有在开发机完成真实 provider、双机 RPC 数据面、CUDA 或整模型测试。历史实测不能证明新功能性能。实机放行要求逐字节一致、未确认写入不得发布、端口计数可解释，且 holdout p99、有效吞吐和两端 CPU 在同一轨迹下可复现。
