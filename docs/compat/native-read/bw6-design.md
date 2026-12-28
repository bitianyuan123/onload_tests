# BW6　离散 KV 读取的持续带宽和代理争用

## 1　从业务约束选实验

持续 decode 优先考核一次真实缺行批从 top-k 到 GPU 可读的 p99。长上下文并发还要求在固定 DRAM、CPU 和锁页预算下，让多个请求的有效字节同时向前传输。两项指标分别用 4×64 的短批和 1×8192 的多进程长批验证。保持相同数据和授权，先定位 READ，再把真实模型接回来。授权、P/D 交接、追加、封页和回收单列。现场只有其中一部分历史数据，见[BW5 复核](bw5-results.md)。

按 584 B 一行，一个 4×64 批只有 149,504 B、256 WR、8 次 32 项 post。即便用 47.31 GB/s 连续负载做理想参照，搬运时间约 3.16 µs。按 16.95 M WR/s 算约 15.1 µs。原生短批实测 p50 19.02 µs，DS 直读 174.9 µs、代理 423.8 µs。第一项除法忽略小包处理，第二项借用了长批的速率。后两条 DS 路径的实际轨数不同。只能据此选取排查次序，不能用四个数字相减作分段计时。

若要在单路 47.31 GB/s 下用 584 B 精确 READ，同方向每秒须完成约 81.01 百万条。BW5 单线程 16.95 M 只相当于此消息率的 20.9%。同一批 8192 个单行 READ 即使把链由 32 拉到 128，应用 post 从 256 降到 64，仍有 8192 个地址、WR 和正常完成。对四条各 50 GB/s 的理想链路，需求变成 342.47 M WR/s。BW5 没有同窗四条链路的证据。现场以同机、同路径、同向大包持续测量作分母。

## 2　四套代码对一个小包做了什么

| 实现及位置 | 谁决定地址与发起 | 提交、聚合、完成 | 实测能支持的结论 |
|---|---|---|---|
| URMA 发行源 tools/urma_perftest/perftest_run_test.c，初始化 WR、带宽循环 | CPU 预生成描述符，同一线程遍历 Jetty，规律访问 | -l 改 WR 链，-T 改深度，-J 改 Jetty 数，-Q 改完成间隔。共享发送 JFC，按 Q 累进 | BW5 t1002、1040 的 584 B READ 都为 32/1，10.01、12.59 GB/s。t1041 的 8/1 为 9.05。链长 1 缺可靠样本。t1003 WRITE 13.49 只有取整文本可查 |
| 本工程 DataSystem，indexed_bandwidth.py → acquire_indexed_rows → PostNativeReads | D 本地页表和授权，Client 在 D 投递，代理经一次批 RPC 在 A Worker 投递。B 持源物理租约 | 交错 576+8，每行单远端地址。分轨、分 SQ、额度控制、链投递。独立轮询，逐条 CQE，按组通知。完整服务路径还要保留目标窗口 | BW5 streams8 直读 10.149、代理 1.751 GB/s 活跃值。实际配置一轨与两轨。连续 8 窗含校验只有 7.286、1.644。只覆盖 H2H |
| KVAF main1 的 execute_batch_get_aiv.asc，远端 CPU DDR → NPU HBM | AIV 根据地址表、indices、offsets 和注册基址算源，按 output_indices 算目的。多个 FE 各自注册和持有会话 | 约 64 B/WQE，片上双缓冲，每次最多准备 128 项，MTE3 写 SQ、标量更新门铃。每核至多两个待退组，组内每个队列末项强序请求完成 | e71eb4d 的 8192×656 B，2 核×2 队列、2 FE 为 Graph 38.46、kernel 45.10 GB/s。4×1、2 FE 为 40.93、48.75。2×2、1 FE 的 58.32 是 1968 B。未找到可复核的 full mesh 300+ 同窗数字 |
| hisparse-host 的本机留档 hisim/probes/dualhost/urma_probe.c 与 CSV | 单进程一个 RM Jetty、RTP。预建链，发一链、轮询至排空，再发下一链 | 常规 read 每 WR 一段远端源，每次 poll 一项。sg2read 尝试每 WR 31 个远端源，未逐项验数。sg2write 远端散写，与 B 端多本地源聚合方向相反 | 16×256 KiB 40.851 GB/s。24×584 B 仅 3.067。744 行的 26–27 GB/s 缺离散数据正确性证明。该探针和 CSV 在未跟踪目录，不能只凭 Git HEAD 重建 |

参考[原生 URMA 调用和 provider](bw5-provider.md)、[KVAF 源码及提交证据](bw-kvaf-evidence.md)、[hisparse-host 对应文件、指纹与地址复算](bw-host-evidence.md)。DataSystem 原生对象搬运可用大段 WRITE，B089 和主线的稀疏读取是工程扩展。不能把默认对象 PUT/GET、已知地址的纯 WRITE 和带请求、授权及可见性确认的远端 WRITE 合并统计。

### 2.1　等字节实验

同一批 434,496 B 做四种输入。one 是单连续段，parts 是 24 条独立连续段，每条 18,104 B，lines 是 744 个相邻地址各一条 WR，rows 是 744 个离散地址各一条 WR。前两项用来证伪大段替代小包的解释，只有后两项固定了 WR 数。short 用 24 条 584 B，block 用 16 条 256 KiB。c4、c656、c1968 固定 8192 行和 2048 总在途，改变行长和工作集，不能重现 NPU 的提交指令或片上内存。

B089 的 udma_fill_read_sqe 在 SQE 中只编码 src[0] 的远端起点，逐一编码本地目的。WRITE 相反。原生接口的数组类型不说明设备可编码多少远端地址。BW5 装的是 B131 库，继续核对该 provider 的实际 SQE 和能力。只在明确支持的情况下用非零、互不相邻源和保护区做隔离验证，逐行核对，失败退回单远端地址。保持跨间隙、聚合 WRITE、双目的 READ 三组独立。t1006 的实际字节增加 48.44%，有效活跃带宽只增加约 1.03%，p99 增加 19.2%。这条轨迹优先精确 READ。

### 2.2　什么能从其他实现移植

KVAF 的多队列、独立资源、预制描述符和组级通知有参考价值。已有 DS 紧凑计划、总预算和队列拆分可作对照。本轮减少一条链中重复的锁和唤醒。NPU 的强序末项不能直接推广为 B131 任意 READ 链的完成依据。链尾隔离实验必须证明每个参与 SQ 的有序完成、局部失败可识别、撤销后不会复写被重用的目标。正式 READ 保留每 WR 成功证据。B089 BALANCE 可能把一条长链拆成多个子 post。核对 UB 与 BOND 两层计数，实际设备门铃还要另取证。

## 3　READ 流程和新增的控制点

```mermaid
sequenceDiagram
    participant D as D 进程
    participant A as A Worker
    participant Q as 本地签发线程
    participant U as SQ / JFC
    participant P as CQ 轮询线程
    D->>D: acquire_indexed_rows(rows, indexes)
    alt Client
        D->>Q: 本地调用 · spans
    else Worker
        D->>A: READ RPC · ranges + grant
        A->>Q: 校验后提交 spans
    end
    Q->>Q: Build → Schedule → Permit
    loop 有在途或未提交的链
        Q->>U: PostNativeReads(pieces)
        U-->>P: urma_poll_jfc(cr)
        P->>P: CompleteMask / Complete
        P-->>Q: NotifyAll · 末项且已等待
        Q->>Q: Ready → Success → 退还额度
    end
    Q-->>D: 本地结果或 RPC 响应
    D->>D: 检查结果 → H2D → 释放窗口
```

图中 Q 位于 D 或 A Worker 内部，B 的源页在发流前完成绑定。图中通知条件适用于 LAZY_WAKE=1。代理返回经 A Worker。B 端不运行额外的 owner 服务。验收程序的终点是主机缓冲区校验，框架测试才包含 H2D 和 GPU 消费。

### 3.1　降低 A Worker 的共享队列争用

开关前缀统一为 DS_NATIVE_READ_。所有新策略默认保持原行为，按签发进程启动参数生效，B089 和主线保持同名开关及同义计数。

| 控制项 | 输入 → 处理 → 输出 | 风险和反证 |
|---|---|---|
| ISSUER_LIMIT 默认 0，取 1–64。ISSUER_MIN_PIECES 默认 1024 | fast_transport_manager_wrapper.cpp 在 Build、Schedule 后统计每轨 Piece 总数。达到门槛才取进程级 FIFO 许可。未获许可前不占 SQ 额度，退出时由析构释放。issuer_batches、issuer_limit_sum、issuer_waits、issuer_wait_ns 核实限流和等待 | 只在共享签发进程中限制活跃大批。一个 D 发一次小批通常无收益。独立设备也可能被限，实测公平性、短批干扰和窗口 p99。超时仍按原 deadline。门槛是 Piece 数，多目的 SGE 下不保证等于 WR |
| BATCH_METRICS 默认 0，要求 WR_METRICS=1 | RegisterReadBlock 和紧凑事件路径在一次锁内统计 [initial, initial+count)。ObserveConsecutive 用等差数列计算总和、按桶边界分配个数、末项更新 max 和 periodMax。metric_batch_calls、metric_batch_samples 给实际覆盖 | 保存每个样本，统计窗口的切换可位于两条链之间。跨 uint64 上界退回逐项。若统计槽不活跃，不能声称省了锁。WR_METRICS=0 仅作诊断 |
| LAZY_WAKE 默认 0，要求 GROUP_WAIT=1 | CompletionGroup 的低 32 位标记各 WR，FAILED 记录任一错误。等待者 CAS 置 ARMED。最后一次完成仅在观察到 ARMED 后通过已有 Event 唤醒。统计 lazy_wake_groups 和 lazy_waits | 先完成时等待者 acquire 直接读结果。先置位时完成者发布并唤醒。重复项不补缺位，超时不等于取消，仍按原路径排空或隔离。检查混合错误与竞态 |
| REAP_BURST 默认 1，范围 1–64。大于 1 要 READY_FIRST=1 | 阻塞后先退一条，再限量退已就绪的链，避免反复向无额度 SQ 试投。burst_batches 表示命中策略，burst_reaps 统计额外退链 | 不为凑数等待，将上限设得过大会推迟再填充。看回收、成功 post、队列空档和 p99 |

NativeReadStats → object_posix.proto → native_read.h 聚合至 native_read_stats()。客户端与代理使用同一套字段。新增字段缺失可被旧协议读成零，必须核实各端版本并确认实际生效计数。B089 额度不足时可能在 post 内 WaitForRetry。TRACE 新增 trace_credit_wait_calls、trace_credit_wait_cpu_ns，已有 trace_credit_wait_ns 计墙钟。当前主线无相同等待分支，不能把零解释成竞争消失。

### 3.2　把提交耗时分解为可复核的部分

```text
queue_wait_ns           D 内 SessionAccess 的排队
read_ns                 签发处理，含许可等待、read 计划的后段、提交及排空
  issuer_wait_ns        FIFO 等待，未占发送额度
  post_ns               每次尝试的累计墙钟，包括零 WR 重试和等待
    trace_credit_retry_ns    无额度、零提交的尝试
    trace_credit_wait_ns     WaitForRetry
    其余                     成功和其他路径，含事件、加锁、准备、provider
  wait_ns               回收等待
trace_post_to_poll_ns → trace_poll_to_notify_ns → trace_notify_to_return_ns
```

compare_bandwidth.py 输出 post_profile，分母用成功 post 或真实等待调用。余项仍包含锁、事件和计时。trace_post_call_ns 只表示 provider 调用区间，不能当设备时间。多链重叠时 trace 各项为累计量。计时的墙钟与线程 CPU 之差还含被抢占和睡眠，须与调度数据联查。代理的 D 进程 CPU 不包括 A Worker 的签发线程与轮询线程。

## 4　保持发流并验证样本

```mermaid
flowchart LR
    P[构造计划] --> W[4 窗预热与验数]
    W --> M{HS_REPLAY}
    M -->|0| S[逐窗准备与校验]
    M -->|1| R[固定地址反复提交]
    R --> C[逐 WR 代际和状态]
    C --> V[终态校验与重新污染复测]
    S --> T[逐窗正确性结果]
    V --> U[持续发流结果]
```

- **逐窗模式**核对内容、保护区、代际和完整排空。**持续回放**消除中间的构造、污染、memcmp 和 WRITE 逐窗控制同步。每窗仍检查完整 CQE，正式段外额外做一次污染、重发、验数。固定地址和数据可能掩盖中间窗漏写，故 replay 输出 verified=false，不能用于正确性验收或直接和 DS 作时延相减。受限于每窗排空，使用 burst 区分短窗与稳态供给。
- 每个原生进程用独立 CPU。backoff 在连续空 poll 后按 1、2、4…到上限执行 relax，不进行系统睡眠。仅运行专用探针。对照 0、4、16、64，比较空轮询、CPU/WR 和尾延迟。perf 通过控制管道在预热后启动，在正式测量后关闭。逐窗模式仍会采到窗间验数，纯提交热点以 replay 组取证。
- 带宽由总有效字节除以共同跨度。all_active_fraction 的分母为活跃并集，all_active_series_fraction 的分母为全序列。lane_overlap_fraction 衡量进程内各 SQ 的软件工作区间。bw6_evidence.py 默认要求无打点、500 ms、占空和两种重叠各至少 80% 才标记 sustained。该标记只说明提供了持续的软件负载。仍需增加在途和并发、测硬件计数，才能判断端口饱和。
- DS 同配置验收逐进程、逐窗比较轨字节和实际峰值。轮转导致的非均匀分片不作严格配对。D 的 INLINE=1 避免单提交者经线程池和 Barrier 转手。dispatch_ns 和 join_ns 另计，CPU 绑定按进程及 poller 分开。bw6_abba.py 要求至少两个完整的 ABBA，核对时间先后、同轨和单变量，用 SDK、逻辑批、整窗各自的样本数和分位数判断。

### 4.1　四线程长尾的观测

t1131 和 t1132 的四线程 p50 接近，长跑 p99 却从 489 µs 增至 4641 µs。--trace 在计时前预留每窗每 SQ 的记录，正式回放结束后输出。所有时间点在签发端取 CLOCK_MONOTONIC。以 SPARSE_WINDOW.start_ns 加 lanes[i] 的相对偏移对齐调度样本。last_post 和 first_cr 可前后交叉，不能机械相减。

| 可观测现象 | 下一项验证 |
|---|---|
| entry 迟于同组其余线程 | 交叉检查 sched_wakeup、首次上核、SMT 和 IRQ。确认实际绑核 |
| 线程区间长而 cpu_ns 短 | 比较切出原因、运行队列等待与系统调用栈。不可用单一 CPU 百分比推断 |
| 末次提交偏晚且 post 时间高 | 检查 stamp、provider 入队、锁及 SQ 可用深度。比较独占队列与共享队列 |
| last_cr − last_post 长、空 poll 多且持续占核 | 对应 JFC 的完成出现较晚。再区分 CPU 轮询、设备返回和端口拥塞 |
| 所有 SQ 已完成，exit 到整窗结束仍长 | 看屏障、残留检查、调度与线程唤醒。比较单线程直接调用 |

## 5　证据和适用边界

- B089 与主线分别通过 66 / 62 个 CPU 计划测试及各 38 个会话测试，计划测试覆盖 ASan 和 UBSan。两版各通过 105 项工具测试和 207 个模拟读取组合。ARM64 各检查 7 个翻译单元。原生探针完成交叉链接，QEMU 双端 7 组参数进入无设备的初始化边界。256 组轨迹共 1,081,344 个源位置与 SDK 输入相符。开发机没有 UDMA、GPU，未执行硬件通信、B131 二进制兼容验收或模型测试。
- x86 单线程直接调用两版真实 Histogram，4096 链，每链 32 项，11 轮墙钟/链中位数。B089 约 419→22 ns，主线约 409→21 ns。6400 组边界以及并发后桶、总和、样本数、max 和 periodMax 一致。这项结果只证明直方图自身可优化。按单线程节省约 0.40 µs/链估算，单凭它无法解释现场 69.06 µs/成功 post 的累计耗时。
- 两进程 CPU 模拟各固定一核，96 窗，每窗 2×8192，深度 512，链长 32。全程同时活跃占比从逐窗的 26.3% 到回放的 98.17%。这组实验验证生成器可以减少供给空档，不能外推 URMA 速率。模拟传输标识被正式分析器拒绝。
- 现场优先执行[第 2G 节](field.md)。若 584 B 在同轨、同核、同总在途下仍远低于连续负载，先区分描述符供给率、通知处理、设备翻译和端口压力。达到软件平台只说明当前条件下的观测上界。
