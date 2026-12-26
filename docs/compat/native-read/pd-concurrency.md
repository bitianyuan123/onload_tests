# 多请求 HiSparse 读取与封页并发

常规 forward 的调用线程、跨层分组条件与单批在途并发详见[单线程 decode 与自适应 READ](pd-adaptive.md)。本章的多个调用者试验用于验证共享会话的竞争和隔离。

## 1　同一批请求在哪里等待

`delivery-nr.log` 的请求数反映回放负载。`extent_decode.py --concurrency N` 使用 N 个 D 进程，每个进程各有自己的原生会话。二者都不能据此证明一个 D 的同一 KVClient 能并行提交多个 READ。新增 `shared_decode.py` 固定同一 D、同一 SDK 窗口和同一原生会话，每个请求独立 ticket、PageSlice、授权集合和可核对的 C4 内容。两个 SDK 实例在同一进程内分别执行 P 和 D 逻辑，P 退役后才计时。跨主机 P/D 交接仍由原矩阵验证。

| 范围 | 原因和影响 | 处理 |
|---|---|---|
| 请求和层 | 同层多请求已有 gather_scoped。共享一个 top-k 的后继层默认逐层取数 | 同一索引组内可合并读取，目标布局和有效行分别校验。普通层不提前读取 |
| SDK | 同一父对象重复选中同一页时可能拆成两个计划。合法的大批或多次 packed 调用由一个线程顺序处理 | 同一作用域内完全相同的切片请求复用一次取数。按阈值选择跨父对象并行，保留小批合并 |
| Client | ReadNativeIntervals 原来持有 session.mutex 直至 CQE 或 A 端 RPC 返回 | 已绑定的键允许并发。SessionAccess 在锁内准入，在锁外执行 I/O |
| A Worker | HandleNativeRead 原先持锁到代理 READ 完成 | 授权表稳定期间，目的 SHM 分配与传输可重叠。冷绑定和授权修改独占 |
| 端口和发送队列 | 同一 SQ 的 WR 填写与 doorbell 由 provider 保护。每批同时提交较多链会挤占队列 | 滑动补发，B089 限制每个发送 Jetty 的原生在途 WR，主线使用已有发送槽 |
| 完成通知 | 事件模式原来可能等到 CQ 排空才通知上层 | 每次取得一批完成就处理通知。保留每条 WR 的归属和错误检查 |
| 异步封页 | 多线程满队列仍等待最早任务。请求释放可能排空所有请求 | 等任一任务完成。按私有 store 等待本请求，故障与全局关闭仍排空全部 |

## 2　执行视图

```mermaid
flowchart TB
  R["请求 × 共享索引层"] -->|"gather_scoped"| G["按读会话合批"]
  G -->|"acquire_scoped_sparse_reads"| S["校验作用域与切片"]
  S -->|"_slice_reads"| P["父对象区间计划"]
  P -->|"_ReadPool.reserve"| W["窗口与读引用"]
  W -->|"_read_intervals"| B["packed batches"]
  B -->|"native_read_groups / native_read_intervals"| D["ObjectClientImpl.ReadNativeIntervals"]
  D -->|"client"| U["UrmaReadRanges"]
  D -->|"worker RPC"| A["A.HandleNativeRead"]
  A -->|"ReadNativeWindow"| U
  U -->|"WaitNativeReads"| V["ReadLease.view"]
  V -->|"按原顺序恢复"| H["各目标 gather_rows"]
  H -->|"Completion.wait"| X["release"]
```

| 调用 | 输入 | 处理 | 输出、生命周期 |
|---|---|---|---|
| vLLM `_resolve_and_stage_group → _swap_rows → SourceLayer.gather_layers` | 共享源行、目标行、请求槽、各层 hot.cache | 检查同一 guard、公开传输上下文、页行数、形状和设备。逐层查 pages 和 valid | 多个独立目标。拷贝成功后逐层记录完成。布局不兼容时逐层执行 |
| SGLang `_run_swap_in_kernel → DataSystemPageSource.gather` | 请求槽、逻辑位置、目标行、prefetch group | 查 state.pages[layer,page]，检查各目标容量，按 layer、slot、page 组装 | 与 vLLM 相同的有序读项。多目标禁用跨尾页重排 |
| `_slice_reads → _NativeReadBatches` | (scope, ref, ranges) 列表 | 每项先验权。页内范围转父对象偏移。仅相同作用域、父对象、偏移、大小与相同区间并集共用一项 | 各目的独立 ReadLease，最后引用释放底层视图。不同区间不扩大对方读取范围 |
| `SessionAccess → Execute` | 物理键、绑定、区间、独立目的窗口 | 锁内检查全命中、限额、控制面等待者。锁外执行 READ 后重新加锁检查完成和会话 | 成功更新字节、WR 和批次计数。未知 DMA 保留对应窗口与授权 |
| `DeferredSeals.drain_store` | 对象身份相同的私有 store | 调用线程等待相应 Future，顺便安装其他已完成项 | 允许无关提交继续。故障转全量排空。最终 shutdown 仍要求清空所有任务 |

```mermaid
sequenceDiagram
    participant D1 as 请求一
    participant D2 as 请求二
    participant S as SessionAccess
    participant U as URMA
    participant C as 回收
    D1->>S: Has(keys1) / inflight++
    S->>U: PostNativeReads(dst1)
    D2->>S: Has(keys2) / inflight++
    S->>U: PostNativeReads(dst2)
    C->>S: TRIM / draining++
    U-->>S: CQE(dst2)
    S-->>D2: Record / inflight--
    U-->>S: CQE(dst1)
    S-->>D1: Record / inflight--
    S-->>C: inflight == 0 / release grants
```

图中的顺序是允许发生的乱序示例。C++ 准入持续到原生读调用退出。SDK 读租约还要活到 H2D 完成。两者不共用一个计数。代理入口与客户端各自准入。即使 Client 端已经发出并发 RPC，A 上也可能只有一个服务线程可用。

### A 端线程与队列

B089 的代理入口为 `WorkerOCServiceImpl::Get → WorkerOcServiceGetImpl::Get`。有区间参数且 `EnableMsgQ()` 为真时，服务线程把请求交给 `threadPool_->Execute`，任务以 `InitTimeoutsFromDispatch` 计入排队耗时，再调用 `GetPacked → HandleNativeRead → ReadNativeWindow`。该池由 `oc_thread_num` 配置，源码默认 32，线程名为 OcGetThread。未启用 MsgQ 时在当前服务线程直接调用 GetPacked。普通 RPC 服务配置还取决于传输实现，B089 默认 rpc_thread_num 为 16，不能把这个值当成当前 READ 的执行线程数。代理请求即使已经在 Client 并发，也可能积压在 A 的调度队列。

## 3　并发控制和失败边界

- `DS_NATIVE_READ_CONCURRENCY=1` 是默认值。2 至 8 的整数为可选上限，其他原生取值退回 1。变量按进程首次读取。只解除已绑定表项的 I/O 等待。BIND、PREPARE、授权更新、commit grant 安装、TRIM、CLOSE 和异常清理等待在途读退出。控制操作等待时停止新的并发准入。尚未取得绑定的冷页由 P/D 全量预绑定或按需绑定解决，不能把缺页当作已授权。
- A 通过 `AdvanceProxy` 允许最近控制操作之后的同一授权阶段内，已驻留 READ 以不同顺序抵达。控制操作和冷绑定推进下界，断开后拒绝继续读取。请求响应仍校验 session 和 sequence。这个机制不提供 READ 恰好执行一次的保证。代理并发需要升级 A 和调用端。切换前排空并新建会话。
- 读失败时，不确定是否完成的 DMA 单独持有目的地址。禁止用超时、线程退出、异常捕获或取消 Python Future 证明 DMA 结束。执行恢复前必须取得实际隔离和排空证据。配套清理见[请求租约](pd-extents.md)。
- `HISPARSE_NATIVE_READ_SHARD_BYTES` 默认为 0。大于 0 时要求并发上限在 2 至 8 之间。单个合法批次只有至少两个父对象且总体积足以容纳两个阈值才分片。按累计字节切分，不拆单个父对象计划。已因协议限制分开的多个批次可以直接并行。单计划超过单键上限时仍按原路径处理。每次最多使用上限减一的后台线程，另一个分片由调用线程执行。其他并发调用不排队抢同一 Python 线程池，直接沿用原合批路径。单次错误先等待其余已投递任务，再释放窗口。多分片不会增加有效载荷，但代理路径增加 RPC。此开关只用于原生稀疏区间读，不拆整页 Get。
- `HISPARSE_BATCH_SHARED_LAYERS=1` 仅在共享索引模型已经提供后继层、允许 grouped prefetch、启用 scoped staged 读取且没有额外 host/staged 缓存时工作。开关默认 0。共享页表计划不能提前使用尚未计算的其他层 top-k。多个目标仍各自提交 GPU 操作，模型依赖、设备可见性和失败屏蔽保持不变。
- 满队列等待任一封页只在多任务、多封页线程时生效。按 store 排空不能越过同一 store 的依赖。一个封页线程仍会发生排队。按请求关闭的控制操作仍可能等待同一物理会话内的在途 I/O。批内 H2D、attention 和逐行追加仍有先后关系。

### URMA 发送与完成

本地 UMDK 树 `cc31636d` 的 `udma_u_jetty.c → udma_u_post_sq_wr` 在未启用 lock_free 时保护同一 SQ 的 WR 填写和 doorbell。该锁不覆盖传输等待。不要对共享 SQ 强制启用 lock_free。每个 rail 仍共享完成轮询线程，按请求 ID 定位事件。链内一次预留 ID，主线保留有效位掩码。多口共用轮转游标，单口不写轮转原子。轮转只使用 relaxed 原子，完成可见性沿用事件同步和 ARM 屏障。

`DS_NATIVE_READ_PIPELINE` 控制每个调用每个 rail 的链深度，范围 1–64。深度大于 1 时，`DS_NATIVE_READ_REFILL=1` 默认每收回一链就允许补发，0 为整波等待。默认按提交顺序回收。在 GROUP_WAIT 和 REFILL 都开启时，可用 DS_NATIVE_READ_READY_FIRST=1 先回收已完成链。没有就绪链时仍等待队首。事件模式在每次轮询取到 CQE 后通知。`GROUP_WAIT` 只合并等待和唤醒，每条 WR 仍需核对完成。

B089 单个发送 Jetty 默认深度为 256，原生 READ 最多占 192 个在途 WR，给共享业务留 64 个位置。其他业务不受此计数器管理。可先估计每端口压力上界 `并发调用数 × CHAIN × PIPELINE`，再按实际拆分和 SGE 聚合核对。配额不足先回收本批已有链，没有自身在途工作才在管理锁外按剩余时间等待。未确认完成占用的额度保留到 Jetty 更换。B089 显式扩容同时检查 JFS 与共享 JFC 配额。主线使用原生发送槽，详见[队列与在途限制](pd-bandwidth.md)。

## 4　如何判定有收益

同轨迹比较 `serial` 顺序读、`locked` 多线程但原生上限 1、`threads` 多线程并发、`batch` 一次跨请求合批、`sharded` 合批后按物理对象分片。每次执行一个新进程，避免复用上次的静态配置。先测 `threads − locked` 判断解除会话锁的收益，再测 `sharded − batch` 判断单线程发起的大批是否值得分片。

| 指标 | 口径和用途 |
|---|---|
| wall_ns、cpu_ns | 一步所有请求从调度读取到所有租约就绪的墙钟和进程 CPU。计划构造、字节核对与释放不在此区间。分位数按步统计 |
| sdk_peak、release_ns、trace_setup_ns | 当前步骤前端 SDK 调用区间的最大重叠数、释放全部租约耗时、生成回放计划和期望字节耗时。后者含测试数据生成。合批后内部分片的 SDK 前端调用仍只有一次 |
| service_ns、dispatch_ns | 每个 SDK 调用本身耗时与从步首到调用开始的间隔。合批组只有一次调用，不可除以请求数充当单请求尾时延 |
| peak_inflight、hot_batches | 会话准入峰值含预热，热批计数只表示资格。均不证明端口或设备重叠 |
| queue_waits、queue_wait_ns | 进入原生会话的抢锁与容量等待。并行调用累计耗时可超过墙钟。控制面等待另做跟踪 |
| sparse_parallel_batches、sparse_parallel_wall_ns | SDK 分拆次数和该组墙钟。native_ns 是各调用服务时间之和 |
| posts、wrs、completed、dst_sges、post_ns、wait_ns | 判断小包成本、完成数和队列拥塞。B089 的 URMA_NATIVE_READ_PRESSURE 为采样日志，credit_wait_ns 属于 post_ns |
| read_scoped_multi_target_chunks、read_scoped_multi_targets | 在回退或窗口拆分之前统计逻辑多目标计划，需对照实际 SDK 调用和多层目标内容 |
| seal_backpressure_waits、seal_backpressure_ns | 入队等待的次数和时间。属于 seal_enqueue_ns 的一部分，不可重复相加 |

回退时停止接收新请求，排空读租约、异步封页及物理授权。关闭共享层合批和 SDK 分片，恢复并发 1、深度 1、REFILL 0，重启相关隔离实例。事件通知、发送队列保护和请求退出优化随代码生效。精确复现上一版本应使用上一套二进制与配套源码。真实双机与 CPU 实验的证据分别见[验收报告](pd-results.md)和[现场任务](field.md)。
