# 单批稀疏 READ 如何使用多口与完成队列

## 1　性能目标和判断标准

一名 vLLM 或 SGLang 推理线程在一层产生一批真实缺行。优化目标是在同一批次降低数据就绪 p99、提高单位 CPU 的有效读取量，并在多批并发时扩大双机吞吐。用多个进程同时压测可探查容量，不能代替一次 forward 的验证。

[现场复算](bw-review.md)给出三种不同的量。裸设备 584 B 链 16 达到 9.80 GB/s，D 直读 4×64 的一个线程在所测组合中达到 1.149 GB/s，8 进程联合活跃窗口达到 7.532 GB/s。三者的队列深度、工作集、完成策略和时间边界不同。不能用前两者相减归因 CPU，也无法据此判断哪一个物理口已满。4×64 的 149,504 B 在理想 50 GB/s 链路上仅需 2.99 µs，在 100 GB/s 时约 1.50 µs。这是纯序列化时间，散读还依赖请求速率、并发深度和往返。将 584 B 的 256 个 READ 在 10 µs 内发完需要 25.6 M WR/s。应同时降低每 WR 成本和每批固定成本。

## 2　由请求到物理端口

```mermaid
flowchart TD
  D["D · acquire_indexed_rows"] -->|client · ReadIndexedRows| Plan["Build · Piece[]"]
  D -->|worker · 本机 RPC| A["A Worker"]
  A -->|ReadIndexedRows 请求| Plan
  Plan -->|显式设备 · Execute| R["每设备独立 Jetty 与 JFC"]
  Plan -->|bond · Execute| V["虚拟 Jetty"]
  R -->|PostNativeReads| P["物理 SQ"]
  V -->|B089 · bondp 按 WR 调度| P
  P -->|READ · B 注册段| W["A 注册窗口"]
  P -->|poll_jfc · CR| C["DispatchBatch"]
  C -->|实际完成位| F["按批等待与排空"]
  W -->|窗口保留| F
  F -->|全成功 · ReadLease| H["CUDA 行搬运"]
  F -->|失败或完成未知| X["拒绝发布 · 保留未排空资源"]
```

入口沿用 [P/D 本地索引](pd-index.md)。D 预绑定不可变 Extent。每层只传缺行位置，按父对象授权检查偏移。历史页命中本地授权时，直读没有本机 READ RPC，代理每个原生调用有一次 D→A RPC。两者均须预注册、导入远端注册段，保持读租约并等到数据就绪。RPC WRITE 是独立对照。框架和 P/D 格式本轮不变。

| 组件及入口，路径相对 src/datasystem/common/rdma | 输入与处理 | 输出及失败边界 |
|---|---|---|
| urma_manager.cpp · Init / InitPackedRails | 解析本端设备与 EID，严格模式核对完整名称和有效索引。显式设备按序建立独立资源 | 错设备或路径无效即拒绝。B089 创建 Jetty 使用已选 CTP 优先级，记录请求值和实际值。以前读取了未赋值的 JFS 优先级，是否导致旧双口失败须复现 |
| urma_resource.cpp · ChangeBondingBalanceMode / UrmaJfr::Create | 请求 BALANCE，创建 JFR 后用真实句柄查询 enabled、active，校验下限后共享 | 返回值确认配置受理和启动时可用性。实际负载仍由两端计数验证 |
| fast_transport_manager_wrapper.cpp · Build / Execute | 输入授权区间、地址、长度、链长和在途额度。单设备按缺行量选多 Jetty。显式多设备分配互不重叠的目标范围 | 小批可用一条路径。多设备预检各自导入段。设备内队列数与设备数分别记录 |
| native_read_plan.h · Execute / native_read_submit.h · SubmitParallel | 从轮转位置选择有未发数据且未达深度的设备，每路默认取一链，开启[批量派发](bw-streams.md)后可追加多链。复用有界 TBB 线程，按各自截止时间 post | 只有一条可发时沿用原调度。额度不足的链留在原偏移，已接受的前缀登记到对应队列。任一路失败停止新增，排空已接收项，未知完成不返还窗口 |
| native_read_routes.h · DispatchBatch | 模式 3 将同一次 poll 中交错到达的成功记录按链和位合并，8 个固定桶，冲突时先提交已有记录，异常及旧路径独立处理 | 只确认实际收到的完成。逻辑唤醒、硬件 CQE、物理提交次数须分别计数 |
| native_poll.h · PollControl / PollDoorbell | 每个 CQ 消费者独立维护计时和统计。自适应模式有新提交或有效完成后短时轮询，空闲用原子状态与带超时的 futex 等待 | 提交者只唤醒已休眠消费者。先发布状态再唤醒，等待前内核复核，超时仍会复查 CQ。此信号只表示有工作，无法确认 DMA 完成 |

B089 的软件 bond 会逐 WR 选路，拆掉部分链提交的摊销收益。DS 显式多设备可在每个物理队列保留 WR 链。二者分别适合哪些批量，需在相同物理接线、总 CPU 和在途预算下测量。[KVAF](kvaf-jetty.md) 的多队列方法适合大批，不能把其设备内存速率当成本机目标。hisparse-host 的冷热源轮换值得保留，离散远端多源 READ 必须先核对真实编码和内容。

## 3　启用条件与安全边界

在实际发起端进程创建前设置，静态配置变更后重新建连、准入。以下为本次新增或收紧的控制。新并行和轮询策略默认关闭。上一轮的环境补丁不得叠加。

| 变量 | 可选值与解释 |
|---|---|
| DS_URMA_STRICT_DEVICE | 1 严格匹配 DS_UB_DEV_NAME 和 DS_UB_DEV_EID。显式多设备使用 Worker 的 DS_HISPARSE_UDMA_RAILS 和 D 的 DS_HISPARSE_CLIENT_UDMA_RAILS |
| DS_URMA_REQUIRE_BALANCE、DS_URMA_BALANCE_LEVEL、DS_URMA_MIN_ACTIVE_PORTS | 要求 BALANCE 时隐含严格设备检查。层次取 port 或 iodie，默认 port。下限 0 默认不查，显式正值要求 provider 支持端口查询。无能力不得静默退回 |
| DS_NATIVE_READ_RAIL_PARALLEL | 1 用于已经配置多个显式设备的进程。DS_NATIVE_READ_JETTIES 表示每设备最多的发送队列数，DS_NATIVE_READ_SUBMITTERS 是本次并发 post 上限，取 1–8。双设备可用每路 1 队列、2 个提交者 |
| DS_URMA_POLL_SPIN、DS_URMA_POLL_SPIN_US | 0 原轮询，1 有未结事件时持续轮询，2 有界轮询。模式 2 的预算为 1–1000 µs，默认 32。模式 1 的超时积压可能持续耗核。阻塞事件模式禁止开启 |
| DS_URMA_POLL_BATCH、DS_URMA_POLL_CPUS | 0 沿用原配置，轮询时裸口可指定 1–64，bond 1–16。绑核列表为每个逻辑设备一个不同且允许的 CPU，按创建顺序。必须检查 pin_ok |
| DS_URMA_POLL_STATS | 1 诊断时按轮询线程输出 URMA_POLL_TOTAL 累积值。取同一线程两点差，使用 calls、cqes、full、empty、spins、rests、rest_ns、posted、poll_errors、thread_cpu_ns。posted 统计消费者合并取得的提示数。包含共享 CQ 的其他业务 |
| DS_NATIVE_READ_ORDERED | 1 仅用于物理队列对照。所有 READ 仍请求通知，增加 comp_order 和链尾顺序约束。DS_NATIVE_READ_CHAIN_CQE=1 明确拒绝 |

链长 16 在理想单 SQ 下只保留尾部通知可少 93.75% 的成功通知，链长 32 可少 96.875%。这只给出通知数上界。若完成分发独占总时延比例为 f，即使这部分线性缩小，理论加速也只有 1/(1−f+f/L)，且还要扣除顺序、栅栏和错误恢复成本。分母中并发重叠的等待不能重复计入。详见[顺序与错误语义](bw-order-audit.md)的隔离探针。

## 4　如何证明改善

- 使用[双机拓扑与采样](bw-topology.md)核实两端映射，按每方向去重。物理峰值只取通过协商且同时可达的边。分别报告包活动、字节份额和有效 payload，保留缺失证据。
- indexed_bandwidth.py 的 GBps 以各窗口从最早进入到最晚返回的墙钟之和计，series_GBps 从首个窗口起点计至末个窗口终点，含中间检查、调度和输入准备，duty_cycle 为两种时间之比。多个进程使用每个窗口的共同起止。另用 clock 和物理采样覆盖全段。分母不可互换。
- 默认每轮生成输入，另用 --cycle-windows K 在准入后预生成轮转输入及期望值。最多 64 组，每进程标记数据最多 128 MiB。仍执行每次 SDK 读取、内容比较和释放。不得把重复地址组称为持续新增冷页。
- 开发机两版各通过六个 AArch64 USE_URMA 翻译单元语法检查、36 项会话测试、67 项脚本测试、67 个内存替身窗口。传输测试 B089 52 项、主线 49 项。另回放 vLLM、SGLang 适配器和 SGLang 128 步封页。裸口工具通过模拟与交叉编译检查。上述检查不验证真实设备、网络、物理均衡和 GPU 加速。现场仅验 B089，执行[第 2C 节](field.md)。
