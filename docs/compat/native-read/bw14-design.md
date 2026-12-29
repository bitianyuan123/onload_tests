# BW14　从裸 URMA 到 HiSparse SDK 的单边 READ 成本

先测两件事。第一，固定远端地址、深度和读序时，减少主机编码、通知和线程交接能把持续行率推到多少。第二，保持相同逻辑输入和发送配置时，DataSystem 每批多花多少时间，实际花在哪里。第一组测持续供给，第二组测一次缺行请求从提交到可用。两组分别计分。

[电侧执行](bw14-electric.md) · [光侧执行](bw14-optical.md) · [通用步骤](bw14-common.md) · [NUMA 与 UMMU](bw14-memory.md) · [原始记录复核](bw13-results.md)

## 先核对约 1 ms 的来源

| BW10 记录 | 可用事实 | 不能据此确定的事项 |
|---|---|---|
| 电侧 31141 | 单路径固定计划，每批 8192 × 584 = 4,784,128 B，p50 423.9 µs，p99 438.5 µs | 和 DS 同批地址、JFS、JFC、CPU、读序及每次是否重建 WR 均未完整配对 |
| 电侧 Client J8 | p50 1429 µs。两项 p50 相差 1005.1 µs | 跨配置的分位数差无法分配到 SDK 子操作，更不能当作 1 ms Python 时间 |
| 电侧 p1t | 3.022 GB/s 对应 SDK **均值约 1583 µs**。首 post 到最后返回的 752 µs 来自含 4 批预热的 68 批 | 计时已排除回放准备、外部验数和释放。不能再扣 0.50 ms。多线程累计 post CPU 与事件时间也存在包含关系 |
| 光侧两个设备进程 | 584 B 持续流约 71 GB/s，逐批排空约 57.75 GB/s | 不能作为单进程、单会话、GPU 就绪或电侧的对照 |
| [KVAF 950DT](bw12-kvaf.md) | 4096 × 656 B Direct 可复算 45.19–53.72 GB/s，即 68.89–81.89 M 行/s | 同样行率换成 584 B 约 40.23–47.83 GB/s。50 GB/s 需要 85.62 M 行/s。H2D 与 CPU H2H 的提交主体、内存、路径和计时不同 |

现有数据支持优先测链长、补充在途工作的速度、轮询合批和 CPU 分工。电侧 8192 行 L32/64/128 分别约 2703/1953/1545 µs，W512/1024/4096/8192 约 2232/1568/1780/1820 µs。小批 256 行曾从 151 变成 194 µs。大批最优配置必须再过小批检查。BW12 在运行，本文没有引用尚未交付的数据。

## 两组实验的调用边界

```mermaid
flowchart LR
  R["固定逻辑行"] -->|"positions / stamp"| U["裸 CTP READ"]
  U -->|"post / poll"| C["独占 SQ + 发送 JFC"]
  R -->|"PlanIndexedRows 一次"| P["prepared"]
  R -->|"acquire_indexed_rows 每批"| I["indexed"]
  I -->|"CopyNativeRows / Select / Lookup"| T["Indexed.plan"]
  P -->|"复用不可变快照"| T
  T -->|"reserve_plan / ReadIndexedRows"| D["DS Client"]
  D -->|"direct_execute"| X["UrmaReadRanges"]
  D -->|"proxy_rpc / ReadNativeWindow"| A["A Worker"]
  A -->|"GrantedSpans / Read"| X
  X -->|"Build / Execute 或 RunPipelines"| S["postOne / waitOne"]
  S -->|"poll / notify / reap"| W["本地注册窗口"]
  C -->|"逐批校验或固定流复验"| V["合成数据 oracle"]
  W -->|"ReadLease / spans / verify / release"| V
```

B Worker 只在 DS 路径提供授权的远端对象。P 写入并交接，D 导入页表和预绑定，结束时回收。授权、租约、远端映射和请求归属仍属于 DS。裸程序使用独立注册段，只配对逻辑行序和工作量。测试工具没有获得访问 DS 物理地址的特权。最终 GPU 回放还需算上 GPU miss 提取、排队、回填、流依赖和 attention 消费。

### 固定计划与软件开销

[场景生成器](../pd-snapshot/bw14_floor.py)调用[多上下文入口](../pd-snapshot/bw14_multi.py)。先逐窗 checked，再按表交替。每次试验只认本次已核验的设备、同一批宽、时钟和实际参数。共享 JFC、模板与组尾的支持范围见[完成顺序](bw13-ordering.md)、[JFC 调度](bw13-raw.md)和[预编码](bw8-provider.md)。

| 控制和处理 | 从热路径减少的工作 | 必须记录的代价或边界 |
|---|---|---|
| check → stock | 固定 READ 地址、预构造 WR/SGE、复用上下文、内存和注册，持续补队列。签发线程直接收割自己的 CQ | 同时改变排空与验数频率，只能比较负载方式。stock 仍由系统 provider 编 WQE |
| ordered → private | 同组长、逐项通知，在隔离目录加载匹配版本 provider | 量化重编译和控制检查影响。不能归给模板 |
| private → encoded | 预生成两种 owner 位的 WQE 图像，热路径按环形位置复制 | 核对 encode_ns、WQE 数、回绕、WRID 和 SQ 额度。仍需复制、维护 PI、屏障和门铃 |
| encoded → tail | 保持两链一组、相同保序条件，仅组尾通知 | 确认实际 CQE 数与推断完成数。没有逐 WR 成功证据，不能移到 DS |
| tail → db2/4/8 | 同一 SQ 合并多链的一次提交，缩减门铃频次 | 每 SQ 须有足够在途额度和整组 WR。用 provider 计数核对门铃，不拿 API 次数代替 |
| aiv / pull，分别切 shared、tail-only | 对比两组流水与分波等待、每 SQ 独立 JFC 与每签发者独占一个 JFC、逐项与组尾 | AIV 每链 128，Pull 每链 32，二者属于不同调度组合。需在每个组合内单独估计通知收益 |

固定流不再为每次 READ 分配 DS 事件或唤醒另一个线程。每次提交仍要维护 SQ、更新进度并确认完成。测到的是**该配置下已验证的带宽下界**。不能把有限个 CPU 配置的最高值称为硬件绝对上限。需要大块参照、各物理口吞吐、拥塞/重传、持续在途、软件供给余量和重复的饱和曲线共同约束。

[原生上下文封装](../pd-snapshot/bw14_multi.c)在每个发起进程只初始化一次 liburma。同一进程的各上下文分别映射测试前端，隔离全局变量，串行解析 getopt，再由绑核线程进入 C。发流、poll、CQE 检查全在 C 中，Python 仅配置和收集。一个上下文一条控制连接，多上下文共用同一进程和 provider，实际设备/EID 在创建后检查。`single` 和 `split` 使用同一份动态库。A 的 PID 分组、上下文 TID、设备分组与公共活动窗要一致。进程 CPU 按 PID 对最外侧 CPU 时钟取差，再跨 PID 求和。

### 同逻辑轨迹逐层加回成本

[配对工具](../pd-snapshot/bw14_ladder.py)的基准档使用 CTP、RM、单源单目的 584 B、每 WR 一次完成、每次最多 poll 64、JFS 4096，按签发端读回 JFC 深度和 priority。`--ds-jfs` 在 B089 裸 READ 请求与 DS 一致的 multi_path 位和 max_sge=13，实际每 WR 仅一个源和一个目的。显式设备的 multi_path 位不能证明在使用 bonding。B131 不套用此配置。

| 档 | 每上下文 SQ | 签发线程 | WR/链 | 总 WR 预算 | 每 SQ 上限 | 对照目的 |
|---|---:|---:|---:|---:|---:|---|
| base | 1 | 1 | 32 | 512 | 512 | 入口 |
| long | 1 | 1 | 128 | 512 | 512 | 链长 |
| deep | 1 | 1 | 128 | 2048 | 2048 | 在途额度 |
| j4 / j8 | 4 / 8 | 1 | 128 | 2048 | 512 / 256 | 增加并行队列，K 随 J 改变 |
| p1t | 4 | 2 | 128 | 2048 | 512 | 与 j4 对比常驻并行签发团队 |

`small/medium/large` 对应 4×64、16×64、1×8192 行。每批只发起一次调用，批末排空。裸探针与 DS 使用相同的页数、行序、字节和链数。C 根据实际生成规则计算源行序标记。Python 用 expected_spans 的本地紧凑偏移还原排序并与两端标记比较。数据正确性还要靠逐批字节和布局校验。标记不等价于设备发包轨迹。两套程序的物理段、注册范围、页表、内存节点、CQ 消费者和在途调度可能不同。必须另外核对设备、CPU、内存及队列记录，未匹配项单列。

1. `raw --stock` 给出原始探针。去掉 `--stock` 得到匹配发送队列的 raw。二者仅用于判断队列属性组合的影响。后者与 DS 比较时关闭重放，固定输入也重新装配发送工作，逐批验数。
2. `prepared` 只在[实验适配器](../pd-snapshot/bw14_prepared.py)缓存一次 `PlanIndexedRows` 产生的不可变计划。每批 `reserve_plan → acquire_plan → ReadIndexedRows → ReadLease`，仍执行窗口申请、授权检查、物理读取、验数及释放，失败时归还额度。与 raw 的差额包含 DS 安全和资源管理、事件、线程及内存差异。
3. `indexed` 使用实际 SDK 每批构建索引计划。`plan-abba` 同一会话只做一轮 P/D 交接，依次执行 prepared、indexed、indexed、prepared。每段独立建本地索引视图、预热和测量，末段回收。固定计划创建单列。在每个方向报告均值差。这个对照包含 SDK 包装、动态统计和快照生命周期的净成本，仍需对照分段计时。
4. `--rotating` 每批变换输入，最多 64 个不同模板。禁止复用计划。真实尾页、CoW、授权撤销、对象替换、版本或 TopK 改变都不能复用该实验快照。Client 和 Worker 分别跑完整组，再比较代理、窗口分配和映射。Client 预绑定后需证实 0 RPC，代理需证实每批 1 次本机 RPC，均单列 BIND、刷新、控制面。
5. 真实单 Worker 多路调用另按[单会话步骤](bw13-session.md)验证。多设备流必须由一个 D 发起、一次 SDK 调用和同一会话分片。不能用多进程流量之和替代。

## 逐批分解和因果验证

B089 `b47eaebfc` 与主线 `7a3e74c19` 的 `src/datasystem/common/rdma/` 包含 `fast_transport_manager_wrapper.cpp::UrmaReadRanges`、`native_read_scope.h::ReadScope`、`urma_manager.cpp`、`urma_resource.cpp`。`DS_NATIVE_READ_JFS_AUDIT` 只记录发送 Jetty 创建配置。`DS_NATIVE_READ_SCOPE` 默认关，开启需要 TRACE 和 QUEUE_STATS。双版本保持原有完成、出错、排空和回收语义。

[分段工具](../pd-snapshot/bw14_scope.py)按连续 batch 编号连接 QUEUE 和 SCOPE。每次运行只允许一个签发实例、一批一次 READ、一个源 Worker，验齐数量再去预热。每批分解后才求分布。

| 字段 | 覆盖范围与解释 |
|---|---|
| `call_GBps`、`entire_harness_GBps` | 有效 B 除以调用总 ns 或整个实测墙钟 ns。`outside_calls_us_per_window` 另列模板选择、统计、调度、验数/释放和残差 |
| `additive` | 单次调用内可加的互斥时间。含 SDK 规划、预留、结果、绑定层剩余、Client 装配准入、直读查表/分配或代理窗口、READ 分解。先核对各项相加等于本批时长，分位数不可相加 |
| `issuer_setup/plan/validate/launch/report` | 配置与路径选择、Build 与分片、额度与校验、工作队准备、执行后到报告边界。诊断输出和记录合并仍可能进入外层残差 |
| `pre_post / submit_span / cq_drain / return / finish` | 进入执行到首 post，首 post 到末 post 返回，末 post 后到最后观测 CQE 的正差，之后到最后 wait 返回，再到退出执行。提交区间也可能有队列等待和补充间隙 |
| `nested_do_not_sum` | build 含 sort/merge，snapshot 含锁等待。并发角色按时间区间并集计费。provider 在 post 内，其他阶段可交叠。busy 是已覆盖区间的并集，含 wait，不能解释为 CPU 忙碌率 |
| `thread_totals_us_per_call_not_wall` | 提交和等待线程的累计 CPU，以及事件、WR 等累计区间。应与 perf 的逐核 cycles、调度和采样核对 |
| `occupancy` | WR 软件持有积分、基于可见 CQE 的未回收均值上下界、活跃 SQ 中间断供占比。分别观察首批供给、最后排空和空档。配置深度、峰值和未回收数均不能直接代表硬件执行中 WR 数 |

若固定计划差值接近零，检查 C++ READ 分片、事件及 poll。若发流有间隙、空查多且提交核饱和，先对比预编码和更宽 post。若在途充足且 JFC 满批、回收积压，固定 J 和预算只改 K。若某一端内存布置改变结果，再做 [NUMA、UMMU 配对](bw14-memory.md)。若软件成本显著降低而吞吐无变化，保持共同活动比例和带宽计量口径，依次核查目标侧内存、物理端口和设备计数。单条 perf 栈、空查率或低 TLB 命中率不足以定因。

## 开发机验证范围

两版 SDK 的 CPU 回放经真实 Python 接口和模拟传输验证同会话 ABBA、失败释放、行序与计时反例。原生探针在 CPU 仿真中检查单/多上下文和通知策略。两版 DS 做传输单测、URMA 与无 UB 条件编译检查。B089/B131 探针按配套头和库做 AArch64 交叉编译链接。B089 与主线各通过 261 项回放及工具测试，C++ 传输相关单测分别通过 93 项和 86 项。两套运行使用不同 SDK，测试集合有重叠。单进程仿真中的 17 个双上下文组合验证了进程与线程分组、时间交叠及提交计数。开发机没有目标设备，不能给出实际多设备扩展率、UMMU 影响、DS 新带宽或 1 ms 的归因比例。
