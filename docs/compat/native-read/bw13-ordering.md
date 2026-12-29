# BW13 · READ 组尾通知、JFC 与异常回收

**DataSystem 继续请求逐 WR 完成。** 可以在应用层批量消费完成记录、一次唤醒整组等待者，也可以把同一设备的发送完成分配给多个 JFC。单个尾项成功能证明多少工作已完成，取决于实际发送队列的顺序、错误传播和回收契约。B089 和 B131 的用户态源码都能解释 SQ 空间如何回收，尚不足以证明前面每个无通知 READ 的结果正确。

这项判断影响两处代码。DS Client 直接 READ 与 A Worker 代理 READ 使用相同的本地传输管理器。两条路径都要在把窗口交给 GPU 前确认整批成功。专用 CPU 探针可以减少通知，任何结果都要按实际 CQE 数和全量校验单独标注。

## 1. 现场记录中可复核的收益

光侧 `optical-bw10.log` 的 `rates-all.jsonl` 第 273、276、279、282 行和 `latency.jsonl` 第 79、81、83、85 行。这里的行号按合并归档计。均为单设备、CPU H2H、584 B、8192 行、4 条 SQ、poll 上限 64。按 `series.useful_bytes / series.wall_ns` 重算十进制 GB/s。每对保持顺序位和队列参数，切换 `order_group` 与 `cqe_group`，0 表示该选项关闭。

| 调度与试验编号 | 线程 / 总预算 / 链长 / 每 SQ 每组 WR | 逐项 → 组尾 CQE 数 | 逐项 → 组尾 GB/s | CPU ns/WR | 对应独立逐批试验 p50 / p99，µs |
|---|---|---:|---:|---:|---|
| 双组，41153 / 41156 | 2 / 2048 / 128 / 256 | 67,108,864 → 262,144 | 24.253 → 20.345 | 48.08 → 57.33 | 41172 / 41174，244.42 / 259.81 → 239.60 / 251.80 |
| Pull，41159 / 41162 | 1 / 4096 / 32 / 1024 | 67,108,864 → 65,536 | 16.384 → 20.655 | 35.60 → 28.23 | 41176 / 41178，291.62 / 301.70 → 235.88 / 243.43 |

两对持续流都超过 1 s，均为固定计划。双组的 CQE 减到 1/256，持续吞吐下降 16.1%，逐批 p99 却略有下降。Pull 的 CQE 减到 1/1024，持续吞吐增加 26.1%。逐批数据来自另一次 1024 窗口运行，不可反推持续流分位数。跨调度比较还同时改变了线程数、预算和链长。短样本中没有重复配对或失败注入，无法认定某一模式普遍更快或对故障安全。

电侧 `electric-bw10.log` 的 `s1-schedule-grid.txt` 第 782–799 行中，584 B 的 31025、31028、31037、31040 分别为 11.15、11.28、11.18、11.24 GB/s。表只给出 `sched` 和 `grp`，没有这四行的原始每项信号位和实收 CQE 数。最多支持“这组值接近”，不能按编号猜测通知方式，也不能把两种网络的差距单独归因于 JFC。光侧对应的是 UMDK B131，电侧为 B089。光侧 BW10 的这些数据不经过 DS，也未执行 CUDA。

## 2. 从 WR 到应用唤醒

名词沿用 URMA。Jetty 的发送队列为 SQ，应用提交的工作请求为 WR，SQ 内描述符为 WQE，硬件在完成队列 JFC 写入 CQE，应用从 `urma_poll_jfc` 得到 CR。下面几种计数不能混用。

| 操作 | 实际减少的工作 | 保留的工作 |
|---|---|---|
| 多 WR 链一次 post | API 次数、可能的 SQ 门铃次数 | 每个 WR 的编码、在途额度和数据操作 |
| 多个目的 SGE | 一个连续远端源可分散到多个本地片段 | 离散源仍需独立 READ，单 WR 占用的 WQEBB 可能增加 |
| 一次 poll 多条 CR | 锁、调用和 CQ 消费索引更新次数 | 每条有效 CQE 的读取、状态转换、SQ 回收 |
| DS 事件模式 3 | 路由查找、原子更新和等待者唤醒 | 每个 WR 的成功或失败证据 |
| 每 SQ 每组仅尾项通知 | 正常成功 CQE 数 | WR、远端请求和字节数不变，错误路径仍需额外空间与处理 |
| 分开多个发送 JFC | 分摊单个轮询线程的解析工作 | 总 CQE 数不变，增加 JFC 内存、轮询核与跨核同步 |

### 2.1 两版源码对照

两份展开树均按 [bw8_provider.py](../pd-snapshot/bw8_provider.py) 的 `source_digest` 复算。B089 的 `hw/udma`、`lib/urma/core`、`common/include` C 源和头文件集合摘要前缀为 `87995d1d7d537606`，B131 为 `35783ef16dcb54c2`，均匹配脚本。bonding 另按对应版本的源码审阅。以下路径相对 UMDK 的 `src/urma/`。内核参考本地 `b348f069274` 的 `drivers/ub/urma/hw/udma/`。这一个内核快照无法代替两台现场机器各自的模块、固件与设备规格。DS 的 B089 兼容分支和主线兼容分支也不代表运行时 provider 版本。

| 真实调用或字段 | B089 行号 | B131 行号 | 可以确认的语义 |
|---|---:|---:|---|
| `lib/urma/core/include/urma_types.h`，JFS 与 WR flag | 505–506、1022–1033 | 512–513、1048–1057 | `outorder_comp`、`order_type` 为队列设置。`place_order` 控制放置，`comp_order` 控制与前项的完成顺序，`fence` 约束前序 READ 和原子操作，`complete_enable` 只控制本地通知 |
| `lib/urma/core/urma_cmd.c`，Jetty 绑定 | 1902–1928 | 1901–1927 | 发送使用 `jfs_cfg.jfc`，共享接收队列使用 `shared.jfc` 或 JFR 的 JFC。分开绑定是 API 支持的资源配置 |
| `hw/udma/udma_u_jfs.c`，构造与提交 | 841、897–945 | 952、1009–1057 | 写入 WR flag 和每个基本块的 `wrid`，推进 SQ PI。链中失败可返回 `bad_wr`，已接受前缀仍可在屏障后触发门铃 |
| `hw/udma/udma_u_jfc.c`，发送完成 | 632–667 | 711–746 | 从 CQE 定位 SQ，解析本项状态，按 `entry_idx` 找到对应 `wrid` 并推进 SQ CI。没有为跳过的各项合成状态 |
| 同文件，轮询 | 723–768 | 802–847 | 根据 owner 判断有效性，设备读屏障后消费 CQE，批量写回 CQ CI。某条记录解析失败可返回负值，即使本次已消费前面若干项 |
| `hw/udma/udma_u_jetty.c`，`udma_u_flush_jetty` | 610–632 | 626–648 | `flush_flag` 未置位直接返回 0。置位后在 SQ 上从 CI 走到 PI，最多处理指定条数 |
| `hw/udma/udma_u_jfs.c`，`fill_cr_by_wqe_ctl` 与 `udma_u_flush_sq` | 1065–1118 | 1177–1230 | 从剩余 WQE 复原 `user_ctx`，实际报告 `URMA_CR_WR_UNHANDLED`，按 WQEBB 数前进 |
| `tools/urma_perftest/perftest_run_test.c` | 722、1834–1835 | 794、2005–2006 | 按 `cq_mod` 设置完成请求并增加逻辑完成计数。基准采用的计数规则不构成异常传播契约 |

两版 provider 的 `udma_u_common.h` 第 272–273 或 296–297 行分别使用 `dmb st` 和 `dmb ld`。它们保证规定的内存访问顺序，不能把失败的 DMA 变成成功。内核 `udma_jetty.c:171–189` 分别写入 `tx_jfcn`、`rx_jfcn` 和队列 `cmp_odr`。`udma_jfs.c:1447–1478` 分开编码 CQE、放置、栅栏和完成顺序。这是内核发包代码的交叉核对，正常用户态 post 直接写 SQ。

### 2.2 从一次部分提交看错误与回收

假设同一物理 SQ 的四项 READ 依次记为 r0、r1、r2、r3，仅 r3 要求通知。

| 观察结果 | 能确认的事项 | DS 可以做的操作 |
|---|---|---|
| post 返回错误，`bad_wr == &r2`，且 provider 已确认使用原始数组返回首个未接收项 | r0、r1 可能在途，r3 未提交，不会有正常组尾 | 停止本组后续提交，撤销未收项。已接收范围保留至逐项终态或明确排空，不能再等 r3 |
| post 失败，`bad_wr` 缺失或指向内部复制对象 | 无法识别原数组的接收前缀 | 保守保留整段可能在途的资源。禁止无条件重投到另一设备 |
| 收到 r3 成功 | provider 回收 SQ 至相应位置，返回 r3 的状态 | 只有满足下节完整契约才能把成功扩展到 r0…r2。不能只把成功位左移或填满 |
| 返回某 WR 错误、poll 负值或超时 | 错误的 WR 或本次轮询不可用，其余项还可能在途 | 阻止发布，停止向受影响队列补发，保留源授权、目标窗口、连接和代际。poll 无结果或超时不能证明停写 |
| 收到 `WR_FLUSH_ERR_DONE` | 队列生命周期事件，`user_ctx` 无效 | 由本地队列身份处理错误状态，绝不能按该值完成或释放某一用户请求 |
| `urma_flush_jetty` 返回未处理项 | 能按记录核对未执行的 WR | 记为失败，核对已接收集合及所有终态。一次返回 0 无法单独证明排空 |

`lib/urma/core/include/urma_opcode.h` 的 `urma_cr_status` 区分 `WR_FLUSH_ERR`（硬件处理过）、`WR_UNHANDLED`（未处理）和 `WR_FLUSH_ERR_DONE`、`WR_SUSPEND_DONE`（合成事件）。两版 `urma_api.h:588–597` 的 flush 注释概括为 FLUSH_ERR，具体实现返回 UNHANDLED。后者和前者都不能记为成功。内核 `udma_jetty.c:1426–1448` 同样先判断 flush 标记。销毁 Jetty 时，provider 还会清理 JFC 内属于该 Jetty 的 CQE，见 B089 `udma_u_jetty.c:320–334`、`udma_u_jfc.c:925–976`。先销毁再等每个用户态 CR 可能永远等不到。清理会搬动同 JFC 的其他 CQE，不能仅凭“一个 poller”关闭锁。

### 2.3 何时可以把尾成功用作整组成功

把一次 batch 按**实际 SQ 与队列代际**分组。令 `G` 为计划内一组 READ，`accepted(G)` 为提供方明确接受的范围。要用一条尾成功替代逐项成功，必须证明以下推论。

```text
full_post(G) && terminal_success(tail(G)) && no_unresolved_error(G)
    => for every r in G: success(r) && visible(r.dst) && no_later_dma(r.dst)
```

这里的 `no_unresolved_error` 要有明确的观测边界。单次 poll 没有报错、下一次 poll 返回空、若干次窗口内容相同，都不足以证明此前没有遗漏或延迟报告的错误。对本项目，下面各项同时成立，才足以启用组尾协议。其他硬件若直接提供逐组状态，也可用等价的硬件保证满足这些条件。

1. **归属可证明。** 所有覆盖项属于同一有序完成域，尾序号、代际、方向和 Jetty 能唯一对应当前组。若跨 SQ、跨设备或发生迁移，每个完成域必须有独立确认。独占 SQ 是裸实验的简化条件，共享 SQ 则必须额外证明多提交者间的实际顺序和状态归属。
2. **提交边界可证明。** 每个 post 完整成功并包含合法尾项。对跨多次 post 的组要跟踪累计接受范围。部分提交和未知前缀另行隔离回收。
3. **成功与可见性可证明。** 规格保证所有前项数据在确认时对指定消费者可见，并保证任一前项出错会使尾项失败，或错误必在接受尾成功前可见且已处理。若依赖独立错误队列，必须另有与尾项关联的同步边界。单靠软件位域没有这项保证。
4. **回收可证明。** provider 与 DS 都能按实际 WR 和 WQEBB 归还一次且仅一次的额度，处理残留错误、重发、乱序、过期 CQE 及无尾项的前缀。为故障时的额外完成保留容量。任何无法证明已停写的区间都不能重用。
5. **消费者可证明。** 所有参与组成功后再发布整个 batch。CPU 栅栏、跨线程发布、GPU 流顺序和 GPU 对目标窗口的使用期分别处理。源租约至少覆盖最后一次可能的 READ，目标槽还要等 GPU 消费结束。

缺少的是第 3 项中可核验的失败传播保证，以及共享路径的完整回收协议。现有证据也没有证明硬件一定会静默丢错。两种说法均超出源码能说明的范围。

### 2.4 bonding 版本差异

- B089 的 `lib/urma/bond/bondp_datapath.c:289–384,777–869` 在多设备模式逐 WR 选路、复制、替换 `user_ctx`、维护引用，成功或失败时根据各自记录处理。不同 WR 可以落到不同物理 SQ。
- B131 的同文件 `545–784,1443–1624` 先为一批选择路径，但仍逐 WR 分配条目、保存原始上下文、处理重试和释放。故障可改走其他路径。仅一次选路不能推出单个尾 CR 可以回收整批内部条目。
- 单设备分支走 `bondp_post_send_wr_no_store`。它与裸 UDMA 的对象转换和提交错误定位仍需分别确认。DS 当前对整个 bonding 模式禁用有序试验，不把以上判断外推到每种实现的硬件能力。

## 3. KVAF 的两个实现不能混为一种顺序配置

源码版本为 `kvaf_boostkit@7209193b381`。详细调度参数见 [950DT 复核](bw12-kvaf.md)。

| 项目 | CPU Pull | AIV Direct |
|---|---|---|
| 调用点 | `runtime/src/cpu_pull_urma.cc:443–580` | `access_operator/algorithms/get/direct/urma_aiv/kernel/execute_batch_get_aiv.asc:302–349,483–503,546–579,739–811` |
| 提交 | 每 SQ 每波最多 1024 WR，按实际深度收缩，每 32 项断链。先发所有活跃 SQ，再轮询 | 每次最多 128 项，按 Jetty 轮转。描述符双缓冲与最多两组在途分别管理 |
| 信号 | 每 SQ 每波仅最后一项，所有 WR 设 `comp_order=1`，内部 RELAX，尾 STRONG，多项尾加 `fence=1` | 每组每条参与 SQ 仅最后一批的最后一项。首字置 bit18、bit20，尾置 bit21，尾部放置位取 2，其他取 1。没有置 bit19 |
| 回收 | 检查 CR 的状态、方向与 `q.pending`，所有队列完成才进入下一波。多项错误进入 `InDoubt`，单条探测有单独的恢复限制 | 最老组逐 SQ 检查 owner、status、sub_status，推进 CQ CI 并写 CQ 门铃。若失败且有未决组，队列标为 `poisoned`，禁止重放复用 |

按本地 UDMA 内核 `udma_jfs.h:91–96` 的编码，bit18、19、20、21 分别为 `comp_order`、`fence`、`se`、`cqe`。不能把 bit20 说成 READ 栅栏，也不能凭同一份主机位图推断 950DT 的固件保证。当前 [CPU 探针](../pd-snapshot/urma_sparse_probe.c) 的 `stamp` 按 CPU Pull 配置多项尾 fence，`aiv` 复现的是分组和排空节奏。即使调度相同，指令、描述符生成、通知位与 HBM 目标都可能不同。

## 4. 生产 DS 的可行优化

基线为 DS B089 `72fb0d03d2b` 和主线 `99702c2cdfc`。下列路径相对 `src/datasystem/common/rdma/`。BW13 的 JFC 分片属于新增选项，历史现场数据未覆盖。

```text
UrmaManager::PostNativeReads
  ReadDescriptors::PrepareFixed       complete_enable = 1
  RegisterReadBlock / CreateEvent     user_ctx -> group + WR index
  post_jetty_send_wr / PostReservedWr accepted prefix -> Submitted.count

PollJfcWait -> CheckCompletionRecordStatus
  CR.status / local_id / user_ctx     -> failure handling or success keys
  DispatchBatch -> CompleteMask       -> actual WR bits, per 32-entry route
  CompletionGroup::Success            -> all expected bits, no failure

WaitNativeReads -> UrmaReadRanges      -> drained + dmb oshld
  Session::Quarantine                 <- unresolved DMA or submit exception
  Read reply                          <- status OK, byte count and WR count match
```

- 两版 `native_poll.h::PollOptions::Configure` 拒绝非零 `DS_NATIVE_READ_CHAIN_CQE`。`DS_NATIVE_READ_ORDERED=1` 只对非 bonding 测试顺序开销，保持每项通知。`native_read_wr.h:93`、`urma_manager.cpp::PostNativeReads` 能对应到这些标志。DS Jetty 默认 `multi_path=1`，专用探针的 exclusive 模式要求该位为 0 且关闭乱序完成，测试条件有差异。
- `native_read_routes.h::DispatchBatch` 合并同一轮已观察的成功位。混有失败时改走普通处理，避免先唤醒再处理同批错误。`native_read_plan.h::CompletionGroup` 按 32 项分块累计，最后补齐的一项才使该块完成。收到编号最大的项不会自动补齐未到的低位。BW13 的 `DS_NATIVE_READ_CQE_RUNS=1` 可让 `DispatchRun` 先核对至少 8 个成功 ID 严格连续，再按实际覆盖范围构造位图。中间缺项、乱序、失败或短批走原处理逻辑。新增的 `run_cqes` 计数是该路径处理过的成功候选数，不能记作被省掉的硬件 CQE。
- 两版 `WaitNativeReads` 都保留逐项错误处理。B089 需跟踪发送额度，主线另有发送队列租借和可选的 `PostReservedWr`。失败、部分提交和超时不可由计划数代替实际完成数。`../object_cache/native_read.h` 的 `Read` 在状态未知时隔离目标内存，只有 `drained && stats.completed == stats.wrs` 并通过字节与返回码检查才交付。
- BW13 的 `DS_NATIVE_READ_JFC_SHARDS` 为每个设备安排多个发送完成队列。默认 1，超过 1 时要求非 bonding、非事件模式，分片数不得超过发送队列数。B089 按发送 lane 选择，主线在创建发送 Jetty 时分配。JFC 身份决定由谁 poll，`user_ctx`、队列和代际决定谁能回收。接收绑定保留原 JFC，分片不改变每个 READ 的状态检查。B089 的多 Jetty 共用同一份 `nativeJfcCredits_`，上限仍按一个 JFC 实际深度的 3/4 计算。主线的 `CompleteActiveSendLane` 仍逐条获取 `activeSendLaneMutex_`。应先测分片对轮询、额度和锁等待的实际影响，再决定是否增加线程。
- 内核 `udma_main.c:49,1838–1839` 参考默认开启 JFC 共享。`udma_jfc.c:1926–1961` 在关闭共享且设备启用 `no_share_jfc_en` 时禁止同一 Jetty 收发使用同一 JFC。若现场受限，记录内核及实际创建结果，不能把失败当作无流量或擅改系统参数。若需要完全分离收发，所有 Jetty 和共享 JFR 都需匹配，不能仅迁移部分发送队列。

## 5. 验收与否决条件

先在两端核对运行库、provider、模块和实际 Jetty 配置。记录传输模式、`outorder_comp`、`multi_path`、发送和接收 JFC 的身份及深度、每条 SQ 的深度、绑定 CPU 和 NUMA。`DS_URMA_POLL_CPUS` 以 `shard * rails + rail` 编号。`spin=1` 以整个管理器的未完成事件判断是否忙等，空闲分片也会跟着转。`spin=2` 的原生 READ 在 post 后唤醒对应的分片。发送队列总预算和 JFC 容量分别计算。一个物理端口、一条 SQ 和一个 JFC 之间没有固定的一一对应关系。

| 试验 | 唯一变化 | 必须核对 |
|---|---|---|
| 专用裸口，每项通知与组尾通知 | 保持顺序位、链长、组宽、SQ、线程和数据集不变，切换通知 | 每 SQ 实收 CR、全量目标行和保护区、残留 CQE、完整退出。组尾期望数按所有组的实际参与 SQ 数求和 |
| 专用裸口，有序逐项与默认逐项 | 只改变完成顺序与尾部放置、栅栏组合 | 排除保序带来的额外等待。固定源池与轮换工作集分组报告 |
| DS 同一 Client 单 batch | 固定 Jetty 和总预算，依次改变 poll 批量、JFC 数和线程绑定 | 每 JFC 实收数及错误数、每 SQ 在途与停发时长、poll 线程 CPU、空轮询率、成功字节、p50/p99。分片后先验证各队列都有真实分流 |
| 故障与回收 | 先用 mock 注入第一个、中间和末项故障，模拟 post 前缀、延迟错误、poll 部分消费后失败、无效 flush 上下文与超时 | 不发布错误结果，不提前复用，不双重回收。多 SQ 中任何参与 SQ 失败都屏蔽整批。只在获准的专用环境做设备故障测试 |

单独观察 `udma_u_post_one_wr`、`udma_u_poll_jfc`、`CheckCompletionRecordStatus`、`DispatchBatch` 和等待线程。perf/SPE 分开提交核、轮询核及其访存热点，调度跟踪确认唤醒和抢占。空轮询和 CPU ns/WR 可能随尾通知增加，尤其是固定自旋等待最慢 SQ 时。先用无插桩配对复测确认吞吐和 p99，再解释剖析数据。若优化只减少计数而未降低关键路径耗时，保留原配置。

**生产准入仍要求设备和 provider 明确的顺序、错误传播与停写契约。** 专用裸口实验、全量正确性检查、厂商基准和 KVAF 的成功案例都能验证具体负载，无法单独证明所有故障顺序。
