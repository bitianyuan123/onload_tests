# HiSparse R4　减少历史写入、合并换入并定位周期慢层

2026-12-16　[现场执行任务](residency-r4-field.md) · [R2 逐轮复算](residency-r2-evidence.md) · [R3 增量写回](residency-r3-incremental.md) · [整体架构](../hisparse-rh2d-design.html) · [布局与引用](../hisparse-rh2d-layout-atlas.html)

## 1　需求与证据

先按一次请求的发生顺序区分三项成本。R2 保留集的远端 staged 组使用 32 个请求、每请求 512 KiB 历史、80 步、4 层、batch=4。历史只写一次，没有增量行。其 47.71 s 发布中 32.58 s 属于写元数据。活跃 decode 中 73.08% 用在换入。诊断组四条路径都有持续约 11 ms 的慢层，连续慢层合为一簇，首个慢层结束时刻相差约 270–276 ms。间隔、单层时长、ITL 是三个不同的量。原测量没能证明调度、GPU 或某个驱动导致周期，不能据此改内核或放宽完成语义。

| 目标 | 先减少的工作 | 在什么情况下接受 |
|---|---|---|
| 缩短生命周期 | 私有历史的独立回执键、Python 与 C++ 往返、前台满页等待和重复复制 | owner、可见性、重试、回收全通过。看整轮及含关闭的 token/s、服务 CPU 和峰值，单列准入等待与退出排空 |
| 提高持续 decode 吞吐 | 多请求分散 GET、命中打断批次、小块打包失败、重复建事件和同步 | 相同选择轨迹、批调度、payload 与结束封存状态。观察稳态 ITL、不同批间隔、真 miss 换入和 CPU |
| 解释共同长尾 | 逐层创建索引、提交、等待、空任务、诊断本身的扰动 | 先在 HBM 和无 DS 探针复现，再与 GPU 时间、线程排队、GC、限流和访存证据对齐。禁止删除慢样本后报收益 |

R4 在原有开关之上增加候选实现。新协议、后台封存、借用、冷热重排、分段拷贝、事件复用和改变同步边界均需显式启用。常规路径也有单段拷贝简化、全命中空任务跳过和错误处理修正。旧版本与新版本默认运行仍需 A/A。

## 2　实现思路与时序

~~~mermaid
sequenceDiagram
    participant F as 推理框架与回放调度
    participant G as GPU 热槽与消费流
    participant A as 本机有界缓存与私有尾页
    participant S as DataSystem SDK
    participant B as 固定 owner
    F->>S: 一次准入，检查共享前缀并写缺少的历史
    S->>B: 私有 intent NX 和读回，按内容寻址写 payload
    B-->>S: 确认后返回 ObjectRef
    loop 每步每层
        F->>F: 收取已完成封页，锁定 HBM 命中，只规划真实 miss
        F->>A: 查询私有尾页和本机槽
        par 目的区间互斥
            A->>G: 已命中槽合批 H2D，暂持租约
        and 冷页需求
            F->>S: 按作用域批读或向 provider 提交
            B-->>A: staged 读取或双注册直接填槽
            A->>G: staged 选行搬运
            B-->>G: required 冷行直写，单独验证可见性
        end
        G-->>F: 全部所需行确认，才允许 attention
        G->>A: 仅增量行，等 D2H 完成后更新私有位图
        opt 独占私有页首次写满
            A->>S: 冻结字节、预留窗口、后台提交
            S->>B: 远端确认与冲突检查
            S-->>F: 前台收取回执并替换页引用
        end
    end
    F->>S: 共享、交接或释放前排空，最后退役对象
~~~

图把可选路线放在同一视图中。一次冷读按配置走 staged 或 required。R4 回放装入的是私有合成历史，真实框架共享前缀仍沿用全页发布。硬件上是否实际重叠需要用同一时钟的事件和吞吐试验确认。

## 3　实现设计与接口

### DataSystem 的固定 owner 与私有提交

| 调用和开关 | 输入与处理 | 输出与约束 |
|---|---|---|
| `private_request()` 和 `HISPARSE_PRIVATE_DATA_RECEIPT=1` | 新建的非 durable 私有请求选择带版本标记的独立命名空间。构造包含操作 ID、大小、摘要和内容键的意图，NX 写入后逐条读回比对，再 NX 写 payload | 数据写成功才返回引用。省去单独的 receipt SET 和校验 GET。相同操作 ID 改写内容必须冲突。已存在请求按自身版本恢复，公共对象、持久化请求和 manifest 走原协议 |
| `query_commit(op_id)`、交接核对 | 从 owner 读取并核对 intent，检查内容键的目录大小和非空位置。已传 `expected_owner_id` 时要求实测目录 ID 在位置集合内 | 无数据不能确认。真正读取时仍校验内容摘要。位置校验本身不验证字节。重连端必须理解新格式，回滚前先排空该格式请求 |
| `KVClient.set_immutable_batch(entries, durable=...)` 和 `HISPARSE_NATIVE_NX_BATCH=1` | 1 至 256 项，各键不同。稳定输入缓冲区后原生绑定释放 GIL，逐键调用固定 owner 的 NX，逐项返回状态。发布池可并行处理不同组 | 降低跨语言调用次数。仍是逐键 RPC，无批原子性。旧绑定在提交前可回退，矩阵若声明此能力却没有执行则拒收。部分失败后先回收在途工作，按原 ID 和原内容核对 |
| `private.store.scope_write_snapshot()` | 开启 profile 后首次调用开始累计该私有句柄的成功写阶段。每次历史写入前后取差 | 按请求累加历史，再从会话合计中分出新增写。并发准入也能拆开。旧 SDK 只在没有后台发布与封页时做全局相减 |
| `begin_sealed_write(op_id, payload)` | 借用冻结、非空、只读连续字节视图，保留窗口及活动操作，禁止任何别名写入 | 返回相同的 WriteLease。提交成功或中止后才释放。只用于可丢弃私有尾页。省去应用到 SDK 窗口的一次复制，后续网络及框架复制另计 |

按 R2 的 4,096 个对象、128 个组推算，若均满足私有新协议，逻辑 SET 键数 12,288 → 8,192，批量核验 GET 256 → 128。该推算不含失败、定位和释放，不能等比换算时延。写阶段统计 `write_{intent,data,receipt}_set_{keys,calls,ns}`、`write_{intent,receipt}_verify_{calls,ns}`、`write_metadata_prepare_ns`、`write_queue_ns`、`write_task_ns`。线程任务时间可以重叠，不能同发布墙钟相加。写入失败要检查 `write_failed_groups`。物理 RPC 需用 worker 侧计数验证。

### 框架的异步封页

[私有尾页](../../hisparse_onload/private_tail.py)把待写行转为有效位图。[写流水线](../../hisparse_onload/write_pipeline.py)处理同一批独立 D2H 和提交。[后台封页](../../hisparse_onload/async_seal.py)仅将已完成 D2H 的满页 commit 移到后续步骤并行。前台可继续读冻结副本，后台线程不能改页表。

~~~mermaid
stateDiagram-v2
    [*] --> Partial: 本机私有页
    Partial --> Partial: 仅追加有效行
    Partial --> Frozen: 独占并写满，D2H 已完成
    Frozen --> Pending: 窗口及队列有配额
    Pending --> Pending: 消费者读取只读副本
    Frozen --> Confirmed: 大页同步提交
    Pending --> Confirmed: 前台收取匹配回执
    Pending --> Failed: 提交失败或无法确认
    Confirmed --> Retired: 用户引用归零
    Failed --> Retired: 屏蔽后续访问，已提交任务排空
    Partial --> Retired: 可丢弃请求结束
~~~

- vLLM 的 `SourceLayer.mirror` 仅在已有私有尾页、users=1、增量行与已写位图无交集且首次写满时进入。用新 owner 承接完整页。前台回执替换 Page.ref，clone 共享 Page 时不会复制未确认引用。share、最后使用者回收和 shutdown 有排空边界。多层关闭逐一清理。
- SGLang 的 `_write_rows` 仅对普通 decode 开启，排除共享前缀、PD 交接和 direct_ready。每个 kv 层独立提交，`_apply_plan` 前台收取，按 (layer,page) 替换。请求退出先排空再释放。没有增加 HiCache 工厂。
- 配置 `HISPARSE_PRIVATE_TAIL_BYTES` 后，`HISPARSE_ASYNC_SEAL_DEPTH` 可选 0、1、2、4、8、16、32、64，默认 0。线程数 `HISPARSE_ASYNC_SEAL_WORKERS` 为 1、2、4。队列共享且有界，未确认的窗口计费不超过窗口四分之一，单页超过上限走同步。队列满时收取已完成项再等待。小预算仍可能导致尾页绕过，释放任一请求会保守排空共享队列。关注 `seal_submitted/confirmed/inline/peak`、`seal_enqueue_ns`、`seal_commit_ns`、`seal_wait_ns`、`seal_poll_ns` 和 `seal_release_ns`。前台 poll 计入写回，退出排空计入生命周期。
- `HISPARSE_SEAL_BORROW=1` 省去封存复制。用 `seal_borrowed_bytes` 和 `seal_copy_bytes` 核实。旧 SDK 使用复制，严格矩阵拒绝把回退记为借用。回执丢失要同时匹配 op_id、大小与 SHA-256。提交或安装失败后禁止继续消费，排空其余提交再清理。DMA 完成不明继续隔离，不能释放或重用。
- 本地可见、远端已封存、跨请求已发布分别记账。可丢弃尾页或尚未确认的满页在进程故障时可能丢失。要求每步远端确认、持久化、严格恢复或 GPU 直写的场景保留对应同步边界。

### 冷热读取与完成通知

[混合读取](../../hisparse_onload/cache_overlap.py)接收同一传输域的 `(transfer, request_id, (ref, dst, src_layout, dst_layout, pairs))`。先按 tensor 视图起点和物理字节区间检查目的重叠。不同设备、空计划、重叠或超过 4,096 段时保留原顺序。只重排目标互不重叠的组，先对缓存命中提交合批 H2D，再处理冷页，最后等热页完成。冷读报错也要等待已提交的热读，完成状态不明时同时隔离源租约和目的张量。CPU 后端同步执行。

| 配置 | 实际动作 | 对照与观测 |
|---|---|---|
| `HISPARSE_CACHE_OVERLAP=1`，有本机缓存且 group lookahead 关闭 | 命中和缺失只分类一次，挂起预取按需会合。copy 方式的冷页可以跨热页批读。dualreg 按原填槽协议，required 仍由 provider 传输冷行 | 检查 `cache_mixed_groups`、`cache_hot_deferred_groups`、`cache_range_check_ns`、`cache_cold_service_ns`、`cache_hot_wait_ns` 和 `cache_ordered_groups`。延期等待只证明提交顺序 |
| `HISPARSE_SCOPED_READS=1` | 利用共享 SDK 会话跨请求合并 GET，逐项校验，在各自私有作用域准入。支持无缓存或上述 copy 组合。不同会话、dualreg、required 不能跨域合并 | 对比 `read_native_keys/calls`、校验、窗口拆分、`read_scoped_batches/pages`。并行任务每组尽量至少两个请求，batch=4 时开 4 线程也可能只有两组 |
| `HISPARSE_PACK_READS=1` 与 `HISPARSE_PACK_MAX_COPIES=0..64` | 目标连续时一次 H2D。多段在正阈值内时提交多次 H2D 共用一次完成事件。其余尝试原生 scatter，缺符号等原因在提交前回退。已提交失败必须排空 | [打包探针](../../onload_tests/pack_probe.py)检查符号、实载库摘要、带孔目的和哨兵。看 runs 分桶、H2D 次数、fences、payload、准备与等待时间。回退按设备、目的、空、重叠、payload、描述符、符号、配额和分配失败分开 |
| `HISPARSE_PACK_REUSE_BYTES` 和 `HISPARSE_REUSE_EVENTS=1` | 前者按设备、流和 scatter 类型复用 pinned 缓冲、可选设备缓冲及其事件。后者复用普通 staging、映射、热槽及并行读取就绪事件 | 空闲缓存受进程 pinned 配额和槽数上限约束。活跃缓冲单独计费，设备内存另计。确认后才回池，清空时旧代不得归还。查 reuse 命中、驱逐、event、退出 idle 和进程峰值 |
| `HISPARSE_REPLAY_COMPLETED_READS=1` | 仅在回放的并行 staged 读任务已实际完成至少一页且 PageTransfer 已等待所有事件时，省去工作流末尾的重复同步 | 对照 `read_worker_saved_drains/drains/reused_events/avoided_jobs`。空任务、异常、框架 pinned 和 required 不放宽完成边界 |

R2 优化组合的单轮 368 个打包批次和 936 个回退批次中没有记录到 scatter，回退占尝试的 71.78%。它不能解释为 71.78% 的 GET 失败。按种子 86243 做 CPU 目标区间重放，单线程 1、2、3、4、5 段分别 368、839、89、7、4 批，总计 1,307。2 段可覆盖 1,207 批，4 段可覆盖 1,303 批。双线程本次为 369、838、89、7、4 批。两组选择字节均为 12,788,480。该结果只描述布局。CUDA 库、实际配额、预取完成顺序及 scatter 成本均须实机确认。

### 同步与长尾观测

[回放](../../onload_tests/replay_kv.py)在单层边界默认完成 attention。全命中不再派发空工作和录制空依赖。可用 `HISPARSE_REPLAY_FENCE_LAYERS=2/4/8` 对照 1，轮换索引缓冲，最迟在本批末层、请求或流变化、释放和关闭前排空，检查轮仍逐层校验。D2H、索引上传或显式依赖可能提前形成等待。合并等待组只比较完整批间隔、端到端 ITL 和 CPU，不能用单层提交时长代表 GPU 执行时长。CUDA Graph 仅在独立微基准上验证，不支持把动态取数直接捕获进图。

| 观测范围 | 入口 | 解读边界 |
|---|---|---|
| 回放批层 | `--diagnostic` 加 `HISPARSE_REPLAY_OBSERVE_EVERY=N`，默认 0。N=1 全取，较大值按组轮换采样相位 | 主线程与进程 CPU、上下文切换、GC、线程队列与等待。CUDA Events 在已有同步边界取值，延期层标 skipped。CPU 提交时间、GPU 流上区间、主线程等待与并行任务之和可重叠 |
| 调度与压力 | `residency_matrix run --diagnostic --system-interval-ms 20` 以子进程实际 PID 采样，默认关 | 最多 16 个线程，字段有缺失时保持缺测，4096 个区间后合并。主线程运行与 runqueue、worker 等待、cgroup throttle、主机与组 PSI 均按同一单调时钟解释。采样器在父进程，另列自身 CPU |
| 同一进程的对照 | [attention_probe](../../onload_tests/attention_probe.py) 轮换 host、pinned、device、selected，区分 gather 和完整 attention | 固定形状、合成输入，支持事件、批等待和静态图。GPU 流上事件可包含主机投递间隙，需要时间线佐证。不能把探针结果外推成模型 TPOT |
| 归因 | [residency_breakdown](../../onload_tests/residency_breakdown.py) 先验全部轮次，再分析 r1 | 预热后最慢 1% 批层与其余层配对。另按 R2 全轮严格大于 10 ms 聚类，输出间隔与 270±15 ms 命中个数。调度按窗口内是否有慢层结束归组，按窗口比较，不把整个窗口的等待分摊给某一层 |

Arm v9 上先限制并发并记录实际排队，再尝试跨核扩展。保持提交线程与设备、内存 NUMA 归属一致，隔离 observer、IRQ、CQ 和发布线程并比较不绑定组。热路径用有界任务和已有完成事件。没有新增每行忙轮询或跨核原子计数。需要调整 CQ 时先复核现有 WR 链、SGE 合并、CQ 批取和事件模式，按固定总深度测量。未知 provider 完成契约下不能少发完成、提前返还信用或解锁目标区间。没有改动内核、驱动或实机亲和设置。

## 4　验证、发布和限制

两套基线共同使用 onload_tests、vLLM 和 SGLang 的 `codex/rh2d-multirail`。vLLM 为 `81ac44df38`，SGLang 为 `f561e12059`。DataSystem 现场 B089 分支 `codex/rh2d-multirail-b089` 含 `7ca75a730`、`1ce04e7cf`，主线 `codex/rh2d-multirail-mainline` 含 `da6fcacb0`、`81013ec73`。两个版本均局部编译并重链原生绑定，复用对应 CPU worker。新原生入口需要现场重新构建对应的客户端绑定。

[可重跑的 CPU 验证](../../onload_tests/residency_smoke.py)在两版本各用 etcd 和两个真实 worker，分别测消费端本地 owner 和另一 worker。4 请求、每请求 8 行历史、8 步、2 层、split-kv、每页 4 行、窗口移动、batch=4、2 个读线程。基准也启用私有尾页。结果在两种 owner 配置和两版 SDK 一致。

| 每轮 | 同步封页对照 | 新协议、原生聚批、跨作用域读与借用封页 |
|---|---:|---:|
| 验证 attention 输出 / 验证新增行 | 64 / 64 | 64 / 64 |
| 历史对象 / decode 提交 | 32 / 32 | 32 / 32 |
| 写 SET 键 / 原生批入口调用 | 192 / 0 | 128 / 32 |
| SDK 原生读调用 / 选择字节 | 16 / 2,816 | 8 / 2,816 |
| 后台封页确认 / 借用字节 | 0 / 0 | 32 / 2,048 |
| 结束窗口与未封存字节 | 0 / 0 | 0 / 0 |

另用 CPU fixture 同时开后台准入、跨作用域读和借用封页，8 请求 × 24 步 × 4 层，验证 768 个输出和新增行。历史与增量的数据键分别为 512 和 384，384 次封页确认，借用 98,304 B。20 ms 系统采样得到 123 个区间，覆盖 192/192 个批层，采样器 CPU 约 52.4 ms。此轮用于检查观测关联，不计入性能排名。

两套 SDK 各执行共享测试 515 项，503 通过，12 项需 CUDA。阶段一 mock 16 项、SGLang 37 项、vLLM 完整依赖 23 项均通过。vLLM 轻量依赖跳过的两项已在完整环境覆盖。SDK 分别通过 66 和 65 项。R2 全取归档重新核对 140 轮、148 个来源、28,960 个样本。数据安全要求见[归档说明](field-archive.md)。

上述结果能证明操作次数变化、失败处理与 CPU 功能。GPU 加速、URMA 实际流量、双口直写、SGLang 同进程 CUDA、超长上下文容量收益以及模型 TTFT/TPOT 仍需现场验证。没有实测支持将这些候选默认打开。
