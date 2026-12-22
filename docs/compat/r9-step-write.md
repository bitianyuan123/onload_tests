# R9 私有 KV 的逐步确认、增量写入和异步退役

> 本文保留原版本的验证范围。新一轮请使用 [v10 现场任务](r9-v10-field.md)和[多请求 READ 设计](r9-read-fusion.md)。

[现场任务](r9-v9-field.md) · [R9 v8 实测复核](r9-v8-return.md) · [Lab V9 实测复核](r9-lab-v9-evidence.md) · [封页基线](r9-seal-evidence.md) · [持续 READ 协议](r9-private-decode-read.md)

## 1　需求与取舍

**目标是每次追加都能被下一步读到，保留此前已确认的所有行。** 当前落点为 R9 共享传输库、B089 和新版 DataSystem Python SDK，以及使用实际 SDK、可切换真实传输的持续 decode 回放。共享前缀仍按完整页发布。新写法只用于单写者、非持久化、请求私有的数据，默认关闭。未改变 vLLM、SGLang 的调度、模型计算、分布式迁移及公开 manifest 契约。

三个实验的分母不同。R9 seal 的约 295.858 ms 是 4 请求 × 4 层同时满页相对普通步的差值。Lab V9 远端同步增量约 293.113 ms 是单层 128 步中 32 次更新的总和。R9 v8 的 63.32 ms 是 240 个稳态活跃批的 p95。混合三者会对瓶颈做出错误排序。

| 证据 | 实现决策 | 仍需证伪 |
|---|---|---|
| Lab 中同步更新一轮回读基页 33.805 ms、元数据 101.596 ms、确认 25.000 ms，剩余 132.712 ms 未拆 | 不可变增量只写新增 KV，普通 D1 与内容绑定 D1 同步确认，按作用域批查丢失回执 | 小对象导致更多 NX、SHM 分配、注册、授权、销毁，可能抵消节省的字节 |
| Lab 的异步 put 和 discard 共享 Future，旧对象退役工作量 77.811 ms | 新数据完成条件和旧数据回收队列分离，计入后台工作、前台背压和生命周期 | Worker 并发、SDK 锁、内存高水位可能将等待转移到准入 |
| v8 的 A READ 直达 GPU 相比 A READ 到主存，全程约 1.10 倍、稳态约 1.34 倍，p95 约 4.01 倍 | 验收读路径后优先定位批尾。保留逐请求、限宽和全合并，观测 READ 授权与封页相位 | join 前后 sealed 字节不同。慢批可能来自满页、授权、CUDA 等待或调度 |
| GPU READ 的准备累计 0.648 s、传输累计 0.260 s，另有报告称发布 8.86 s、换入 0.81 s | 拆开历史建立、步内新增、读取和销毁。授权可按层组提前做，也可到步尾集中做 | 现场没有足够时间戳把这些累计值还原成互斥阻塞时间 |

更新次数按实际到达的新 KV 行计。Lab 的 C4 可每四个原始 token 产生一次，R9 growing 回放每个逻辑步、每层产生一行。需要相同的逻辑行频率才能横向比较。

| 策略 | 下一步可读源 | DataSystem 确认时点 | 适用范围 |
|---|---|---|---|
| 分页 CoW | 已确认的新页版本 | 每次改写后，可能读旧页和重写全页 | staged 同语义基线 |
| g4d1 | 私有尾页或已封存页 | 写满后异步提交，结束时可能仍有未封尾页 | 允许本机独占尾页的性能参照 |
| step delta | 已确认的增量对象与历史页 | 每个逻辑步结束前，全部组回执和所需 READ 授权就绪 | staged、packed、B WRITE、A READ 到主存或 GPU、本地 DS |

## 2　架构与数据流

```text
                     同一批活跃请求
                      q0   q1   q2
                       │    │    │
层 0..G−1   KV 行 ──► pack[batch, part, G, bytes] ─► CUDA event
层 G..2G−1  KV 行 ──► 下一槽                         │
                                                   ▼
                              D2H stream ─► pinned ring
                                                   │
                  scope(q) × part ◄── 只读连续切片 ──┘
                          │
                          ▼
                 commit_sealed_batch ──► 确认每个 ObjectRef
                          │
                可选 prepare_scoped ──► B 的 lease / A 的 ticket
                          │
所有层完成 ────────────────► step ACK ──► journal[q][step][group][part]
                                              │
下一步 miss ─── 历史页或 journal ──────────────┤
                                              ▼
                 staged / B WRITE / A READ ─► HBM ─► attention
```

| 组件与入口 | 输入 | 处理 | 输出及约束 |
|---|---|---|---|
| [Incremental.admit / layer_with_diagnostics](../../onload_tests/growing_replay.py) | 请求私有 scope、相同调度批、层号和新增 KV | 先完成旧行读取与 attention，再把本层新增行交给 writer | 每个有效步只追加一次。回放预生成每步张量，未测真实模型产出延迟 |
| [StepWriter.append](../../hisparse_onload/step_delta.py) | layer、每请求 (journal, expected_step, contiguous_tensor) | 校验步号、无重复 scope、层序和批内成员。收集当前组，复用在途槽。单请求直接 copy，多请求 stack | 非末层返回 0。末层返回本批确认对象数，调用者此时才能发 token |
| SDK begin_sealed_write / begin_bound_write | logical_op、只读 memoryview | 借用槽位并登记真实 lease.op_id。写者保证到确认结束不改底层存储 | 每请求、每组、每片独立租约，登记不代表对象存在 |
| [批提交](../../hisparse_onload/async_seal.py) | 同一提交域的租约，最多 256 个 | SDK 做 NX、验证。异常按 scope 调 query_commits 对账，旧 SDK 可逐项查 | 顺序对应的 ObjectRef。缺一项、错长度、错摘要或错 scope 均拒绝发布 |
| [私有 READ 控制](../../hisparse_onload/private_read.py) | scope、实际 op_id、key、size、digest | B 授权作用域，普通对象批查记录，绑定对象重建期望身份。校验实际位置、租约与映射 | A 安装分段和票据，成功后可多次读。已有对象无需每步查询目录 |
| StepJournal.items | step、layer、dst、slot | 选组、计算组内偏移，按 part 生成源和目的 RowLayout | (ref, dst, src_layout, dst_layout, pairs)，复用原读算子和传输协议 |
| [PrivateRetirement](../../hisparse_onload/retirement.py) | 已解除引用的旧 ref 或已排空的 scope | 同一作用域批删，最后处理该 scope 的关闭，wait/notify 休眠，按字节与任务数背压 | 完成计数、关闭 future、失败隔离。队列持有所有资源直至确认 |

### 地址与写放大

历史仍按 `page, off = divmod(p, page_rows)`。新增行使用 `step = p - context_rows` 和 `group, row = divmod(layer, G)`。组内实际层数 n 包含不满组。R 为逻辑行宽，P 为角色分片数，S=R/P。一次 D2H 有 N×n×R 字节。源槽偏移为 `((q*P+part)*n + row)*S`，对象起点为 `(q*P+part)*n*S`，远端对象内偏移为 `row*S`。目的热槽偏移为 `slot*R + part*S`。历史支持线性、带 padding、head-major、plane-major、split-kv。增量使用紧凑线性字节，split-kv 保留两片，末组不传虚空层。

例如 4 请求、4 层、16 行/页、256 B/行、128 步，单片 KV。

| 方案 | 每步新增 | 全程产生的增量对象 | 提交净数据 | 代价 |
|---|---:|---:|---:|---|
| 每次整页 CoW | 4,096 B | 2,048 | 8 MiB | 另有旧页回读与退役 |
| 每步每层一个对象 | 4,096 B | 2,048 | 512 KiB | 对象数不变 |
| 每步四层合一 | 4,096 B | 512 | 512 KiB | 取一层需区间读，整对象获取会产生至多四倍的增量读放大 |
| 按满页封存 | 4,096 B | 128 | 512 KiB | 私有尾页较早可读，远端确认推迟 |

因此精准写入的 1× 指提交 payload 除以新增字节，另计内容确认读回、元数据、协议头、D2H 和底层注册。G 增大改善小对象开销，也会减少可重叠层组。G=L 时只剩一组，不能用该点推断跨层流水有收益。对于 40 层、长生成和高并发，先算 `active * steps * ceil(L/G) * P` 个新增对象，再加历史页、在途退役、journal 和 SDK 版本索引。即使 payload 更小，元数据也可能先到上限。新策略目前没有把多步增量重新压实成页，容量不合适时选原有尾页策略或限制准入。

## 3　可见性与提交协议

```text
producer         D2H           commit worker            owner            consumer
pack g0 ─event─► copy g0 ───► wait → NX → verify ────► grant g0*
pack g1 ─event─► copy g1 ───► wait → NX → verify ────► grant g1*
join all  ◄────────────────── receipts
prepare_step* ───────────────────────────────────────► grant all
install(q,t) ───────────────────────────────────────────────────────────► t+1
detach old ─► drain cache / READ ticket ─► background discard / close
```

星号两种授权时机互斥。按组提前授权便于与下一层计算重叠，按步授权把多个组折为一次控制请求，增加末层等待。记录 `pull_write_prepare_calls` 和 `step_prepare_ns`，存在 B 授权开销时不能声称整个写入过程无 RPC。

- 每个请求的 journal 只在单一调度线程更新，`committed` 是下一次可追加的步号。回执在后台结果中暂存，全部通过才安装。早期成功对象对物理存储可见，未安装的引用不会交给下一步。这里没有对第三方读者提供跨键事务。
- 普通 D1 保留独立 intent，数据本身证明提交。绑定 D1 要求 fresh 单写者、固定 owner、standard 完整性、非持久化和 D1 同时生效。真实操作 ID 绑定 scope、逻辑号、长度和 SHA-256，数据键由该 ID 推导。省去 intent 和独立 receipt 的写与查，保留数据 NX、实际内容确认和校验。B 只能从绑定重建期望引用，不能以此证明数据存在。
- `query_commits(ids)` 按输入顺序返回引用或 None，保留重复项。响应丢失只在全部内容与租约吻合时恢复。未知 DMA、授权或排空结果触发 DrainError，隔离槽、对象和目标。普通失败不推进水位，回收已知孤立对象。进程内 pending_ops 记录提交前的真实 ID。进程崩溃后要跨进程找回私有对象，部署方仍需在安全域保存真实 ID 清单和恢复凭据。本次未实现持久化 WAL，不能用逻辑号猜测或重建另一个写者。
- 历史没有改变，decode 新增对象只属于一个 scope。无共享页局部发布，禁止把这些对象直接加入公共前缀。持久化和多写者继续走原来协议。

## 4　排空、退役与传输边界

```text
CoW     replace → detach → drain ref → queued → discard_batch → deleted
delta   ACK → retained for next steps ──────────────────────┐
release last consumer → GPU fence → cache / ticket drain ──┴→ sample → close
unknown DMA / terminal failure → quarantine → no reuse
```

[请求释放](../../onload_tests/replay_kv.py)先完成 GPU 消费、源缓存和 READ 票据排空，才准复用设备槽。启用队列与异步关闭时，采样位置核对可在 worker 上执行，早于 scope.close。普通探针失败仍安全回收并向主线程报告。队列中已确认的字节才可释放计费。超过单项预算会同步执行并计 inline。关闭前 drain，任意最终错误均使本轮失败。位置检查是 close 时间的子项，回收耗时不可从 token 时延中直接扣除。

READ 专用 provider 可以声明 `zero_length_read_cqe=True`，仅在成功状态、WR ID 与 rail 匹配且长度为零时用计划字节计量，单列 inferred_cqes 和 inferred_bytes。非零短完成、错误轨道、重复、超时仍隔离。推定字节没有代替 D2H 校验。双方在隔离的只读池显式配置 `overlap_segments=True` 可按系统页注册，跨界对象允许增加重叠注册。B 按已持有的 SHM 映射边界、覆盖区间与物理对象地址验证。A 按导入基址加偏移做全局对象冲突检查，重叠部分重复扣注册预算。严格模式不变。两者均需现场复验供应栈能力。

## 5　开发与验收

| 环境变量 | 默认及范围 | 用法 |
|---|---|---|
| HISPARSE_DELTA_LAYERS | 0 关闭，1–256 | 每个对象合并的层数，截断到 L。关闭私有尾页、异步封页、旧写流水和 next-layer hint |
| HISPARSE_DELTA_DEPTH / HISPARSE_DELTA_BYTES | 2 / 4 MiB | 深度 1、2、4、8。1 每组立刻收回执。预算约束主机环，CUDA 另有等大设备缓冲。单组还须放入 SDK 窗口 |
| HISPARSE_DELTA_BOUND / HISPARSE_DELTA_PREPARE_STEP | 0 / 0 | 前者选择内容绑定提交，后者只改变 READ 授权时机 |
| HISPARSE_DELTA_NX_WORKERS | 1 | 1、2、4、8。多线程只有 SDK 实际并发且无明显锁争用时保留 |
| HISPARSE_RETIRE_BYTES / HISPARSE_ASYNC_CLOSE_DEPTH | 0 / 0 | 前者启用退役队列，后者控制在途请求关闭。仅启用前者可合并旧页删除 |
| HISPARSE_RETIRE_BATCH / HISPARSE_RETIRE_MAX_US / HISPARSE_RETIRE_RETRIES | 64 / 2000 / 1 | 1–500 项，最多 4 倍批量的排队及在途任务。最大聚合等待 0–1 s，瞬态重试 0–8 次 |
| HISPARSE_PULL_JOIN_REQUESTS | 0 不限 | 需打开 PULL_JOIN。只计实际远端请求，单请求的所有片同组。保留逐请求未合并对照 |

[容量检查](../../onload_tests/replay_lifecycle.py)在首个请求准入前计算一组写租约、并行 staged 读取、额外区间缓冲、预取、可选历史写入与仍驻留的读租约。READ 主路径使用单独的 B 端源池与 A 端注册目的池，不重复扣 A 端 SDK 读取窗口。异步历史预算放不下时沿用同步历史并计数。前台余量不足或旧读租约可能挤占写窗口时，报告最小窗口和预留字节并拒绝该组合。该检查不能代替 B 端实际 SHM 和注册资源验收。

Arm64 上默认一个有序提交线程和可选一个退役线程，通过 Condition、Future 与 CUDA event 等待。没有持续自旋。固定 GPU、UDMA 与内存 NUMA 放置后再试拆分提交核、回收核和中断核，比较 runqueue、CPU/token 和尾延迟。高频采样只在诊断轮启用。CPU 核数、缓存行冲突、SPE 路径、GPU 与 URMA 真实并发需要实机证据。

### 本地验证

在 B089 和新版 SDK 分别运行 [双进程语义的同进程模拟](../../onload_tests/r9_private_loopback.py)。4 请求，2 并发，2 层，128 步，split-kv 每行 8 B。每种配置分别覆盖 pull-host、pull-gpu 逐请求与合并提交。18 次回放都校验 1,024 行和 1,024 个 attention 结果，选中 8,384 B，新增 8,192 B，含历史共退役 8,704 B，无未完成作用域。

| 每次回放 | 新增对象 | 新增 prepare 次数 | B 记录批查次数，含历史 | 总退役对象 |
|---|---:|---:|---:|---:|
| 一层一组，普通 D1 | 2,048 | 512 | 516 | 2,080 |
| 一层一组，绑定 D1，按步授权 | 2,048 | 256 | 4 | 2,080 |
| 两层一组，绑定 D1，按组授权 | 1,024 | 256 | 4 | 1,056 |

独立 SDK 夹具一次提交 64 × 584 B。两种 D1 确认读回均为 37,376 B，普通到绑定写键 128 → 64，序列化记录 23,414 → 0 B，批量退役 get/delete 调用从 1/2 到 0/1。这些是接口调用计数。实际网络 RPC、物理字节、CPU p99 及模型效果以现场结果为准。

在 `54c49c9` 上分别加载两个 SDK 和配套 UMDK 头文件，运行 `python -m pytest -q -rs onload_tests`。每版 1,266 项及 991 个子测试通过，21 项跳过，主要缺少 CUDA 和在线服务。两轮均有 vLLM 源码树缺少自动生成的版本模块警告。独立 DataSystem SDK 用例 B089 141 项、新版 140 项通过。回放用例包含部分提交、丢回执、未知完成、提前读、别名重叠、窗口不足及批量回收。现场任务的 19 次运行调用做了参数解析和计划生成，未在开发机发起真实双机任务。

新代码和两版 SDK 的具体提交、复验命令、故障注入、保留集与系统分析见[现场任务](r9-v9-field.md)。[写回分析器](../../onload_tests/r9_step_profile.py)逐一匹配 run、请求步、层、回执及字节，按前台等待与 worker 服务时间分列，并对同机时间区间求交。后台提交与前台换入重合只代表时间并发，不能证明硬件链路同时饱和。
