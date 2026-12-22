# Lab V9 的读写开销与 R9 验证依据

> 本文保留原版本的验证范围。新一轮请使用 [v10 现场任务](r9-v10-field.md)和[多请求 READ 设计](r9-read-fusion.md)。

**先把每次写入的确认与旧对象删除分开，再比较增量写和批提交。** Lab V9 的远端池同步回放每轮花 293.11 ms 做 32 次增量镜像。对照组的一条后台线程仍把 143.74 ms 的新对象写入和 77.81 ms 的旧对象退役串起来。调整顺序有望缩短等待，但其中一部分时间已经与前台重叠，需要在 R9 重新计时。

## 数据来源和复核范围

现场 `v9-deliver.log` 给出初版汇总，`v9-final-delivery.log` 包含压缩的轮记录、阶段表、复测与失败说明。回放标明 onload_tests 为 `b9602e7`。Lab 分支 [58c110a 记录](https://github.com/bitianyuan123/onload_tests/blob/58c110af443a38c89eac8798746095ce5483a741/docs/compat/lab-v8-next.md) 补充了分析。从被测提交到该提交，`onload_tests/` 和 `hisparse_onload/` 无代码差异。归档中的 Worker 快照标识不能证明 DataSystem 二进制版本。以下结果仅覆盖这个单层 C4 回放、A 端主存中转和当时的配置，不能作为 R9 B089、新版、GPU 直通或真实模型 TTFT/TPOT 的验收。

两份日志留在本机。用仓库根目录的 [复核工具](../../onload_tests/r9_lab_v9.py) 运行，工具只读文本，输出统计量，支持仅提供终版日志。

```bash
python3 -BS -m onload_tests.r9_lab_v9 "$FINAL_LOG" --initial "$INITIAL_LOG" > "$PRIVATE_DIR/v9-summary.json"
python3 -BS -m unittest onload_tests.test_r9_lab_v9
```

- 以完整组名、臂名、轮号为键，核对 `rounds.csv` 两列重复组名，按 `kind` 分开还原 `transport.csv` 中发起线程和准备阶段的短行。原始空值表示无记录，不能填成零开销。
- 131 个组臂共 1,048 条轮记录。每臂 8 轮，每轮 128 步，首步单列，余下 1,016 个样本合并取最近秩 p99，即第 11 大。保留每轮最大的 11 个值足以重建此分位及任意整轮重采样的 p99。按相同轮号对两个臂重采样，枚举 6,435 种轮次数组合，按排列数加权，覆盖全部 `8^8` 种有序抽法。下文区间取点差分布的 2.5% 和 97.5% 分位，和现场有限次抽样的端点可略有差别。8 个独立轮次的证据仍有限。
- 对应的 214 个绝对 p99、360 个配对点差、33 个线程计数行和初版 13 个数值均通过交叉核对。`holdout` 缺同口径轮记录，未据此复算。摘要仅可验证格式与重复，缺原始逐步文件时无法重算源摘要，也无法重建任意分位、核实访存或逐次输出。
- 终版索引中有两处基线标注偏差。`main/local-overlap` 的 −492.910 µs 相对 `native`，相对 `local-v8` 为 −716.921 µs。`mixed/pool-read-overlap` 的 −165.500 µs 相对 `pool-read-queue`，相对 `pool-read-issuer` 仅 −13.759 µs。

## 一次回放在什么地方花时间

[回放主循环](https://github.com/bitianyuan123/onload_tests/blob/58c110af443a38c89eac8798746095ce5483a741/onload_tests/lab_staged.py#L710-L807) 先镜像 4,096 行历史，再在第 4、8、…、128 步给 `4095 + step // 4` 追加一行，之后执行当步的缺行处理和 attention。32 行只占下一页的一半，没有一次自然满页。这里的重复提交通常来自对同一私有尾页逐次生成不可变版本。不能把它推演成每步都重新写 4,096 行历史，或把一次最终封存当作逐次提交。

```text
history  →  sequence_begin                                        →  release
                   ├─ step 1 … 128 ──────────────────┬─ finish ─┤
                   │  check → mirror? → step → trace │  drain   │
                   │           └ inc     └ wall      │          │
                   └─ background put → discard → ACK ┘          │
                                             sequence_wall_ns ──┘
```

| main 单层路径 | wall p99 µs | 含写 p99 µs | 每轮 critical ms | 每轮 sequence ms |
|---|---:|---:|---:|---:|
| HBM，非图执行 | 353.32 | 353.32 | 36.86 | 67.15 |
| 框架原生 pinned，图执行 | 268.92 | 516.33 | 19.37 | 92.59 |
| 本地 DS overlap | 139.31 | 5,305.70 | 150.20 | 232.10 |
| 远端原池 DS overlap | 153.90 | 10,668.31 | 299.05 | 382.66 |

`with_write = wall + incremental_write` 按步求和再取 p99。[计时实现](https://github.com/bitianyuan123/onload_tests/blob/58c110af443a38c89eac8798746095ce5483a741/onload_tests/lab_fair_timing.py#L118-L126) 中的 `wall` 已含 attention 等待。`critical` 是首步和活跃步的 wall、增量写加尾部 drain 的合计。`sequence` 是包围整段循环的实测时间，包含采集和版本跟踪等间隙。主组远端另有历史 325.43 ms、释放 196.86 ms。两者都在持续 decode 的计时窗外。原生图另取最新行，DS 在设备槽保留最新行，HBM 臂没有镜像写回。各臂调度与执行方式不同，单凭 wall 排名无法比较总线带宽。

## 同步写、提交协议与退役

下表只使用 `write-pool`，时长为八轮均值。每臂名省略 `pool-read-`。`ack_rows=32` 只证明私有尾页最后确认至第 32 行，不能证明第 k 步结束时已对其他请求可见。

| 策略 | 每轮提交 | 含写 p99 µs | critical ms | sequence ms | drain ms | 对调用者的承诺 |
|---|---:|---:|---:|---:|---:|---|
| overlap | 32 | 10,717.60 | 302.68 | 387.95 | — | 每次等待同步提交 |
| overlap-base | 32 | 9,251.17 | 256.55 | 340.29 | — | 同步，复用独占的已确认基页 |
| overlap-receipt | 32 | 8,434.51 | 240.01 | 324.96 | — | 同步，以固定 owner 的私有数据作回执 |
| overlap-base-receipt | 32 | 7,185.96 | 196.98 | 279.72 | — | 同上，同时复用基页 |
| overlap-async | 32 | 5,379.68 | 144.81 | 238.30 | 5.99 | 允许一个未确认快照 |
| overlap-async-receipt | 32 | 3,877.43 | 99.57 | 188.80 | 4.50 | 同时改变回执和确认时点 |
| overlap-checkpoints | 8 | 689.80 | 28.11 | 113.96 | 6.02 | 每四次更新提交 |
| overlap-private | 1 | 501.23 | 25.57 | 108.37 | 5.50 | 结束时才提交 |

**避免重复计时。** `stages.csv` 的 36 行全部是 `history_write`，每行 64 次、2,396,160 B，无法从该表确认终版正文所列增量提交占比 78.1%。DataSystem `_commit_group` 内部，metadata 包括元数据装配、intent 写入与验证、可能的 receipt，owner 包括数据写入及可能的确认读取。两段在 commit 内，confirm 又在 owner 内。复核工具在 `write_pool_read_overlap_history_exclusive_ms` 中按父计时减直接子项，将 `write-pool/pool-read-overlap` 的 311.76 ms 历史写入还原为互斥项。各级 `other` 是尚未单列的剩余时间。

对 `rounds.csv` 的同步增量写，仅扣除有记录且彼此分开的三项。

```text
write-pool / pool-read-overlap                       ms / 128 steps
sum_active_inc_ns                                           293.113
  write_base_read_ns                                         33.805
  write_metadata_ns                                         101.596
  write_confirm_ns                                           25.000
  remaining                                                 132.712
```

剩余项涵盖数据写入、槽位预留、摘要、D2H、等待、版本切换和旧引用处理等候选阶段，需要补计时才能归因。`-base` 对照的回读列为空，只能通过独立的基页计数确认省去了多少次读取。远端基页复用的含写 p99 差 −1,466.43 µs，区间 [−2,095.46, −1,238.44]。本地差 −69.06 µs，区间 [−202.89, +128.79]，本地收益未证实。`-receipt` 保留 intent 和数据确认，远端 metadata 均值由 101.60 降为 50.05 ms。本地 `write-local` 的该臂含写 p99 仍为 4,581.11 µs，不能套用 checkpoint 的数据。

[SnapshotWriter](https://github.com/bitianyuan123/onload_tests/blob/58c110af443a38c89eac8798746095ce5483a741/onload_tests/lab_tail.py#L23-L88) 的 `_write` 在同一个 Future 内先 put、再 discard。`_submit` 要先回收上一个 Future，`finish` 还会等待最后一个。远端 async 每轮 put 143.74 ms，退役 77.81 ms，后者占该线程这两项合计的 35.1%。前台等待 120.27 ms 和末次排空 5.99 ms 有重叠，不能加在后台工作量或 critical 上，也不能预报移除退役就净省 77.81 ms。

## 精准写入与流水的可证伪假设

| 变更 | 必须保持的约束 | 现场判据 |
|---|---|---|
| 异步退役 | 提交成功并核对请求、版本、长度和摘要后才切换当前引用。禁止新读旧版，已有读租约、共享引用和在途 READ 全部结束才删除。超时留在可追踪队列 | 注入迟到完成、删除失败和满队列。对比同一可见性下 ACK p99、排队字节峰值、退役年龄、反压、终态排空和剩余对象 |
| 精准增量写 | C4 行 i 的 value 位于 `576*i`，scale 位于 `36,864+8*i`，末尾 64 B 对齐填充。版本链的基页和增量都要保活。满页共享前一次物化完整布局 | 逐步读回每个前缀和空洞，核对重试幂等、错序与基页失效。分别计新写、回读、合并、元数据和真实总线字节，检查小对象数量上升的代价 |
| 兼容批提交 | 只聚合彼此独立且具有相同提交语义的请求和层。每个对象保持独立 op_id、回执与可见水位，部分成功按项对账 | 对比每批对象数、SDK 次数、实际 RPC 次数、等待填批时长与 p99。故障时查回不确定提交，验证重复请求、未知版本、跨请求隔离和退出回收 |
| 跨层与跨请求流水 | 保持每个页的依赖顺序。消费者、迁移、重用、完成或释放到达时，等待其依赖的确认。共享前缀仍在全部对象齐备后发布 | 固定批量、并发、CPU 配额和输入轨迹。分别报告单请求等待、吞吐、最慢请求、峰值固定内存和终态。若收益仅来自延后可见，归入其他语义组 |

C4 每次镜像的有效新增字节为 576 + 8。若每次重写完整快照，32 次数据对象为 `32 × 37,440 = 1,198,080 B`，增量载荷为 `32 × 584 = 18,688 B`，两者相差 64.11 倍。再物化一次最终页则增量方案写 56,128 B。这是布局推算，未计 key、回执、传输对齐或重试。尤其不能由此推断时延会等比例下降。实际请求是否允许只在尾页满时提交，取决于可见性契约。

## 分辨传输、线程与系统瓶颈

[池绑定实现](https://github.com/bitianyuan123/onload_tests/blob/58c110af443a38c89eac8798746095ce5483a741/hisparse_onload/lab_pool.py#L247-L282) 让 B 持有历史页租约，A 导入可读内存区域。`mixed/pool-read-overlap` 的准备统计为 2 次 control、1 次 prepare、1 次导入和 2,883,584 B 注册。`pool_hits=63` 来自引用数减新增区域数，表示复用区域绑定，不能作为 token 或 DRAM 缓存命中率。`GPU_BYTES` 在这里约束的是 A 锁页主存行缓存。GPU 维护索引和替换状态，A 的发起线程对缺行执行 READ 到本机 DRAM，再通过 PCIe 送进 HBM。提前 READ 可与热行复制交叠，回填要等待旧槽释放。准备阶段的控制次数无法证明每步无 RPC，V9 也没有给出每步 WR、SGE、CQE 或线路字节的完整账目。

| 远端原池配对 | wall p99 差 µs | 95% 区间 µs |
|---|---:|---:|
| mixed，queue → 原生 issuer | −151.74 | [−165.37, −140.40] |
| mixed，issuer → overlap | −13.76 | [−22.51, −1.17] |
| mixed-fence，issuer → overlap | −19.14 | [−25.71, −12.74] |
| cold，issuer → overlap | −6.41 | [−13.64, +2.07] |
| transition，issuer → overlap | +7.57 | [−5.01, +18.07] |
| warm，issuer → overlap | +6.74 | [−9.05, +32.22] |

收益主要出现在原生发起线程。冷、暖或过渡组仅靠提前通知的收益均未确认。`mixed` 默认退避与独立 `spin0` 组比较，远端 overlap 的 wall p99 从 203.48 降至 163.86 µs，发起线程每轮 CPU 从 34.49 增至 368.96 ms，进程从 254.42 增至 569.57 ms。两组不作随机配对。限核时应以同配额吞吐和长尾共同选型，分开做独占核、共享核、短自旋后休眠的试验。

### 下一次采样

本次 V9 收尾只有计数器和应用时间，没有新的 perf、SPE、BPF 或 ftrace 样本。现有数据不能断言 futex、调度迁移、cache miss 或某条汇编指令主导。按 [系统采样方法](r9-v8-observe.md) 单独跑诊断组，使用同主机单调时钟与脱敏的运行号、请求序号、层、步、操作序号对齐。不同主机不直接相减时间戳。

| 假设 | 取证点与反证 |
|---|---|
| 线程排队或唤醒主导 | 分别标记 enqueue、dequeue、D2H submit/ready、commit、ACK、版本替换、退役执行与最终 drain。按线程关联 sched_waking、sched_switch、迁核和 futex 等待栈。分开阻塞与 runnable 等待，改变亲和性复测 |
| CPU 数据处理主导 | 分线程采 perf stat 的 cycles、instructions、cache misses、context switches 和 CPU migrations，perf record/annotate 看摘要、复制、装配与分配的函数和指令热点。SPE 统计访问延迟与数据来源，按槽和缓冲类型聚合。比较每有效 KiB 的周期和缺失，记录 PMU 覆盖率 |
| 固定传输开销或读放大主导 | 按步关联真实缺行并集、实际源字节、分片、WR/SGE、doorbell、CQE、完成探测、H2D 和直达 GPU 可见时刻。以同一 miss 轨迹比较 staged、B WRITE、A READ。显式记录回退、元数据请求与在途深度 |
| 协议或回收主导 | 按操作拆出 intent、data、confirm、receipt、query、停止新读、最后引用释放、删除提交和完成。用时间线求并集和依赖链。单独复测开启打点的扰动，正式组关闭详细跟踪 |

`fence` 历史上一次 arena 的 `issuer.collect` 返回负值，清理时仅见折叠错误码 2。40 次专项未复现，后续 `mixed-fence` 客户端 64/64 完成，但明确记录的 owner 排空仅 23/24。成功重跑不能证明故障已修复。下一次记录首次失败的原始返回值、errno、操作序号、连接代次、CQ 状态、在途数、隔离和终态。未排空不得复用目的区，也不能计作完整回收通过。
