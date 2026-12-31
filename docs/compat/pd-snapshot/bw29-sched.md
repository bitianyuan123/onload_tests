# BW29 · 一批 SHM READ 在哪里等待 CPU

## 先看结论

开发机上，调用线程与读取线程共用逻辑 CPU 时，调用线程有时仍处于可运行状态就切换给了读取线程。把调用线程的可用 CPU 与读取线程分开，基本消除了这类等待。读任务完成后，释放租约时仍可能遇到另一次长等待。减少 futex 次数没有消除这两个调度条件。

这组证据来自 4 vCPU x86 客户机。它可以验证代码、阶段边界和流水中的依赖，无法推算 Arm 服务器的吞吐、缓存行争用或 URMA 时延。下列时间均包含 ftrace 扰动，正式计分应关闭跟踪再复测。

## 观测对象

`bw29_sched.py` 复用 `bw21_shm.admitted`、`bw20_linear.sample` 和 `bw23_windows.waves`。窗口、物理索引、原生线程任务、租约及结果校验沿用 SDK 回放路径。端点与传输使用 SHM 测试替身，无网络、CUDA 和真实 Worker。每个样本是 16 个请求各取 64 行，行宽 656 B，历史上下文 16,384，种子 2027，两个任务各 512 行。每个进程预热 16 次，采集区间首尾另做各 4 次以覆盖边界。每个计分样本均校验数据、任务计数和窗口归还。

| 阶段 | 调用路径 | 计时 |
|---|---|---|
| read | `submit_indexed_rows` → `work.result` → 获取最后一份租约 | 第一项提交前至最后一项结果返回 |
| 校验 | `bw20_linear.verify` | 计时外，调度事件仍进入状态机 |
| release | `ExitStack` → `lease.release`、`work.close` → `drain_indexed_rows` | 开始执行退出回调至本波回调全部返回 |
| total | `read_ns + release_ns` | 两段墙钟之和。另取这两段的进程 CPU，多个线程同时执行时 CPU 时间可超过墙钟时间 |

每次采集新建 tracefs 实例，使用 `mono` 与测量时钟对齐，只跟踪调用线程与 `ds-row-reader`，退出时删除实例。检查首尾覆盖、线程身份、每 CPU overrun、commit overrun、dropped events 和文件条目数。丢失、时钟回退或格式异常均终止该次分析。跟踪文本本机精度为微秒，CSV 为便于和测量值相交统一换算为纳秒。

| 记录 | 计算方法 | 解释限制 |
|---|---|---|
| `blocked_ns` | 睡眠态切出到 `sched_wakeup` | 不能凭此认定在等某把锁 |
| `wake_run_ns` | 已观察到阻塞后的唤醒到下一次切入 | 抢在切出前发生的唤醒单列 `wake_without_block`，缺唤醒的已闭合区间计 `unclassified_ns` |
| `runnable_ns`、`preempt_ns` | `prev_state=R` 和 `R+` 分列，分别累计到下一次切入 | 仅 `R+` 表明内核记录了抢占标记，`R` 不直接解释调度原因 |
| `runnable_to_reader_ns` | 其中下一位切入者是本进程读取线程的 `R` 时间 | 表明直接切换对象，不能推断对方占用整个等待区间 |
| `readers_runnable_union_ns` | 读取线程已可运行但未上核时间的并集 | 多个线程同时等待只计一次 |
| `caller_blocked_reader_runnable_ns` | 上述并集与调用线程睡眠区间的交集 | 只能建立时间上的关联，不将同一段时间相加两次 |

## 现场重放与判读

先用现有 SHM 构建流程提供 `rows_memory.so`。在 `docs/compat/pd-snapshot` 下运行，设置 `DS` 为 DataSystem 源码目录，`BIND` 为包含该扩展的目录。需要具备新建 tracefs 实例的权限。示例中的 CPU 编号和 nice 仅复现本机记录。现场选定同 NUMA 核、跨 cluster 核分别测试，核对 `summary.json` 的实际亲和性，保证无外部采样器并发干扰。

```bash
export PYTHONPATH="$PWD/../../..:$PWD${PYTHONPATH:+:$PYTHONPATH}"
export DS_NATIVE_READ_ASYNC_CPUS=1,2 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
OUT=$(mktemp -d)
for code in 00 11 10 01; do
  nice -n 14 taskset -c 1,2,3 python3 -B bw29_sched.py "$DS" "$BIND" \
    --arm "$code" --turns 1024 --out "$OUT/free-$code"
  nice -n 14 taskset -c 1,2,3 python3 -B bw29_sched.py "$DS" "$BIND" \
    --arm "$code" --turns 1024 --caller-cpu 3 --out "$OUT/pin-$code"
done
```

首位控制 `DS_NATIVE_READ_LANE_NOTIFY`，次位控制 `DS_NATIVE_READ_LANE_TICKET`。给出的四组用于追查调度机制。做性能比较时另用关闭跟踪的交叉重复试验，调换执行顺序。先检查 `lost`、`unclassified_ns` 及各线程的亲和性，再按 `tail_ids` 到 `waves.csv` 看同一波的读、回收和调度明细。若单 CPU 缓冲区不足，缩短为 512 或 256 波并重复多次。不要用截断的 trace 得出分位数或把不同阶段的独立 p99 相加。

## x86 实测记录

[逐次汇总及最慢样本](bw29_sched_local.csv) 按采集顺序排列。测试基于 B089 `02a1633e35fccaed04d946df67cb8fa3c2b6c5a2`，回放依赖来自 onload_tests `a68411f8abc9c2b69e7ca73416a72a2b0a9095ee`，扩展 SHA-256 为 `5ff5f795ce2b15193a59e6605b430e559a1ba7fba81301bf7c02fe529d66649b`。主对照后缀按 4、1、2 的执行顺序排列，第二轮反向。后缀 5 为新增直接切换对象标记后的单轮确认，主对照 CSV 对应字段留空。共 20 个进程各 1,024 波，未发现丢失或无法分类的区间，计时内无 `R+`。每次 p99 取最近秩，每次约 11 波在 p99 及以上。`middle_mean` 为按总耗时排序的中间 50% 均值，`tail_mean` 为本次 p99 及以上样本的均值，`worst_wave` 从 0 开始。

| 开关 | 调用线程可用 CPU | 三轮 p50 中位 µs | 三轮 p99 中位 µs | 各轮 p99 µs | 进程 CPU 均值的中位 µs | 各轮 read 内调用线程 R 累计超过 50 µs 的波数 |
|---|---|---:|---:|---|---:|---|
| 00 | 1、2、3 | 318 | 380 | 380、340、408 | 383 | 535、67、872 |
| 00 | 3 | 251 | 313 | 313、318、286 | 413 | 0、0、0 |
| 11 | 1、2、3 | 252 | 396 | 396、347、434 | 398 | 301、118、453 |
| 11 | 3 | 246 | 540 | 278、705、540 | 413 | 0、1、0 |

直接切换确认中，调用线程可在 CPU 1、2、3 之间运行时，00、10、01、11 各有 459、329、948、678 波在 READ 中累计 R 时间超过 50 µs。其中仅统计直接切换给读取线程的区间就超过 50 µs 的分别有 436、328、948、678 波。调用线程固定于 CPU 3 后四组均为 0。50 µs 是本次区分大段等待的诊断阈值，不用于生产调度。读取线程一直固定于 CPU 1 和 2，客户机报告 CPU 2、3 是 SMT 同胞，无法由此确定宿主机物理核分配。

最慢样本 `pin-11-2` 第 30 波共 10.633 ms，其中 READ 0.264 ms，释放租约 10.369 ms。释放阶段进程只消耗 0.124 ms CPU。调用线程阻塞 6.288 ms，其中 6.274 ms 同时有读取线程已唤醒但未运行。读取线程 1 从唤醒到运行共 6.296 ms。调用线程自身唤醒后又等了 3.983 ms 才上核。两段调用线程等待解释了该次释放耗时的约 99%。这是一个可以定位的慢样本，无法单独证明 11 更易触发长尾。

先在同样的调用线程放置下比较通知与票据，再看租约释放是否仍要求读取线程重新被唤醒。对可延后回收的方案同时测窗口占用、水位回压和最终等待，保持最后一次读取完成前禁止复用。若分离 CPU 后仍慢，分别查看可运行等待、进程 CPU、对齐到同一阶段的 futex 调用栈和 PMU 事件。仅凭客机调度记录无法归因到原子指令、缓存行迁移或宿主机抢占。
