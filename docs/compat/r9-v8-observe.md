# 从 Lab V8 的慢步记录到 R9 持续 decode 剖析

> [R9 v8 已返回](r9-v8-return.md)。后续验收请使用[逐步确认与 READ 长尾任务](r9-v9-field.md)。以下保留上轮技术细节与复现命令。

本章用于现场诊断和优化复验。[接续任务](r9-bar1-field.md)规定版本、放置、严格验收和归档。以下脚本只在获准的**现场私有目录**运行，正式计分轮关闭额外跟踪。原始 perf、SPE、BPF、ftrace 输出均不进入交付目录。

## V8 支持哪些判断

Lab `d39c99e` 与 DataSystem `5c50cdd1` 的 V8 使用了真实 Worker，测的是经 A 端 DRAM 中转的负载。没有测 R9 A 主动 READ 直达 GPU。不得将 V8 的开关名、机器配置、分位数或速度比搬到 R9。依据 `rows-cost-paired.csv`、`gc-summary.csv`、`gc-slow-steps.csv`、`sec3-worker-matrix.md`、`sec4-r9-ds.md` 复核。

| V8 数据 | 对 R9 的实验含义 |
|---|---|
| 池内源相对临时源的配对差约 −40 µs。远端 Worker 复用槽位约 −110 µs | 先检查源在 B 真正固定，A 热区与注册按代复用。分开量化注册、映射、构造描述符和 CQ。不能把不同实验的差相加 |
| 同步骤合并 latest 与历史任务、packed fill 获益。按 128 步中 161 次 swap 的旧轨迹定义核对，不能套用到 R9 每层提交次数 | R9 比较同层按请求提交与按批联合提交。核对同一实际 miss 集合、源行并集、目的次数和输出。Lab packed fill 与 SDK packed Get 含义不同 |
| slots + join + packed 上叠加 d256 行缓存。8 轮合并活跃样本的 onload p99 从 349.10 增到 379.73 µs，成对差 +30.63 µs，95% 区间 [14.60,52.50]。均值约降 50 µs。wall p99 差的区间跨零 | 先在无额外行缓存下做对照。把整批全热、混合、全冷分列，检查行命中率、额外提交、重排、并行等待和后台填充。按目标 p99 独立决定，不能只按均值推广 |
| SDK 的 remote-exact 与 remote-page 在 2 轮短测中约为 6.15 / 3.76 ms。单独的 packed 探针能通过，目标负载却可能没有触发 packed | 同时看 capability、实际多区间批数、SDK 调用数、拷贝、Worker 请求和传输字节。零触发记为未覆盖，不能据此宣称优化有效 |
| A Worker 有 10 秒 stat，B 端若干事件不完整，未形成深度采样 | 先启动可复现、时长足够的诊断进程，再绑定确切 PID/TID。A/B 分开采集，B 端缺计数不可记成零 |

V8 的固定 second 序列每组 50,000 步。以下按 CSV 逐行复核，阈值严格大于 1 ms。onset 是 Lab 记录的换入段，wall 还含组装和 attention 等阶段。

| 驻留 | onset 慢步 | 其中与 gen1 / gen2 重叠 | wall 慢步 | wall 慢步中有 GC |
|---|---:|---:|---:|---:|
| HBM | 0 | 0 / 0 | 1 | 1 |
| native | 0 | 0 / 0 | 13 | 13 |
| local | 3 | 1 / 2 | 104 | 44 |
| read | 3 | 1 / 2 | 338 | 136 |
| pool-read | 5 | 3 / 2 | 367 | 84 |

pool-read 的两次 gen2 慢步为 37.980 / 89.757 ms，对应 GC 37.500 / 89.194 ms。read 的两次为 61.881 / 80.074 ms，分别重叠 61.353 / 79.485 ms。HBM 与 native 各有 146 个步内 GC 事件。报告中的“零 GC”只适用于这两组的 **onset 慢步**。旧 3,840 步周期没有复现。V8 真实 decode 序列只有 128 个有效步，未覆盖同样长度。不要把长链极值解释成短测 p99 的主因，也不能将 GC 重叠等同于因果关系。

## GC 对照与慢步归因

[实现与分析工具](../../onload_tests/r9_gc.py)使用进程内单调时钟，分别记录整层和 onload 的起止边界。自动校验 run、层顺序、时钟、请求步号和样本完整性。最长事件仅输出相对时刻、序号、层号和时长。主提交线程与其他线程触发的 GC 分开，记录范围内截断求交。整层区间还包含诊断事件写出，onload 由计时点外侧的单调时钟包围，关联时需考虑探针扰动。GC 已位于对应的 wall 内，不能再相加。当前 GC 诊断不覆盖另一进程或远端 B 的停顿。

| 进程环境 | 用途 |
|---|---|
| `HISPARSE_REPLAY_GC_POLICY=0` | 默认行为 |
| `HISPARSE_REPLAY_GC_POLICY=1` | 运行前主动完整收集一次，作为对照 |
| `HISPARSE_REPLAY_GC_POLICY=2` | 运行前完整收集，再冻结已初始化的对象。请求尚未准入，新建的请求对象仍由 GC 管理。离开回放时恢复 |
| `HISPARSE_REPLAY_GC_TRACE=1` | 诊断用。最多 8192 个事件，超量记录 dropped，分析器拒绝缺失。用更短的独立进程复测。默认 0 |

只在独立回放进程试验策略 1、2。禁止在共享服务、已冻结对象或关闭 GC 的解释器上叠加实验。两种策略退出后都做完整收集，setup 与 restore 位于 session 计时内，回放内吞吐不包括这些成本。异常退出也恢复冻结状态和回调。不要全局禁用 GC。正式计分移除 TRACE 和逐层诊断，按相同进程规模、配对顺序单独比较 0/1/2 的 session 吞吐、尾部和 RSS 峰值。设置前先做同条件 A/A。若只有极值改善，独立报告最大值和长暂停频率。

以下 CPU 命令校验采集链。现场用相同两个环境变量包裹真实 replay 的诊断轮，保留原路由配置，传入同轮 `--layer-trace`、`--output`。对矩阵运行时选同一计时臂的 JSON 与 JSONL。先收集单次轨迹，再按未调优对照组的固定阈值比较。阈值应匹配真实层规模，例如选择该组基线 p99，另列 40 ms 以上峰。HBM 没有换入计时，输出 onload samples 为零。

```bash
: "${PRIVATE:?}"
umask 077
mkdir "$PRIVATE/gc-check"
for g in 0 1 2; do
  stem="$PRIVATE/gc-check/p$g"
  HISPARSE_REPLAY_GC_TRACE=1 HISPARSE_REPLAY_GC_POLICY="$g" \
    python3 -B -m onload_tests.replay --backend fixture --device cpu --steps 32 \
      --layer-trace "$stem.jsonl" --output "$stem.json" > /dev/null
  python3 -BS -m onload_tests.r9_gc --result "$stem.json" --trace "$stem.jsonl" \
    --slow-us 1000 > "$stem-summary.json"
done
```

## A 主动 READ 的提交与完成

独立诊断轮在创建会话前设置 `HISPARSE_READ_TIMING=1`，单独覆盖 A 端直接读入 GPU、A 端读入中转缓冲及异步回填。正式计分恢复默认 0。每次成功的 `RegisteredReadSession.read` 返回本次的 `timing`，传输统计按 `pull_gpu_`、`pull_staged_`、`pull_fill_` 累加。比较同一计时范围的增量。B WRITE 和普通 SDK Get 不走此计数路径。

| 字段 | 计量边界和复核方法 |
|---|---|
| `session_lock_ns`、`wr_plan_ns`、`reuse_ns` | 进入会话锁、生成 WR 计划、等待上一消费者释放目的区。外层调度和绑定不在会话锁内。规划时间默认已有 |
| `post_ns`、`posts` | `post_chain` 内主机时间与调用数，包含描述符封装。外层组装 batch、检查授权和分配序号另计。对照 WR/提交、SGE/WR、字节/WR。一次提交不保证一次物理 doorbell |
| `cq_wait_ns`、`cq_wait_calls` | 等待返回非空完成批的时间和调用数，包括轮询、等待唤醒和将完成记录转换为 Python 对象。此处无法直接分离链路时间 |
| `cq_polls`、`cq_empty`、`cq_nonempty`、`cq_activity_waits` | 原生队列计数差。含多队列与空转扫描，核对总 poll 等于空与非空之和。activity 统计调用等待回调次数，不能假设每次都发生调度。缺计数的 provider 省略这些字段 |
| `cq_process_ns`、`visible_ns` | 逐条检查标识、状态、长度、归还队列额度和记账，再等待 provider 确认可见。单独核对 CQE 与 WR 数以及可见性测试 |

例如一次上层等待可经历 3 次空 poll、一次等待回调和一次非空 poll，取回 2 个 CQE。先对比 `cq_empty/cq_polls`、`completions/cq_nonempty`、`cq_wait_ns/cq_wait_calls` 及每批字节，再以相同轨迹改变深度、批量和自旋。分母为零时留空。这些阶段都在 `transfer_ns` 内，差额还含授权检查、组批和诊断成本。并发传输的累计时间不能相加推算端到端长尾。按批次和现场时钟联查下节的调度事件，剖析开关关闭后再次复测。

## 系统剖析

每次只开一种重型采集。对 A 的回放主线程、提交线程、Worker 与 B 的服务、Worker 分别做 5–20 秒窗口。先排除准入、验证与 teardown，核实进程还在执行目标批。仅在获得现场授权的权限内使用，禁止为采集关闭内核保护。每种采集使用新的 TAG。窗口过短时延长合成负载，记录实际捕获秒数、完成批数、PMU multiplex 比例、丢样和过滤条件。只分析同一主机同一时钟的区间，跨机用逻辑批号和提交顺序关联。

```bash
: "${PRIVATE:?}" "${TAG:?}" "${PID:?}" "${TID:?}"
[[ "$PID" =~ ^[1-9][0-9]*$ && "$TID" =~ ^[1-9][0-9]*$ ]]
test -d "/proc/$PID/task/$TID"
umask 077
P="$PRIVATE/$TAG"
mkdir "$P"
ps -L -p "$PID" -o pid,tid,psr,pcpu,comm > "$P/threads"
taskset -pc "$TID" > "$P/affinity"
perf list > "$P/available"
python3 -BS -m onload_tests.system_observe --pid "$PID" --seconds 10 --interval-ms 50 \
  --output "$P/system.jsonl"
```

按本机 `perf list` 和 PMU 支持拆组。第一轮量 CPU、IPC、缺页、调度与迁移；第二轮量缓存、分支、TLB 和实际可用的 L1D/L2D/LLC 事件。不要把通用 cache-misses 直接称为 LLC miss。系统范围的内存控制器流量用空载差分；不计入单进程准确字节。

```bash
perf stat -p "$PID" -e task-clock,cycles,instructions,context-switches,cpu-migrations,page-faults \
  -o "$P/cpu.stat" -- sleep 10
perf stat -t "$TID" -e cycles,instructions,branches,branch-misses,cache-references,cache-misses \
  -o "$P/cache.stat" -- sleep 10
perf record -k mono -T --sample-cpu -F 199 -e cycles -g -p "$PID" -o "$P/cpu.data" -- sleep 10
perf report --stdio -i "$P/cpu.data" --sort comm,dso,symbol > "$P/functions"
perf annotate --stdio -i "$P/cpu.data" --symbol "${SYMBOL:?}" > "$P/annotate"
```

缺失栈帧时先核实匹配的 build-id 和符号，再另测 `--call-graph dwarf,8192` 的附加开销。梳理 Python 分配与 GC、哈希及区间归并、C++ 描述符、memcpy、注册、post、CQ poll、CUDA 等待。热点要列出总样本分母、函数内占比和指令类型。比较 CPU 与 UDMA、GPU、NUMA 的本地性，用总核数一致的绑核对照，分开测独立轮询核、共享提交核和默认调度。禁止把等待 DMA 的 wall 当作 CPU 计算。

SPE 先检查本机 `arm_spe_*` 的 cpumask 和 `perf list`。选能覆盖目标线程实际 CPU 的 PMU；确认支持的 filter 后才缩小范围。下例以现场填写的设备名执行。核对 AUX 丢样、解码可用性、采样频率与开销。只汇总分配类别、访问跨度、cacheline 偏移、TLB、缺失类型和时延分位，不导出地址。独立辨别 CPU 读写与 DMA，SPE 无法单独证明 URMA/GPU 的物理流量。

```bash
: "${SPE_PMU:?}"
test -d "/sys/bus/event_source/devices/$SPE_PMU"
perf record -o "$P/spe.data" -e "$SPE_PMU//" -t "$TID" -- sleep 10
perf report --stdio --mem-mode -i "$P/spe.data" --sort mem,tlb,symbol > "$P/spe"
```

下列 bpftrace 仅按一个 TID 聚合系统调用次数与从进入到退出耗时、wakeup 到上 CPU 的等待。先在本机核实 tracepoint 名称和字段。按本机 ABI 对应 syscall ID，必要时单独定位 futex、ioctl、poll、epoll、send/recv。配对跨越采集边界的事件忽略。wakeup 指目标线程，不是唤醒方，不能只过滤当前 pid。确认 TID 未被复用。

```bash
cat > "$P/task.bt" <<'BPF'
tracepoint:raw_syscalls:sys_enter /tid == $1/ {
  @begin[tid] = nsecs;
}
tracepoint:raw_syscalls:sys_exit /tid == $1 && @begin[tid]/ {
  @calls[args->id] = count();
  @us[args->id] = hist((nsecs - @begin[tid]) / 1000);
  delete(@begin[tid]);
}
tracepoint:sched:sched_wakeup /args->pid == (int32)$1/ {
  @ready[args->pid] = nsecs;
}
tracepoint:sched:sched_switch /args->next_pid == (int32)$1 && @ready[args->next_pid]/ {
  @runqueue_us = hist((nsecs - @ready[args->next_pid]) / 1000);
  delete(@ready[args->next_pid]);
}
interval:s:10 { exit(); }
END { clear(@begin); clear(@ready); }
BPF
bpftrace "$P/task.bt" "$TID" > "$P/bpf.txt" 2> "$P/bpf.err"
```

需要逐次重建唤醒和等待时，使用独立 ftrace 实例。仅追踪任务切出、切入和唤醒，原始输出限本机。若 tracefs 不存在、没有实例权限或实例时钟不支持 mono，跳过该项，不能改全局 tracing 或已有实例。

```bash
(
  set -eu
  [[ "$TID" =~ ^[1-9][0-9]*$ ]]
  I="/sys/kernel/tracing/instances/r9-$$"
  mkdir "$I"
  trap 'echo 0 > "$I/tracing_on"; echo 0 > "$I/events/enable"; rmdir "$I"' EXIT
  echo 0 > "$I/tracing_on"
  echo mono > "$I/trace_clock"
  echo "prev_pid == $TID || next_pid == $TID" > "$I/events/sched/sched_switch/filter"
  echo "pid == $TID" > "$I/events/sched/sched_wakeup/filter"
  echo 1 > "$I/events/sched/sched_switch/enable"
  echo 1 > "$I/events/sched/sched_wakeup/enable"
  echo 1 > "$I/tracing_on"
  sleep 5
  echo 0 > "$I/tracing_on"
  cat "$I/trace" > "$P/sched.txt"
  cat "$I"/per_cpu/cpu*/stats > "$P/trace-stats.txt"
)
```

若事件不可用，记录原因和替代的线程 CPU、主动/被动切换、调度延迟、NUMA 与进程计数，不能将不可用记为零。按正常与慢样本相同的实际 miss、batch、层和页边界分组，分开比较预取、提交、CQ 等待、可见性与 attention。每轮只改一个因素，验证正确性、撤权、资源释放、实际触发、p99、CPU、RSS 与保留集。最终只留脱敏摘要与有限原始数字段、采样参数、失败项和复验方法。严格遵守接续任务的文件数、行数、行长和数据留场限制。
