# HiSparse Lab 中转路径的系统剖析

[有界读租约实现与本机对照](lab-lease.md) · [现场任务](lab-staged-field.md)

`onload_tests.lab_profile` 在本机对指定进程做一次有时限的诊断。它复用 `system_observe` 的线程和压力采样逻辑，增加 perf、Arm SPE 与 BPF 的独立采集入口。先用应用分段找出慢批，再在相同输入的独立轮次运行下列工具。采样进程、perf.data、符号和进程标识只留在现场受控目录。普通无采样轮次决定是否接受优化。

## 1　按进程定位

| 目标 | 要对齐的应用段 | 进一步区分 |
|---|---|---|
| A 推理进程 | 组装、预留、SDK 原生调用、校验、CPU pack、GPU 提交、完成等待 | CPU 正在运行、已就绪仍未获调度、主动睡眠、同步等待。持续占核也可能是用户态轮询 |
| A DataSystem Worker | 收到本机 GET、查本地副本、QueryMeta、远端请求、接收与回执 | 本机命中仍有客户端与 Worker 的 IPC。确认实际副本和每次返回的键、字节，区分锁、队列、序列化、内存映射、数据复制 |
| B Worker 及实际 Master | 定位、读锁、区间准备、发送、完成 | 区分控制面、数据面和线程阻塞。同进程时用符号、TID 与事件对应；跨机用请求标识、区间和批次序号关联 |

先比较纯本机 pinned、DS 本地整读第一次与重复读、已拿到读视图的搬运、仅 B 持有的精准冷读、跨步缓存命中。固定目标张量、缺行、填充状态和提交宽度。若现象集中在 SDK 内，把各自的进入、退出时间与 Worker 同一批次日志配对。超过 3 ms 的调用不自动代表网络 RTT，包含上层排队、SDK、调度、服务等待及返回。只有独立的传输证据才能区分 URMA、普通 RPC payload 和本机共享内存。

## 2　运行方式

在当前仓根目录执行。由现场单独设置 `PID` 为本轮授权进程在当前工具可见 PID 空间中的进程号，`PRIVATE` 为已经创建的受控目录。目标进程应覆盖完整采集区间，使用较长的重复回放，避免采到导入、初始化或退出。先用 dry-run 核查命令，它不附着进程，也不创建输出目录。

```bash
umask 077
: "${PID:?}" "${PRIVATE:?}"
python3 -B -m onload_tests.lab_profile --mode record --duration 10 --pid "$PID" \
  --out "$PRIVATE/plan" --dry-run

capture_lab() {
  local label="$1" mode="$2"
  shift 2
  python3 -B -m onload_tests.lab_profile --pid "$PID" --duration 10 \
    --mode "$mode" --out "$PRIVATE/$label" "$@"
}
```

以下每条是一个独立诊断轮次。先核对 PID、目标构建摘要和线程角色，换进程时也要更新变量。用新目录名区分请求组、主机、基线、候选和重试。不要把全部探针叠在被比较的同一轮。

```bash
capture_lab sched-01 proc --interval-ms 50 --max-threads 32
capture_lab cpu-01 stat --events task-clock,context-switches,cpu-migrations,page-faults
capture_lab cache-01 stat --events cycles,instructions,cache-references,cache-misses
capture_lab hot-01 record --frequency 99
capture_lab sleep-01 bpf
capture_lab memory-01 spe
```

`--mode proc` 可附加 `--layer-trace "$TRACE"`，仅限同机同进程 `onload_tests.replay` 输出的单调时钟逐层 JSONL。若诊断期间尚未写完，等待测试进程关闭并从头核查事件时间范围。其他格式按应用记录的同一单调时钟做区间相交，不能套用该参数。跨机不相减两端单调时间戳，校准时钟误差后再解释跨机事件顺序。

- 每个运行目录独占创建，权限 0700。命令返回 0 表示获得诊断数据，77 表示工具、权限、计数器、样本或匹配事件不足，1 表示运行失败，2 表示参数错误。保留 `summary.json` 和每个步骤的 `.err`。不修改内核开关、排障权限、频率或驱动。PID 消失、身份变化或时钟不匹配的轮次不得进入性能比较。
- `summary.json` 中的 `steps` 是采集程序和离线分析程序各自的本地单调时间范围。命令起止时间含进程启动与清理，不可用作精确采样时长。BPF 的 `bpf_window_ns` 还会覆盖编译后各探针附着及停止所需时间，各 tracepoint 的有效区间可能不完全一致。记录丢样、诊断开销及采样覆盖，不能把缺失计数补零。

## 3　如何使用原始证据

### 调度和系统调用

`sched.jsonl` 含主线程运行与排队时间、被比较的其他线程数量、调度片、cgroup 限流与可用的 PSI 增量。默认最多 16 个线程，允许 1 至 64。观察 50 ms 区间不能证明一次 3 ms 调用因调度变慢，需要同窗口 BPF 事件或更细的应用打点佐证。多线程时间可以大于墙钟。

`bpf` 要求支持相应 tracepoint 的 bpftrace。请在宿主机 PID 命名空间中核对目标 TGID 和启动时间，不能直接使用容器内的 PID。指定 `-p` 跟踪目标退出，另外在内核记录时以目标 TGID 过滤 syscall 和切出事件。wakeup 与切回只查先前由目标切出建立的 TID 记录，才能观察来自其他线程的唤醒。系统级 tracepoint 即使过滤了目标仍有执行成本，先做短时对照。不会解引用调用参数或采集请求内容。

| `bpf.txt` | 含义 |
|---|---|
| `@calls[nr]`、`@sys_ns[nr]`、`@sys_max_ns[nr]`、`@sys_ge_3ms[nr]` | 本架构系统调用号对应的完整进入退出对。按实机系统调用表解析 futex、poll、read、write 等。包含阻塞和抢占时间 |
| `@off_ns[tid]`、`@switches[tid]`、`@off_ge_3ms[tid]` | 切出到再次调度的总时间、次数和长等待次数 |
| `@paired[tid]`、`@blocked_ns[tid]`、`@wake_to_run_ns[tid]` | 有完整切出、首次唤醒和切回的样本。切出到唤醒为阻塞近似，唤醒到切回为可运行等待 |
| `@unpaired_ns[tid]` | 无可用 wakeup 的切出间隔，可能是抢占或漏观测，不归入阻塞时间 |
| `slow_syscall`、`slow_offcpu` | 两类各给主线程与其余线程分别预留约 16 条达到 3 ms 的单调时钟事件，纳秒。wake 为 0 表示未见配对唤醒。并发下示例数为尽力限制，计数和直方图覆盖整轮 |

`bpf_totals` 对出现的按线程或 syscall 分组求和，最大值字段取最大。判断某次慢 SDK 调用时，在同一线程上交叠其时间段、slow_syscall 与 slow_offcpu。若 4 ms 的 futex 内有 3.8 ms 切出等待，嵌套时间只算一次。若线程运行时间高且几乎无阻塞，转到函数、指令和访存分析。直方图单位为微秒，聚合总时间单位为纳秒。每次只观察当轮内能建立起止对的事件。

### CPU、PMU 与指令热点

`counters.csv` 和摘要保留 perf 原始单位、运行时间和 PMU 实际运行百分比。每组只取 1 至 8 个已验证的名称，先 `perf list`，必要时单独测已支持的 L1D、L2、LLC、TLB 和分支事件。比较 IPC、cache misses/千指令、CPU ms/有效 token，并报告复用程度。事件不支持、运行百分比过低或含义不同时应减少同组事件并重采。通用 `cache-misses` 不能自动解释为某一级缓存失效。

`record` 默认 cycles 和帧指针回溯，CPU 频率采样默认 99 Hz。record 和 SPE 都为单次采集设置 256 MiB 的 perf 样本额度，达到上限视为不完整窗口，缩短采集时长后以新目录复测。硬件事件不支持时独立记录 `--record-event cpu-clock` 并标注变化。查看 `report.txt` 的自身开销和样本数，`stats.txt` 的事件记录，`capture.err` 的丢样提示。若未知符号占比高，优先对齐 build-id、原始 DSO 和本地调试符号，避免将歧义地址计为具体函数。核对帧指针能否完整回溯。使用匹配符号重新解码同一份本机数据，或下一轮使用 `--symbol`。以下命令仅访问本机原始目录。

```bash
: "${SYMBOL:?}"
cd "$PRIVATE/hot-01"
DEBUGINFOD_URLS= perf annotate --stdio -i capture.data --symbol "$SYMBOL" > selected-instructions.txt
DEBUGINFOD_URLS= perf script --ns -i capture.data -F time,tid,cpu,event,sym,dso > samples-local.txt
```

对照 CPU pack、共享内存拷贝、SDK 客户端等待、Worker 查表、锁、轮询和 CUDA runtime 提交的热点符号。按匿名函数标识与相对指令偏移引用代表性结果。GPU 执行与 H2D 完成仍要单独看 CUDA 事件和同步时序，CPU 样本无法给出总线吞吐或 GPU 设备时长。

### Arm SPE

仅当现场枚举到唯一 `arm_spe` 或 `arm_spe_N` PMU 时自动选择，多个设备通过 `--spe-pmu "$PMU"` 指定实际设备。核对该 PMU 的可用 CPU 与目标线程亲和性。运行 `perf record` 后查看 `report.txt` 的合成事件组及 `memory.txt` 的数据来源、TLB、指令符号与权重。检查 AUX 缓冲丢失和实机可用的 sample_collision 等事件。同一条 SPE 样本可能属于多个事件组，不能相加，也不能把采样比例直接当作 PMU miss 比率。缺少设备、内核或解码支持时保留 unavailable 结果。禁止用 CPU cycles 结果替代 SPE 证据。

## 4　现场验证和留存

先用 `python3 -B -m unittest onload_tests.test_lab_profile onload_tests.test_system_observe` 检查参数、权限失败、旧 PID、丢样字段和空样本处理。开发机仅使用独立合成子进程，测通了 proc、两组 perf stat、原生测试符号的 record/report/annotate 和 BPF，观察到程序主动睡眠产生的超过 3 ms 的 syscall 和切出样本。另一次低负载采样没有样本，Python 符号注解也有失败，均未当成功轮。开发机未提供 Arm SPE。另有[本轮真实 B089 回环和等待样本](lab-staged.md)，硬件链路留待现场验证。

所有原始 `capture.data`、调试符号、地址、路径和完整诊断文本只留现场私有临时区，不能进入最终文本归档。按本轮总文件额度合并摘要，保留版本、脱敏进程角色、时间相对值、采样分母、事件名、可用性、丢失量、主要函数相对偏移、正常与慢样本的关联以及基线与候选的配对变动。不得上传或推送现场证据。
