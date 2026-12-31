# BW25 · 从请求墙钟定位到调度等待、指令和访存

用于光站 SDK、电站 Runtime 及开发机 SHM。现场只测 B089。执行入口 [bw25_system.py](../pd-snapshot/bw25_system.py)，采集与解码见 [bw25_collect.py](../pd-snapshot/bw25_collect.py) 和 [bw25_wait.bt](../pd-snapshot/bw25_wait.bt)。以下命令沿用本站已验证的 BW25 D 进程环境。每次只起一个诊断应用，数据不进入无插桩计分集。

## 先判定时间花在哪里

|证据|先算什么|下一步用什么排除其他解释|
|---|---|---|
|请求到释放的墙钟|准入、建表、128 步、关闭排空、回收、其余空隙各占多少。按同一工作量比较，保留峰值 RSS、固定页、池容量与队列等待|若回收或准入占主导，首先复核每轮是否重建了历史 KV。将请求总成本、稳态、封页边界分表|
|稳态 SDK|同一轨迹下 read、release、校验、生成输入、统计分别计时。比较预建输入和完整回放、单窗和流水的有效行率、CPU ns/行、慢窗和中间 50%|只有实际在途量、队列空段、每 SQ 的 WR/CQE、提交与等待同时吻合才归因链路。各线程重叠时间不可相加当墙钟|
|Runtime|同 seed 的 HBM、pinned、本机 DS、远端 DS 及混合驻留，报告实际命中、传输字节和相同边界。重点看步 0、63、64、127 和 close|对照 prepare/onload/write/finish 与 CUDA 事件、封页积压、排空阶段。CPU、GPU 与异步线程可重叠。单个 128 步序列的两次封页只报告原值|
|线程|CPU 核数等效值、每线程调度时间、切换、等候运行、迁移、亲和性和缺页|futex 按操作、返回码、系统调用历时、其中离 CPU 时间拆开。对照调度唤醒到运行、抢占到运行和回放阶段|
|在核运行|IPC、cache MPKI、dTLB、前端及后端停顿、热点 DSO/函数/相对偏移|补符号后用指令及 SPE 的访存、缓存和页足迹交叉验证。通用 stalled cycles 无法推算 ARM slots 的四类占比|
|设备地址翻译|分别查 CPU 虚拟页、真实注册映射及 UMMU PMCG，控制工作集、NUMA 和背景流量|固定一个变量，交替比较。PMCG 仅系统级，不能用 SPE 的 CPU TLB 代替。页大小与注册后设备页表粒度分开验证|

BW24 光站 2401/2402 的 `script_default_failed` 和 `report_basic_failed` 均出现在解码阶段，单凭退出码无法断言缺哪个 perf 子命令。运行结束后先读本站相应 `*.err`、返回码与工具版本。调度优先走 tracefs 独立实例，只有不可用时回退 perf 采样。SPE 直接运行 perf script 解析带时钟的样本、data_src、地址三列，避免仅因 report 失败丢弃其他证据。PMCG 的 91/0 保留两个设备的原数，0 按语义不确定处理。

## 光站 · SDK

先在同一个 D 环境将 `SYS_PROFILE` 设为通过字节校验的单个 SDK 参数组合（如 `compact+wide+scope`），保持 CPU、内存节点、轨迹、传输配置一致。给采集器和 D 分配互不相交的 CPU。只给 `taskset` 或 `numactl` 等直接 exec 的前缀，不能把在子进程另起 D 的 shell 函数传给采集器。不要对计分进程附加探针。

```bash
export PYTHONPATH="$ONLOAD:$PD:${PYTHONPATH:-}"
python3 -B "$PD/bw23_system.py" doctor
perf version --build-options
source "$PD/bw23-env.sh"
source "$PD/bw24-env.sh"
bw24_profile "$PD" "$SYS_PROFILE"
export BW24_LABEL="$SYS_PROFILE"
# TOOL_CPU 是空闲的观测核，D_CPUS 覆盖 D 已配置的提交、归还和轮询核。
# PMUS 是已核查物理映射的 UMMU 编号列表，例如 0,1。每组必须一致。
diag_sdk() {
    local id=$1 dir=$2 io=$3 kinds=$4
    BW24_DIAG_IO_ONLY="$io" taskset -c "$TOOL_CPU" python3 -B "$PD/bw25_system.py" run \
      --scope sdk --case "$id" --out "$dir" --kinds "$kinds" --pmus "$PMUS" \
      -- taskset -c "$D_CPUS" python3 -B "$PD/bw20_linear.py" run \
      --config "$CFG5" --batch "${BW24_BATCH:-256}" --context "${BW23_CONTEXT:-131072}" \
      --chunk "$BW20_CHUNK" --windows 128 --seed 2027 --memory-mib "$BW20_MEMORY_MIB" --out @OUT@
}
all=threads,stat,syscalls,cpu,cache,sched,ftrace,bpf,spe,ummu
diag_sdk 2501 "$RUN/sys-full" 0 "$all" >"$RUN/sys-full.private" || test -s "$RUN/sys-full/compact.json"
diag_sdk 2502 "$RUN/sys-io"   1 "$all" >"$RUN/sys-io.private"   || test -s "$RUN/sys-io/compact.json"
python3 -B "$PD/bw25_system.py" audit --scope sdk --case 2501 "$RUN/sys-full"
```

应用的冷启动和回收只付一次，探针按输入顺序串行采集，perf 解码在退出后执行。完整回放含生成输入、验证、统计，预建输入的诊断循环省掉生成与逐次验值，循环外仍做另一次 128 窗验证。两者的诊断时长、样本数量、设备流量不能替代独立计分。必要时仅对一次代表点补测 `tlb,stall`、固定 CPU 或失败项，按新目录重新运行。

```bash
# 示例仅在该组缺少 spe、ummu 时使用
diag_sdk 2501 "$RUN/sys-extra" 0 spe,ummu >"$RUN/sys-extra.private" || test -s "$RUN/sys-extra/compact.json"
python3 -B "$PD/bw25_system.py" audit --scope sdk --case 2501 \
    "$RUN/sys-full" "$RUN/sys-extra" >"$RUN/sys-2501.json"
```

## 电站 · Runtime

在新的 D 终端设置 `RT_PROFILE` 为通过无插桩配对的候选名（如 `combined`），沿用光站示例里的 `TOOL_CPU`、`D_CPUS`、`PMUS` 变量，按本站实测值填写。先用无插桩报告确认重负载回放的真实秒数。优先远端 B256 边界或压力点，再挑本地 DS 和 pinned 差距最大的同形状点。Runtime 每次仍为原始 128 步。先运行 CPU、stat、线程与调度，将 BPF、SPE、cache、UMMU 等分配给同一用例的后续诊断进程。用 `--seconds` 缩短采样窗，`--bpf-seconds` 至少 2 秒。短回放不硬塞十类探针。无远端流量的 HBM 和 pinned 不作 UMMU 验收。

```bash
source "$PD/bw25-env.sh"
bw25_profile "$PD" "$RT_PROFILE"
app=(--config "$CFG5" --host-mib "$BW20_HOST_MIB" --gpu-mib "$BW20_GPU_MIB"
     --local-mib "$BW20_LOCAL_MIB" --remote-mib "$BW20_REMOTE_MIB"
     --reserve-mib "${BW20_RESERVE_MIB:-3072}" --export packed --sample 0 --seed 2027)
python3 -B "$PD/bw20_runtime.py" plan boundary "${app[@]}" --out "$RUN/rt-plan"
# 按 plan 确认 RT_ID、实际预算和驻留比例。每个 case 对应一个形状和候选。
diag_rt() {
    local id=$1 dir=$2 kinds=$3
    shift 3
    taskset -c "$TOOL_CPU" python3 -B "$PD/bw25_system.py" run --scope runtime \
       --case "$id" --out "$dir" --kinds "$kinds" --pmus "$PMUS" "$@" \
       -- taskset -c "$D_CPUS" python3 -B "$PD/bw20_runtime.py" one boundary \
       --only "$RT_ID" "${app[@]}" --out @OUT@
}
diag_rt 2511 "$RUN/rt1" cpu,stat,threads,sched --seconds 1 >"$RUN/rt1.private" || test -s "$RUN/rt1/compact.json"
diag_rt 2511 "$RUN/rt2" bpf,syscalls,ftrace --seconds 1 >"$RUN/rt2.private" || test -s "$RUN/rt2/compact.json"
diag_rt 2511 "$RUN/rt3" cache,spe,ummu --seconds 1 >"$RUN/rt3.private" || test -s "$RUN/rt3/compact.json"
python3 -B "$PD/bw25_system.py" audit --scope runtime --case 2511 "$RUN/rt1" "$RUN/rt2" "$RUN/rt3"
```

按上一轮实测 `replay_ns` 选择 `--offset` 秒数，从 replay 标记延迟后再采样，例如 `diag_rt 2511 "$RUN/rt-tail" cpu --seconds 2 --offset "$DELAY" --crop-tail`。仅当已有样本含最后一步和排空阶段时才可给出相应热点。这个选项只允许单个带精确时间戳的 cpu/cache/spe 探针，裁去 marker 之后的样本和整窗 CPU 总量，保留实际截取范围。进程在核对 PID 前退出、有效录制不足 50 ms、样本过少均列缺测。对于次毫秒的排空，使用请求内的分段时钟，无法通过一次采样得到稳定热点。每个 CPU、调度或内存样本按 D 主线程区间分类，后台线程可能在处理其他请求或前一个窗口。

## 补测、核验与归档

- `run` 的 `--out` 必须是新目录。`@OUT@` 由采集器替换。仅在目录内有 `compact.json` 时才可把返回 1 当作可分项补测的缺口。若无文件，检查 `stderr.private`、应用退出状态、对象与日志，先恢复故障。拒绝跨 case、监控角色、软件设置、PMU 选择、命令或时间轴拼接。SDK／Runtime 仍需保留外层实验的二进制哈希和运行清单，不能在同一目录内更换库。最终 audit 默认十类，`--kinds` 仅用于明确范围的小组验收。
- 进程启动后使用 `CLOCK_MONOTONIC` 和实际 PID。SDK 关联 `phases.private`，Runtime 核对 `steps.private` 的 128 个区间与每步四段耗时，以及 `drain.private` 的 GPU 同步、封页、驻留归还和解除绑定。完整检查每个 workload 的原始账本与时间轴摘要。聚合计数只描述采集窗的所有活动，不按阶段占比强分。线程总量以首尾存活的相同 TID 与启动时间为准，列出进入和退出数量。schedstats 关闭时排队计数为 0 不能证明无等待。需要追踪指定轮询线程时对单独实验增加 `--pinned-cpu N`，要求仅一个线程亲和性为该核。
- BPF 按 `op & 127` 区分 WAIT、WAIT_BITSET、WAKE、WAKE_BITSET，保留原操作码及返回类别。正返回值归为 positive，负值分别保留（如 -11、-110）。`syscall_ns` 是同一 TID 进入到退出历时，`offcpu_ns` 只计其内部配对的切出到切入。累计值可能超出墙钟。未返回调用计入 censored。WAIT 次数不能直接说明锁竞争，需看 EAGAIN、实际离 CPU、运行队列和热点调用栈。若站点不支持 BPF，补 syscalls 与调度并保留 BPF 缺口。
- perf 计数拒绝低于 95% 的运行比例。CPU/cache/SPE 至少 100 个窗内样本及 20 个可解析的活动阶段样本才报告采集覆盖。符号覆盖低于 70% 时列 `limited_symbols`，只可报告已识别热点，先用本站同构建 debuginfo 复采再判断占比。优先按实际符号和指令偏移反汇编，失败时用 perf annotate，保留具体缺项。核对调度 tracefs 事件丢失、perf lost 及 AUX 错误。SPE 只有地址和有效 data_src 同时存在才通过，若本机 perf 缺少解码，换同源完整 perf 并在新目录只补 `spe`。各阶段的 `cpu_remote` 指 CPU 内存数据源。虚拟地址只返回去标识后的不同缓存行、OS 页数和最热 16 页占比。
- PMCG 在启动前、应用回放、退出后分别计数，核对 sysfs 事件编码、100% 运行时间、同一 PMU 集合和原数。确认资源独占及流量归属后再比较。选择 `--ummu-events tbu_tlb_cache_hit_rate,tcu_pptw_req_num` 可辅助识别静默设备，先核查本站事件。命中事件读零、复用、单位不明时保留缺项。不得删掉读零的 PMU 补齐验收。多端观测另用 `bw23_system.py capture --role A|B --pid ...` 针对本站已授权的 Worker。只能按同一次试验及屏障关联两端，不能相减异机单调时钟。
- 只在站内保留原始日志、PID、地址、命令、perf.data、符号与程序路径。归档前人工审阅 `compact.json` 或多目录 audit 输出，保留样本数、方向、单位、软件版本、候选、缺口及反证，禁止上传。多份摘要可合并为单行一个 JSON 的文本，以整轮不超过 50 个文本文件、每个不超过 5000 行为限。每项优化使用同样本量的无插桩交替配对和独立保留集复验。反例、失效配置和退化补丁另记，达到本站任务书停止条件后停止扩展矩阵。

## 开发机复查

`BINDING` 指向与同一 DataSystem 源码编出的 `rows_memory.so` 所在目录，`HISPARSE_OPS_LIBRARY` 指向 CPU 拷贝库。先在 4 核开发机上顺序运行 B089 与主线，分别给两个任务使用独立目录。示例把工具绑核 0、D 绑核 1–3，实际按 cpuset 修改。没有 SPE、UMMU 的主机只检查本机支持的类别。

```bash
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 DS_NATIVE_READ_ASYNC_CPUS=1,2
export DS_NATIVE_READ_OWNER_RETIRE=1 DS_NATIVE_READ_PAIR_SNAPSHOT=1 DS_NATIVE_READ_FUSED_ACQUIRE=1
kinds=threads,stat,bpf,cpu,cache,syscalls,sched,ftrace,tlb
taskset -c 0 python3 -B "$PD/bw25_system.py" run --scope shm --case 2591 \
  --out "$RUN/shm-sys" --kinds "$kinds" --seconds .85 --bpf-seconds 2.5 \
  -- taskset -c 1,2,3 python3 -B "$PD/bw24_shm_profile.py" "$DS" "$BINDING" --seconds @SECONDS@
python3 -B "$PD/bw25_system.py" audit --scope shm --case 2591 --kinds "$kinds" "$RUN/shm-sys"
(cd "$PD" && python3 -B -m unittest test_bw25_system test_bw23_system test_bw24_topdown)
```

`phase_ns` 对 tracefs 和 perf record 使用内层记录时间，对缺乏内层标记的计数工具使用调用起止时间。`cpu` 和 `mean_busy_cores` 对应采集器外层的 /proc 快照区间，包含启动和收尾时间。裁剪模式丢弃对应 CPU 账目。工具不修改调度参数和全局 trace 实例。现场若校验失败，先核对 `missing`、对应 `stage/cause`、`commands` 和站内私有错误，重跑缺失类别。

开发机本轮使用 BW25 绑定，B089 的九类和主线的 threads/stat/bpf 通过独立重审。B089 2.5 秒 BPF 配置下，完成 46,231 次 WAIT 类调用（累计 3.573 秒，其中切出 3.457 秒），105,461 次 WAKE 类调用（累计 0.159 秒）。这些是已配对的线程合计，不能相加推算单批时延。调度采到 5,585 个事件。cycles 与 cache-misses 样本分别为 294 和 242，符号解析比例 55.4% 和 40.5%，只能确认采集通路。x86 虚拟机未提供 ARM SPE、UMMU，后端停顿事件不可用。本地样本不用于比较两版性能或预估 URMA 现场带宽。
