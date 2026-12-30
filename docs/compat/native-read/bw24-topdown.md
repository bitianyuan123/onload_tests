# BW24　从一步取数到指令与内存访问

目标是解释基准和候选之间的**增量**。每个结论都要带形状、试次、原始分母、证据、反例和开关回退结果。先做不带观测的配对计分，随后才做单因素诊断。结果以相同代码的独立留出复验为准。以下步骤适用于光站 B089 单 Client。电站后续可从真实 Runtime 的整步开始。

## 1　先证明慢在何处

```text
请求生命周期  admit → build index → 128 steps → post_stats → retire
单步实际序列   造输入 → 读一波 → 校验/编排 → 归还一波 → 其余处理
一波 READ      入队 → 等待读者 → 选行/固定 → 物理索引 → SQ → CQ → 结果移交
一波归还       消费结束 → 排回收任务 → unpin → free → 配额复用
```

1. 按请求数、历史字节、有效行/步、父对象数、行宽、chunk、种子、拓扑、核预算和运行版本配对。先看整段墙钟、可执行有效 GB/s、CPU ns/行和峰值驻留。将首轮、预热、末尾排空、全生命周期单列。SDK 默认提前写入历史、预绑定。`series_ns` 不含这两项。
2. 同时列 `call_GBps`、`read_release_GBps` 和 `series_GBps`。分别用波次读取墙钟、读取加释放、含生成和验证的完整系列做分母。`series_cpu_us - read_release_cpu_us` 是系列中其余 CPU 工作，包含校验和采样。并发任务的 plan、native、queue wait 可重叠，只能作为工作量。波次墙钟相加才是关键路径时长。
3. `bw24_topdown.py --sdk ...` 在每条独立 128 步记录内按 read+release 排序，取最近秩 p99 所在步及之后的步，与中间 50% 比较。读取和归还用同一步的配对值，二者的差额之和应等于总差额。128 步只有两个尾部次序统计量。遇到长尾扩大至 512/1024 步和独立进程重复，不能将几次 p99 的平均称为合并分位数。
4. 针对最差形状及其相邻批量，核对 `phases.jsonl` 的 step、calls、waves、SDK 和 native 增量。时间最多或贡献增量最大的阶段先下钻。异步归还同时检查 window_used、异步任务进出、unpin/free 和 retire。整段变慢即保留退化证据。

## 2　把墙钟与 CPU 分开

|问题|证据与操作|反证|
|---|---|---|
|调用方是否等调度|D、原生读者、提交者、JFC 轮询、A/B Worker 分角色。存 `ps -L`、task status、schedstat、CPU→核→NUMA、频率、SMT、cpuset、IRQ、上下文切换和迁核差分。`runtime_ns/墙钟` 是平均忙核数，runqueue 单列|固定总核数，把读者从跨 NUMA 移回同节点，反转顺序；受限 cgroup、编译干扰、频率变化需重跑|
|唤醒、锁或阻塞|perf sched 与 tracefs 分别测 switch-out→wake、wake→switch-in、可运行抢占与迁核。BPF 按 syscall 编号、futex op 和返回值聚合。抓一个慢线程的用户栈定位锁、GIL、condition_variable 或队列等待|`EAGAIN`、wake 操作和实际睡眠分开。占 syscall 99% 不代表占墙钟 99%。同一等待不得再加到 CPU 时间中|
|在执行还是在空轮询|cycles、instructions、task-clock、IPC、cache MPKI、上下文切换、页错误。单独查 `udma_u_poll_jfc`、credit、post、unpin 的每万行 CPU 和每百万 WR 消耗|对照每 SQ 一个 JFC 和共享 JFC，改变轮询批量或短自旋，要求有效带宽与 CPU 一起改善|

对已定位的热点线程，使用 `bw23_system.py capture --pinned-cpu CPU`。在独立诊断脚本副本中只给对应 capture 增加参数，不给系统级 UMMU 增加 TID。固定 CPU 唯一匹配失败时用同一活进程的 TID，不能复用上一进程的编号。`sched/ftrace` 默认只采调用线程。B 端要用本机 `--pid` 单独采集。双端用试次、载荷、角色和屏障关联，不能相减两台主机的单调钟。

## 3　自顶向下分析 Arm 核内开销

先用 `perf list --details`、PMU sysfs 和本站 CPU 型号对应的事件文档确认事件语义。若平台提供 top-down 指标组或 slots 事件，优先记录原生指标名、公式、分母、单位和可用比例。区分 Retiring、Bad Speculation、Frontend Bound、Backend Bound，后端再分核心执行和内存等待。平台不提供相应分母时，只报告证据支持的方向，禁止套用其他微架构的发射宽度或强行拼出 100%。

```bash
perf list --details >"$RAW/perf-list.private"
cat /sys/devices/system/cpu/cpu0/cache/index*/coherency_line_size
getconf PAGESIZE
# 仅在已运行的长诊断窗内使用当前线程号。每组另起一次，核实运行比例。
perf stat -x ';' -t "$TID" -e cycles,instructions,branches,branch-misses -- sleep 2
perf stat -x ';' -t "$TID" -e cycles,instructions,cache-references,cache-misses -- sleep 2
```

每次硬件计数运行比例至少 95%，事件冲突时拆组并保留 cycles、instructions 对照。前端假设检查指令缓存、iTLB、分支恢复及代码尺寸。后端假设检查 load/store、L1D refill、L2/LLC refill、数据 TLB walk、NUMA 和互斥。若 PMU 只提供 stall cycles，前后端 stall 可以重叠，按 cycles 单列。使用 `perf record -e cycles:u` 与 cache-misses 分轮采样，`perf report --no-children`、`perf annotate`、含调试信息的对应二进制与相对指令偏移交叉验证。必要时加一轮内核栈和带帧指针或 DWARF 的同源诊断构建，记录符号、行号和反汇编。符号未解析比例超过 10% 时先修复 build-id、DSO、FP 或解码问题，低样本阶段保留不确定性。

## 4　按时间对齐热点和访存

`bw24-observe.sh` 在 10 个独立进程中各跑一种采样，原始资料只留现场。`window/phases.private` 只在诊断循环记录同机单调时间戳 `[开始读,读返回,开始归还,归还完成]`。`bw24_topdown.py` 检查 PID、shape、窗口和顺序，按半开区间关联每个 perf 样本与 CPU、cache、SPE 指令。`outside` 包含生成输入、统计、调用间空隙或诊断循环之外的工作。多线程样本属于该时段，不能直接推断每个采样线程在执行那段业务。每组另取线程样本验证。

- `sys-0` 保留生成和验值。`sys-1` 在诊断区间重复预建输入，跳过 NumPy 字节 oracle，仍核对会话、请求及完成统计，随后额外执行正常的 128 步全量验值。两组对照用于估计驱动程序干扰，不进入速度排名。
- SPE 从 `perf report --mem-mode` 或 `time,data_src` 判读 data source、cache/TLB。再从 `time,addr` 按阶段统计采样的虚拟 cache line 数、OS 页数、最高频 16 页的样本比例和地址为 0 的样本数。地址、IP、原始内存样本仅保存在站内私有文件。遇到本站 perf 输出列差异，先在现场核对事件/地址语义再适配解析器并加回归。没有地址时保留缺口。该数据不代表完整工作集、物理页数或 UDMA 的 UMMU 命中率。按相近采样量和运行时间对照。
- 对照固定历史量下父对象 160 与约 4751 的地址分散场景。核对 chunk 数、dense、direct_slots、授权查找、读者等待、NUMA 访问与访存密度。若展开已消失且 plan 变短、总时长不变，继续追踪 WR 准备、CQ、释放和外部 CPU。
- 确认 4 KiB 或实际基页、THP、HugeTLB 的物理驻留、映射粒度和节点。记录 smaps、numa_maps、缺页、分配/注册时间、PMCG 空闲→负载→空闲。UMMU 事件单位不明时原样归档，不换算百分比。CPU SPE 和系统级 UMMU 分开解释。

## 5　数据面和因果验证

同一 byte trace 按裸 READ、prepared、indexed、Runtime 顺序对照，只有队列、页型、地址顺序、工作集、活跃窗口和核预算一致才能计算层间比例。若缺少匹配分母则只给绝对值。看 `WR/s → post/s → 每链 WR → 每轨每 SQ 活跃窗口 → 在途上下界及空闲比例 → CQE 回收和唤醒 → 归还`。同一配置轮换发送深度和核数，检查先饥饿还是先信用阻塞。已分配 SQ 没有记录时另列空队列，不能从活跃队列平均推导整机占用。

每个候选保留一条记录，列出形状、代码 SHA 与补丁、瓶颈阶段、同批增量、TID 角色、支持样本与未解析数、硬件计数、函数及相对指令、反证实验、可预期变化、实测方向和回滚结果。若只看到相关性，标记“尚未确定”。仅在缩短目标阶段、整步和 CPU 守住约束、反向开关可复现且独立留出通过时建议保留。对照失败时指明下一条最低成本的验证路径。

## 6　开发机或站内 ARM SHM 复验

完成任务书第二区的 `rows_memory` 构建后，在独立终端运行。每个采样器换目录与编号，`READ_CPUS` 指向两个独立可用核。用 `--kind` 切换 cpu、cache、stat、threads、syscalls、sched、ftrace、bpf。ftrace 时长建议 0.25 秒；bpf 建议 6 秒。每个采样命令独立运行，避免把 BPF 和 perf 的系统扰动混入对照。这里使用真实 C++ 计划和内存映射替代传输，不需要运行 Worker。

```bash
(
    set -euo pipefail
    export DS_NATIVE_READ_ASYNC_CPUS="${READ_CPUS:?two CPUs}" DS_NATIVE_READ_OWNER_RETIRE=1
    out=$(mktemp -d "$RAW/shm-observation.XXXXXXXX")
    export BW23_WINDOW_DIR="$out/window" BW23_PAUSE_SECONDS=2
    mkdir "$BW23_WINDOW_DIR"
    python3 -B "$PD/bw23_system.py" capture --role D --kind cpu --trial 249000 --case 2404 \
        --seconds 2 --out "$out/obs" >"$out/summary.private" 2>&1 &
    observer=$!
    rc=0
    python3 -B "$PD/bw24_shm_profile.py" "$DS_B089" "$RUN/binding" --seconds 10 >"$out/shm.private" || rc=$?
    echo "$rc" >"$out/app.exit"
    if ((rc)); then
        kill -TERM "$observer" 2>/dev/null || true
        wait "$observer" || true
        exit "$rc"
    fi
    wait "$observer"
    python3 -B "$PD/bw24_topdown.py" --system "$out/obs/summary.json" --out "$out/topdown.private"
)
```

`bw24_shm_profile.py` 先预热和验值，循环仅复用已准备的行对，结束后另做 128 步全量字节检查。本机若不提供采样事件或权限，保留缺口及最小失败信息。SHM 结果使用 `bw24-shm-profile` 标签，不能替换设备现场的双机验收材料。
