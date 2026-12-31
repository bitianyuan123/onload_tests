# BW26　从 128 步关键路径定位到线程、访存和物理链路

后续定位请用 [BW27 分析和曲线](bw27-diagnosis.md) 与 [双站采样任务](bw27-field.md)。本页保留 BW26 部署及历史复验步骤。

本节用于双站确定优先优化哪一段，也用于开发机 SHM 回放。复用 [BW25 采集规范](bw25-topdown.md)、[原始时间轴校验](../pd-snapshot/bw25_system.py) 和 [BW26 复核工具](../pd-snapshot/bw26_topdown.py)。计分和诊断始终分开，B089 是唯一现场版本。光站聚焦 SDK，电站覆盖单层 HiSparseRuntime、pinned、本地和远端 DS。

## 先保留一个可以反驳的假设

先从相同 seed 的无插桩配对选出一个差距最大的代表点、一个能推翻假设的反例。比较前固定分支、实际加载库、线程与 NUMA、页配置、有效窗口和 ledger。两个站点不同设备或不同策略的结果不能相减。按下面的顺序决定要不要加测。

| 先看哪里 | 可能需要确认的机制 | 最短的对照 |
|---|---|---|
| 准入、活动时间、排空、回收、波间隔 | 历史上传、查询或批量释放掩盖了关键路径收益 | 复用已有历史与全新请求分开，比较 purge=1/32。生命周期和步吞吐分别给数 |
| 128 步、最慢 8 步、最后一步加排空 | 写线程把等待转移到 READ，或上一批尾页晚确认 | 比较相邻两步的 acquire、窗口等待、写回、封页提交/安装和 drain。核对尾页数、重试、积压与可见性。不要只看 drain |
| SDK 的计划、post、实际在途、CQ、lease 归还 | 计划没做好，信用耗尽或 GPU 仍持有窗口 | 比较同轨迹已准备输入与完整回放。按 SQ 报在途时间积分、空段、WR/post、实际 CQE、待回收字节和 CPU ns/行。四窗 W4 无第五窗，不用于证明持续补位 |
| 调度、锁与唤醒 | 忙轮询、空唤醒或等待者被调度出去 | 对照独立签发核、轮询核和读线程。先按匿名线程和 CPU 区分角色。futex 从 WAIT、WAKE、返回值、切出时间到调用栈逐项核对 |
| 函数、指令、Cache 与内存 | 共享写热点、索引展开、跨 NUMA、页表工作集过大 | 分别变更紧凑尾页、访问集、核绑定或注册页。先验证 128 步数据一致，再对比 IPC、MPKI、SPE 及 PMCG。一次只改变一个因素 |

先确定能解释多少关键路径差额，再采集有区分力的信号。保留有代表性的负结果。若两次相反顺序预筛均无实质改善，切换假设。最终候选另做无采样复验。不要从短暂的采样峰值推导吞吐。

## 采集与自动复验

沿用双站任务书的 D 进程环境和已确认候选。若已采集 BW25 格式目录，可直接复核，缺项再用新入口补采。将 [BW25 命令](bw25-topdown.md) 中的 `bw25_system.py run` 改为 `bw26_topdown.py run`，其余 workload 命令、占位符和时间参数保持一致。BW26 复用原采集与校验，在原始账内额外保存每个成功匹配的线程。原始 `bw25_system.py audit` 和任务书的 closeout 均保留。

在 D 进程终端先核查 `python3 -B "$PD/bw23_system.py" doctor`、`perf version --build-options`、可用 PMCG 编号和符号文件。TOOL_CPU 和 D_CPUS 使用互不重叠且符合 cpuset 的核。每次 `--out` 必须是新目录，不能覆盖已有结果。

### 光站

在已装入候选环境的子 shell 运行。原有完整输入组和预建输入组分别使用自己的 case 和目录。下例适用于已选定的 128K B256 工作负载。

```bash
diag_sdk26() {
    local id=$1 dir=$2 io=$3 kinds=$4
    shift 4
    BW24_DIAG_IO_ONLY="$io" taskset -c "$TOOL_CPU" python3 -B "$PD/bw26_topdown.py" run \
      --scope sdk --case "$id" --out "$dir" --kinds "$kinds" --pmus "$PMUS" "$@" \
      -- taskset -c "$D_CPUS" python3 -B "$PD/bw20_linear.py" run \
      --config "$CFG5" --batch 256 --context 131072 --chunk "$BW20_CHUNK" \
      --windows 128 --seed 2027 --memory-mib "$BW20_MEMORY_MIB" --out @OUT@
}
diag_sdk26 2501 "$RUN/sys-full" 0 threads,stat,cpu,cache,sched,ftrace,syscalls,bpf,ummu \
  >"$RUN/sys-full.private" || test -s "$RUN/sys-full/compact.json"
diag_sdk26 2501 "$RUN/sys-spe" 0 spe --seconds 0.30 \
  >"$RUN/sys-spe.private" || test -s "$RUN/sys-spe/compact.json"
python3 -B "$PD/bw26_topdown.py" --scope sdk --case 2501 --out "$RUN/td-2501.json" \
  "$RUN/sys-full" "$RUN/sys-spe"
```

预建输入组改为不同 case、`io=1`，只补能验证开销归因的探针。若使用不同候选、pinned CPU、命令或 PMU 列表，必须另建对照，不与正式组混拼。SDK 的 `trace` 记录诊断循环的波数、读加释放及阶段总时长，诊断重复波次数不作为 128 步正式分母。

### 电站

先按实际运行时长安排探针。下例沿用 [电站执行步骤](bw25-topdown.md) 中准备的 `app` 数组与已核对的 `RT_ID`。改变候选时用该候选的真实环境，避免再次固定成历史参数。按需替换 case 编号、组和目录。

```bash
diag_rt26() {
    local id=$1 dir=$2 kinds=$3
    shift 3
    taskset -c "$TOOL_CPU" python3 -B "$PD/bw26_topdown.py" run --scope runtime \
      --case "$id" --out "$dir" --kinds "$kinds" --pmus "$PMUS" "$@" \
      -- taskset -c "$D_CPUS" python3 -B "$PD/bw20_runtime.py" one boundary \
      --only "$RT_ID" "${app[@]}" --out @OUT@
}
diag_rt26 2511 "$RUN/rt1" cpu,stat,threads,sched --seconds .8 >"$RUN/rt1.private" || test -s "$RUN/rt1/compact.json"
diag_rt26 2511 "$RUN/rt2" bpf,syscalls,ftrace --seconds .8 >"$RUN/rt2.private" || test -s "$RUN/rt2/compact.json"
diag_rt26 2511 "$RUN/rt3" cache,ummu --seconds .8 >"$RUN/rt3.private" || test -s "$RUN/rt3/compact.json"
diag_rt26 2511 "$RUN/rt4" spe --seconds .3 >"$RUN/rt4.private" || test -s "$RUN/rt4/compact.json"
```

末步单独采 CPU。先从相同形状上次回放的 `window/steps.private` 最后一行读 `start_ns`，减去同目录进程标记的 `start_ns`。以该秒数减去工具启动和抖动余量作为 DELAY，最低为零。用实际末步和 drain 长度选择 SECONDS_TAIL。以下示例只在窗口足够长时运行。

```bash
diag_rt26 2511 "$RUN/rt-tail" cpu --seconds "$SECONDS_TAIL" --offset "$DELAY" --crop-tail \
  >"$RUN/rt-tail.private" || test -s "$RUN/rt-tail/compact.json"
python3 -B "$PD/bw26_topdown.py" --scope runtime --case 2511 --out "$RUN/td-2511.json" \
  "$RUN/rt1" "$RUN/rt2" "$RUN/rt3" "$RUN/rt4" "$RUN/rt-tail"
```

短回放先一项短窗，`--seconds .15` 起，根据可解析样本数增加。重点做 threads、stat 和一项与假设相关的探针。BPF 至少 2 s，实际回放不够长时另做同路径重放或明确缺项。不要通过修改标记范围、把进程启动算作回放、降低正式门槛或跨负载拼接取得通过。pinned、HBM 没有远端传输，可明确使用 `--kinds threads,stat,cpu` 做局部验收，不可据此声称通过远端十项。

### 验收含义

- 退出 0 只代表 `requested` 中的观测合格。输出 JSON 且退出 1 表示存在缺口。没有输出先核对输入账、case、程序退出状态和身份一致性。若某项失败，保留该目录并加入同形状的新目录，复核合并覆盖。不能重复利用相同 evidence。无样本时不得把计数填零。
- `missing` 是未采到或未通过校验的传感器。深度分析默认十项。symbol coverage 低于 70% 的类别写入 `limited_symbols` 并标 gap。先恢复匹配的 build-id 和 debuginfo，再复验。个别函数中的指令百分比以该函数为分母。程序级热点要对照各阶段全部样本和 unresolved 个数。
- `gaps` 分开记录未覆盖全线程、缺原始时钟、末步 CPU 无真实样本、DS 封页排空无真实样本。只看区间相交或 step_range 不算命中。时间戳按左闭右开区间匹配，逐阶段样本数必须和已解码报告一致。末步索引为 127。只有几个样本时仅证明覆盖，不能据此宣称根因。若持续时间太短，保留单步时间和负结果。
- 原始目录先复验 identity、ledger、marker、阶段和命令返回码。历史 `compact.json` 可以直接作为路径回看，但总是报告缺原始时钟。不要将其与新目录混合做验收。`observations[].trace.values` 按 `columns` 给出 128 步，空值表示未观测。每个探针的 `step_overlap_ns` 和 `sample_counts` 分别表示窗口覆盖与实际样本。跨 PID、跨时段不能按步骤强行合并。off-CPU 和 GPU event 与主机计时不可直接相加。
- `cpu.matched_sum` 是首尾均存活且 TID 与出生时间一致的所有线程之和。另列 born、exited、focus 和忙碌核等效值。threads 探针额外返回完整匿名线程表。worker 仅在同次运行有效，可用亲和性和签发、轮询、主线程配置交叉定位。默认 focus 指 D 主线程，`--pinned-cpu` 时指唯一绑定的目标线程。schedstats=0 时 runqueue 为零不能证明无等待。仪器内层时间、/proc 外层快照及 PMU 运行时间分别给出，切勿互换分母。

## 越过计数器的边界

1. 先检查 `perf stat` 的 cycles、instructions、cache misses、context switches、migrations、缺页及运行比例。仅代表点按支持情况附加 `--kinds stall,tlb`，普通 stalled cycles 不能推算 ARM 四类 slots 占比。IPC、MPKI 比较应使用同一工作量和计数范围。
2. 用 perf record 的模块、函数、相对指令偏移及 annotate 对照源码。ftrace、sched 与 BPF 按相同 TID、monotonic 窗口和线程角色定位。区分 WAKE 返回零、WAIT 返回 EAGAIN、真正睡眠、超时和窗口未返回。若需证明锁归属，另采短时 futex 用户栈与唤醒线程，站内按脱敏地址分桶，不导出进程地址。线程累计等待大于墙钟是正常现象。
3. SPE 先单项短窗验证，核对 data_src 和地址足迹、有效 cacheline/页样本和零地址。若解码无进展，保留失败信息，单独缩窗重试一次，不让其阻塞 PMCG 或收尾。用相同工作集、页规模及核绑定作交叉对照。CPU dTLB、SPE 页足迹、UMMU 页表是三组独立证据，设备注册粒度按 [bw18_ummu](../pd-snapshot/bw18_ummu/report.py) 的实际映射报告核对。
4. `ummu` 默认查 `tbu_tlb_cache_hit_rate`，按本站 PMCG 列表取每设备 [空闲前、工作中、空闲后] 原数。计数为系统范围，零值语义不明不能解释为 0% 命中。先核查 `ubctl ls` 和 `urma_admin show topo`，双端分别记录芯片、控制器、IODie、port、UDMA、EID 的站内对应关系。用 [bw11_counters.py](../pd-snapshot/bw11_counters.py) 先预览并校准 `-d` 选择器。NL/DL 读清计数须有唯一采集者，先空载，再同负载双端同窗，不能并行读同组寄存器或自动重试读清接口。只看到链路 up、多 SQ 或 EID 不能断言多口有流量。应用有效字节、端口包数、物理字节、单 SQ 在途分别列示。没有可靠包长或计数转换时不换算 GB/s。

## 本地复核

在相同开发机绑定上，用 [BW25 SHM 命令](bw25-topdown.md) 替换为 BW26 的 run 和上述复核入口。B089 的 threads、stat、syscalls、sched、ftrace、cpu、cache、bpf 均有结果，cpu 232 个样本中解析 58.6%，cache 238 个样本中解析 41.2%，按新规则判 gap。主线 threads、stat、syscalls、sched、ftrace 五项复核通过。x86 虚拟机没有现场 UMMU 与 SPE，不推算 ARM 算力或传输上限。归档不含 PID、地址、二进制采样和私有目录。保留验证版本、执行参数、分母和失败原因，在现场安全约束内汇总。
