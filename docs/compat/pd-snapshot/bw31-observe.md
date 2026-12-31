# BW31 系统观测与复核

沿用 [BW26 的阶段定义和 SDK 命令](../native-read/bw26-topdown.md)、[BW27 的 Runtime 环境](../native-read/bw27-field.md) 与 [同步栈采样](bw28-sync.md)。业务计分、探针实测、工具自检分别建目录。正文中的时间均以 CLOCK_MONOTONIC 对齐，线程累计时长和墙钟分开报告。

## 电站 BW26 复核

依据电站归档中 2511 的五组、2512 和 2513 各两组 compact 记录。归档没有原始 perf 文件与完整时钟，不能补签验收。

| 记录 | 原始数据 | 能确认的结论 |
|---|---|---|
| 2511 的 rt-1 至 rt-4 | 改名后报 `changed_ledger` | 原采集把命令中输出目录替换为 `@OUT@`，旧审计重算时依赖当前路径。仅改名足以改变 identity。恢复原始目录名后还需逐项审计 |
| 2511 CPU、cache、尾段 CPU | 解析率约 48.3%、59.7%、51.9%。尾段覆盖零基 0–65 步 | 未达到 70%。没有第 128 步或末次等待写入完成的 CPU 证据 |
| 2512、2513 cache | 总样本 75、28，活跃区已解析 20、1 | 两组均未达到 100 条总样本。pinned 的尾段 CPU 仅覆盖 12–75 步 |
| 2511 UMMU 负载探针 | PMCG0 依次为 100、82、66，PMCG1 为 33、0、50，顺序为空闲、负载、空闲 | perf 命令成功。PMCG1 负载窗口读 0，不能区分无流量和零命中率，整组保留缺口。不能跨 PMCG 平均，更不能从系统计数归因某进程 |
| 2511 SPE | 各类合成事件共 5,724,071 条，其中 memory 1,901,440 条 | 同一访存可同时产生多种合成事件。旧报告包含内核热点，不能将所有事件当作独立访存，更不能用 CPU TLB 代表 UMMU |
| 2511 BPF | WAKE 完成 1,445,589 次，其中 1,209,460 次返回 0。各 op 入口合计 2,690,551 次，raw 系统调用编号 98 共 2,612,433 次 | 两套入口不齐。旧工具用外部超时停止，挂接与卸载可能使探针有效期不一致。等待累计约 99.90 秒，其中离开 CPU 约 94.28 秒，跨线程求和不可当作请求延迟 |

## 先自检，再选取实际工作负载

设置 `PD`、`RUN`、`TOOL_CPU`、`PMUS`。工具线程独立绑核。UMMU 先核对 UDMA 设备、NUMA 与 PMCG 的对应关系。光站只跑真实 SDK，电站使用 Runtime。若采集进程和被测进程共享 PYTHONPATH，脚本路径必须指向本轮 checkout。

```bash
umask 077
export PYTHONPATH="$PD/../../..:$PD:${PYTHONPATH:-}"
export BW31_CPU_HZ=997 BW31_CACHE_HZ=997 BW31_CALLGRAPH=none
export BW31_SPE_USER=1 BW27_SPE_PERIOD=65536 BW27_PERF_MAX_MIB=256
python3 -B "$PD/bw23_system.py" doctor
perf version --build-options
python3 -B "$PD/bw27_doctor.py" --out "$RUN/preflight31" --cpu "$TOOL_CPU" --pmus "$PMUS" \
  --kinds cpu,cache,bpf,syscalls,ftrace,sched,stat,spe,ummu,waitstack,syncstack
```

- 此处只验证工具与解码器。自检不产生 UDMA 流量。UMMU 只能在真实传输并有空闲对照时解释。
- CPU/cache 默认保持 199 Hz、帧指针。上面的配置侧重提高短窗口覆盖，采 IP。调用栈另开一轮使用 `BW31_CALLGRAPH=fp` 并验证实际有帧指针。先确认 PMU 没有节流、丢样和虚拟化限制。频率可在 1–4999 Hz 内调整。高频采样绝不计分。
- BPF 依赖 bpftrace 支持 `nsecs(monotonic)`。自检失败先看私有 stderr、内核 tracepoint 格式、BTF 和工具版本。各探针进入同一内核时间窗，在退出前停止计数。新记录要求工具正常退出并核对原始汇总。旧记录维持原判，`clock=launcher_only` 不作为精确阶段时钟。核对 `raw_minus_entries`、`censored`、WAIT 返回码和 WAKE 返回 0，占比仅用同一类入口或完整返回作分母。若入口有差异，保留差值，分别核对 ABI、窗口边界和程序挂接，不据此估算每次操作耗时。
- SPE 默认保留内核与用户态。上面的 `BW31_SPE_USER=1` 选择 `arm_spe_0//u`。不支持时检查 PMU CPU 掩码和实际 PMU 名，再用 0 单独采集，标记混合范围。按 PID 或指定 TID 过滤，识别合成事件 memory，对 IP、data_src、addr 三路逐条比较时间序列摘要。丢样、地址缺失、时间不符都保留缺口。记录 `spe_events`，只按 memory 汇总数据源与访存足迹。SPE 为 CPU 访存抽样，不能证明设备页表粒度。
- PMCG 每次记录空闲、负载、空闲三组。失败时看 `pmcg` 三段 raw、running_pct、run_ns 和 `zero_ambiguous`。核对两端链路计数和独立负载，逐个 PMCG 做同方向单设备对照，延长采样并排除其他流量。改变 PMU 列表后另建 case，禁止删除失败设备给旧组签通过。

## 采集与按缺口复测

光站使用上文链接中的 `diag_sdk26`，保持同一完整输入、同一设备、同一进程参数，每轮启新进程。电站按本轮已核对的 Runtime 计划选远端、同轨迹本地和 pinned。先核对组名、索引、候选、内存预算和服务环境。以下电站示例中 `GROUP`、`IDX`、`PROFILE` 来自计划，`CASE27` 是该配置独立的诊断编号。

```bash
export CASE27=3151
bash "$PD/bw27-probes.sh" read "$RUN/read31" "$GROUP" "$IDX" "$PROFILE"
```

先看 `initial.json`、`final.json`、`threads-and-hotspots.json`。read、local、pinned 和 exit 分开取样。read 目标是 onload，exit 目标是调用方等待最后一批私有页完成提交。不同 instrument 的数据不能合成一次回放。目标阶段有证据与整个审计通过独立记录。自动补测 CPU 和 cache 默认用 997 Hz，可用 `BW31_RETRY_CPU_HZ`、`BW31_RETRY_CACHE_HZ`、`BW31_RETRY_CALLGRAPH` 调整。自检通过、正式样本不足时按下列顺序处理。

1. 查看各 phase 的 samples、unresolved 和 unresolved_modules。少样本先单探针独立启动，延长至覆盖完整实际阶段，再调频率。解析率低时按实际 DSO build ID 补齐完全匹配的调试符号。保持被测二进制和编译参数不变。不能只增加频率或删去未解析样本。
2. 每份 Runtime 审计的 `observations[].tail_retry` 用上次真实步骤时钟，建议在最后一步前至少约 500 ms 开始。命令使用从 1 起算的 `start_step`，结果按零基 127 查末步。按实际 `resolved_counts["127"]`、`resolved_counts["drain_seal"]` 核对，窗口重叠不能代替样本。若 `end_beyond_budget=true`，将最后一步和等待提交分两次单独采集。归一化配置必须一致。短至不足一个采样周期的阶段可保留计时证据，不能宣布符号级归因。
3. 复测保留原始目录与失败记录。新目录可整体改名，命令原文摘要、输出参数位置、步骤时钟、工作负载、启动目标和工具返回码仍要一致。旧目录先恢复原路径，严禁修改 command、时间戳、manifest 或 compact 来补签。只提交脱敏摘要。

```bash
# 同一 read 配置。START 和 SECONDS31 从本次相同配置的 tail_retry 读取。
bash "$PD/bw27-runtime.sh" sample "$RUN/tail31" "$GROUP" "$IDX" "$PROFILE" 0 none \
  --kinds cpu --start-step "$START" --seconds "$SECONDS31" --crop-tail
python3 -B "$PD/bw26_topdown.py" --scope runtime --case "$CASE27" --kinds cpu \
  --out "$RUN/tail31.audit.json" "$RUN/tail31"
# CPU 或 cache 符号率低时在采集机执行，两个参数换成实际目录与探针。
python3 -B "$PD/bw31_offsets.py" "$RUN/read31/cache" --kind cache --out "$RUN/cache31.offsets.json"
```

`bw31_offsets.py` 从带 PID/TID 过滤的原始 perf.data 重解码，逐阶段校验总条数和未解析数，输出模块名、文件相对偏移、指令助记符、当前 ELF 的 build ID 和诊断进程中 libc 动态分派的入口偏移。不输出原始地址、路径和 PID。二进制更换、运行时分派不同、样本滑移都可能导致错误归因。不得把相邻导出符号当作函数名，也不得以偏移分析代替解析率验收。先看本地私有数据，再按现场文件数量、行数与脱敏规则合并归档。

## 开发机实测边界

4 核 x86，既有 BW30 B089 和主线的 rows_memory.so，`bw24_shm_profile.py` 的 B16、每请求 64 行、两个 512 行窗口。采集器独占一个逻辑核，回放含两个读线程。CPU、cache 各 0.45 秒，BPF 2.5 秒，单轮工具验证，未用作性能比较。

| 版本 | CPU 样本 / 解析率 | cache 样本 / 解析率 | 同窗 raw futex / 操作入口 | 未完成 |
|---|---:|---:|---:|---:|
| B089 | 707 / 55.3% | 708 / 37.7% | 69,755 / 69,755 | 3 |
| 主线 | 730 / 52.6% | 690 / 38.8% | 68,597 / 68,597 | 1 |

两组移动私有目录后复核，均正确保留 CPU/cache 符号缺口。B089 read 的 CPU 样本 565 条，226 条落在 libc 未解析位置。cache 样本 579 条，341 条同类。两个版本的最高频未解析点均在 libc 文件偏移 0x17b80f，当前机器 memcpy 与 memmove 分派入口均为 0x17b800。入口附近先向量加载再比较长度，另见 vmovdqu64、vmovdqa64 循环，符合本机 SHM 行复制。采样 IP 在比较指令上不说明该比较导致缓存未命中。此证据不能推广至 ARM、UDMA 或任何网络带宽结论。开发机没有对应 SPE、UMMU，现场仍需独立验收。
