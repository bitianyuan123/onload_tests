# BW23　同配置裸 READ 与系统采样

本文用于 BW22 后的诊断轮。两站各测本站 DataSystem B089，工具和库使用本站实际 UMDK 版本。D 为发起推理或 indexed READ 的进程，A 为本机 Worker，B 为远端 Worker。Client 直读的提交和完成线程在 D，代理模式在 A。只采 A 的 Worker 日志无法解释 Client 直读。

## 匹配裸读的证据

光站 BW22 `SPARSE_FAILURE stage=ds_jfs_version` 在创建 Jetty 前发生。探针按 perftest **前端**版本拒绝了 B131。这个错误没有测到链路，不能由此推断 B131 不支持 DS 请求的队列形状。旧报告的 `--stock` 结果仅供参照。

| 项目 | B089 和主线 DS | PT89 探针 | PT131 探针 |
|---|---|---|---|
| 发送请求 | `src/datasystem/common/rdma/urma_resource.cpp` 构造 `urma_jfs_cfg_t` | `perftest_resources.c::fill_jfs_cfg` 根据 `single_path` 设置多路径位 | B131 原始 `fill_jfs_cfg` 清空 flags 后没有设置多路径位 |
| 诊断适配 | 不修改 DS 库和驱动 | 匹配模式省略 `--single_path` | `bw8_b131.py::adapt` 仅改 SHA 校验过的构建副本，在 `HS_DS_JFS=1` 时置位。PT131 的 `--single_path` 会设置 `bond_level=port`，按 `HS_RAW` 拒绝混用 |
| 请求及回读 | RM、发送 SGE 上限 13、默认顺序、inline 0、rnr_retry 7、err_timeout 0、multi_path 1、指定 priority | 同左，独立 JFC，实测每个 SQ 的返回配置 | 同 PT89，额外记录 `pt_version=131`、`ds_contract=23` |
| 不能等同的部分 | DS 默认初始化 max_rsge，使用共享接收资源和自己的内存池、租约、调度及完成线程 | 裸 READ 限定单远端连续源，显式 `max_rsge=1`、JFR 接收向量长度 1 | 与 PT89 同一限制。B131 `urma_types.h` 将 multi_path 注为 ubagg 专用，非 bond 上回读为 1 不能证明物理多端口 |

`max_sge=13` 是 Jetty 容量。这里实发仍为逐离散连续源 READ，不能按 13 行/WR 换算带宽。`urma_sparse_probe.c` 逐 SQ 核对返回的配置结构和绑定的 JFC。它并未读取硬件寄存器。`bw5_native.validate` 复验日志，`bw5_ladder.load_pair` 核对两端报告。旧 PT89 的结果字段保持兼容。两侧必须重新构建，不能把旧 PT89 可执行文件拿到 B131 实装库上试配。

在 A、B 各自的私有 shell 恢复本站经核验的 `PD RAW RUN UMDK_PROBE_SRC CFG_RAW SIDE PORT PRIORITY ONE`。用新目录，保留 BW22 产物不动。用 `bw23-field.md` 的角色初始化方式和 `bw18-application.md` 第 2 节取得一份单轨、无诊断、未开启保序对照、`q4c64 large`、64 窗的 DS 结果。D 配置四个 issue 核和四个 poll 核，各 Jetty 一条独立 JFC。`JFC18` 和 `PRIORITY` 取本次签发进程的 `URMA_NATIVE_READ_JFS` 日志值。若只有其他几何能通过，两个端点与 DS 同改。

```bash
set -euo pipefail
umask 077
export URMA_INSTALLED_INCLUDE="${URMA_INSTALLED_INCLUDE:-/usr/include/ub/umdk/urma}"
build23=$(mktemp -d "$RAW/match23.XXXXXXXX")
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$build23/probes" >"$build23/build.private" 2>&1
grep -E '^BW23_JFS_ARGS_OK pt_version=(89|131) modes=stock,ds$' "$build23/build.private"
export PROBE="$build23/probes/urma_sparse_probe"
sha256sum "$PROBE"
ldd "$PROBE" >"$build23/ldd.private"
export SIDE PORT PRIORITY CFG_RAW RAW
raw23=(python3 -B "$PD/bw14_ladder.py" raw "${ONE:?}" q4c64 large "${TRIAL23:?}" --jfc "${JFC18:?}" --windows 64)
"${raw23[@]}" >"$build23/plan"
python3 -B "$PD/bw10_caps.py" "$build23/plan" "$CFG_RAW"
# 先在 B 启动，再在 A 使用相同试次号启动
"${raw23[@]}" --run >"$build23/out.private"
grep '^SPARSE_CONFIG ' "$RAW/t$TRIAL23-$SIDE/local-0.log"
```

回到 D，`RAW_A` 和 `RAW_B` 指两端在现场合验的对应目录。沿用已有的站内合验流程，禁止向场外传文件。再以新编号做 `--stock` 对照，不能将 stock 传给下面的匹配器。

```bash
python3 -B "$PD/bw14_ladder.py" compare "$RESULT" \
  --raw-a "$RAW_A/t$TRIAL23-A" --raw-b "$RAW_B/t$TRIAL23-B" \
  --issuer-log "$ISSUER_LOG" >"$RUN/matched-$TRIAL23.json"
```

- 核对 `SPARSE_DS_ORDER`、WR、post、CQE、队列深度和同序带宽。另测 small、fixed16、fixed64，固定与 `--rotating` 分列。若返回字段或几何不符，保留故障阶段、请求和实际值，先消除差异再算利用率。
- 584 B 单轨的匹配裸读只可用于这个形状。不能拿它作 656 B、双轨、Runtime 或混合驻留的带宽分母。用同站、同轨、同批次的有效字节除以实际持续时间。固定行序与旋转行序、活跃时间与完整墙钟分别列出。禁止把独立进程各自的峰值相加。

## 独立诊断轮

`bw23_system.py doctor` 列出工具、tracefs、系统事件和 PMU 的存在情况。是否有权限及事件能否工作由每次采样决定。诊断轮不得计入速度、p99 或优化保留条件。以已通过校验的同一 D 配置反复运行，固定轨迹、页型、核组、批次、方案、采样前后的二进制和共享库。默认选择 **一个观测手段、一轮一个进程**。在测量核以外的空闲核运行诊断器。私有原始文件留在本机，不上传。

```bash
umask 077
ulimit -c 0
python3 -B "$PD/bw23_system.py" doctor
```

在已配置 SDK 队列、物理索引和批内并行参数的 D shell 中使用下例。脚本读取 `bw20_linear.py` 在预热后创建的 `bw23_windows.mark` 文件，按 PID 和线程启动时刻复核身份。应用在开始前写 `(0,0)`，随后写 `(start_ns,0)`，结束时写 `(start_ns,end_ns)`。采集进程启动、附加与退出必须全部落入这个本机单调钟区间。传入的 `--case` 是同一试验条件编号，`--trial` 每次唯一。

```bash
observe23() (
  set -euo pipefail
  local kind=$1 trial=$2 seconds=$3
  shift 3
  local base="$RAW/sys-$trial"
  mkdir -m 700 "$base" || return 1
  export BW23_WINDOW_DIR="$base/window" BW23_PAUSE_SECONDS=3 BW23_DIAG_SECONDS=12
  mkdir -m 700 "$BW23_WINDOW_DIR" || return 1
  python3 -B "$PD/bw23_system.py" capture --kind "$kind" --case "${CASE23:?}" \
      --trial "$trial" --role D --seconds "$seconds" --out "$base/obs" "$@" \
      >"$base/obs.private" 2>&1 &
  observer=$!
  rc=0
  python3 -B "$PD/bw20_linear.py" run --config "$CFG5" --batch "${BATCH23:-256}" \
      --context 16384 --chunk "${CHUNK23:-4096}" --windows 128 --seed 2027 \
      --memory-mib "$BW20_MEMORY_MIB" --out "$base/linear" >"$base/app.private" 2>&1 || rc=$?
  printf '%d\n' "$rc" >"$base/app.exit"
  if ((rc)); then
    kill -TERM "$observer" 2>/dev/null || true
    wait "$observer" || true
    echo "diagnostic workload failed $kind $trial" >&2
    return "$rc"
  fi
  wait "$observer" || { echo "missing $kind $trial" >&2; return 1; }
)
export CASE23=2301 BATCH23=256
trial=230100
for kind in threads stat syscalls cpu cache sched ftrace bpf spe ummu; do
  trial=$((trial+1))
  seconds=2
  if [[ $kind == bpf ]]; then seconds=6; fi
  observe23 "$kind" "$trial" "$seconds" || echo "inspect $RAW/sys-$trial"
done
python3 -B "$PD/bw23_system.py" audit --role D --case "$CASE23" --require-window --require-exit \
  "$RAW"/sys-*/obs/summary.json >"$RUN/system-$CASE23.json"
```

`BW23_DIAG_SECONDS` 仅延长 SDK 同一进程、同一索引上的诊断循环，保持逐批校验。它包含造输入、取数和验证，不能把所有样本归入 DS。`BW23_PAUSE_SECONDS` 发生在窗口外，不能替代诊断循环。不得复用带这些环境变量的 shell 计分。

- 电站另对 `bw20_runtime.py one` 做同一套诊断，每次从 `plan` 选出一个 `--only`，保留同样的预算和 `--export`。将上例中的 SDK 命令替换成对应 Runtime 调用，去掉 `BW23_DIAG_SECONDS`。Runtime 的标记范围包括选行、onload、写回、校验和最终 drain。短轮可以先试 `--seconds 0.05` 的线程统计，超出窗口一律作为缺测。选用较长的压力回放观察函数和系统行为，禁止把压力回放的热点直接归因于短轮。`HISPARSE_BW23_PROFILE=1` 的分段与系统采样分开跑。用 `boundary` 查 ~64/128 步附近的封页，`focus`、`pressure` 的前置同步与关闭镜像仅作反证。写入环节关掉后不能检查新增行的后续读回。
- 指定 `--tid TID` 限定某一线程，或 `--pinned-cpu N` 选择预热后唯一固定在该核的线程。没有唯一匹配或首尾掩码改变就拒绝归因。线程名和 TID 只在现场结合 `ps -L -p PID -o tid,psr,comm`、`/proc/PID/task/TID/status`、签发日志核对。分开覆盖调用、规划、签发、轮询、封页和回收线程。`sched/ftrace` 默认主线程，其他 CPU 工具默认整个进程。
- 在 A 机同一单调钟域可用 `--role A --pid "$A_PID" --window-dir "$BW23_WINDOW_DIR"` 在单独的应用复测轮观察 A Worker。B 机用 `--role B --pid "$B_PID"` 在持续负载期单独测量，不能直接拿 D 的单调时间戳。两机以试次号关联，时钟误差不明时禁止宣称某个 B 事件与 D 的某个慢步严格重合。未获得应用标记的采样单列，不能通过 `--require-window`。
- 应用进程以非零状态退出或缺少 `app.exit` 时，`--require-exit` 将该轮列为缺测。自动验收保留 `missing`、`gaps` 和每项摘要的 SHA-256。拒绝重复试次、缺失区间、进程提前退出、不可用事件、采样丢失及无法解析的证据。失败与替代证据都要列出。`--require` 是逗号分隔的诊断子集，仅可检查阶段进展，完整报告仍须运行默认全项审计。若缺测，仅提交缺测说明，不得把局部跑通当成全覆盖。

## 观测结果与可证伪判断

| 采样 | 输出和限制 | 对照 |
|---|---|---|
| threads | `/proc/PID/task/*/schedstat`、上下文切换、切出、缺页、CPU 及亲和性，输出首尾均存在的线程增量和新生/退出数。首项是选中线程。`schedstats=0` 或无运行队列计数时不能由 0 推断无争用 | 固定提交和轮询核组，保持 NUMA 不变，再单独切换 CPU 绑定，核验真正触发的并行度 |
| stat、syscalls | task-clock、cycles、instructions、cache-references、cache-misses、迁移和缺页。运行覆盖小于 95% 标为缺测。另用 raw_syscalls、futex、sched_yield tracepoint 计数 | 比较每有效行 cycles、IPC、MPKI。原始 cache-misses 事件的硬件含义取决于本机 PMU，不能直接叫作 LLC miss |
| cpu、cache | `perf record -g` 使用帧指针，`report`、`script` 统计采样函数、相对指令偏移、未解析比例以及每 100 ms 样本数。默认 annotate 采样数最多的函数，可传 `--symbol`。perf 失败再用同一 DSO 的 objdump 逐个校验偏移，显式记录 `objdump_after_perf_failure` | 按 CPU 时间、数据访存样本与原始调用栈确认物理索引、计划、拷贝、验证、提交、轮询、写回各自的占比。无符号或调用链断裂时用保留调试符号和帧指针的诊断构建复测 |
| sched、ftrace、bpf | `perf sched timehist` 只录目标 TID 的 switch、wake 和 migrate。ftrace 复用 `bw17_trace.py` 的临时独立实例，检查丢失和上下文，支持 0.05–5 秒。bpftrace 使用 `rows_wait.bt` 的 syscall 编号、futex 操作和返回码、off-CPU、wake-to-run、runnable 直方图 | 区分任务主动睡眠和排队等 CPU。futex 调用次数不等于实际阻塞次数。长等待用 `profile_rows.sh` 的 futex 专项在现场查阻塞点用户栈。保留返回码和时长，避免将 GIL、条件变量、驱动或通信等待混在一起 |
| spe | 按 `doctor` 的设备传 `--spe arm_spe_0`。原始 `perf report --mem-mode` 留在本机，摘要仅保留函数和相对偏移 | 结合 load latency、数据源、NUMA、TLB 的本机可解码事件评估访问热点。CPU SPE 不能测量 UDMA 的 TLB |
| ummu | 仅在独占环境运行系统级 PMCG。按本站映射选择 `--pmus 0,1`。按 sysfs 核对 `tbu_tlb_cache_hit_rate` 事件号，拒绝 multiplex，0 标为含义不明。可另跑 `--ummu-events tbu_ptw_latency` | A、B 分开测空闲、负载、空闲和同 NUMA 不同页型。同一工作集不同顺序才可推断 TLB 相关性。PMCG 不能证明映射叶大小，也不能仅凭系统计数归因到单进程 |

保留每次 `case/trial`、角色、版本、运行选项、实际字节、窗口、有效样本数和归一化分母。不同诊断轮的耗时不能相加；采样比例不能当作精确微秒数。若 CPU/缓存样本很少、未解析比例高、支持的事件不足或有明显干扰，扩大诊断负载并在单因素反向对照后再判断。队列饥饿、可用信用不足和实际链路饱和需要另查已完成 WR、在途峰值与分布、post 周期、空轮询、CQE 和端口活动。

每轮的 `private/`、带地址的 trace、perf.data、配置、二进制、源码反汇编、原始输出和调用栈都只留现场。`summary.json` 不包含目标 PID、原始指令地址及调用指令的参数，程序符号、模块名、拓扑和 CPU 集仍需现场人工复核。归档前按试次合并为脱敏 JSONL，保留摘要与原始运行编号的对应关系，最多 50 个文本文件，每个不超过 5,000 行。禁止从现场上传文件、推送仓库或重启物理机。
