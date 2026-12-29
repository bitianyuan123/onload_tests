# BW17 双端操作与判断规程

**执行次序**　先完成本站 BW15。光侧解析受阻时，先用 [BW15 修复](bw15-field.md) 的 `82501c0bb200a78ebc5d404ddb67d0d1ed511208` 重测，不能把 161001 系列计为 0 GB/s。电侧原版 checked 已通过且实际配置无误就保持原版到结束。BW15 在本站结束、记录和补丁封存后才执行以下命令。两站可同时独立工作，禁止挤占同站正在运行的任务。

本轮优先级为持续 READ 带宽、翻译开销、SDK 有限批 CPU，最后才检查现有 GPU 适配器。直接接续 BW15，已包含 BW16 工具，不要求另跑整轮 BW16。电侧先设 `export FIRST17=191001`，光侧先设 `export FIRST17=201001`。下文以 16 结尾的 shell 函数只是沿用的函数名。两站按各自任务书并行，站内双端同步。先读任务书中的顺序，再执行本页。专属环境允许调整 THP、HugeTLB、核和进程等，保留恢复记录。禁止重启物理机、向环境外上传文件、推送或发送原始记录。UB 软件栈、驱动保留已验证版本，确实是阻塞点才考虑可回退且保有独立管理通路的变更，独立编号，不混入对照。

## 新工作树与配置

两端使用同一完整 SHA。不要沿用旧 ONLOAD_REV。若在 BW15 修复中切换过版本，开始本轮前重新导出 BW17 的固定提交。未由本轮提示指定时先 unset ONLOAD_REV，由一端解析再在另一端固定。本站沿用现有授权、本站已验证的部署方式和工作目录的父目录。仓库外环境变量由本站前轮恢复，先重查拓扑。别名不跨站复用。A 发起 READ，B 持有合成源，电侧 D 是 A 机 SDK 调用进程。全程禁止上传文件或向外部仓库提交。

```bash
set -euo pipefail
umask 077
export WORK="$(mktemp -d "$PWD/bw17.XXXXXXXX")"
export ONLOAD="$WORK/onload_tests" RUN="$WORK/run" RAW="$WORK/raw"
mkdir -m 700 "$RUN" "$RAW"
git clone --single-branch --branch codex/bw17-read-probes https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export ONLOAD_REV="${ONLOAD_REV:-$(git -C "$ONLOAD" rev-parse HEAD)}"
git -C "$ONLOAD" switch --detach "$ONLOAD_REV"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$ONLOAD_REV"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
test -f "$PD/bw17_pages.py"
export PYTHONPATH="$ONLOAD" PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export SIDE SESSION PORT PRIORITY UMDK_PROBE_SRC
: "${SIDE:?}" "${SESSION:?}" "${PORT:?}" "${PRIORITY:?}" "${FIRST17:?}"
uname -r
rpm -qa | grep -E '^(umdk-urma|libummu|ubctl)' || true
ubctl ls >"$WORK/ubctl.private"
urma_admin show topo >"$WORK/topo.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$WORK/cpus.private"
python3 -B "$PD/bw8_ports.py" scan --side "$SIDE" --session "$SESSION" >"$RUN/inventory-$SIDE.json"
export URMA_INSTALLED_INCLUDE="${URMA_INSTALLED_INCLUDE:-/usr/include/ub/umdk/urma}"
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$RAW/bin" >"$RAW/build.private" 2>&1
grep -Fx 'BW15_PARSE_OK threads=4 cases=128' "$RAW/build.private"
export PROBE="$RAW/bin/urma_sparse_probe" CFG_RAW="$WORK/paths.private.json"
ldd "$RAW/bin/bw14_multi.so"
sha256sum "$PROBE" "$RAW/bin/bw14_multi.so"
```

构建失败时查看 `$RAW/build.private`，优先定位到 C、perftest、独立探针、并发解析或链接阶段，勿删除被拒绝的参数。`UMDK_PROBE_SRC` 以本机已验证的源码目录为准，使用相同版本的安装头和动态库。`SESSION` 只用两端一致的试验别名。`PORT` 留足连续的控制端口。先读[复核和设计](bw17-design.md)。用 [BW14 路径格式](bw14-common.md) 在双端重建权限 0600 的 CFG_RAW，仅沿用本站校准过的 `paths`、`path_cpus`、`path_nodes`、`cpus`、`peer`。选不同物理核，核对 numa_maps / smaps、memlock、控制端口、驱动、实际页和可用能力。清除旧的私有 provider 指针与环境。正式读使用系统库。若继续做 BW15 预编码的对照，按[隔离 provider](bw8-provider.md)在新目录重新构建并核验，只用于 A 的合成裸测，禁止替换系统库或供 DS 使用。

## 两端先验数再计时

```bash
limit16() { python3 -B "$PD/bw15_limit.py" "$@"; }
preview16() {
  local id="$2"
  limit16 "$@" --describe
  limit16 "$@" >"$RUN/$id.$SIDE.plan"
  python3 -B "$PD/bw10_caps.py" "$RUN/$id.$SIDE.plan" "$CFG_RAW"
}
run16() { limit16 "$@" --run >"$RUN/$2.$SIDE.out"; }
args=(u0 "$FIRST17" --schedule ring --mode checked --notify plain --size 584 --steps 8)
preview16 "${args[@]}"
# 对照双方计划摘要、实际资源与本机上限，确认通过后，B 先监听、A 再启动
run16 "${args[@]}"
```

按实际可用别名把 584/656 B、单路、多路都先用普通 checked 逐批验数。受控页序列只支持固定重放，先对每种新配置用短 stream 预热和结束验数，不能给它传 checked，另验每次回绕、源数据、目标和保护区。保留正常、早错、部分提交、超时、非成功 CQE、重复、迟到、排空和复验记录。现场不能安全注入时仅列 CPU mock 结果。组尾仅限满足[保序和故障条件](bw13-ordering.md)的私有合成实验。先跑普通逐项，再独占逐项、保序逐项。异常或越序就否决该臂并隔离资源，不能降级重试还算成功。

## 生成双端相同的计划

```bash
make16() {
  local out="$RUN/$2.$3.jsonl"
  test ! -e "$out"
  python3 -B "$PD/bw16_matrix.py" "$@" >"$out"
  test -s "$out"
  printf '%s\n' "$out"
}
args16() {
  local line
  line=$(python3 -B -c 'import json,sys
rows=[json.loads(s) for s in open(sys.argv[1])]
r,=[x for x in rows if x["trial"]==int(sys.argv[2])]
print(" ".join(r["argv"]))' "$1" "$2")
  read -r -a args <<<"$line"
  test "${args[1]}" = "$2"
}
start=$((FIRST17+100))
file=$(make16 u0 "$start" shape --size 656 --steps 8192)
args16 "$file" "$start"
preview16 "${args[@]}"
# 逐例双端对齐后才执行。不要让两台各自无约束地推进。
run16 "${args[@]}"
```

按站点分工生成下一组，编号每组预留 100 个。每次先核定计划列表长度，逐个读出 trial，用 `args16 "$file" "$id"`、`preview16` 和 `run16` 执行，换点失败保留日志并继续可独立的下一点。`shape` 八点与 `knee` 34 点用于筛选。`knee` 最多 32768 步。`drift` 用 65536 步，其中每个进程布局和时长都配一个 `--progress` 诊断。`stock/queues/order/depth/retire/tail` 各生成连续 8 个试次，对应 `exclusive_read/jettys/ordered_each/depth/linear_cq/notification`。筛选后以同一较长步数独立重跑正式区组。若旧计划 JFS、JFC、JFR、源注册字节不同，保留原版重放并在新树固定相同资源。允许各臂一致追加 `--reg-mib 2048` 到矩阵生成命令，先核算两端累计 memlock 和内存余量。

仅在站内获准联合访问的目录合验。RAW_A、RAW_B 各指向含 t编号-A、t编号-B 的目录，按试验实际先后列 ID。同侧多线程、公用进程和多进程均以 A 单调时钟共同墙钟计，禁止相加独立带宽。无双端证据时仅记单侧，禁止降低门槛。

```bash
roots=(--a-root "${RAW_A:?}" --b-root "${RAW_B:?}")
read -r -a ids <<<"${FORMAL_IDS:?}"
python3 -B "$PD/bw9_evidence.py" "${roots[@]}" --trials "${ids[@]}" --min-ms 3000 --min-share .8 \
  --require-sustained --out "$RUN/score-${ids[0]}.jsonl"
python3 -B "$PD/bw7_abba.py" "${roots[@]}" --factor "${FACTOR:?}" --trials "${ids[@]}" \
  --min-ms 3000 --min-share .8 >"$RUN/abba-${ids[0]}.json"
read -r -a diag <<<"${PROGRESS_IDS:?}"
out="$RUN/progress-${diag[0]}.jsonl"
python3 -B "$PD/bw9_evidence.py" "${roots[@]}" --trials "${diag[@]}" --out "$out"
python3 -B "$PD/bw16_progress.py" "$out" --bins 8 >"$out.bins"
```

FORMAL_IDS 只填同一因子的两组完整 ABBA，不填筛选、逐批或诊断编号。PROGRESS_IDS 只填开启采样的诊断。超过试次步数上限仍不足 3 s 时保留短测分类和旧门槛，不能改口径。始终保留不达标的试次和原因，避免只选最快。固定地址复验只检验传输供给，不能替代变化输入。

## 两端地址翻译与内存实验

按[页型设置与采集](bw17-observe.md)执行，端口读清、UMMU、BPF、线程采样分别使用对应配置的额外试次。完成普通页与已有基线后才改系统配置。先看分布，再优化高价值的设置，完成页型对照后在干净进程恢复基线。复用 BW14 内存规程的旧参数时以 BW17 的权限和页配置为准。

## 观察与迭代

1. 先对同一输入做 A/A，记录频率、温度、干扰、空闲流量和噪声。测量与剖析分开，记录测量开销。按[端口规程](bw11-counters.md)校准 `ubctl -d` 是 controller 还是 die。单独窗口校准每个方向，读清接口禁止并行读取和原窗口换参数重试。示例使用尚未运行的新 ID，参数必须按本站实际值选择。

```bash
args16 "${COUNTER_PLAN:?}" "${COUNTER_ID:?}"
preview16 "${args[@]}"
capture=(capture --trial "$COUNTER_ID" --side "$SIDE" --session "$SESSION"
  --module nl --semantics clear --ubctl-d "${D_KIND:?}" --ports "${LOCAL_PORTS:?}"
  --sample-ms 200 --idle 1 --out "$RUN/$COUNTER_ID-$SIDE.private.json")
cmd=(python3 -B "$PD/bw15_limit.py" "${args[@]}" --run)
python3 -B "$PD/bw11_counters.py" "${capture[@]}" -- "${cmd[@]}"
# 仅有读清独占许可且预览正确时执行下一行
python3 -B "$PD/bw11_counters.py" "${capture[@]}" --exclusive-counters --run -- "${cmd[@]}"
```

LOCAL_PORTS 是本端 chip/die/port 键的逗号列表，D_KIND 为 `controller` 或 `die`。不可读的端口标未知，子集不外推整机。无权限时用 `--module none` 并去掉端口、选择器、语义参数。实际接口为累计时使用 cumulative。UMMU 事件不可用则端口试次加 `--no-perf`。按[双端内存测量](bw14-memory.md)核对 `ummu_pmcg_0/tbu_tlb_cache_hit_rate/` 与第二 PMCG 的对应关系及空闲底噪。端口用全程 WR，业务吞吐只用计时 WR。

2. 识别实际 native 子进程、签发线程、poll 线程和等待线程。在可复现长窗中一次只开一种工具，采样核远离热点。用 `ROW_INTERVAL_MS=100` 输出单调时钟 JSONL，结合 `--progress` 比较同机慢段的 runqueue_ns、实际运行、切换、CPU、允许核和缺页，跨主机按有界时钟偏差对齐。读取耗时占比过高就增大周期。每个模式单独执行，记录不支持的事件与权限。

```bash
ROW_INTERVAL_MS=100 bash "$PD/profile_rows.sh" "${TARGET_PID:?}" 2 threads "$WORK"
ROW_TID="${TARGET_TID:?}" bash "$PD/profile_rows.sh" "$TARGET_PID" 2 "${PROFILE_MODE:?}" "$WORK"
```

PROFILE_MODE 依次选 `stat/cpu/cache/spe/wait/futex/sched`。perf 看 cycles、IPC、迁核、上下文切换、缺页、缓存与 dTLB，结合符号和指令偏移定位 post、CQ 收割、原子、锁、排序与 memcpy。SPE 仅在可用时分析 CPU 访存延迟，不能替代 UMMU。BPF 按目标线程统计 syscall、futex 操作、阻塞栈与时长。用 `python3 -B "$PD/bw17_trace.py" --tids "$TARGET_TID" --seconds 1 --vm --run >"$RUN/$id.sched.json"` 在独立 tracefs 实例过滤目标线程，观察唤醒、可运行、迁核和直接回收。可追加轮询和签发 TID，先预览，丢记录、线程退出或实例不可用写明缺口。不改全局跟踪。保留采样数、丢失、复用率、时间窗和前后同配置无采样对照。

3. 至少三轮定位。每轮根据当前瓶颈给出能推翻假设的单因素实验。允许在本站独立工作树开发可回滚的性能补丁和测试，先过正确性和故障检查，再做至少两组配对、撤回和留出种子复测。以有效 GB/s、M WR/s、CPU ns/WR、每轮非空收割数、峰值与实际平均在途、断供、慢流、逐批 p50/p99 决策。新开关有净收益且不损害尾延迟、正确性和资源占用才保留。若受限，继续独立任务并说明具体缺失证据。
4. 现场归档上限 50 个纯文本文件，每个至多 5000 行，禁外传、禁推送、禁二进制。记录版本和哈希、脱敏命令与输入、失败、顺序、完整配对摘要、按时间分层原始样本和最慢批邻域、分段与计数、热点符号和指令偏移、补丁与重放结果。不得包含凭据、私有地址、实际 KV 内容或 perf.data。先在干净基线重放保留的补丁，明确已验证、未测、否定结果和下一步。


## 最终交付

总结放在本站新建的 delivery 目录，私有原始记录与恢复文件放在目录外。除第 4 点限制外，提供以下可重算的表，缺失用未采集或失败原因表示。

| 表 | 必备信息 |
|---|---|
| 环境和执行 | 站点、提交、编译依赖命中、测试与编译的 NUMA 分区、内核及 UMDK、CPU 基页、设备与端口别名、策略前后差异和回滚结果 |
| 测试明细 | 试次、先后次序、对照因子、seed、实际源行数量、源页集合、线程/SQ/JFC、信用、固定或变化输入、共同时间、完整性检查、带宽和 CPU |
| 翻译 | 每端启动策略、预留及使用、实际覆盖、映射大小直方图或未知、每个 PMCG 的原始事件 ID 和窗口统计、采样时钟误差、走查、CPU dTLB、迁移和压缩 |
| 慢窗 | 按时间等距抽样，加最慢窗口及前后各两窗。保留运行时长、有效样本数、丢失、各 SQ 进度、空轮询、调度、系统调用、热点函数和指令偏移 |
| 结论与补丁 | 短峰、稳定区间、有限批 p50/p99 分列。每个改动的假设、反证、两组独立配对比值及撤回、留出集、保留或丢弃原因。仅保留站内文本补丁和复验命令 |

先看每组 ABBA 方向，再比较独立复测与 A/A 噪声。两轮反向或收益落在噪声内时保持原配置。无法复现硬件上限时，写出已经验证的下界、排除过的因素和仍欠的决定性观测。不要为达到指定的 GB/s 选择性删样。
