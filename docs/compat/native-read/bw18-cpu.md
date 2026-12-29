# BW18 电组网 B089 三进程 CPU 验收

在 [应用测试](bw18-application.md) 的 Worker 代理与 Client 直读两种模式下各跑 `small` 和 `large`。每次用本机同一版 A Worker、远端 B Worker 和一个 D SDK 进程，复用当前候选的队列、NUMA 和页型。A/B 必须为专属、无其他流量的实例。先从实例启动记录核对两端 `datasystem_worker` 的实际 PID 和连接目标。进程时钟会计入该进程处理的其他业务，工具不能判断 PID 与请求的服务关系。

| shape | 请求数 | 每请求缺行 | 每请求历史页 | scatter 每窗有效 B |
|---|---:|---:|---:|---:|
| small | 4 | 64 | 128 | 149,504 |
| large | 1 | 8192 | 2048 | 4,784,128 |

本项在独立的 `DIAG18=0`、无 trace、无 perf 的 `indexed` 复测上完成。CPU 计费从 SDK 系列开始到结束，包含调度、调用、验数和释放。先跑同配置无采样轮，比较探针扰动。另测原基线、候选和独立留出，若改变提交线程或忙轮询策略，需要重测三端 CPU。只在确实使用固定计划时加测 `prepared`，不能顶替 `indexed`。

## 一次采集

沿用应用测试的 `PD`、`RUN`、`CFG5` 和 Python 环境。先用计分组相同的 `ladder18 env` 生成三端配置，使用同一 `LINK/GEOM` 和全部候选参数，关闭诊断后启动两端 Worker。D 保持对应的 `BW14_MATCH`、队列、轮询和池配置。总验收会匹配同一形状计分组的配置与行轨迹。固定每链 128 WR 时，`small` 一窗只有 256 行，最多容纳两条满链，选择该组实际通过的单 SQ 或 `q2` 配置。

三处使用同一未用过的 `TRIAL18`，以字母或数字开头，后续仅包含字母、数字、下划线和连字符，最长 63 字符。A、B 分属不同主机，各自设置与 D 一致的 `SHAPE18`、本端的 `ROLE`、`WORKER_PID` 和未占用的 `MONITOR_CPU`，采集进程不要与调用、签发和轮询核重叠。A 机与 D 使用同一 PID/时钟域。

B 需要正值 `SKEW_MS`。测前和测后记录两机时钟跟踪状态与误差上界，例如两机对同一可信时源的 `chronyc tracking`，保守合计两机绝对系统偏差、根离散与半根延迟，再计入试次内漂移，取两次较大值。无法界定时钟偏差则记缺测。禁止填零或猜测误差。发现测后上界高于采集声明，必须用新上界重测。

```bash
# B 先执行，随后 A 执行。各自保留这个 shell
set -euo pipefail
umask 077
tag="${RUN:?}/${TRIAL18:?}.${ROLE:?}"
interval=1
if [[ ${SHAPE18:?} == small ]]; then interval=0.25; fi
options=()
if [[ $ROLE == B ]]; then options+=(--skew-ms "${SKEW_MS:?}"); fi
taskset -c "${MONITOR_CPU:?}" python3 -B "$PD/bw18_cpu.py" watch "$ROLE" \
  --trial "$TRIAL18" --pid "${WORKER_PID:?}" --stop "$tag.stop" --output "$tag.cpu" \
  --interval-ms "$interval" --timeout 600 "${options[@]}" >"$tag.ready" &
monitor=$!
until grep -q "^CPU_READY $ROLE $TRIAL18$" "$tag.ready"; do
  kill -0 "$monitor"
  sleep 0.1
done
cat "$tag.ready"
```

等两端均就绪后，在 D 设置目标形状 `SHAPE18=small` 或 `large`、对应实例 PID `A_PID`、`B_PID`。使用 `ladder18 run` 的单进程、单 SDK 提交者入口，`MODE` 由本次角色配置决定。每形状独立运行，不能混合 ABBA、物理端口计数定时窗或多进程回放。

```bash
# D，在 A 主机的另一个 shell
set -euo pipefail
umask 077
RESULT="${RUN:?}/${TRIAL18:?}.sdk.json"
test "${BW12_MODE:?}" = "${MODE:?}"
test "${BW14_MATCH:?}" = "${LINK:?}/${GEOM:?}"
BW18_CPU_TRIAL="$TRIAL18" BW18_CPU_IDLE_MS=500 BW18_CPU_WORKERS="${A_PID:?},${B_PID:?}" \
  python3 -B "$PD/bw14_ladder.py" run "$LINK" "$GEOM" "${SHAPE18:?}" \
    --stage indexed --windows 1024 --out "$RESULT"
```

```bash
# D 退出后分别回到 A、B 的采样 shell。若回放失败也停止监控并记录失败
touch "$tag.stop"
wait "$monitor"
```

在现场可合验两端私有目录的环境执行。设置 `A_CPU`、`B_CPU` 分别指向本次两个 `$tag.cpu` 文件。`LEDGER18` 沿用本轮应用总验收目录。保持下列参数顺序。脱敏报告不会输出 PID、启动时刻和机器标识，原始文件仅留现场。

```bash
python3 -B "$PD/bw18_cpu.py" inspect "$RESULT" "${A_CPU:?}" "${B_CPU:?}" >"$RUN/$TRIAL18.cpu-summary.json"
python3 -B "$PD/bw18_app.py" add "${LEDGER18:?}" "$TRIAL18" cpu "$RESULT" "$A_CPU" "$B_CPU"
```

## 时钟、CPU 和缺测

- D 在预热后与释放队列前各等待 500 ms，以相同的进程和活跃资源观测空闲轮询。两段都在正式计时窗外。D 的 `timed_series_cpu_ns` 来自 `process_time_ns()`，包括该进程全部线程。A/B 用 `clock_getcpuclockid(pid)` 和 `clock_gettime_ns()` 读取 Worker 的进程 CPU 时间。未计入独立采集进程、系统后台线程或其他独立服务。A/D 同机按单调时钟对齐，B 按墙钟和双机误差界对齐。
- 自动重放输入、核对字节与 WR 完成数、检查 D 调用边界、三端试次、PID、启动代次、时钟连续性及窗口覆盖。监控进程单次读时钟被抢占超过 250 µs 的样本丢弃并记入原始文件的 `skipped`。每个 Worker 分别取两个边界外侧计数差和内侧计数差，以中点估算其 CPU，保留区间。`cpu.sampling` 给出时钟误差上界和实测最大边界间隙。`cpu.excess_ns_per_useful_row_bounds` 由活跃窗与空闲窗的上下界交叉相减。该区间只反映边界采样误差，不能约束操作系统 CPU 记账误差或其他进程干扰。累计时钟采样的中间间隔不参与积分。
- 主计费 `cpu.ns_per_useful_row` 等于 D+A+B 在整段计时窗内的 CPU ns 总和除以 `sum(oracle.batch_unique_bytes) / 584`。`cpu.ns_per_useful_row_bounds` 保留边界误差范围。`cpu.cores` 是平均占核数，允许大于 1。`cpu.roles` 提供各角色实测、前后空闲占核和计数边界。`cpu.d_dispatch_ns_per_useful_row` 只覆盖 D 的 dispatch 到 join，已包含在总量中。
- `cpu.idle_cores` 按两个空闲窗的实际时长加权。`cpu.excess_ns_per_useful_row` 从总量中扣除空闲核数乘以计时窗长度，保留符号。忙轮询转为有效工作时增量可能很小或为负，比较总资源成本仍用未扣除的主计费。报告前后漂移以及两臂上下界，区间重叠或漂移足以解释差额时不能声明节省。
- 小批以 1024 窗的整体时间计费，默认 0.25 ms 采样，无法从 1 ms 采样拆出微秒级单次调用。单次回放短于 50 ms，任一空闲窗短于 250 ms，任一采样边界距离超过窗口的 5%，均不计通过。优先提高时钟同步精度、减小采样周期（最低 0.25 ms）、增加空闲窗长度或延长实际工作序列。禁止把几次未覆盖完整计时窗的记录拼在一起。单次最多 1024 窗，确实无法测量则标缺测。
