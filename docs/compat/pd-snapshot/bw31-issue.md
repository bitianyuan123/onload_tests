# 同一批次的多个 READ 由读者直接提交

## 光组网 BW26 留下的问题

单 Client、单设备、4 条发送队列（SQ）、4 条完成队列（JFC），B256×64 行，每行 656 B。每步分 4 个 4096 行窗口。BW26 的 A 为 `compact+wide+scope`，B 在 A 上增加 `shared+native+balance+defer+tail`。训练集读加释放、p99、进程 CPU/行的 B/A 中位为 0.722、0.847、1.533。B 未通过 CPU 门槛。增加到两个签发组后，组忙次数从 361 降至 238，但 CPU 又涨 23%。这些数来自光站 `findings.md` 和 `sdk/decision.json`，只适用于该 SDK 回放。

`LaunchPipelines` 在固定线程组不可用时调用隔离的 `tbb::parallel_for`。一组同时只服务一个窗口。四个读者同时各自拆四项任务，共用四条物理 SQ。362–375/512 次组忙说明启用了备用调度，无法据此推算等待时长或同时运行 16 个物理线程。futex 的 EAGAIN 表明入睡前值已变化。调度延迟 p99 2 µs 也仅覆盖所采线程，均不足以排除交接、锁或竞争的成本。

原在途量分析用每个 READ 在各 SQ 的活动区间分别积分。B 的每 READ×SQ 在途均值 13.3–21.1 WR、空段上界 77.8% 允许多个 READ 在同一 SQ 重叠，不能据此判断设备缺少工作。A、B 的原始时间边界没有随 BW26 返回，无法事后重建同一 SQ 在四窗合计的占用。

## 控制流程

```text
UrmaReadRanges → Build → Plan::Schedule → PinNativeRead / CheckNativeReadSegments
  ├─ 默认       PipelineConfig::Select → RunPipelines → LaunchPipelines
  │             → PipelineWorkers::TryRun / tbb::parallel_for → Execute
  └─ 调用线程   CallerWindow::Eligible → CallerWindow → Execute
                     ↓
       PostNativeReads → 提交有效前缀 → WaitNativeReads → completed == wrs
                     ↓
            归还调度计数 → 释放本次批量 pin → 统计
```

`DS_NATIVE_READ_CALLER_SQS` 默认 0。仅在固定配置 `SQ_PIPELINE=1`、`SQ_RING=0`、`SERIAL_MAX_PIECES=0` 下开启。正整数须整除配置的 Jetty 数。单设备且满足 `SQ_MIN_PIECES`、计划可用多 SQ 时，由当前读者直接驱动一窗的多个在途链。该读者可能来自 C++ 异步执行器、Python 调用线程或 Worker。开关不会自动判断上层是否已存在多窗并发。小批、单窗或只依赖一个调用线程的负载必须单独验收。多设备等不适用的计划仍按原流程执行。分组大小和队列策略互相冲突时返回参数错误。

- 设有四条 SQ。取 4 时各读者共享全部四条，便于先分离线程交接的成本。取 2 时两组各两条，取 1 时四组各一条。进程内一个 64 位原子数按每组 8 位记录活跃窗口数。循环选择同负载组，优先空闲组。满载后允许共享，不在此处另设阻塞或排队。极端过载时饱和计数不再增加，避免影响邻组。该计数仅用于均衡，不授予队列所有权。多个连接共用调度提示时，组忙不能等同于物理冲突。
- B089 的 `Submitted.strictWindow` 约束 `ReserveNativeReadJetty` 只向选定范围申请额度。SQ 和 JFC 的真实可用额度由 `ReadCredits` 决定，保留 `SQ_WR_LIMIT`、单调用 WR 预算、已完成优先和超时逻辑。主线沿用 `AcquireSendLaneFromConnection` 和 WR token，组宽仅限制逻辑并行度，实际 Jetty 由原生池分配。
- 失败后只重试零 WR 的临时额度不足，部分提交先等待已接受的前缀。等待失败留给既有超时处理和 CQ 生命周期，调度计数归零不表示硬件已经完成，也不授予缓冲区复用权。未更改 CQE 数量、保序条件、租约或授权。
- 统计路径为 `NativeReadStats → NativeReadReplyPb → NativeReadStatsSnapshot → pybind NativeReadStats → kv_client.native_read_stats()`。新增 protobuf 字段 114–117。旧接收端忽略未知字段，旧发送端没有新计数，验收不能把字段缺失视为新路径命中。

| 计数 | 含义 |
|---|---|
| `caller_sq_batches` | 读者直接驱动的窗口数 |
| `caller_sq_shared` | 选择时组内已有其他窗口的次数 |
| `caller_sq_lanes` | 分给这些窗口的 SQ 宽度之和，主线为预算 |
| `caller_sq_fallbacks` | 已请求直接驱动，但计划不符合条件的窗口数 |

在规则 4096 行窗口逐步验证 `caller_sq_batches == batches`、`caller_sq_lanes == batches * 配置宽度`、`caller_sq_fallbacks == issuer_team_batches == 0`。按 delta 省略的零值可取 0。核对 `wrs == completed`、字节及行身份、队列负载和 `credit_stalls`，不能只比耗时。保留旧的 `issuer_submitters` 和 `pipeline_cap` 作为配置上限。实际使用情况看新计数、`peak_posters`、`peak_depth` 和逐链日志。

## 独立诊断

正式计分关闭 TRACE、QUEUE_STATS、FLIGHT_EDGES。A、B 和最优候选各做一轮带观测的同形状回放。保持单 Client 单进程，只读同一 PID 的完整 INFO 日志，日志轮转后按原顺序拼接，禁止混入另一进程或多轮。诊断期间为每条链记录一次 post 调用的起止、最后返回以及各次 poll 观察的 WR 数。额外日志会干扰下一窗口，诊断结果仅供归因。

```bash
# 沿用 BW26 光站 D 端环境、设备、核表及 CFG5。WIN 填预筛后的完整配置名
A=compact+wide+scope
B=$A+shared+native+balance+defer+tail
export BW31_FLIGHT_EDGES=1
bash "$PD/bw25-flight.sh" "$RUN/flight31" "$A" "$B" "${WIN:?}"
# 若 stderr 没有逐链日志，先在现场将对应 ds_client_<pid>.INFO.log 放到每一腿的 issuer.log
for i in 0 1 2; do
    d=$RUN/flight31/$i
    python3 "$PD/bw31_issue.py" "$d/issuer.log" --sdk "$d/b256.json" --out "$RUN/flight31/summary-$i.json"
done
unset BW31_FLIGHT_EDGES
python3 -B "$PD/bw31_issue_test.py"
```

手工配置时，须在 `bw24_profile` 之后设置 `DS_NATIVE_READ_TRACE=1 DS_NATIVE_READ_QUEUE_STATS=1 DS_NATIVE_READ_FLIGHT_EDGES=1`，否则配置函数会关闭逐链日志。直接取宽度的配置名为 `inline1`、`inline2`、`inline4`，同一配置只能追加一种。

脚本先核对 SDK、ROUTES、QUEUE、FLIGHT、CHAIN_EDGE 的批次数、每 SQ 的 posts、WR、积分及序号，拒绝缺失、重复或不一致的记录。按 `(rail,jetty)` 合并全部 READ。分母 `active_ns` 为所有 READ 的首个 post 到最后 wait 返回的区间并集，重叠只算一次，`elapsed_ns` 还包括相邻 READ 的间隙。若 CQE 在 post 返回前已被观察到，下界在途贡献为零。上界从 post 进入算到 CQ 被观察，下界从 post 返回算到 CQ 被观察。该指标包含轮询延迟，不能等同于硬件 WR 计数。比较 `peak_active_reads`、`mean_active_reads`、各物理 SQ 与全部 SQ 的 `mean_wr`、`peak_wr`、`empty_fraction`，另用同形状裸读及同期端口数据判读链路。保留汇总 JSON，原逐链日志只在现场保存。

优先比较 B 与 B+4，再比较 B+1。若共享造成额度受阻或分组压低在途数，补 B+2。单窗或混合场景出现退化时保留原配置并报告触发条件。若窗口并发已足而仍有大空段，检查提交线程被抢占、分配、页表和 SDK 返回路径。若每 SQ 长期非空且额度等待上升，对照每 SQ 限额、JFC 负载、CPU 和队列深度，避免仅增加提交线程。采集进程和各角色 CPU、切换、迁移、futex 调用点、等待及唤醒延迟与热点符号。正式晋升仍须与 A 配对验证读加释放、p99、CPU/行和正确性。

## 本地 SHM 对照

`bw31_issue_shm.cpp` 实际调用 DS 的 `PipelineWorkers`、`RunPipelines`、`Execute`、`CallerWindow`。固定组失败时按原实现使用隔离 TBB arena。省略真实超时对象和 API 入口，以 SHM 拷贝和立即完成代替 URMA。固定两个可用逻辑核、两个读者、两条 SQ，4096 行/窗，64 行/链，按 0/1/2/2/1/0 重复四轮。每腿先预热 8 窗/读者，4 B 标签每读者测 512 窗，完整 656 B 行每读者测 64 窗。每窗核对 post、WR 和完成数，预热后与计分后逐字节核对。原始进程计数见 [bw31_issue_local.csv](bw31_issue_local.csv)。

| 版本、行宽 | 原流程 CPU µs/窗 | 每窗 1 SQ | 每窗 2 SQ | 原流程自愿切换/窗 | 每窗 1 SQ 自愿切换/窗 |
|---|---:|---:|---:|---:|---:|
| B089，4 B | 23.74 | 15.28 | 15.35 | 0.895 | 0.004 |
| B089，656 B | 129.64 | 112.55 | 111.05 | 1.422 | 0.031 |
| 主线，4 B | 24.74 | 15.30 | 15.34 | 1.345 | 0.004 |
| 主线，656 B | 120.01 | 113.10 | 113.60 | 1.469 | 0.031 |

表中为各腿进程 CPU 除窗口数后的中位数。x86 KVM 两核上额外任务交接与抢占的代价清晰，完整拷贝稀释了相对收益。没有真实 WR 构造、物理额度争用、CQ 轮询或 ARM 跨簇访问。不能将这组数用作现场收益预测。

```bash
# DS 指向其中一份源码，TBB 指向含 include 和 lib 的原生 TBB 安装前缀
g++ -std=c++17 -O2 -DUSE_URMA_MOCK -I"$DS/src" -I"$TBB/include" "$PD/bw31_issue_shm.cpp" \
  -pthread -L"$TBB/lib" -Wl,-rpath,"$TBB/lib" -ltbb -o /tmp/bw31-issue-shm
taskset -c 1,2 /tmp/bw31-issue-shm 1,2
```
