# BW26 光组网任务　确定单 Client 的 READ 上限与软件成本

请接续本站已封存的 BW25。先执行[共用步骤](bw26-field.md)，SITE=optical。任务以一台 D 的单进程 indexed READ 为主。用相同物理资源分开回答页表与租约占多少、CPU 能否持续喂满 SQ、完成端是否限制并发。禁止把多进程不同路径带宽之和当作单个 Worker 的性能。电站并行完成 GPU 和内存容量实验，本机无需重复。

## 1　冻结基线，筛选高价值机制

```bash
export BW20_MEMORY_MIB=65536 BW20_ARM=index BW23_CONTEXT=131072
export BW23_WINDOWS=128 BW23_BATCHES=256 BW23_CHUNK=4096 BW23_WIDTH=4
export BW23_SEED=2027 BW24_HOLDOUT=3037 BW25_RETIRE=3 BW25_PULL=4
source "$PD/bw23-env.sh"
source "$PD/bw24-env.sh"
A=compact+wide+scope
B=$A+shared+native+balance+defer+tail
campaign() { bash "$PD/bw24-campaign.sh" "$@"; }
campaign plan "$RUN/first" "$A" "$B" r1
campaign run "$RUN/first" "$A" "$B" r1
campaign audit "$RUN/first" "$A" "$B" r1
```

核对 q4c64、真实 128K × 256 × 656 B 历史、4 热身和 128 计分步，每步 16,384 个精确行，10,747,904 B。应用可见窗口和设备在途 WR 分别计数。先复核 `index_before/after` 的紧凑块数、双段数、页表字节，禁用退化路径。核对热段零 BIND、无 READ RPC、数据字节和 WR 完成、async_calls=retired=owner、异步窗口重叠、回收后零泄漏。SDK 的 128 个窗口与 Runtime 的生成步用途不同。若准入过慢先按 B64 或 16K 查故障，不能替换正式目标。

| 现场观察 | 只改变一个因素的反证实验 | 决策依据 |
|---|---|---|
| 原生较 Python 慢 | 对照 A+shared+parallel、A+shared+native，再加 caller 反证回收归属 | 先看 release、跨线程 free/锁、原线程退还和调度。旧报告的单轮 4780 → 3519 µs 仅作复核线索 |
| 只有一轮在途 | B256 将两端的 BW23_CHUNK 同改为 2048 得 8 窗，W4 固定分批与 +refill 交替。或保持 4096、W2 并同时缩减 BW24_CPUS | 仅当 calls_per_batch 大于 W 才算补位。对照 BW25_RETIRE=2/4、去掉 defer、去掉 balance。对每组记录回收 CPU、窗口高水位与 p99 |
| SQ 空段长或某核饱和 | 相同索引和 W 下依次尝试 +ring、+ring+credits、+ring+credits+pull。BW25_PULL 先取 4，有额外领取再试 1 或 8 | 统计 pulls、pull_pieces、refill、issuer_team_busy/dedicated、SQ 空段。无后续链时加大单窗或减小单次预算，单列诊断 |
| 多核扩展差 | 固定任务字节，比较同 NUMA 互斥核、异 NUMA、轮询与签发共核。BW20_ARM=index 与 t1 分组，不在正式一对里改变 PLAN_THREADS | perf 与运行队列指向同步开销时试减少唤醒或复用工作区。页表与 UMMU 指向工作集时固定 5120 行另做父对象集中与离散对照 |
| 同一 CPU 预算仍有空间 | 用本站 BW24 已验证的单路径原生对照，匹配工作集、行宽、WR、设备和有效运行期。再按需增加第二条物理路径 | 只给同形状分母的利用率。无法对齐时列两组实测带宽和差异。禁止把轮询次数当作 CQE 或用队列配置值代表实际占用 |

依照共用规则做多轮迭代。每个目录独立，候选改变时先 dry-run 并更新 CPU 列表，检查实效标签。预筛选保留一个 16K 短历史和 B64 单窗对照，单窗不强求异步。最终的 B256 选择真实触发的特性，禁止无条件叠加所有开关。


## 2　先核对真实工作量，再扩并发

执行[缺行回放](bw26-shape.md)的光站三组。使用独立子 shell 和目录，不能把逻辑差集标成 GPU 缺行。B4 scatter 预期每步单窗，原上限可在隔离负例中复现。B64 reuse90 首步后仅两窗，B64 scatter 每步十六窗。以此判断读者调度、分段装配和归还何时值得开并发。单窗小样若发生错误，先确认实施的是物理 Client 计划，核对 client_ranges、授权边界、路径拒绝计数，保留完整异常链。

只在对应观测出现后试以下几组，不做笛卡尔积。

- 调度延迟伴随频繁唤醒时，候选 B 后追加 `+spin`，先设 `BW26_SPIN_US=4`。看空转命中、线程核时、排队和 p99。有收益才向 1 或 8 µs 收窄。空转消耗单列。独立用 `+handshake` 对照签发队启动和结束的等待，检查运行核、futex 与空闲线程，不将两种等待混为一种。
- 并行读者因争用同一签发队而回退时，先查 `issuer_team_busy`。允许把 `DS_NATIVE_READ_PIPELINE_TEAMS` 从 1 试到 2，`DS_NATIVE_READ_PIPELINE_CPUS` 同步指定 8 个独占核，每组 4 核，核查两组实际工作、绑定、负载偏斜及总核时。额外资源列为扩容曲线，与等核优化分开。在独立子 shell 完成并恢复。若 W4 只有 4 窗，本轮不可能触发后续补位，缩小 chunk 才能观察 refill。
- 若 SQ 断供而签发核有余，按第 1 节的 ring、credits、pull 顺序检查。若轮询核满载，固定 WR 与字节，检查每个 JFC 的 CQE 批量、实际退休和完成处理。未经验证的保序与组尾通知保持关闭。若翻译或 NUMA 可疑，固定工作集和核表，核实 UMMU 对应设备、页表叶子和实际内存节点后再对照，不能用 THP 或 HugeTLB 申请成功推断设备映射。
- 单个实验只改一个因素。使用[共同规则](bw26-field.md)筛选和决定何时停止。记录每轮假设、预期观测、实际结果、耗时、撤销或保留。以单进程主指标和 p99 为准，独立报公平核预算、追加资源和诊断数据。

## 3　正式配对、在途与收尾

使用干净基线加本站保留的补丁。固定配置，替换第 1 节的 B。正式 128K B256 要求同形状、同种子、同轨迹、同构建和核预算。额外 4109 在另一目录跑一次 ABBA 作为泛化对照。只在达到共用门槛时推荐改默认值。

```bash
export BW23_CONTEXT=131072 BW23_WINDOWS=128 BW23_BATCHES=256 BW23_SEED=2027 BW24_HOLDOUT=3037
for r in r1 r2 r3 hold; do campaign run "$RUN/sdk" "$A" "$B" "$r"; done
campaign score "$RUN/sdk" "$A" "$B"
( export BW23_SEED=4109; campaign run "$RUN/extra" "$A" "$B" r1 )
( export DS_NATIVE_READ_PIPELINE_TEAMS=1 DS_NATIVE_READ_PIPELINE_CPUS="$ISSUES20"
  bash "$PD/bw25-flight.sh" "$RUN/flight" )
```

在途诊断固定顺序四窗、单设备四 SQ、ring=0 与 1。每个进程从热身起保留完整 INFO，含轮转文件。若 stderr 无记录或截断，把该 PID 的完整 INFO 复制到对应的 flight/0/issuer.log 或 flight/1/issuer.log。保留失败证据，不混其他进程。另对最优并发候选补一组相同观测，若日志只支持逐调用解析，按调用关联，禁止将重叠窗口的积分直接相加作为设备占用。

```bash
for i in 0 1; do
    d="$RUN/flight/$i"
    python3 -B "$PD/bw24_flight.py" "$d/issuer.log" --sdk "$d/b256.json" --ring "$i" --out "$d/flight.json"
done
bw24_profile "$PD" "${SYS_PROFILE:?select measured profile}"
export BW24_LABEL="$SYS_PROFILE"
```

按[系统诊断](bw26-topdown.md)运行 2501，按需加 2502 预建输入或退化对照，单独存放。若详查 DS，单独开 `DS_NATIVE_READ_LANE_STATS`、`DS_NATIVE_READ_PROFILE`、`DS_NATIVE_READ_QUEUE_STATS` 和 `DS_NATIVE_READ_TRACE`，从进程 CPU、读者和签发核追到事件、函数与访存位置。核对空闲时长、占用积分、峰值、WR、post、CQE、归还、输入和输出，不把软件可见的 post 到观测 CQE 时间当成设备内部耗时。

```bash
python3 -B "$PD/bw26_closeout.py" optical "$RUN" --case 2501 --diag "$RUN/sys-full" "$RUN/sys-spe" >"$RUN/closeout.json"
```

按实际补采目录追加 --diag。用每行 ns、有效行率、调用/读加释放/整个回放 GB/s、p50/p99、每核 CPU、锁等待、队列断供及饱和证据回答还有多少可优化空间。将页表、计算、签发、等待和回收分成可解释的关键路径。列出可迁移到电站的开关、触发条件与额外内存，注明无法外推到 GPU 的结论。完整履行共用步骤的站内归档和安全要求。
