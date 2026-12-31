# BW25 光组网任务　确定单 Client 的 READ 上限与软件成本

请接续本站已封存的 BW24。先执行[共用步骤](bw25-field.md)，SITE=optical。任务以一台 D 的单进程 indexed READ 为主。用相同物理资源分开回答页表与租约占多少、CPU 能否持续喂满 SQ、完成端是否限制并发。禁止把多进程不同路径带宽之和当作单个 Worker 的性能。电站并行完成 GPU 和内存容量实验，本机无需重复。

## 1　冻结基线，筛选高价值机制

```bash
export BW20_MEMORY_MIB=65536 BW20_ARM=index BW23_CONTEXT=131072
export BW23_WINDOWS=128 BW23_BATCHES=256 BW23_CHUNK=4096 BW23_WIDTH=4
export BW23_SEED=2027 BW24_HOLDOUT=3037 BW25_RETIRE=3 BW25_PULL=4
source "$PD/bw23-env.sh"
source "$PD/bw24-env.sh"
A=compact+wide+scope
B=$A+shared+native+balance+defer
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

## 2　正式配对与在途量

在修复和训练结束后使用干净版本重放保留补丁。固定 A 和 B，正式独立目录一次收齐。若希望复用预筛选，只有同一冻结实现与完全一致的配置、未按该轮结果挑选时才可以。下列示例保留单独的正式配对。

```bash
export BW23_CONTEXT=131072 BW23_BATCHES=256
for r in r1 r2 r3 hold; do
    campaign run "$RUN/sdk" "$A" "$B" "$r"
done
campaign score "$RUN/sdk" "$A" "$B"
bash "$PD/bw25-flight.sh" "$RUN/flight"
```

在途诊断固定同一签发进程类型、顺序四窗、单轨四 SQ、ring=0 与 1。每个进程从热身起保留其完整 INFO，含轮转文件。若脚本未识别 stderr 中的记录或记录截断，把该次 PID 的原始 INFO 复制到对应的 `flight/0/issuer.log` 或 `flight/1/issuer.log`，不拼入其他 PID。保留真实失败和重测原因。额外对最优并发候选用同样方法另测，若与单线程不同解释为何。自动核验要求每个被测 SQ 的 WR/post、积分、峰值、时间上下界和 128 批原账一致。只能称为软件可见的 post 至观测 CQE 之间的在途量。

```bash
for i in 0 1; do
    d="$RUN/flight/$i"
    python3 -B "$PD/bw24_flight.py" "$d/issuer.log" --sdk "$d/b256.json" --ring "$i" --out "$d/flight.json"
done
```

## 3　定位与收尾

先按[系统分析](bw25-topdown.md)的光站段运行 case 2501 和 2502。SYS_PROFILE 选真实触发的候选。完整回放、预建输入分别采集。对退化路径在独立诊断目录开 DS_NATIVE_READ_LANE_STATS、PROFILE、QUEUE_STATS 和 TRACE，分离表访问、授权与地址计算、排队、组装、提交、等待、归还。无有效事件先排查权限、符号、采样范围、SPE 与 PMCG 编码。采集后在同一工作区运行收尾。单项补采目录追加到 --diag 后，不要混入 2502。

```bash
python3 -B "$PD/bw25_closeout.py" optical "$RUN" --case 2501 --diag "$RUN/sys-full" >"$RUN/closeout.json"
```

输出含各批窗口数、有效行率、调用 GB/s、读加释放 GB/s、整段 GB/s、p50/p99、CPU ns/行、提交及回收、SQ 空段和逆向证据的表。解释为何同一 B 可能随页分散或 CPU 变化而走慢。给电站列出可迁移开关、需要的窗口数与成本，以及不能外推到 GPU 的结论。遵守共用步骤的站内归档和安全限制。
