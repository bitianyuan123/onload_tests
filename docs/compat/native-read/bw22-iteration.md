# BW22　两站的优化、停止和归档规则

本节适用于每个调优阶段，先读完本站全文再执行。只运行明确选中的阶段，禁止用 `all`、旧 `runtime` 或旧矩阵代替。电站预计把约三分之一时间用于 SDK、三分之一用于 Runtime 调优、至少三分之一留给冻结后的最终测量。先据真实 smoke 耗时、发布速度及深历史成本修正排期。光站优先给 SDK 和多设备留出时间。两站在无关 NUMA 上并行准备依赖，计分时隔离构建、剖析和其他试次。若旧任务还在跑，先按交接要求收尾。

## 确定瓶颈再改代码

1. 建立原始基线。每次试验保存站点、源码和依赖摘要、实例配置、CPU 集、方向、行宽、批次、实际 miss、历史范围、访问序列摘要、预热、计时起止和退出状态。每个 case 使用一个 D 进程，多个请求在同一批。禁止将多个进程的各自峰值相加。对每组分开统计首次绑定和持有授权后的稳定态。
2. 按 `准备与准入 → 索引和授权 → 区间/计划 → WR 构造 → 首次提交 → 最后一次完成 → 释放` 拆分。记录行、窗口、物理对象和触及页数，RPC、有效字节、实际字节、放大率、每条轨的 SQ/JFC、WR/SGE/post/CQE、在途分位数和空队列时间。将 `ns/有效行`、核秒/GiB、批内并行 CPU 时间与墙钟分开。分别计算有效字节/完整 SDK 时间和有效字节/传输时间。只有行序、页型、工作集、并行资源、拓扑、计时范围可比时才给同站裸读利用率，否则报告两边数值与缺失条件。
3. 单设备 q4c64 的 D 在另一 shell 用下例检查 full 的实际行为。先启动同配置 A/B，D 重新加载角色变量、CFG5 和信任设置。计分回到无诊断环境。ISSUER_LOG 指本次 D 的完整实际签发日志，包含 glog，不能用 Worker 日志替代。

```bash
env22 --diag
export BW5_TRUSTED=1
export DS_NATIVE_READ_PHYSICAL_INDEX=1 DS_NATIVE_READ_LINEAR_PLAN=1 DS_NATIVE_READ_PLAN_THREADS=4
export DS_NATIVE_READ_BATCH_PIN=1 DS_NATIVE_READ_BATCH_PIN_MIN=256
export DS_NATIVE_READ_GROUP_BLOCK=1 DS_NATIVE_READ_CQ_FOLD=1 DS_NATIVE_READ_REAP_BURST=4
diag=$(mktemp -d "$RUN/diag.XXXXXXXX")
python3 -B "$PD/bw12_ds.py" run wide --windows 128 --cycle 64 --template-mib 512 \
    --memory-mib "$BW20_MEMORY_MIB" --out "$diag/d.json" >"$diag/out" 2>"$diag/err"
python3 -B "$PD/bw14_scope.py" "$diag/d.json" --issuer-log "${ISSUER_LOG:?}" --require-settle >"$diag/scope.json"
python3 -B "$PD/bw13_completion.py" "$diag/d.json" "$ISSUER_LOG" --shards 4 --pinned --counters >"$diag/cq.json"
```

4. 检查 `physical_index_batches/hits/keys/fallbacks`、快照和锁等待。少于 2048 个不同逻辑页不会触发多核规划，记录实际分片、并行时间及空转。查 `URMA_NATIVE_READ_BATCH_PIN`、`URMA_NATIVE_READ_GROUPS`、group_block、cq_fold、事件模式 3、`0 < completion_groups <= posts`。每轨每 JFC 记录计数差值，包括 fold_cqes、fold_locks、fold_publishes、run_cqes、poll_errors、burst_reaps。未触发的优化不能记为有效。`CQ_FOLD` 合并软件回收，仍有逐 WR 硬件 CQE。严禁用未经证明的尾 CQE 或固定地址重放代替 SDK 的动态行计划。
5. 诊断另跑，每次只开一类采集。按 D、A/B、原生规划、提交、轮询线程分别用 `perf stat` 记录 task-clock、cycles、instructions、cache-references、cache-misses、切换、迁移和缺页。结合 `perf record -g`、report、annotate 定位函数和指令。用 `perf sched timehist`、ftrace 的 sched_switch/sched_wakeup 和 BPF 的 futex、系统调用、off-CPU 直方图区分抢占与等待。ARM SPE 可用时取访存热点、延迟和 NUMA，查 `perf list` 后用实装事件。硬件不可用时列明错误、替代事件和未决问题。用开关对照评估采集扰动。禁止拿剖析轮的 p99 作计分结果。
6. 每轮提出可证伪假设，优先按可消除墙钟时间排序。尝试批内复用、减少重复查表或分配、大批并行规划、单批流水深度、CQ 处理、NUMA 和缓存局部性。若怀疑页表或链路，做同形状同轨迹的页型或绑核单变量对照。若怀疑 CPU，做相同索引的 SHM、无传输计划或同一 D 进程分段对照。保留基线、最小改动、单测、失败现场和负结果。可自主修改本站源码并重建，必须先跑正确性和故障回归，再测速度。
7. 每个阶段至少检查三类有证据的方向，通常做 3–6 轮。每轮先短筛，明显无效的停止。入选改动至少三组独立配对，交替 ABBA/BAAB，预先写明主指标，记录样本量、配对差、置信区间、p50/p95/p99、吞吐、CPU 和内存。建议保留标准为主指标提升至少 5% 且配对区间支持正收益，关键 p99 回退不超过 5%、CPU/行不超过 10%，无资源或正确性退化。样本不足则增加独立重复。每轮将保留组合和最初基线重比。退化则撤回本轮修改，不能删除证据。
8. 连续两个独立方向未获可信收益且已查主要瓶颈，或实测证明外部资源限制并验证改变该资源会移动拐点，即可停止该阶段调参。仍有可信增益可继续。保留未获增益的基线也允许进入验证。每阶段的切换还需独立验证、版本冻结、正确性和证据齐备。缺测先修复或降级标注，绝不把仅通过脚本、计划或有故障的组合认定为通过。电站以自己的 SDK 结果进入 Runtime，不等待光站。
9. 最终计分前从干净提交重放保留补丁，复编并核对实际加载文件。回归内容、跨页、重复行、尾页与 CoW、关闭和释放、拒绝非法授权、失效、单轨失败、乱序完成和超时隔离。故障注入单独在测试实例执行，未确认完成前不得释放或覆盖目标区。切换控制路径时检查无隐式 fallback。稳定态目标是无需逐步重新 BIND 或查询目录，区分初次授权、封页、重绑和释放的 RPC。遇到数据错误立即停止该配置并定位，禁止关闭校验来换速度。

## 站内交付

保留本站原始日志、恢复材料和剖析数据，**不外传、不上传、不推送**。另建一个站内脱敏目录，最多 50 个文本文件，每个至多 5000 行，不含二进制、凭据、真实地址和私有参数。建议包含运行说明、版本及构建、命令与配置、覆盖清单、结果 CSV、配对差和曲线、代表性逐步数据与直方图、系统剖析摘要、优化轮次表、保留/撤销补丁和干净复验。超限时合并同类摘要、留抽样规则和原始哈希，不静默截断补丁。报告每个任务的计划数、完成数、缺失原因、阻塞与补测办法。按阶段回答最初瓶颈、修改如何生效、净收益、剩余瓶颈和结论适用范围。恢复本次改动的系统设置，保留构建缓存。只在本站会话报告状态和站内路径。
