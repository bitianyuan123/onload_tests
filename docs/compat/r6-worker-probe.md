# R6 位置提示的双机验收

这个实验隔离 A 端 worker 的目录查找。它直接调用 KVClient，跳过框架热槽、应用层缓存、自动整页提升和 SDK 载荷缓存。每次都在新私有命名空间写入三个带校验块的不可变对象。两个独立的冷对象用于日志校准。第三个对象承担 16 次业务 Get。每个对象有 16 个块，默认 576 B 一块。

## 部署与基线

按[环境重建指南](rh2d-environment.md)部署 A 和 B 两端的同一版本 worker、master、客户端和 SDK，B 为源端。A 的 local 指 A、owner 指 B。开启整页副本能力。实验验证将同一个对象读全前后，worker 路径如何变化。仅在最后的整页对照阶段主动要求建立副本。关闭现场的自动整页提升、预取和其他请求，避免竞争和提前驱逐。配置和日志只留在所属机器。

在同一拓扑、同一构建上分两轮运行。先确认基线可通过再切换。下列参数是 worker 启动项，每轮先安全排空本次测试实例。两端都需要支持严格版本检查的配套构建。

| 轮次 | A worker 启动参数 | 扫描参数 |
|---|---|---|
| baseline | `--hisparse_owner_hint_entries=0` | 默认 |
| hints | `--hisparse_owner_hint_entries=4096 --hisparse_owner_hint_ttl_ms=10000 --hisparse_owner_hint_trace=true` | `--expect-owner-hints` |

A 端需要 worker 的 DS_POSIX_GET access、QueryMeta 和远端取数日志，第二轮还需 `HiSparse owner hints: hits=…, misses=…`。B 端需要 Processing pull 的逐项 offset 和 size。两端在短校准期间加 `--v=1`，核查部署版本的日志级别和采样率。正式性能试验关闭提示追踪与详细日志，用独立进程复测。

同一构建和拓扑分别配置 `--enable_worker_worker_batch_get=false` 与 `true`，每种配置都运行上表两轮。关闭批量时 A 的 `Remote get request` 对应一次普通拉取。开启批量时 A 记录 `[Get] Remote pull, count: 1, path: …`，B 按子项记录 `Processing pull object`。两条批量日志都是 VLOG(1)，仅开提示日志会丢失关键证据。探针每轮只拉一个键，所以这里只验证批量入口，不衡量多对象合批收益。B089 上一次不带 `--v=1` 的试验虽有 7 个提示命中，扫描器仍返回 INCOMPLETE。补足两端日志后才计入对照。

## 执行和核对

以下 Bash 在已安装本项目与匹配 SDK 的现场 Python 环境执行。A_CONFIG 是受控配置，A_ID、B_ID 为实际目录 ID。每轮使用全新 PRIVATE 和对应的 MODE。BATCH 与 worker 的批量开关一致。禁止复制两端日志。B 只需从获准的现场控制通道取得本轮非敏感 RUN_ID、MODE、BATCH 和 CHUNK。

~~~bash
# A
set -euo pipefail
umask 077
: "${PRIVATE:?}" "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}" "${MODE:?}"
mkdir -p -m 700 "$PRIVATE"
CHUNK=576
python -m onload_tests.worker_metadata_probe run --config "$A_CONFIG" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --chunk-bytes "$CHUNK" \
  --output "$PRIVATE/worker-run.json"
RUN_ID=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["run_id"])' "$PRIVATE/worker-run.json")
~~~

先确认 `status=VERIFIED`、`indexed_objects=3`、`consumer_replicas_after_intervals=0`。本对照还要求整页后 `consumer_replicas_final=1`。没有整页副本时，后半程可能继续回源，另列该部署的原始观测。程序检查所有返回的字节和原生调用轮数，也检查两个冷对照始终没有在 A 登记完整副本。功能探针本身不读取日志。

等待日志落盘后在两台机器分别运行下段准备命令。A_ACCESS、A_INFO、B_INFO 均指向本机未压缩日志。轮转时可多次给同一个参数传入不同文件，不要重复选择同一批记录。

~~~bash
set -euo pipefail
umask 077
: "${RUN_ID:?}" "${MODE:?}" "${PRIVATE:?}" "${CHUNK:?}" "${BATCH:?}"
mkdir -p -m 700 "$PRIVATE"
scan=(python -m onload_tests.worker_metadata_probe scan --run-id "$RUN_ID" --chunk-bytes "$CHUNK")
case "$MODE" in
  baseline) ;;
  hints) scan+=(--expect-owner-hints) ;;
  *) exit 2 ;;
esac
case "$BATCH" in
  false) ;;
  true) scan+=(--expect-batch) ;;
  *) exit 2 ;;
esac
~~~

~~~bash
# 只在 A 执行
"${scan[@]}" --a-access "$A_ACCESS" --a-info "$A_INFO" --output "$PRIVATE/worker-a.json"
~~~

~~~bash
# 只在 B 执行
"${scan[@]}" --b-info "$B_INFO" --output "$PRIVATE/worker-b.json"
~~~

验收时两个报告的 `status` 都必须为 `OBSERVED`、所有 `*_complete` 为真，且 `consumer_cold_trace_sha256` 与 `owner_cold_trace_sha256` 相同。A 的摘要取冷读 Get 的完整 trace 集，B 取对应的 pull 集。即使部分 Get 省去了 QueryMeta，也能逐次关联两端。B 单独扫描只能证明源端的实际取数，不能证明 A 启用了位置提示。

A 的 `remote_get_events` 包含普通和批量入口，`remote_batch_events` 是其中的批量子集。批量开启时 `--expect-batch` 严格要求每个冷区间都走批量入口，前两个业务阶段的批量事件分别为 5 和 3。批量关闭时复核这两列批量事件都为 0。首次整页可能由 master 内联返回，A 的远端拉取事件允许为 0 或 1，B 的整页 pull 仍须存在。

| 业务阶段 | A Get | 基线 QueryMeta | 开启提示后 QueryMeta | 提示命中 | B 端 pull |
|---|---:|---:|---:|---:|---:|
| 5 次独立区间 | 5 | 5 | 1 | 4 | 5 |
| 一次提交同键 3 个离散区间 | 3 | 3 | 0 | 3 | 3 |
| 首次整页 | 1 | 1 | 1 | 0 | 1 |
| 重复整页 | 4 | 0 | 0 | 0 | 0 |
| 整页后的区间 | 3 | 0 | 0 | 0 | 0 |

另有两个冷对照，各 1 次 QueryMeta 和 1 次 pull，开启位置提示后均应 miss。8 个冷区间仍需 8 次 pull，共 4,608 B 的请求载荷。扫描器核对 offset、size 与每个主/子 trace，拦截错段、整页替代、漏记、重复事件和意外回退。整页日志的 size=0 表示取完整对象。主机传输字节、重传、CPU 和 p99 另测。无完整副本登记不能证明没有临时 SHM 分配，应独立报告 worker 的 SHM 峰值和回收时间。

缺失、错配或回退会返回 77，报告为 INCOMPLETE。先排查日志级别、轮转、提示过期、容器重启、额外副本与路由。不要把未观测到的事件写成零。该门槛只适用于固定拓扑、无故障、同一版本的短探针。迁移、超时、重建和过期专项应在独立运行中验证重新查询和最终数据正确性，不套用 7 次命中的要求。

## 重建、混合命中和过期

位置提示只提供联系 owner 的线索，不能充当永久授权。下面的 [恢复探针](../../onload_tests/owner_hint_recovery.py) 在同一客户端复用两个对象，检查混合命中、原键同数据重建和 TTL。A/B 启用相同批量开关，分别验证普通和批量入口。A 使用 `--hisparse_owner_hint_entries=4096 --hisparse_owner_hint_trace=true --hisparse_owner_hint_ttl_ms=2000`，两端都用 `--v=1`。选空闲时段。若测试机很慢，重建前已超时，换更长的 TTL 并在 run 时同步调整数值。

**清理授权**。只在获准的一次性测试租户使用。探针忽略原配置的命名空间，创建随机、非持久化的独立空间。两项操作 ID 均在本次运行中随机生成。只有显式传入 `--allow-ephemeral-purge` 才可运行。它在请求排空后仅对本次成功写入的 ID 调用 purge_offline，删除两个对象，再用第一项原来的 ID 和相同字节写回，最后删除重建对象。拒绝外部传入待删除键、已有命名空间和持久化对象。异常时不会盲目重试清理，也不扫描或删除其他工作负载。对写入结果不确定的故障，使用站点授权的离线核对流程。探针不改变 worker 的配置或生命周期。

~~~bash
# A
python -m onload_tests.owner_hint_recovery run --config "$A_CONFIG" \
  --consumer-id "$A_ID" --owner-id "$B_ID" --ttl-ms 2000 --allow-ephemeral-purge \
  --output "$PRIVATE/recovery-run.json"
RUN_ID=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["run_id"])' "$PRIVATE/recovery-run.json")
~~~

`VERIFIED` 表示 6 个业务 Get、8 段各 576 B 的内容、相同逻辑引用、区间后没有 A 完整副本和本次对象清理通过。仅凭这个结果不能判定旧版本被拒绝。待日志落盘后，A、B 各自使用新探针的 RUN_ID 和对应 BATCH，执行下段准备命令。单独扫描一端只能证明该端行为。

~~~bash
set -euo pipefail
umask 077
: "${RUN_ID:?}" "${BATCH:?}" "${PRIVATE:?}"
recovery=(python -m onload_tests.owner_hint_recovery scan --run-id "$RUN_ID")
case "$BATCH" in
  false) ;;
  true) recovery+=(--expect-batch) ;;
  *) exit 2 ;;
esac
~~~

~~~bash
# 只在 A 执行
"${recovery[@]}" --a-access "$A_ACCESS" --a-info "$A_INFO" --output "$PRIVATE/recovery-a.json"
~~~

~~~bash
# 只在 B 执行
"${recovery[@]}" --b-info "$B_INFO" --output "$PRIVATE/recovery-b.json"
~~~

| 阶段 | 本次请求 | A 的提示命中与缺失序列 (hit, miss) | QueryMeta 次数 |
|---|---|---|---:|
| cold | 对象 1 第 0 块 | (0,1) | 1 |
| mixed | 对象 1 第 1 块、对象 2 第 12 块 | (1,1) | 1 |
| hot | 对象 1 第 4 块、对象 2 第 6 块 | (2,0) | 0 |
| recreated | 删除后按相同身份重建对象 1，再读第 7 块 | (1,0) → (0,1) | 1 |
| new_hint | 使用刷新后的提示读第 1 块 | (1,0) | 0 |
| expired | 等待 TTL 再加 200 ms，读第 10 块 | (0,1) | 1 |

两个报告均为 `OBSERVED`，A 的 `consumer_trace_sha256` 与 B 的 `owner_trace_sha256` 相同，并有 `recreated.rejected_old_version=true`，才可认定本次路径通过。重建时，A 必须在同一个成功 Get trace 中依次出现原提示命中、首次拉取、回源缺失、一次权威查询和再次拉取。B 必须记录 `Indexed object version changed before remote read`，随后出现同一请求的正确区间交付。B089 在验证前记录每次尝试，主线单拉取可能只记录成功的尝试。拒绝事件不能用重复的 pull 行替代。混合阶段只允许查询缺失的 1 个键。日志缺失、阶段顺序不符、子 trace 错配或入口不对返回 77。该实验不覆盖 owner 迁移、网络分区或实际 URMA DMA 故障。

## 无日志的区间读性能对照

先用上面两组探针确认实际工作路径、回源和失效行为。再独立运行 [owner_hint_bench](../../onload_tests/owner_hint_bench.py)。固定 worker 构建、批量模式、网络、线程绑定和负载，在 A 对比 `--hisparse_owner_hint_entries=0` 与 `4096`。正式计时关闭详细日志和 `--hisparse_owner_hint_trace`。每组使用相同 TTL，并记录实际部署标志。该工具不访问 worker 日志，`hint_activation=unverified` 始终保留。

~~~bash
# A 上每轮换一个私有输出目录。先做短探针，正式计时再提高迭代次数。
set -euo pipefail
umask 077
: "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}" "${PRIVATE:?}"
mkdir -p -m 700 "$PRIVATE"
bench=(python -m onload_tests.owner_hint_bench --config "$A_CONFIG"
       --consumer-id "$A_ID" --owner-id "$B_ID" --chunk-bytes 576
       --seed 917 --warmup 32 --iterations 1000 --check-every 1)
"${bench[@]}" --objects 1 --batch 1 --ranges 1 --pattern contiguous --output "$PRIVATE/same.json"
for pattern in contiguous disjoint; do
  "${bench[@]}" --objects 16 --batch 4 --ranges 3 --pattern "$pattern" --output "$PRIVATE/four-$pattern.json"
done
~~~

每个对象 16 个块。按固定顺序轮换对象，每次从不同对象各取一组区间，起点由种子生成。连续模式把同键的相邻块合成一个区间，离散模式在同一键上每隔一块选一次。4 个对象各选 3 块，两个负载每次都选择 6,912 B。连续读只需 1 次原生调用，离散读需 3 次。客户端内部重试、物理 RPC 和总线字节另测。算法限制 `batch ≤ objects`、每键 1–8 块，本机校验样本最多 128 MiB，单对象和每次有效载荷均不得超过窗口。

每个样本只对 A 调用 `KVClient.read_intervals` 到返回计时。报告 `wall_ns` 与 `thread_cpu_ns` 的均值和按最近秩计算的 p50、p95、p99。线程 CPU 包括计时器开销，不包括后台线程、worker 和设备。计时外对全部返回字节、区间数、原生调用轮数、窗口归零及副本归属做检查，退出时关闭本次随机空间的私有请求。默认每次调用后都检查全体对象仍只在 B。该查询可能改变下一次请求的间距和缓存状态。可另跑 `--check-every 32` 评估扰动，仍在开始、预热后和结束处校验，采样结果仅说明检查时未观察到 A 副本。SDK 原始区间读取绕开应用层的 PageTransfer 和读窗口分配，不能将窗口归零解释为 worker SHM 占用为零。

每个配置先核对两臂 `workload_sha256`、`window_bytes`、实际软件与环境，再比较分位数。工作负载摘要覆盖配置、合成对象字节、所有选行与顺序，排除一次性物理键。不同布局和模式的摘要应不同。正式对照至少 3 轮交错顺序，保留每轮样本数和波动。该实验不提供 hint 实际命中率、端到端 decode、TPOT、GPU 直写性能或跨机带宽结论。

### 固定选中行验证间隙合并

连续和离散负载的起点不同。需要判断是否应多读短间隙时，用同一个 disjoint 负载分别执行默认和 `--merge-gaps`，完整交错脚本见 [R6 任务第二节](residency-r6-field.md)。该选项复用工程的 `choose_ranges`，允许跨过一个校验块的间隙。每批 4 键各选 3 块时，两组的 `workload_sha256`、`selected_bytes_per_call=6912` 应相同，`requested_bytes_per_call` 从 6,912 增至 11,520，`native_calls_per_iteration` 从 3 降至 1。合并组检查全部返回的字节，包括间隙。实际 attention 只消费选中的行。区间规划、摘要和设备 scatter 在这一计时窗口外，必须另用 replay 验收。
