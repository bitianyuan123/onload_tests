# 电组网 BW16 现场任务　单批 READ 从裸传输到 SDK

沿用电侧会话。**已通过 checked、优先级和队列回读正确的 BW15 继续原版。** 如出现 `stage=arguments` 或配置错误，先封存失败，换 [BW15 修复版](bw15-field.md) `82501c0bb200a78ebc5d404ddb67d0d1ed511208` 双端新目录重测。BW15 全部结束、归档后按[共同规程](bw16-field.md)执行，`export FIRST16=171001`。勿挤占正在测试的核。电侧负责 UMDK 实测资源、B089 SDK 和有条件的 GPU 适配器，不测 DS 主线。

## 一、短测筛选与对齐

1. 复核本站版本、优先级、端口和 UMMU。电侧 BW12 曾使用优先级 6，须以本次实际值为准。按共同规程验数，复测 72041–44，继承 BW15 最优和明确退化的配置。补远端 584 B 大源表、轮换、stride8、热点、不同 B 端节点，始终反查页归属和单双设备累计字节。既有大页不足则标缺失，不调整系统预留。核实按 die 或控制器读口的差别，计数不得重复读取。
2. 除共同规程中的 shape 外，执行 `make16 u0 "$((FIRST16+200))" knee --size 584 --steps 4096`，筛选每 SQ 实际预算。先看 J4×256、J4×384、J8×192、J8×256 和 J2×512 的 64/128 两档。再补最优点相邻阶梯和双设备对照。对照现场结果决定是否减少 WR 信用或增大并发度。对筛选通过的点以无采样长窗复测。先提交本站裸测证据到本机记录，再恢复 SDK，未确认硬件上限也继续测独立的软件成本。

## 二、重新部署 B089

```bash
export DS_B089="$WORK/ds-b089" VLLM="$WORK/vllm" SGLANG="$WORK/sglang" LAB="$WORK/hisparse-lab"
bash "$PD/bw16-checkout.sh" "$WORK"
test "$(git -C "$DS_B089" rev-parse HEAD)" = a6e073ab856fab3f7bbd11a75640480623a97b28
```

只拉取脚本中各仓库的一个版本。次要框架仓库受阻时继续 DS。按 [BW12 编译和 wheel 校验](bw12-build.md) 第 3 节复用同 ABI 的 RocksDB、gRPC、protobuf、brpc、ccache。使用 `--prior-build` 指向已核实的旧缓存，禁止覆盖旧树。`--exclude-nodes` 排除测试节点，另选两个 NUMA，参考上轮 64 jobs，按内存和 cpuset 预览后确定。核对 wheel、实际加载路径、Worker 和 SDK 都来自本版。用专属 etcd、端口、工作目录和内存池，在原 BW12 环境基础上按 [BW12 会话](bw12-session.md) 与 [JFC 配置](bw13-session.md) 部署。旧文档只借用部署、授权与校验方法，不能切换分支、重新拉旧 wheel 或加载私有 provider。测量前停止编译。

先验 Worker，再在已批准的信任域中只给专用 B 启用 `--native_read_trusted_client=true`，D 显式 `export BW5_TRUSTED=1`。禁用时应拒绝，禁止替已有服务改授权。核对预绑定、过期、重绑、释放、跨请求隔离、错页、撤销、延迟完成、部分提交。要求 Client 热读 0 RPC/新 BIND/刷新，代理每批 1 本地 RPC，按预期精确字节，无跨代错误和泄漏。发生异常时保留日志、隔离受影响会话、清理本任务资源。无安全注入能力则记录缺口。

## 三、把同一批的开销分开测

按[逐层比较](bw14-electric.md)的命令使用本版脚本。为每条路径按本站拓扑配置独占的 issue 核和 poll 核，调用者另留至少一个核，以 ROLE=A/B/D 分别生成实际环境。每个进程只在启动前加载一次，换参数须按角色重启专用进程。`q2/q4/q4d384/q8` 依次为 J/T/总 WR 信用 2/2/512、4/4/1024、4/4/1536、8/4/2048，均为链 128、JFS 4096。发起端使用每 SQ 一个 JFC，非发起端每设备仅需一个 poll 核。以 A Worker 代理为例，MODE 取 worker，ISSUER 为 A。改成 client 时 ISSUER 为 D。

```bash
ladder16() { python3 -B "$PD/bw14_ladder.py" "$@"; }
export CFG_RAW
LINK=u0
GEOM=q4
MODE=worker
ISSUER=A
if [[ $MODE == client ]]; then ISSUER=D; fi
opts=(--poll-cpus "${POLL16:?}")
if [[ ${ROLE:?} == "$ISSUER" && "$GEOM" =~ ^(q2|q4|q4d384|q8|p1t)$ ]]; then
  opts+=(--issue-cpus "${ISSUE16:?}")
fi
if [[ ${DIAG16:-0} == 1 ]]; then opts+=(--diag); fi
# 正式基线不追加。候选每次只选一项，按下文组成区组。
# opts+=(--chain-routes)
# opts+=(--wait-spin-us 8)
# opts+=(--row-sort)
envfile=$(mktemp "$WORK/role16.XXXXXXXX")
ladder16 env "$LINK" "$GEOM" "$MODE" "$ROLE" "${opts[@]}" >"$envfile"
source "$envfile"
```

实际启动 A、B 后，D 配好 `CFG5` 和 Python 路径。下面只在 D 执行。先 64 窗验数再 1024 窗计分；变化输入使用 `--rotating` 和 `--stage indexed`，单轮至多 64 窗，独立重复。诊断批次与正式批次分开。不要把 plan-abba 四段的嵌套结果当单次 indexed 输出。

```bash
export CFG5
case16=$(mktemp -d "$RUN/sdk.XXXXXXXX")
RESULT="$case16/d.json"
spec=("$LINK" "$GEOM" large --windows 64 --stage indexed)
ladder16 plan "${spec[@]}" >"$case16/plan.json"
ladder16 run "${spec[@]}" --out "$RESULT" >"$case16/stdout.private" 2>"$case16/stderr.private"
```

另在两端使用 `ladder16 raw`，JFC 必须用实际回读。先隔离的匹配基线，后续正式优化与其对应基线比较。对照 `--stock`、默认匹配队列、prepared、indexed 和代理。按源行顺序标记、真实 WR、字节、post、每条队列、核、页、窗口、验证方式逐项核对。`--stage plan-abba` 仅用于固定输入、关闭诊断时的计划差额。

```bash
id=${TRIAL16:?}
rargs=("$LINK" "$GEOM" large "$id" --jfc "${JFC16:?}" --windows 64)
ladder16 raw "${rargs[@]}" >"$RUN/$id.$SIDE.plan"
python3 -B "$PD/bw10_caps.py" "$RUN/$id.$SIDE.plan" "$CFG_RAW"
ladder16 raw "${rargs[@]}" --run >"$RUN/$id.$SIDE.out"
# 只在可见双方目录且持有 D 数据的站内分析端，对未插桩配置执行
ladder16 compare "$RESULT" --raw-a "${RAW_A:?}/t$id-A" --raw-b "${RAW_B:?}/t$id-B" \
  --issuer-log "${ISSUER_LOG:?}" >"$case16/matched.json"
```

## 四、按证据开发和反证

- **第一轮，供给与完成。** 对齐 JFC 共享与 K=1/2/J 的开销，按 [BW13 会话](bw13-session.md) 单独改 K。分别比较 16、32、64 的 CQ 收割批量和 `--cqe-runs`。同一条直读用 `--chain-routes`，观察句柄、路由、CQE、回收与负载。要求平均每 post 大于 32 WR。链路由只改变软件组织，实际 CQE 仍逐项。不能用 BW15 私库组尾替代 DS 逐项验证。
- **第二轮，唤醒。** 以 `--wait-spin-us` 分别比较 0 与 2、8、32，再独立比较 `--lazy-wake`，核实真正生效的进程、spin hits、wait calls、CPU 和 p99。区别于 BW12 测的提交线程自旋。DIAG16=1 时三端重新加载带诊断的环境，抓一个专用 issuer 的完整启动、预热和正式日志，不要拼接重复日志。按下式复算。

```bash
python3 -B "$PD/bw14_scope.py" "$RESULT" --issuer-log "$ISSUER_LOG" --require-settle >"$case16/clock.json"
python3 -B "$PD/bw13_completion.py" "$RESULT" "$ISSUER_LOG" --shards "${K16:?}" \
  --chain-routes "${CHAIN16:?}" --wait-spin-us "${SPIN16:?}" --pinned >"$case16/completion.json"
```

- **第三轮，索引。** 固定 indexed、非 prepared，分别对 `--row-sort`、`--wr-template` 复测，要求 D 的实际首次排序日志。补 584/640/1024、单请求与 64×128、不同源对象数、热点去重。4×64 用 base、long 或 q2，避免行数小于 SQ 数乘链长。更小批切换 bw12_ds.py 并缩短链。先测 serial-max 0/64/256/512，比较 native 串行与并行。另复核历史 256 行模板 p99 毫秒尖峰，禁用异常组合。
- **独立配对。** 三个新因子分别做 `A B B A A B B A`，一次一项。每次用新 D PID 和新目录，记录一份该 PID 含启动到末批的完整真实日志。正式关闭 trace、profile、scope、poll-stats 和动态策略。`runs` 和 `logs` 分别是 shell 数组，按时间列出至少八次的 `d.json` 与对应 D 日志。以下工具仅接受 Client 直读，Worker 另核对 A 日志并单列结果。

```bash
python3 -B "$PD/bw6_abba.py" --factor "${FACTOR16:?}" "${runs[@]}" --issuer-logs "${logs[@]}" >"$RUN/$FACTOR16-$TRIAL16.json"
```

FACTOR16 每次选 `CHAIN_ROUTES`、`WAIT_SPIN_US`、`ROW_SORT` 之一。拒绝 PID 错配、旧版缺字段、配置未命中。启动日志只能证明配置，实际 spin 次数和分段看另一次诊断。串行基线不用 `--pinned`。实际等待线程的忙等、阻塞、调度和缓存按共同规程分别测量。

最后按实际剩余时间重放最优组合与逐项撤回，验证 1/2 设备、单 D 及 2/4 D 共同墙钟、冷启动、10 GiB 不同工作集和 128 步适配器。先核算 A 的租约池与机器余量，再考虑现场曾用的 16 GiB，禁止挤占其他业务。定位 39–46 ms 慢批与回收、缺页、翻译、调度的对应关系。变化输入、容量与 GPU 单列，vLLM 和可用的 SGLang 记录相同 top-k、真实 miss、H2D 和 ready 事件。适配器就绪时间不能替代真实模型 TTFT/TPOT。按[共同规程](bw16-field.md)留存复测证据和补丁。
