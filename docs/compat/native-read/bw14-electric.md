# 电组网现场任务　复原一次 READ 中的约 1 ms 差额

你在电组网环境负责 BW14。请独立完成测试、定位、开发、复测和现场归档。先等本站 BW12 完成并封存，再在新工作树执行。不要切换正在运行的仓库、停止原服务或清除原计数。本轮直接承接 BW12，已包含 BW13，现场只跑 **DataSystem B089**。原生直读优先，禁止自动转为 WRITE。不要转用光侧的版本、端口号、CPU、优先级和历史结果。

先读同目录 [通用步骤](bw14-common.md)、[设计与指标](bw14-design.md)、[双端内存测量](bw14-memory.md)。执行通用步骤的两端准备和电侧配套仓库拉取，按 [B089 构建](bw12-build.md) 和 [单会话部署](bw13-session.md) 第 1 节构建、启动和验证。版本以 BW14 为准。复用现场已核实的参数，按 [field.md](field.md) 1、2 和 2F.4 生成私有 CFG5。优先保留本站 BW12 会话。若会话已更换，先在当地定位原始运行目录和版本记录。建议裸探针从 `export FIRST14=111001` 开始，旧号已用时平移。通用手册内的进程 ABBA 命令只对多路固定流使用。

## 先让路径可比较

电侧 BW10 的单路 8192 行裸 READ p50 约 424 µs，Client J8 约 1429 µs。两值相减不能定位 SDK。p1t 约 3.022 GB/s 是调用内时间，按字节反算均值约 1583 µs。请从原始逐批记录复算，优先使用本站 BW12 的实测结果作为对照。第一张表列出各版本提交、实际设备和 EID 分组、priority、CPU 与页型、队列、工作集与计时端点。核对 584 B 为 576 B value 加 8 B scale，整批 4,784,128 B，预期读放大 1。先做一端一路、一个 D、一个 DS 会话内的一个 batch，一次 READ 后完全排空。核对 4×64、16×64、1×8192。

先走 A Worker 代理。完成鉴权、过期、撤销和错页负例，再在批准的可信域使用 B 允许直读与 D 显式授权。持续 READ 中 Direct 要有每批 0 RPC、代理每批 1 本地 RPC、两者均零重新 BIND 和刷新证据。缺计数写未知。验租约撤回、部分提交、错误 CQE、超时、引用回收和失败不发布。先用 CPU mock 覆盖不能安全注入的情况。

## 一条路径的四级对照

通用步骤定义了 `ladder14`。在 A、B、D 的独立 shell 中，先设 ROLE、MODE、LINK14 为本端角色、相同模式和实测别名。以 `base → long → deep → j4 → j8` 和 `j4 → p1t` 逐项试。small 只做 base、long、deep，medium 和 large 才做高 J。J 是该档 SQ 数，签发端 D 直读或 A 代理用 J 个独占轮询核。其余进程每个给 1 个。p1t 的签发端另给两个提交核。CPU 列表逗号分隔，留出调用核。每次改档重建对应实例。正式轮仅开启动审计，不打开 PROFILE、TRACE 或 PMU。

```bash
ladder14() { python3 -B "$PD/bw14_ladder.py" "$@"; }
export CFG_RAW
GEOM=deep
MODE=worker
LINK14=u0
issuer=A
if [[ "$MODE" == client ]]; then issuer=D; fi
opts14=(--poll-cpus "${POLL14:?}")
if [[ "$GEOM" == p1t && "${ROLE:?}" == "$issuer" ]]; then opts14+=(--issue-cpus "${ISSUE14:?}"); fi
if [[ "${DIAG14:-0}" == 1 ]]; then opts14+=(--diag); fi
env14=$(mktemp "$WORK/read14.XXXXXXXX")
ladder14 env "$LINK14" "$GEOM" "$MODE" "${ROLE:?}" "${opts14[@]}" >"$env14"
source "$env14"
```

先在上述环境重启专用 A/B。在 D 环境 export CFG5。仅当 client 模式获得授权后设置 `export BW5_TRUSTED=1`。每次正式运行使用全新输出目录。先用 `stage=indexed` 过内容，再换 `stage=plan-abba`。ABBA 固定输入、同一会话、一次交接，四段独立预热，验每段 64 窗结果。候选复测增至 1024。保留每个 block 的 SDK 调用与整段墙钟。准备/交接和销毁另报。

```bash
export CFG5
shape=large
stage=plan-abba
N14=64
dst14=$(mktemp -d "$RUN/cost.XXXXXXXX")
RESULT="$dst14/d.json"
ladder14 plan "$LINK14" "$GEOM" "$shape" --stage "$stage" --windows "$N14" >"$dst14/plan.json"
ladder14 run "$LINK14" "$GEOM" "$shape" --stage "$stage" --windows "$N14" --out "$RESULT" \
  >"$dst14/stdout.private" 2>"$dst14/stderr.private"
ladder14 compare "$RESULT" >"$dst14/stages.json"
```

签发端日志使用实际日志目的地的完整启动和该次请求记录。核对 `URMA_NATIVE_READ_JFS`、`URMA_POLL_CONFIG`、`URMA_RAILS`。从日志读出实际 JFC 深度和优先级，不得猜。两端使用同一别名、几何、shape、N14 和试次，更新 PRIORITY。先测带 `--stock` 的原始发送队列，换新编号再测默认 B089 匹配发送队列。仅后者进入跨层比较。关闭其他负载，DS 必须处于空闲且无干扰的状态，必要时分轮重启，记录常驻 poller 的 CPU。依次在两端预览，先 B 后 A 运行。

```bash
id=${TRIAL14:?}
args14=("$LINK14" "$GEOM" "$shape" "$id" --jfc "${JFC14:?}" --windows "$N14")
ladder14 raw "${args14[@]}" >"$RUN/$id.$SIDE.plan"
python3 -B "$PD/bw10_caps.py" "$RUN/$id.$SIDE.plan" "$CFG_RAW"
ladder14 raw "${args14[@]}" --run >"$RUN/$id.$SIDE.out"
```

在现场可合验的目录进行比较。ISSUER_LOG 只取这一轮 D 或 A 的一份日志，不能把 stdout、stderr、INFO 日志的重复行拼接在一起。保留双端原件摘要。独立核验 A/B 路径和实际内存放置，逻辑摘要不包含物理地址。若因设备资源、协商后配置、读序、实际活跃 SQ 数或时钟而未能配对，先查拒绝原因，不得跳过检查。

```bash
ladder14 compare "$RESULT" --raw-a "${RAW_A:?}/t$id-A" --raw-b "${RAW_B:?}/t$id-B" \
  --issuer-log "${ISSUER_LOG:?}" >"$dst14/matched.json"
```

最后三项 `raw/plan/run` 同时追加 `--rotating`，设 `stage=indexed`、N14=64，换新试次，验证变化输入。复测时重复独立 64 窗，不要挪用固定计划数据。对照外层也交替切换裸测与 DS 的顺序，核对同一源行标记。报告原始队列→匹配队列、匹配裸 READ→prepared、prepared→indexed、直读→代理四项差值及其余混杂因素。

## 定位和开发

1. 另起诊断轮，三端均设 `DIAG14=1`，重做环境与启动。先仅 `--stage indexed`，再独立跑 `--stage prepared`，不要对诊断执行 plan-abba。每次只保留一组自启动到末批的签发日志。若有额外请求，重新隔离执行。用下列脚本去掉预热并核对每批时钟。poll 统计差分需足够长，采集不足则保留无 counters 结果。
2. 逐项报告调用前后、SDK 规划和查表、窗口预留、绑定与租约、Client 各阶段、代理 RPC 内外、Worker 分配与发布、传输分片、首 post 前、提交跨度、末 CQE 观测和返回。列最慢五批的组成。分开事件时间并集、provider 时间并集、签发/等待线程 CPU、队列断供和观察到的在途量。对追踪开关做 A/A，不能用有打点的绝对值替代正式分数。

```bash
python3 -B "$PD/bw14_scope.py" "$RESULT" --issuer-log "$ISSUER_LOG" >"$dst14/clock.json"
extra14=()
if [[ "$GEOM" == p1t ]]; then extra14+=(--pinned); fi
python3 -B "$PD/bw13_completion.py" "$RESULT" "$ISSUER_LOG" --shards "${K14:?}" \
  "${extra14[@]}" >"$dst14/jfc.json"
```

3. 用 [BW13 单会话多路命令](bw13-session.md)做同一 D、同一批、同一组预绑定对象的 R=1、同设备不同 EID、跨设备 R=2、可用时 R=4。保持总行数和总预算，再保持每路预算扩容。J=4，K=1/2/4，比较串行、常驻签发、逐 SQ 轮询与同总核数，单独切换 poll 16/64、spin 0/2、cqe-runs 和 WR 模板。多路时使用 bw12_ds.py 的原生 env，不继承单路 BW14_MATCH。诊断另在签发端开 SCOPE、三端开 trace 和 PROFILE，检查每路字节、实际 rank、JFC 绑定和共同活动时间。多路结果只与同拓扑对照。用单进程裸探针独立复查两条路径是否可同时供给。
4. 按通用步骤分轮采集 NUMA、UMMU、perf、SPE、BPF、ftrace。先测贡献最大的环节。计划占比高时查行复制、排序、去重和锁等待，事件占比高时试块级索引、回收批量与减少回调，提交耗时高时查 WR 重建和 provider，回收积压时查 poller、唤醒、亲和性。每轮只改一个因素。通过逐 WR 状态、超时隔离和授权回收后才进入候选。无需把组尾通知引入 DS。
5. 复验最佳组合在变化 TopK、小批与多请求下的 p50/p99、CPU、调用内和请求墙钟收益。若本站有可用 GPU，接续 BW12 已通过的框架回放，验同一步真实缺行与 GPU 内容，拆出 H2D/attention 及封页边界。按实测标注 synthetic、SDK 或框架层级。交付约 1 ms 中哪些时间已可解释、哪些剩余、各轮反例与补丁。按通用约束仅现场留存，不外传、不推送，最多 50 个文本文件且每个不超过 5000 行。
