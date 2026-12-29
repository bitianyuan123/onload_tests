# 电组网 BW19　B089 单边 READ、授权查表与源局部性

你负责电组网。优先继续本站 BW18.1 会话。封存后独立完成下列实测、分析、改进和复验。遵守[双端规程](bw19-field.md)，不得上传、推送、外发文件或重启物理机。只测 B089。不要执行光站四流和 B131 矩阵。先读[两站复核与代码原理](bw19-design.md)，重点核对 80 请求是否真的产生逐请求 RPC、源页型效果能否转化为有限批收益、提交端是否存在断供。

## 1. 启动与构建

按双端规程设置 `SITE=electric`、新工作目录和路径。先看 BW18.1 的缺项并保留旧基线，包括 CPU、诊断日志及相同几何裸读。以下站内两端执行，复用 ABI、旧构建缓存和依赖绝对路径。**本轮 DS 已改变**，禁止把旧 wheel 作为新产物，不能原地覆盖运行中的库。远端只用 HTTPS。版本按 [bw19-checkout.sh](../pd-snapshot/bw19-checkout.sh) 锁定，框架版本未变。

```bash
export SITE=electric
mkdir -p "$WORK/src"
export DS_B089="$WORK/src/ds-b089" VLLM="$WORK/src/vllm" SGLANG="$WORK/src/sglang" LAB="$WORK/src/hisparse-lab"
bash "$PD/bw19-checkout.sh" "$WORK/src"
test "$(git -C "$DS_B089" rev-parse HEAD)" = 4790e18798c0700862f525b4438bbc7a7903e188
```

沿用[构建复用手册](bw18-build.md)第 3 节 `bw18_build.py`。各机两个空闲 NUMA 独立构建，稳定的 Python 前缀、原有 `--cache`、`--prior-build` 或 `--deps`、ccache 与相同编译选项。先 dry-run，核实依赖、可用内存和 CPU，再 `--run`，接着 `--run --require-hit`。并行准备配置和离线核验，停止编译后开始计分。记录版本、编译各段、ccache、并发限制、wheel、D 导入与 A/B 动态库实际身份。框架拉取失败时保留已成功的 DS，继续独立 SDK 和裸测。旧文档中的 BW18 checkout 与 SHA 仅用于核对基线。

## 2. 单设备窗口复查

先选 ONE，固定与 B089 同一路径，B 端至少准备 1 GiB 受控的 2 MiB HugeTLB，A 基页，按 [BW18 页型规程](bw18-field.md) 核对两端、NUMA 与 PMCG。逐行设置 group，按[双端规程](bw19-field.md)分别执行 plan19、run19、audit19。不得只生成计划。

```bash
group=("${ONE:?}" 231000 --phase scan)
group=("$ONE" 231100 --phase observe)
# 冻结候选 W512、W1024 或 W2048，保留胜出和反例
group=("$ONE" 231200 --phase holdout --block "${WIN19:?}")
```

三组共 22 次。J4/T4、每上下文 262144 槽、584 B，W=512/1024/2048，A 每链 128，B 每链 64。检验每 SQ 仅能容一链时是否出现等待。用实际在途、空档和 CPU/post 解释。若 BW18.1 未解决显式大页对照失败，补固定 MR 的 base、2 MiB、1 GiB 与 UMMU 同窗组。电站不要重复光站的全量 J/T 扫描。

## 3. 启动 B089 及计分

沿用[部署](bw18-pool.md)和[应用执行](bw18-application.md)第 1 节的身份、连接、负载和故障边界。先验证未授权拒绝，再在既有信任域使用直读。核对 16 GiB 以上的 B 原池、`--native_read_pool_mb=16384` 或更大、每个进程的窗口、总预算、租约配额和回收。区分 A/B Worker 的进程配置和 D 的客户端配置。预留额外资源给索引、发布和其他请求。B 页型固定为本站有完整证明的配置，优先 2 MiB。测试进程中禁用隐式自适应和额外打点。本轮只有指定的自动选择组打开新策略。

使用 BW18.1 的同设备最优几何为基线。补测 `q4c64`（J4/T4/C64/W1024）与 `q4c64w`（W512），和 `q4`（C128/W1024）对照。小形状建议先用 `q4c64` 或 `deep`，大形状用实测最佳。固定同一对照组的 CPU、D 亲和、NUMA 和源池。D、A、B 在各自专用 shell 启动，Worker 在配置变更后排空再重建。`POLLS19` 为签发者每条 SQ 一核，其他角色各一核，`ISSUES19` 为多线程签发者的独立核列表，另留调用核。下列命令替代旧版角色环境命令。

```bash
role19() {
  local issuer=A file
  [[ $MODE == client ]] && issuer=D
  local opts=(--poll-cpus "${POLLS19:?}")
  if [[ $ROLE == "$issuer" && $GEOM =~ ^(p1t|q2|q4|q4c64|q4c64w|q4d384|q8)$ ]]; then
    opts+=(--issue-cpus "${ISSUES19:?}")
  fi
  file=$(mktemp "$WORK/env19.XXXXXXXX") || return 1
  python3 -B "$PD/bw14_ladder.py" env "${ONE:?}" "$GEOM" "$MODE" "$ROLE" "${opts[@]}" "$@" >"$file" || return 1
  source "$file" || return 1
  export DS_NATIVE_READ_WINDOW_KEYS=32768
  unset DS_NATIVE_READ_ORDER_BITS DS_NATIVE_READ_CHAIN_CQE
}
# 示例，按角色配置后再启动对应进程。CFG_RAW、CFG5、BW5_TRUSTED 按部署手册设置
: "${ROLE:?}" "${MODE:?}" "${GEOM:?}" "${CFG_RAW:?}"
if [[ $ROLE == D ]]; then : "${CFG5:?}" "${MEM19:?}"; fi
role19
read19() {
  local out=$1
  shift
  local args=("$@" --memory-mib "$MEM19" --template-mib 512)
  python3 -B "$PD/bw12_ds.py" plan "${args[@]}" >"$out.plan" || return 1
  python3 -B "$PD/bw12_ds.py" run "${args[@]}" --out "$out.json" >"$out.stdout" 2>"$out.stderr"
}
```

`MEM19` 是经过核对的主机总预算 MiB，不是只填本批 payload。`CFG5` 只在 D 必需，A/B 启动环境不需要生成它。D 的程序私有日志和 glog 文件可能分离。先核实实际日志位置，只取同一 PID 的完整启动与执行记录，禁止拼接不同轮或重复日志。每项 SDK 调用开新 D 进程。

### 固定行集，扩大历史，再扩大实际触达范围

直读、单设备、无新增开关、几何固定，至少完成 4×64 和 80×64。每组六次独立 D 进程，ABCCBA。先验数并核实 `DS_NATIVE_READ_WINDOW_KEYS` 在生成环境后仍为 32768。80 请求需检查发布及回收均成功后再启动下一臂。

```bash
grid19() {
  local n=$1 shallow=$2 deep=$3 dir i=0 shape pattern
  local files=()
  dir=$(mktemp -d "$RUN/grid19.XXXXXXXX") || return 1
  for arm in A B C C B A; do
    shape=$deep
    pattern=scatter
    if [[ $arm == A ]]; then shape=$shallow; fi
    if [[ $arm == B ]]; then pattern=first128; fi
    read19 "$dir/$i" "$shape" --pattern "$pattern" --windows 128 --cycle 64 || return 1
    files+=("$dir/$i.json")
    i=$((i+1))
  done
  python3 -B "$PD/bw19_app.py" grid "${files[@]}" >"$RUN/checks/grid$n.json"
}
grid19 4 small small_deep
grid19 80 shallow80 capacity80
```

有余量再补 `medium/deep16` 和 `batch/deep64`，额外组存 checks 以外。查看调用内、完整回放、D CPU/行、校验和释放、每步父键和处理字节。128 窗用于筛选，不能据此发布稳定 p99。若 80 请求卡住先定位窗口、绑定池或访问控制；记录逐批 RPC 差值，不能用请求数推算。

### 独立开关和 ABBA

每行表格独立跑两个形状。每臂单独 `role19` 重建 D 环境。设置 `MODE=client ROLE=D`，指定 `--pattern scatter --cycle 64 --windows 256`，两块 ABBA 至少 8 个全新进程。每组保留 8 份按时间顺序的 D.json 和匹配日志。`role19` 后的参数仅指表中开关，未列出的保持基线。所有结果均应逐字节验证，首条路径日志只证明首次命中，实际命中比率看诊断。

| factor | 形状 | A | B |
|---|---|---|---|
| ROW_MASK | small、large | small 用 `--fast-rows`，large 再加 `--row-sort` | 相同参数加 `--row-mask` |
| BOUND_PLAN | large、capacity80 | 不加 | `--bound-plan` |
| FUSED_PLAN | large、capacity80 | 不加 | `--fused-plan` |
| FUSED_PLAN | large、capacity80 | 不加 | `--auto-fused`，文件名用 AUTO |

```bash
# 每臂示例。其余参数按上表更换，必须先准备唯一的 tag
role19 --fast-rows --row-sort --row-mask
read19 "$RUN/${tag:?}" large --pattern scatter --cycle 64 --windows 256
# 组内结束后按 ABBAABBA 顺序提供数组。把 FILE_KEY 设置为表中因子名或 AUTO
python3 -B "$PD/bw6_abba.py" --factor "${FACTOR:?}" "${results[@]}" --issuer-logs "${logs[@]}" \
  >"$RUN/checks/${FILE_KEY:?}-${SHAPE:?}.json"
```

发生旧版 marker 缺失、两臂都回退或复用 PID 日志时检查真实代码路径。强制融合与自动模式用各自独立 A 臂。自动回退不应记成融合成功。非计分对照补测 `random/hot/mixed`、变长、重复行、跨授权边界、共享前缀、部分冷键、并发和撤权。不得降低正确性检查来换吞吐。

### 分段、CPU 与利用率

在 client、worker 两种模式分别运行 small 和 large 的原策略和强制融合，各 64 窗、cycle 1、独立诊断。调用 `role19 --diag` 与 `role19 --diag --fused-plan`。三角色重设环境，尤其 Worker 模式由 A 签发，D 的配置不能替代 A。每一轮单独保留签发端日志。额外诊断自动模式需要 `--fused 2`，另存，统计实际选择次数。

```bash
read19 "$RUN/${tag:?}" "${SHAPE:?}" --windows 64 --cycle 1
python3 -B "$PD/bw19_app.py" diag "$RUN/$tag.json" "${ISSUER_LOG:?}" --fused "${FUSED19:?0 or 1}" \
  >"$RUN/checks/diag-$MODE-$SHAPE-$FUSED19.json"
python3 -B "$PD/bw19_close.py" electric "$RUN"/checks/*.json >"$RUN/coverage.json"
```

自动目标为 21 组，包括 3 组裸读、2 组容量、8 组分段、8 组配对。每轮检查。对新基线和最佳组合**另做**以下三轮。材料放 `$RUN/extra` 等独立目录，不能用裸测验收代替。

1. 按 [BW18 应用步骤](bw18-application.md)第 2 节同序核对真实 JFS/JFC、有效行、WR、post 和目的布局，比较裸读、prepared、indexed，Client 和代理分别用 small、large。每个入选方案三次同会话 4×1024，按[应用验收](bw18-app-check.md)的单项检查。报告 matched fraction、完整回放、SDK 占空和传输放大。不允许用无限流速率作有限批分母。通过 [CPU 采集](bw18-cpu.md)分别核算 D/A/B CPU 总量、空闲 poll 底噪和每行核秒。
2. 深入分析最慢的阶段。`issuer_validate/issuer_plan/submit_span/cq_drain` 分开，使用 `occupancy`、每 SQ 断供、`settle`、地址 runs/split 和 B 端 PMCG。按[双端规程](bw19-field.md)做 perf、SPE、BPF 或 ftrace，针对排序/授权哈希、cache miss、远端 NUMA、锁等待、运行队列与 provider 成本修改代码并配对复测，反例保留。必要时比较跨设备、同总 W 和扩 W，核验实际使用的设备与每路数据。带宽方向优先，H2D 不与 READ 调优混测。
3. 在最优组合做独立留出、错误注入和[框架适配复验](bw18-flow.md)。确认未授权拒绝、错代、并发/混合回退、超时持有、回收再用、Client 无热读 RPC、Worker 一次、热读无绑定刷新。覆盖实际可用的 vLLM 与 SGLang 适配路径，记录 128 步、封页和回收；无法运行的框架保留原因。最后从干净版本重放补丁，核对新旧性能和 CPU。不能从 SDK 回放推断模型 TPOT。收尾按双端规程提交站内脱敏文本和证据边界。
