# BW18.1 电组网应用验收与缺测复查

只用 B089。光站继续核验裸 READ。电站在同一台合验机上执行以下操作。原始文件和私有路径只留站内。已有 BW18 试次先登记，工具接受的继续使用。正在运行的编译或压测保留到结束。在同一台机器复用 [B089 构建](bw18-build.md) 验证过的 wheel 和依赖目录，本轮测试工具升级不改变 DS ABI。

## 1　生成清单并开始登记

`bw18_app.py plan` 列出 123 个覆盖项，最低需要 131 条有效登记。一个登记可能包含两端多个文件、四段 ABBA 或多次适配器运行。清单与裸测编号独立。电站先用小规模真实试次跑通每类入口，避免最后才发现计数缺失。已登记的原始日志必须封存，特别是 A Worker 的日志，仍在追加时先按进程和测试起止保存独立快照。

```bash
set -euo pipefail
umask 077
export LEDGER18="${RUN:?}/app-ledger"
mkdir -p "$LEDGER18"
# 使用当前版本的 SDK 和框架测试入口
export PYTHONPATH="${LAB:?}/scripts:${ONLOAD:?}${PYTHONPATH:+:$PYTHONPATH}"
app18() { python3 -B "$PD/bw18_app.py" "$@"; }
add18() { app18 add "$LEDGER18" "$@"; }
app18 plan >"$RUN/app-plan.json"
gap18() {
  local dest rc=0
  dest=$(mktemp -d "$RUN/app-audit.XXXXXXXX")
  app18 audit "$LEDGER18" --details "$dest/details.jsonl" >"$dest/status.json" || rc=$?
  if [[ $rc != 0 && $rc != 2 ]]; then return "$rc"; fi
  python3 - "$dest/status.json" <<'PY'
import json,sys
s=json.load(open(sys.argv[1]))
for k in ("matrix_complete","missing","rejected","unmatched"):
    print(k,s[k])
PY
  echo "$dest"
}
gap18
```

每次 `add18` 使用未用过的试次别名，例如 `m211605`，只允许字母、数字、点、下划线和连字符。别名不决定覆盖位置。工具从证据计算 `case`。`required=false` 的结果保留作附加对照。路径和文件摘要写入私有账本。`audit` 逐项重新读取文件，复现轨迹、验数、计量和分组，拒绝用手工状态、已汇总的 p99 或重复文件填坑。启动配置、CPU 核位和服务进程须能在站内原记录查到。报告按试次保留原始输入摘要。

每类完成后运行 `gap18`。缺少的试次数见 `missing`，文件缺损、摘要改变及证据复用见 `rejected`，跨试次配置或输入不匹配见 `unmatched`。`add` 拒绝的原始试次保留在单独失败目录，记录失败原因和对应补测编号。旧登记失效时先保留审计结果和原文件，再把该登记移入单独的失败目录并以新编号补测。不要改写登记或原始计数。完整复算会重建 CPU 参考计划，避开正式计分时段。

## 2　最低覆盖和数据来源

| 登记类型 | 必做组合 | 复核标准 |
|---|---|---|
| `pool` | A 代理目的、B 源、D 直读目的各测 base、huge:2、huge:1024 | 同次启动的页型、容量、NUMA、注册数、初始化时间、设备域映射或可核实的共享令牌 |
| `match` 初筛 | worker 和 client 各跑 large 的 deep、long、p1t、q4/q4d384/q8 中至少一个，small 另跑一组。均为 indexed 固定 64 窗 | 重跑两端日志检查，匹配行序、优先级、JFS/JFC、SQ、实际 WR/post 和有效字节 |
| `match` 复验 | 每模式 small、large 各一组 64 窗 rotating，另在选定几何各做三次独立固定计划 ABBA，每段 1024 窗 | 三个不同 D 进程、三次新裸测、同一输入和配置。窗口数量不能替代三次独立重复 |
| `diag` | 每模式每形状 indexed、prepared 分别至少 64 个固定窗，沿用入选几何 | 签发端 QUEUE、SCOPE、SETTLE、poll 配置与 SDK 逐批对齐。计时和必须闭合，带 p50/95/99 对应窗、最慢五窗、占用和通知链 |
| `cpu` | 每模式每形状独立一次 indexed 1024 窗，匹配计分组配置和输入 | [三进程采集](bw18-cpu.md)。任一 Worker 进程不匹配、跨机时钟无界、覆盖不足或活动与空闲边界重叠都拒绝 |
| `pmu` | 每模式 large 固定 indexed 1024 窗，独立诊断 | 双端同试次，A 侧 SDK 原文件与采集关联，每端至少三个有效 UMMU 命中与 PTW 窗，无法解释的全零不通过 |
| `batch` | 两条路径各自覆盖 small、medium、batch、capacity80 × scatter/random/hot/mixed。单路 seed 2026，至少 128 窗，轮转 64 模板 | 检查实际并发形状、每窗一次 SDK、去重前后字节、放大、完成、控制计数和 D CPU。另跑 small、capacity80 的 random 留出，换种子，1024 窗 |
| `batch` 与 `routes` | 每模式在 batch、scatter、seed 2026 上对照 R1、同设备双 EID、跨设备 R2。另加同序跨设备 R2 的 pinned 签发诊断 | 每路实际非零字节。核对 SDK 与签发日志、独立队列、重叠提交和信用。三组和诊断用相同输入与窗数。逻辑轨道不能证明物理端口负载 |
| `rows`、`extent` | 每模式 8 和 512 轮行对照、C4/交织与冷热、64 MiB 混合、640 MiB 持续冷、单请求 10 GiB、128 步封页，直读另加 commit-bind | [持续 decode](bw18-flow.md)。查四臂顺序、实际读取内容、RPC、回收、预绑和第 63/64/65、127/128 步 |
| `fault`、`adapter` | 关闭信任验证直读拒绝，两模式分别验证错代和撤销。两模式各做 SDK probe 以及 vLLM、SGLang 各自 smoke、paired 追加/冻结、rollover | 必须使用 [故障和框架流程](bw18-flow.md) 的真实输出。没有 GPU、框架或容量也保留缺口，继续所有能跑的组 |

旧版 `rows` 缺跨臂顺序、关闭与零计数，`extent` 缺读取 CPU 和窗口信息，旧版 SDK 也没有前后空闲 CPU 窗，这些需新跑。其他组先登记再决定是否复测。控制面子计数按 SDK 可观测范围解释。`rpc_calls` 需要前后快照，旧页稳态直读每批 0，代理每批 1。未导出的独立子计数不可推断为测得的零。容量不足时记录最高可运行容量、实际拒绝、资源预算，保留 10 GiB 缺测。

## 3　如何接到现有命令

依次看 [应用测试](bw18-application.md) 的启动环境和逐层对照、[池](bw18-pool.md)、[CPU](bw18-cpu.md) 与 [持续 decode](bw18-flow.md)。每组用全新输出路径。下面展示完成一次相应测试后如何登记，各片段按对应组执行。所有角色在 `ladder18 env` 传相同的实验开关，`--poll-cpus` 和 `--issue-cpus` 按角色分别指定。计分时保持 `DIAG18=0`、无采集器和无保序。组间变更 A/B 实例启动参数要排空并重启专用实例。`BW18_ISSUER` 由 `ladder18 env` 自动生成，旧结果按当时 D 可见的开关处理，旧代理的非默认策略需用新版本复测。代理下 D 不负责实际 CQ 分发，取 A 的 poll 日志校验 `cqe_runs/chain_routes/wait_spin_us`。`lazy_wake/wr_template` 仍需核对 A 启动环境和实现计数。

```bash
# 每次 fresh pool，POOL_ROLE=A/B/D，PAGE18=base/huge:2/huge:1024
add18 "p${TRIAL18:?}" pool "${STARTUP_LOG:?}" "${MAP_JSON:?}" \
  --role "${POOL_ROLE:?}" --expect "${PAGE18:?}" --size "${POOL_BYTES:?}" \
  --node "${TARGET_NODE:?}" --base "$(($(getconf PAGESIZE)/1024))" --count "${REGISTRATIONS:?}"
```

```bash
# 固定计划初筛、rotating 或 ABBA。每一份 RESULT 都配一套新的 A/B 裸测
add18 "m${TRIAL18:?}" match "$RESULT" "$ISSUER_LOG" "$RAW_A/t$TRIAL18-A" "$RAW_B/t$TRIAL18-B"
# 独立诊断轮，先用 DIAG18=1 重新生成角色环境，indexed 和 prepared 分开运行
add18 "d${DIAG_ID:?}" diag "${DIAG_RESULT:?}" "${DIAG_ISSUER_LOG:?}"
```

```bash
# 每次从 bw12_ds.py run 取得一份 D 输出，同设备双 EID 和跨设备的计分也用 batch
add18 "b${BATCH_ID:?}" batch "${BATCH_RESULT:?}"
# 跨设备 R2 原生签发诊断，独立部署 pinned + --trace，run batch 加 --prove
add18 "r${ROUTE_ID:?}" routes "${ROUTE_RESULT:?}" "${ROUTE_ISSUER_LOG:?}"
```

R2 用 [多路会话](bw13-session.md) 配置，三端清除 `BW14_MATCH BW18_ISSUER`。推荐先每设备 1 SQ、两个签发线程、链 128、总信用 2048，核对 `DS_URMA_PORT_EIDS` 与真实路径清单。保证每个实际队列有数据。切换到专用诊断实例时保证 `DS_NATIVE_READ_SCOPE=0` 或提供完整的 SCOPE 和 SETTLE。只在诊断轮开启 trace。不可用的同设备双 EID、双设备或无法观察到实际重叠的配置按缺口报告。

PMCG 使用 [双端采集](bw14-memory.md) 的 `capture --kind ds`。两端显式增加 `--ummu-events tbu_tlb_cache_hit_rate,tbu_ptw_latency --sample-ms 100 --vm-ms 200`，`--pmus` 按本站实际设备选择。B 先开始被动采样，A 运行 `bw12_ds.py run large --stage indexed --cycle 1 --windows 1024`。这里不用 ABBA。若有效窗不足，先把两端采样周期降至 50 ms，检查计数权限、实际重叠和时钟误差。不要跨试次拼接。

```bash
add18 "u${PMU_ID:?}" pmu "${PMU_RESULT:?}" "${A_CAP:?}" "${B_CAP:?}" --skew-ms "${SKEW_MS:?}"
gap18
```

## 4　结束判据与性能解释

```bash
# 最后执行，非零退出必须查原因。此前使用 gap18 轮询缺口
dest=$(mktemp -d "$RUN/close.XXXXXXXX")
rc=0
app18 audit "$LEDGER18" --details "$dest/measurements.jsonl" >"$dest/application.json" || rc=$?
python3 -B "$PD/bw18_close.py" electric "$RUN"/checks/*.json --application "$LEDGER18" \
  >"$dest/combined.json" || rc=$?
echo "$dest"
test "$rc" -eq 0
```

- `combined.json` 顶层 `matrix_complete` 只有两套矩阵同时完整才为真。仅查看裸测用 `--raw-only`。电站不传账本时默认列出整个应用缺口，退出 2。光站维持裸测范围。
- `application.json` 的 `comparisons` 给出每组原始试次别名、匹配裸读 GB/s、四段 SDK GB/s 与 p99、逐段比例、indexed 相对 prepared 调用均值差和同配置 CPU、分段。先看同组同模式，再看两模式的等条件对照。三组数据保持独立，禁止平均 p99。不同 D 配置或裸测几何不能拼成三组。
- `measurements.jsonl` 每条对应一份原始登记，保留 `calls`、`ranked_calls`、`worst_calls`、`additive`、`nested_do_not_sum`、`settle_chain_totals_not_wall` 等对应证据。同时检查 `admission` 的写入、P/D、回收分项与总和，`indexes` 的本地页表、C++ 索引安装及销毁。跨模式对应适配器最后一步的 GPU 内容摘要必须一致。仅 `additive` 为互斥调用墙钟。相对效率为 SDK 去重有效 B 除以调用总 ns，再除同序裸 READ 活跃 GB/s。超过 1 单列复核工作集、NUMA、CPU 频率和计时范围。整段墙钟还含验数、释放、调度。此比例不能解释成物理线速利用率。
- `manual_review` 固定列出自动化未覆盖的责任。逐项附实际加载版本和池角色、物理端口与独立大包分母、部分提交/迟到完成/异常断连与安全回收、perf/SPE/BPF/ftrace 的热点原始证据和诊断扰动、优化复验与撤回。按应用指南执行。无法观察时保留实际错误，不得据自动检查宣布硬件饱和、收益成立或真实模型 TTFT/TPOT。
- 归档仅留站内脱敏文本，整站不超过 50 个文件、每份不超过 5000 行。私有账本、日志、映射和采样原件不进交付目录。汇总文件先核查脱敏和行数，保留关键试次精简样本、统计口径、脚本版本、补丁及失败原因。禁止外发、上传、推送、重启物理机。
