# R9 现场 agent 完整任务　精准读取、内容校验与持续 decode

> 本轮只验收 URMA 主存中转时，请使用[更新后的现场任务](r9-staged-field.md)和[合批与缓存设计](r9-staged-design.md)。

以下内容可原样交给新会话。你负责在已授权的两台主机上独立准备隔离环境、测试、定位、修改代码、反证、复测和本地归档。A 是带 GPU 的推理节点，B 持有历史 KV。原场景是长上下文、高并发、每请求 KV 可超过 10 GiB，A 的 DRAM 无法放下全部历史。必须维持稀疏注意力正确性和 A 的内存上限。目标是降低持续 decode 的 onload p99、批次间隔、CPU 和端到端成本，分别报告历史发布、准入、增量写回与退出。不可把减少读取字节直接解释成加速。

先通读 [R9 精读设计](r9-exact-reads.md)、[开发机基准](r9-exact-results.md)、[框架接口](residency-r9-design.md)、[UB 与 RH2D 环境重建](rh2d-environment.md)、[部署与准入](rh2d-residency-field.md)、[原生多区间](r8-datasystem-native.md)、[Mooncake 注册](mooncake-transports.md)、[现场留存规则](field-archive.md)。旧手册仅用于对应子任务，版本和有效判据以本任务为准。先检查上次测试进程和硬件占用，不覆盖已有工作树、环境、命名空间、测试记录或在途任务。

## 1　权限、输入和对应版本

仅允许从已批准仓库获取代码和在现场做本地试验。不得向外传输、上传、复制文件、日志、补丁、截图、密钥及现场原始数据，不得 push 或开外网服务。仅合成数据。不得修改共享驱动、内核、IOMMU、安全策略、共享集群或清理别人的对象。出现驱动告警、Xid、未知完成、异常注销或迟到写时先隔离、保留源目标和注册，按既有规程排空，停止受影响硬件组，继续可安全执行的其他任务。不得回退 staged 后仍记录为 direct。

在 A、B 分别定位已有 bty clone。缺失时只从 `https://github.com/bitianyuan123/{onload_tests,yuanrong-datasystem,vllm}.git` 的对应仓库 clone。设置以下绝对路径。每个命令块在 Bash 执行。`RUN_ROOT` 必须是新目录。若验证主线，在独立目录设置 `DS_FLAVOR=mainline`，不可将两个版本的 SDK、DSO、worker 和 master 混用。现场稳定栈优先选 B089。

```bash
set -euo pipefail
umask 077
: "${RUN_ROOT:?}" "${ONLOAD_REPO:?}" "${DS_REPO:?}"
mkdir -m 700 "$RUN_ROOT"
export OUT="$RUN_ROOT/evidence"
mkdir "$OUT"
h9=a1ac5a3cc177462ced423719dd981121150c51c5
v9=2f33941603bd79ea542be621f704d76238fe2533
case "${DS_FLAVOR:-b089}" in
  b089) d9=eb84ea9f9d103afdde32a80ad6675dc9c811fd27 ;;
  mainline) d9=82402aaf00a860a0d199c0b4eb5c3bc9eba6ae9e ;;
  *) exit 2 ;;
esac
r9_checkout() {
  local src="$1" branch="$2" commit="$3" dest="$4"
  local project
  case "$src" in
    "$ONLOAD_REPO") project=onload_tests ;;
    "$DS_REPO") project=yuanrong-datasystem ;;
    "${VLLM_REPO:-}") project=vllm ;;
    *) return 2 ;;
  esac
  GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 git -C "$src" fetch --no-tags --no-recurse-submodules "https://github.com/bitianyuan123/$project.git" "refs/heads/$branch"
  git -C "$src" merge-base --is-ancestor "$commit" FETCH_HEAD
  git -C "$src" worktree add --detach "$dest" "$commit"
  test "$(git -C "$dest" rev-parse HEAD)" = "$commit"
}
r9_checkout "$ONLOAD_REPO" codex/hisparse-r9-compat "$h9" "$RUN_ROOT/onload"
r9_checkout "$DS_REPO" "codex/hisparse-r9-compat-${DS_FLAVOR:-b089}" "$d9" "$RUN_ROOT/ds"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
if [[ -n "${VLLM_REPO:-}" ]]; then
  r9_checkout "$VLLM_REPO" codex/hisparse-r9-compat "$v9" "$RUN_ROOT/vllm"
fi
cd "$RUN_ROOT/onload"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
```

代码提交固定到上面的值。新文档和回放脚本在 onload_tests 同分支后续文档提交，上面已将分支手册独立提取到 `$RUN_ROOT/docs/compat`，可读取 `docs/compat/r9-exact-*`、`read_cost_probe.py` 和对应 CSV。不要用旧文档的固定提交替换本轮代码。若本地已经演进，将本轮变更作为新候选，在干净工作树上重放，原始版本保留为对照。

1. 按现场已验证流程构建或复用匹配的 openEuler、UMDK、GPU 驱动与 CUDA 环境。重新构建本版 DataSystem Python、原生绑定、worker 及其依赖，保证 A、B 都更换。记录源提交、构建参数、实际加载的 SDK、so、provider 和 worker 摘要。B089 是当前优先验收基线。主线依赖不兼容时单独标 BLOCKED。Mooncake 先使用匹配的 0.3.14 wheel、master 和范围接口，UB 构建单列。
2. 为 A/B 配置本次真实 worker ID `A_ID`、`B_ID`，私有 JSON 文件 `DS_STAGED`、`DS_REQUIRED` 和 `DS_BASE`，均指定 `local=A`、`owner=B`、`durable=false`、独立 namespace、足够窗口且无 host_cache。基础文件用于矩阵，保留已验收 multirail 参数，由工具切换模式与本地 owner，不固定 `expected_owner_id`，也不固定完整性策略或 packed 开关。两个专用文件的 `rh2d_mode` 分别为 staged 和 required。实际凭据只用现场已有私有配置。
3. 真实 required 需要已安装、已鉴权的目标 exporter 和 owner endpoint。配置 `rh2d_provider=multirail`，`rh2d_multirail.device_gather_limit=8` 起步，`HISPARSE_DIRECT_DEPTH=1`。B 的 `OwnerGatherService`、`DataSystemPoolEndpoint` 或 Mooncake 对应绑定以及实际取数的 SDK 必须使用同版代码和同一套策略。A 只能自动设置本机启动的进程。每次改变策略先排空，按现场已有管理方式让 B 的隔离服务重新创建对应 Store 和服务实例。核对协议 v2、read_policy 签名、integrity 和抽样率。任一方不一致必须报错，不得继续执行该组。纯 direct 关闭 A/B 热页缓存，B 设置 `source_cache_bytes=0`。
4. 使用现场既有部署证据生成方式准备 `MANIFEST`、`EVIDENCE_KEY`，符合 `onload_tests/replay_evidence.py` 的 SOFTWARE_FIELDS、DEPLOYMENT_FIELDS。相同实验使用同一私钥，禁止伪造摘要或拿不同部署的记录补齐。运行前在对应虚拟环境核对以下入口。CPU 命令可先跑，CUDA、主存压测及设备阶段需独占授权时段。

```bash
cd "$RUN_ROOT/onload"
python3 -B -c 'import hisparse_onload,yr.datasystem.hisparse as s; print(hisparse_onload.__file__,s.__file__); assert hasattr(s.HiSparseStore,"requires_full_verification")'
python3 -B -m pytest -q -rs onload_tests/test_{exact_reads,exact_interval_probe,sparse_reads,owner_gather,portable_onload_probe,sparse_compare,mooncake_exact,mooncake_transport}.py
```

## 2　先证实硬件能力，再做功能与故障验证

1. 按环境手册记录 A/B NUMA、CPU 与 IRQ 亲和性、PCIe 实际代际和宽度、GPU 拓扑、可注册窗口及锁页预算。先单端口，再同端口双连接，再独立双 UDMA 或 bond。依次写主存、写真实 GPU 子区间及稀疏写入。逐字节校验目标、未写哨兵、可见性、每连接完成、端口计数增量及 A 端 DRAM/H2D。双连接不等同于两个物理口。单口确认通过后可独立继续单口矩阵。
2. 先跑下面的双 worker 探针。按新建命名空间先冷读再做整读正对照。期望 2 × 36,864 B 两对象的 6 个非对齐区间，1 次原生批读返回 86 B。单键 259 段返回 259 B，2 次原生调用。两组 A 均不得新增整页副本。100% 抽样与 strict 各验 73,728 B，整读可能使 A 有副本。窗口最终归零。旧 R8 双 worker 只能在独立隔离实例用 `--expect-legacy-rejection`，应返回 REJECTION_VERIFIED。77 为能力不足，不能重试成整页后报通过。

```bash
: "${DS_STAGED:?}" "${A_ID:?}" "${B_ID:?}"
HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 \
python3 -B -m onload_tests.exact_interval_probe --config "$DS_STAGED" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --output "$OUT/exact-native.json"
```

3. 使用同一条轨迹检查 staged 和 required。B 同步加载下列变量。硬件准入不满足时 staged 可改 CPU，不能据此对比 GPU 时延。两端证据必须包括实际协议字段、B 原生读量、设备完成和物理路径。`physical_transport_verified=false` 表示该探针本身不能证明物理传输。fanout=2、每对象 3 行的例子每步有效目标 13,824 B，去重源 9,216 B。窗口、连接和授权允许同组时预期读源 9,216 B。

```bash
export HISPARSE_INTEGRITY_MODE=1 HISPARSE_READ_POLICY=3 HISPARSE_PACKED_INTERVALS=1
export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 HISPARSE_DIRECT_DEPTH=1
unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
r9_portable() {
  local route="$1" file="$2" device="$3" tag="$4"
  shift 4
  python3 -B -m onload_tests.portable_onload_probe --config "$file" --mode "$route" \
    --device "$device" --pattern mixed --seed 1 --objects 4 --fanout 2 --ranges 3 \
    --page-rows 64 --row-bytes 576 --warmup 16 --steps 128 "$@" > "$OUT/$tag.json"
}
r9_portable staged "$DS_STAGED" cuda ds-staged
r9_portable required "$DS_REQUIRED" cuda ds-required
python3 - "$OUT" <<'PY'
from pathlib import Path
import sys,json
items=[json.loads((Path(sys.argv[1])/("ds-"+m+".json")).read_text()) for m in ("staged","required")]
assert len({v["output_sha256"] for v in items})==1
for v in items:
    assert v["all_hit_unchanged"] and v["cleanup"]=="purged"
    assert v["unique_source_bytes"]==128*9216 and v["selected_bytes"]==128*13824
    print(v["capabilities"]["route"],v["cold_group_bytes"],v["planned_source_bytes"],v["measured_source_bytes"],v["source_amplification"])
PY
```

4. 注入错误版本、异租户、错误 offset、短读、缺段、重复目的、NX 同键异值、摘要损坏、错配抽样率、旧 owner、超限窗口、单路拒绝、部分 post、乱序 CQE、超时和迟到完成。对可重放错误分别验证未提交释放、已提交隔离、无错误消费。standard 局部读取对提交后静默损坏没有检测承诺，独立测试 oracle 必须发现差异。strict 和命中抽样应拒绝损坏。只在隔离合成数据上操作。验证多请求共享前缀、连续可见页、不同私有尾页、取消一方不影响其余读者，prefill 一次和 decode 仅增量写回。真实框架测试按 [vLLM R9 任务](residency-r9-field.md)的功能章节执行，使用本轮代码版本。

## 3　同条件对比和数据采集

以下命令生成四组标准模式配置并检查 8 个计划。数字策略仅用于矩阵，普通 SDK 也接受字符串。保持同一实际部署、命名空间规则、原始轨迹、随机种子、内存预算、写入协议和设备配置，分别新建对象。不要让整页对照留下的副本加速精准组。B 必须按每个 JSON 的 `env` 显式匹配。不同命令块用独立 shell，避免旧阈值泄漏。

```bash
mkdir -p "$OUT/policy"
python3 - "$OUT/policy" <<'PY'
import json,sys
from pathlib import Path
for code,name in enumerate(("page","sparse","auto","exact")):
    env=dict(HISPARSE_INTEGRITY_MODE=1,HISPARSE_READ_POLICY=code,
             HISPARSE_SPARSE_CHUNK_BYTES=0,HISPARSE_CHUNK_INDEX_MAX_BPS=0,
             HISPARSE_PACKED_INTERVALS=1,HISPARSE_DIRECT_DEPTH=1,
             HISPARSE_READ_MAX_RANGES=32,HISPARSE_READ_MAX_PERCENT=65,
             HISPARSE_READ_MERGE_GAP_BYTES=0,HISPARSE_READ_SGE_COST_BYTES=24)
    (Path(sys.argv[1])/(name+".json")).write_text(json.dumps({"env":env}))
PY
for policy in page sparse auto exact; do
  python3 -B -m onload_tests.residency_matched plan --case smoke --rounds 1 \
    --shared-policy "$OUT/policy/$policy.json" > "$OUT/$policy-smoke-plan.json"
  python3 -B -m onload_tests.residency_matched plan --case origin --rounds 5 --five \
    --shared-policy "$OUT/policy/$policy.json" > "$OUT/$policy-five-plan.json"
done
```

在 B 配好相应策略后，A 用下列函数执行一组。`DS_BASE` 应是同一个私有文件。先 smoke，再同一策略 origin，最后五路径。四个策略都跑。若现场已有隔离服务重配脚本可直接把重配、检查和调用串成循环。没有脚本时由你使用已有服务启动流程按策略切换，别跳过 B。正式结果不得来自 smoke。

```bash
r9_trial() {
  local policy="$1" workload="$2" rounds="$3" label="$4"
  shift 4
  python3 -B -m onload_tests.residency_matched run --case "$workload" --rounds "$rounds" \
    --shared-policy "$OUT/policy/$policy.json" --config "$DS_BASE" \
    --consumer-id "$A_ID" --owner-id "$B_ID" --deployment-manifest "$MANIFEST" \
    --evidence-key-file "$EVIDENCE_KEY" --out "$OUT/$label-$policy" "$@" \
    > "$OUT/$label-$policy-review.json"
}
# 对 page、sparse、auto、exact 各调用一遍。每次先让 B 确认当前策略。
policy=exact
r9_trial "$policy" smoke 1 smoke
r9_trial "$policy" origin 5 pair
r9_trial "$policy" origin 5 five --five
```

四组全部完成后运行。五路径为全量 HBM、框架原生 pinned、DataSystem 本地、远端 staged、远端 required。`--five` 需要实际 vLLM pinned 算子。没有它时不得将代理结果当框架基线。`EXPLORATORY_ONLY` 和 `REJECTED` 均不能作为正式收益。

```bash
for label in pair five; do
  python3 -B -m onload_tests.sparse_compare --page "$OUT/$label-page" \
    --sparse "$OUT/$label-sparse" --auto "$OUT/$label-auto" --exact "$OUT/$label-exact" \
    > "$OUT/$label-policy-comparison.json"
done
# 再让 B 匹配 exact，单独采一轮带跟踪的诊断数据。
r9_trial exact origin 1 diagnostic --diagnostic --system-interval-ms 50
python3 -B -m onload_tests.residency_breakdown --out "$OUT/diagnostic-exact" > "$OUT/diagnostic-exact-breakdown.json"
```

再做相互独立的校验组。0 + 无索引 + 整页为旧基准，0 + 576 B 分块 + exact 为严格分块组，1 + exact 为新内存组，2 + exact 用 `HISPARSE_INTEGRITY_SAMPLE_BPS=10000` 做全抽样，另测 100、1000。改变完整性模式或索引要重建对象。记录格式、写入量、实际抽中数、分块表、写确认和稳态物化量。抽样固定在操作身份上，换足够多的操作名。不要把不同格式送入只允许同写协议的 `sparse_compare`。100% 抽样预期整读，稀疏覆盖检查标为探索组是合理结果。


## 4　Mooncake 单独验收

先用同版本 master 二进制验证双客户端和快照。`MOONCAKE_TEST_MASTER` 是本机获准运行的可执行文件路径，非地址。关闭本机 memcpy 旁路。工具会启动临时回环服务，仅用于协议与内容验证。

```bash
export MC_STORE_MEMCPY=0
: "${MOONCAKE_TEST_MASTER:?}"
for switch in enabled disabled; do
  extra=()
  if [[ "$switch" == disabled ]]; then extra+=(--no-snapshots); fi
  python3 -B -m onload_tests.mooncake_exact_probe --master-bin "$MOONCAKE_TEST_MASTER" \
    --steps 128 --warmup 8 --rounds 4 --pause-ms 300 "${extra[@]}" > "$OUT/mc-tcp-$switch.json"
done
```

配套双机可用时，在 B 放唯一可用存储分段，A 客户端不提供存储分段。先用同一目录和租户、不同进程或明确的生产者与消费者配置，验证位置和授权，`mooncake_options.ranges=required`，记录快照预算和覆盖度。若使用现场 UB 原生传输，必须核对已加载的库和端口反证。设备直写仍需真实 exporter、B 端源绑定以及 owner v2。读取策略设为 standard + exact，使用第 2 节函数。`MC_WRITER` 为生产者配置，`MC_STAGED`、`MC_REQUIRED` 为各自 reader 配置。先检查生产者实际注册和数据放置。一个进程里使用两个客户端不足以证明跨机。

```bash
r9_portable staged "$MC_STAGED" cuda mc-staged --writer-config "$MC_WRITER"
r9_portable required "$MC_REQUIRED" cuda mc-required --writer-config "$MC_WRITER"
```

使用相同 seed、对象、配置、角色、目的代次和输出摘要，对照 whole、auto、gap24、exact，按提交顺序与反序重复。单独验证主位置变化、快照失效、重复键、跨客户端取消与目标保护。端口探针以信任的现场实现为准。DataSystem 的 `residency_matched` 只用于其支持的 DataSystem 路径。Mooncake 双机用通用探针或经本地补测的专用工具，不能伪造 DataSystem 结果。

## 5　先确定瓶颈，再独立迭代

**覆盖顺序。** 第一轮先完成同配置 staged/required 正确性、故障及 p99；第二轮完成五路径和页/分段/自动/精准对照；第三轮按耗时排序追加敏感性和容量实验。每项记录计划、执行、未覆盖原因和运行时间。避免先做无约束的笛卡尔积。

| 维度 | 最低覆盖和约束 |
|---|---|
| 布局 | 线性、padding、K/V 双平面；C4 连续和跨 4 行分散。C4 不在通用矩阵布局内，用 `sparse_layouts.py`、Mooncake 专用探针及按同一布局扩展的设备探针。不能把线性 584 B 标成 C4 |
| 访问 | 每页 1/2/4/8/16/32/64 个不同缺行，另测零 miss。规划器、脚本允许的范围不同；全页用真实密集计划。连续、跨步、随机、90% 热点、热点轮换，扇出 1/2/4/8 与共享前缀 |
| 张量和并行 | 页 16/64/256 行；行宽 128/576/1,152/4,096 B；batch 1/4/16/32；活跃请求、层数和上下文分开扫。避免 miss 大于 topk。测 8 B scale 到多 MiB 的聚合 payload |
| 软件 | 同键 packed 开关、owner 提示/元数据命中、快照、gap 0/8/24/64/256、区间上限 8/32/256、SGE 1/4/8、WR/CQ 批量、连接数、队列深度。每个变量独立验证实际生效 |
| 容量 | 固定 A 的可用主存、锁页和 HBM 上限，固定 B 配额与请求到达序列。按长上下文单请求 ≥10 GiB 逐步增压。对照本机 pinned 减并发排队与远端池提高并发，计入 A 上所有副本、注册区、确认读、SHM、RSS、临时窗口和峰值。先预估容量，超限组标不可运行 |
| 真实度 | 分开测合成 replay、框架小张量和可承载模型。模拟 ITL 不能称模型 TPOT，准入时间不能称 TTFT。只有真实模型测到排队、prefill、首 token 和整个 decode 时才报模型结果 |

**拆解。** 用每次采集的 run、step、layer、batch、请求和角色的现场匿名 ID 关联事件。分别报告生命周期与稳态。CPU 测 submit、排队、等待、锁、拷贝和 task-clock，GPU 记录 H2D、可见性、attention 以及新增行 D2H。B 记录 resolve、QueryMeta、提示/快照命中与回源、读保护、区间组装、注册、post 链、doorbell、WR、SGE、CQE 及重试。未观测值标 unknown。对照 U、R、P、M、D、W 和实测链路，排除已有副本与目标扇出。报告 p50/p95/p99/max、每有效 MiB 的 CPU、每 token 的请求字节与物化字节、吞吐、峰值内存和生命周期摊销。并行阶段按重叠区间处理，禁止相加阶段 p99。跨主机比较使用经校准的单调时钟和误差界。

**系统分析。** 正式计时不开重型追踪。诊断单独复放相同轨迹，确认观测开销。按已授权进程与时间窗使用 perf stat/record/report/annotate、Arm SPE、BPF、ftrace 和 CUDA events。检查 cycles、instructions、cache/LLC miss、TLB、分支、SPE 访存延迟、系统调用、futex、调度排队、CPU 迁移、缺页、NUMA 远访、GC、频率与 GPU 空洞。保留采样覆盖、丢样和不可用工具。若多个路径同周期变慢，先用 HBM 和空传输反证，区分 CPU 提交间隙、GPU 执行和调度干扰。不得用相关性直接归因。

**每轮执行同一流程，直到主要瓶颈被消除或明确受硬件、权限、成本或时间限制。**

1. 给每个主要耗时写一个可反驳的假设，说明如果判断错误应观察到什么。选择一个可回滚改动，先补测试再改代码。优先实测主导项。若 M 高，区分跨批重复、校验对齐、间隙、预取、后端回填。若 M 接近 U 而 p99 高，先查小消息、描述符、RPC、CQ 等待和缺少并发。若写端确认高，区分 NX 冲突、确认读、额外跨机流量及元数据。没有后端原子保证时不得直接删除确认。
2. 可以在隔离工作树修改框架适配层、SDK、worker、算子或现场 provider。新增策略保留开关。不要降低完整性、删除独立 oracle、放宽授权、缩小覆盖或扩大内存来换结果。按实际优化点验证批量、流水、预留、亲和性和通知方式，报告 busy poll 的 CPU 成本。未决操作必须可排空。
3. 跑功能、保护区、失效和单路失败回归，然后在无重型跟踪的独立进程交错基线/候选。先 ABBA，再至少 5 轮成对试验，至少 1000 个稳定层、1000 个独立批次间隔与 1000 个稳态 ITL，关键 p99 尽量超过 10,000 个独立样本。输出配对变化、运行间 CV、按独立试验重采样的区间和异常轮。CV >5% 或方向反复优先解释噪声。不得把同一步内多层当独立请求样本。
4. 收益可重复、关键路径无明显回退且资源预算满足才更新基线，否则记录并仅回退自己本轮的变更。保留失败试验和反例。换独立 seed、未参与调优的布局和并发复验。最后在原始干净提交上按顺序重放全部保留补丁，重跑功能、单路故障、主对比和保留集。输出容量与吞吐交叉点及按 U、miss、batch、单请求与总 KV 的延迟曲线数据。分别给出性能最佳组合、严格完整性最佳组合和退化边界。

## 6　只在现场归档

按 [field-archive.md](field-archive.md) 做脱敏和核验。日志、二进制跟踪、真实键和密钥只能留在获准现场临时区。所有主机、路径和迭代最后合计最多 50 个 UTF-8 文本文件，单文件不超过 5,000 行，每行不超过 16 KiB。禁止二进制内容、Base64 打包、真实 IP、设备地址、GPU 指针、租户、生产数据和可还原的 KV。不得对外传输任何文件或向 GitHub 提交。命令中的 `OUT` 是现场私有工作区，不是最终交付目录。

归档应含版本与构建清单、可重放命令和脱敏参数、覆盖表、每轮分位与样本、配对差和曲线 CSV、验收及失败证据、诊断摘要、代表性原始记录、改动与回退清单、文本补丁及应用顺序。保留完整计数、分布桶边界、抽样方法和分母、最慢样本及同条件普通样本、调用栈与指令偏移、每口增量、时钟校准、丢样、运行标识和原始文件本地摘要。禁止只挑最好一轮。补丁须可在对应干净提交执行 `git apply --check`。保密检查和文件数检查通过后，仅在获准现场会话给出总结，按已通过、未通过、受阻和证据不足分别说明。
