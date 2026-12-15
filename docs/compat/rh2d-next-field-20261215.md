# 双机 HiSparse 复测与现场优化任务

> 本文为上轮记录。新一轮使用[四种驻留场景与现场任务](rh2d-residency-field.md)。现场禁止传出文件、日志、代码或补丁，两端合计最多 50 个纯文本文件，每个最多 5000 行。本文历史交付表述不再适用。

建议原会话先执行「补齐旧实验」，便于找回尚未归档的脚本、进程和插件。下一轮使用干净的独立工作目录，原会话或新会话都可直接复制「复测并优化」到文末。切勿让两轮实验争用同一套设备。本页命令在已激活现场 Python 环境的共享仓根目录用 Bash 执行。

## 补齐旧实验（复制本节）

请在现有双机测试环境只读复核 12 月 14–15 日的 `results-rh2d-20261214` 及 RH2D 交接包，先保全现场未提交改动、失败样本和生成命令。对照 [12 月 15 日复核](rh2d-field-analysis-20261215.md)，按以下顺序补齐，找不到的列出原路径别名、原因、是否能重跑。不要用新轮覆盖原件或事后补签。

1. 核查四份汇总的 34 条记录（8 条 check，26 条计时）。交接包只有 17 条可解析原件，其中 4 条 check。找回 #38 单口 r4、双口全部轮次、#39 `paired-opt-39-r3-dualreg.json`（交接包内 0 B）、热点 0.5 r2/r3、64 请求点，以及各组缺失的 check。附逐样本层耗时、请求到达和 token 时间戳、完整 trace 与调度摘要、逐轮执行顺序及验证开关。无法复算的分位数只标成汇总。可将旧包按原目录结构复制到私有分析目录运行 `python -S -m onload_tests.field_evidence "$HANDOFF" >"$REVIEW_JSON"`，记录脚本读取到的文件与缺口。
2. 找回 `campaign/{sweep,sweep-v2,capacity-run,capacity-run-v2}` 的原始 JSON、脚本、逐轮 stderr、退出码、内存采样时间线和 A/A。核对 31 个旧扫描组合、#41 复测的实际子集、容量六组的成功/阻塞、plane-major r3 损坏、page16 预检 miss 参数及 10 GiB staged-low 两份报告口径。`v1/v2` 在这里指旧程序/加入批量写的程序，两者当时都使用 **cgroup v1**。标明每轮 A 回放、A worker、B owner 和插件哪些进程计入限额，哪些只取进程 CPU 差值。
3. 分清 #41 的 `9c214434f`、`87d4119` 补丁基点和 #38/#39 的 `109b09233`、`7b787e6` 基点。保留两个节点实际加载的 Python 源、wheel/原生库和 worker 摘要，给出源码基点、工作树 diff、构建命令、插件入口与运行配置的映射。重点保全 `dualreg-site-fill-pipeline.diff` 对应的 **完整站点插件基线与改后源码**、A 导出与反向 claim 服务、B owner 守护进程、队列/JFC 管理及原生扩展。仓内只有部分站点差异，原始鉴权材料留在现场。
4. 补采或索引 wide-cold、active-eight 和慢 token 的 perf.data、匹配 build-id 的符号/反汇编、perf sched、strace、BPF、ftrace、SPE，以及控制 RPC、WR/CQE、CUDA 时间线。给出时钟基准、采样配置、过滤范围、复用比例、丢样、线程名、CPU/NUMA 绑定和采样扰动。提供按请求、步、层、进程和线程关联的代表性慢样本，按成员设备核实 B TX/A RX。无法取得的硬件计数留空。

交付一张按实验、配置、轮次、变体索引的清单，包含文件大小、SHA256、原始/补采/缺失、检查结果和可复算字段。体积大的原始跟踪、符号、配置、私钥、地址及授权描述符留在私有环境，只交付脱敏摘录、复算命令和经许可的补丁。完成可取得部分即可开始下一轮。

## 复测并优化（从这里复制到文末）

你负责在 A（4090D 消费端）和 B（持有完整 KV 的 DataSystem owner）上独立执行正确性验收、配对复测、定位瓶颈、实现有依据的优化、复测与总结。目标是在长上下文和 A 主存受限时，让满足请求时延目标的吞吐尽可能高。保留负结果。先读 [工程设计与性能边界](../hisparse-rh2d-design.html)、[实测复核与分母](rh2d-field-analysis-20261215.md)、[读写及页布局](../hisparse-rh2d-layout-atlas.html)、[双机部署](rh2d-provider-field.md)、[准入与采集](rh2d-campaign.md)、[双注册](staged-dualreg-field.md)。测试分清以下路径。

| 路径 | 需要验明的数据流 |
|---|---|
| local | A 的 pinned 完整历史 → HBM 热槽，确定可容纳的最佳本地并发和批量 |
| staged，无进程缓存 | B 或 A worker 副本 → SDK 只读窗口 → 按行 H2D |
| staged，copy | SDK 只读页 → CPU 复制整分片到进程缓存 → 按行 H2D |
| staged，dualreg | B 经 URMA 写 A 的 CUDA+URMA 双注册主存槽，A 校验整页后按行 H2D。未准入的冷读仍可能走 SDK |
| required | 缓存关闭时 B 直接写 A 的 GPU 子视图，禁止主存中转与静默降级。另测开启本机缓存后的冷热分流，分列冷行直写和热页 H2D |

旧流水实验热点 0.9 的 copy/dualreg 换入 p99 中位数为 61.21/85.81 ms，ITL 为 161.03/259.32 ms，dualreg ITL 跨轮 CV 5.31%。热点 0.5 的差距更大。不要把此前独立驱动直写、双注册主存通过或上述回放结果当作本轮 GPU 直写验收。

### 固定版本和资源

- 独立检出 `onload_tests` 仓库 `codex/rh2d-multirail` 分支的本次交付（代码 `7b787e6 → f3e6c2e`，须包含 `hisparse_onload/owner_fill.py` 与 `onload_tests/test_batch_publication.py`）。现场使用 `yuanrong-datasystem` 的 `codex/rh2d-multirail-b089`（`109b09233 → e2595afdb → a3b8ce95c`）。主线对应 `81bee2c2a → 42738b1f0 → dfa6f3d62`，作为另一套兼容性复验。记录实际 HEAD，若使用后续版本给出差异。当前实现已重做旧补丁的写入和填槽逻辑，不要全量叠加现场 diff。保留稳定 openEuler、UB/UMDK B089、GPU 驱动、原有工作区和业务服务，使用有权限的专用实例、测试租户和独立输出目录。
- 使用实际配置和 [部署清单与 HMAC 密钥](hisparse-route-comparison.md#准备现场清单与私钥)。A_CONFIG 基础配置用 `rh2d_mode=staged`，不含 `host_cache`；通过命令显式切换路径。对接已安装插件时选 `rh2d_provider=multirail`，`rh2d_multirail.transport=registered`，`transport_options.owner_endpoint`、`destination_exporter` 分别引用现场已安装入口。冻结 B 的身份、同组 GPU、CPU/IRQ/NUMA、频率策略、设备拓扑、逻辑连接数、SDK 窗口、总队深、输入、负载和观测开关。记录 A worker 启动代次与所有实际导入路径。确认测试连接到正确的两个 worker。
- 交接现场是 hybrid v1，旧口径仅限 A 回放进程 32 GiB。先检查 `/proc/self/cgroup`、控制器和各进程归属。保留一组可复现的旧口径，同时尽量把全新 A worker、回放和插件从启动时一起纳入同一预算。不能纳入时单列占用和内存峰值。禁止为跑脚本改宿主机启动方式、伪造 v2 证据或将旧口径称为整机限额。

```bash
set -euo pipefail
umask 077
: "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}" "${ENV_ID:?}" "${OUT:?新私有绝对路径}"
: "${DEPLOYMENT_MANIFEST:?}" "${EVIDENCE_KEY_FILE:?}"
mkdir -m 700 "$OUT"
export HISPARSE_PUBLISH_WORKERS=1 HISPARSE_CLOSE_BATCH_SIZE=256
CLIENT=(--config "$A_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID")
PROOF=(--deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE")
SITE=("${CLIENT[@]}" --environment-id "$ENV_ID" "${PROOF[@]}")
git rev-parse HEAD
git status --short
cat /proc/self/cgroup
python - <<'PY'
from importlib.metadata import entry_points
import torch, yr.datasystem.hisparse as sdk, hisparse_onload as bridge
print(torch.cuda.is_available(), torch.version.cuda, sdk.__file__, bridge.__file__)
print("put_batch", hasattr(sdk.HiSparseStore, "put_batch"))
for role in ("device_reads", "rail_transports", "owner_endpoints", "destination_exporters"):
    print(role, [(e.name, e.dist.version) for e in entry_points(group="hisparse_onload." + role)])
PY
python -m onload_tests.test_batch_publication "${CLIENT[@]}" >"$OUT/publication-smoke.json"
python -S -m onload_tests.route_matrix plan >"$OUT/route-plan.json"
```

每更换制品、SDK、环境变量、observer、配置、端点、拓扑、亲和性或预算，使用新结果目录并重做对应准入。变更配置路径后重新构造 Bash 数组。凭据保存在现场，禁止把私钥或可重放授权写入报告。

### 先验证真实数据通路

1. 逐口 B→A 普通主存，再逐口 GPU，最后同一 GPU 分配双口。执行 [多连接短探针](rh2d-multirail-field.md#在长时间回放前做短探针) 的 `rail_probe_campaign plan/run` 和 `rail_overlap`。先两条独立物理口各自通过，再测同一次 8 MiB 操作分片，检查目的范围不重叠且并集完整。记录逐口 B TX/A RX 背景扣除、WR/SGE/doorbell/CQE、真实字节与 CUDA 消费可见性。两条逻辑连接、两个物理口活动、同一写入在硬件时间上重叠是三项证据。缺物理计量时允许诊断，不能以 netdev 零增量或软件时间交叠推断设备带宽。
2. 执行下面的 gate。`both` 先运行 staged 再运行 required，只有 `PAIRED_FUNCTIONAL_READY` 可以做双模式正式矩阵。若 GPU 插件缺失，从 `hisparse_onload.providers` 检查入口、站点 GPU 导出、授权、消费流和解除注册。能在隔离环境修复的直接接线测试。若只有 staged 可用，再单独执行 staged gate 并继续其测试。返回 77 要查看具体步骤；错写、未确认完成、校验失败或资源泄漏先停止受影响实例，保留证据、对账和排空，禁止盲目重试。
3. gate 要核实最初 B 独占，256 B 选行与 320 B 哨兵通过，staged 物化 1,024 B，required 零 SDK 物化、零 fallback、无抽样 A 副本。验证 prefill 三页写回、跨请求连续 24 token、私有 decode 写回、attention 和清理。再独立跑 4 × 4 KiB 的双注册主存槽探针。若仅双注册插件缺失，保留已通过的普通 staged 及 GPU 测试。通过标准包括内部槽复用、邻槽及 GPU 哨兵、SHA、一次注册和注销、零 SDK GET、协议完成数与字节相符。

```bash
function run_hisparse_gate() {
    local routes=$1 dst="$OUT/gate-$1.json"
    python -m onload_tests.field_campaign gate --routes "$routes" --out "$OUT/gates-$routes" \
        "${SITE[@]}" >"$dst" || return $?
    python -c 'import json,sys; print(json.load(open(sys.argv[1]))["report"])' "$dst"
}
ROUTES=both
if GATE=$(run_hisparse_gate both); then
    cat "$GATE"
else
    rc=$?
    cat "$OUT/gate-both.json"
    if [[ $rc != 77 ]]; then exit "$rc"; fi
    ROUTES=staged
    GATE=$(run_hisparse_gate staged)
    cat "$GATE"
fi
COUNTERS=()
if [[ -n ${SITE_COUNTER_READER:-} ]]; then COUNTERS=(--site-counters "$SITE_COUNTER_READER"); fi
SLOT_RC=0
python -m onload_tests.staged_fill_probe "${CLIENT[@]}" "${COUNTERS[@]}" \
    --output "$OUT/slot.json" || SLOT_RC=$?
cat "$OUT/slot.json"
case "$SLOT_RC" in
    0) echo '可继续双注册' ;;
    77) echo '双注册缺能力，保留独立已通过路径' ;;
    *) exit "$SLOT_RC" ;;
esac
```

`SITE_COUNTER_READER` 仅在有 [两端真实成员口与 B CPU 累积采样器](staged-dualreg-field.md#怎样读-cpup99-和链路证据) 时设置。缺失时单独采 B 进程 CPU。每组都要检查子命令退出码、JSON 的 status、回收状态和实际路径。以下命令块按适用条件执行。

### 把改动逐项拆开

| 顺序 | 固定项与实验变量 | 通过条件与诊断 |
|---|---|---|
| 私有历史写入与释放 | 无进程缓存、普通 staged，依次取 `HISPARSE_PUBLISH_WORKERS/HISPARSE_CLOSE_BATCH_SIZE` 为 `0/1、1/1、1/256、2/256、4/256`，另补 `0/256`。前两项比较写，后续分离回收和并行。小分片 2 KiB 与 1 MiB 均测 | 使用新 SDK 时回放默认 `1/256`，SDK 独立调用 close 默认仍为 1。检查 `data.publish_workers/close_batch_size`。小探针每臂 64 个 B 独占对象、16 次 attention、选中 1,280 B、192 个键无残留。功能通过后另计时。逐对象统计 intent/data/receipt、批量回读、删除、确认、峰值窗口、服务端真实 RPC 与 SDK 调用。重复提交、部分失败、响应丢失和跨请求隔离做单独负测 |
| 旧 #39 与新并发 | 固定同一写入策略和单口，先 copy 与 dualreg 串行。依次只改 owner/claim 连接复用、CQ 轮询间隔、`fill-workers=2/4`。最后复验双口 | 先取得共享 JFC 从首笔 post 到全部终态的独占证据才用 `exclusive`。每组独立 JFC 才用 `per_group`。选项只声明现场保证。记录实际 `pipeline_submitted/peak_active/pending/failures`、排队与超时。严禁为了拆因子撤掉正确性保护 |
| 合并控制请求 | 固定填槽线程数，`rh2d_multirail.owner_fill=false/true` 分别重做 gate、槽探针与原点。先单线程再验证并发 | 核实真实调用和反向授权次数、回执、SHA、逐口字节及五段耗时。降低 CPU、减少往返和缩短 p99 分列。此项只影响双注册主存填槽 |
| 缓存准入与预测 | 相同热度和同一轨迹比较 1/0、2/0、2/262144，再测中间与更大窗口，最后切换 demand、group、next-layer。分清 A worker 冷启动和已存副本 | 先统计真实 miss、就绪命中、普通 GET 与整页晋升。比较首填的复制代价时应匹配实际填充量。未触发填槽的点单列策略结果 |
| 其他独立因素 | 只在相应硬件通过后比较单/双连接、单/双物理口、`rh2d_multirail.batch_control` 开关、固定总队深和 WR/SGE 上限，常规线程配置与单线程 BLAS 分开 | 小块看按请求分流，大块看同请求分片。验证是否真正触发批量接口、SGE 和 CQ 收割，记录每次 post 的 WR/SGE 数及 doorbell 实测。缺站点支持时标未执行 |

本轮写优化依然逐对象执行不可变写，分组校验 intent 和 receipt。`publish_ns` 在回放中是私有历史构建，和共享前缀 manifest 发布分开。更改并发不得牺牲顺序、摘要、持久化语义、权限、冲突检测、幂等、租约或失败回收。

#### owner_fill 需要现场补的接口

仓内 [OwnerFillService](../../hisparse_onload/owner_fill.py) 提供协议与执行逻辑，站点双端认证 RPC 仍需接线。默认关闭。请先还原现场插件和上次 JFC 修复，在独立开发分支完成以下工作。

- A 的 `owner_endpoint` 工厂返回对象需显式提供 `fill_host_slot(request)`，通过认证连接调用 B。传递 `version=1、call、key、size、digest、grant、rails、max_wr_bytes、queue_depth` 并返回原始回执。保持会话/租户绑定、单次授权和超时。B 仍须经 `NativeHostSlotRegistrar` 反向调用 A 的 `claim_host_slot`，不得接受来自网络的裸地址或跳过授权。
- B 在每个受认证、独占队列的 endpoint 上常驻一个 `OwnerFillService(endpoint, rails, max_wr_bytes=..., queue_depth=..., timeout_s=...)`，分发到 `service.fill_host_slot(request)`。同一 JFC 不得被另一个会话/服务竞争消费。保留按连接从提交至排空的独占和并发反向 claim 的服务能力，避免互等。先检查双方限制一致。基于上次现场插件，A 侧可在真实代理类内实现 `def fill_host_slot(self, request): return self._with_client("fill_host_slot", request=request)`。B 侧从 `hisparse_onload.owner_fill` 导入服务类，使用 `open_registered_pool_endpoint` 返回的 endpoint 建立服务，在已有授权分发器中将该方法转到 `service.fill_host_slot(payload["request"])`。两个方向分别配置有限的网络超时。仅在独立证实 B089 的成功 WRITE CQE 长度确为零并能按 WR 身份核对时，才在 B 显式设 `posted_length_on_zero=True`。错误状态、未知/重复 WR、非零短写必须失败。
- 从 `data.host_cache.registration` 核实 `owner_fill_calls == registered_fill_pages > 0`（页数取 `data.host_cache`），记录 `owner_fill_rpc_ns`、`owner_zero_length_cqes` 及 `owner_acquire_ns、owner_bind_ns、owner_queue_ns、owner_transfer_ns、owner_release_ns`。`owner_fill=false` 时调用数为零。正向 RPC 包含 B 各段，绑定可能包括反向授权。避免相加重复计时。模拟乱序、单路拒绝、响应丢失、过期授权和迟到 CQE，确认未排空时保留目的区间、槽、注册和源租约，屏蔽本步输出，禁止二次提交到同一目标。安全终态或隔离恢复后再开下一轮。


### 固定持续 decode 原点与准入反例

两种 cgroup 口径共用这组参数。先运行无分配的计划，再以同样形状采集。每请求 512 KiB、每 K 或 V 分片 2,048 B。每轮共 2,560 个 token，check 轮核对 10,240 次 attention。提前 8 步预热，按每个请求切分。

```bash
WORK=(--requests 32 --steps 80 --layers 4 --context-rows 512 --topk 8 --hot-rows 16
      --page-rows 16 --heads 2 --head-dim 32 --layout split-kv --dtype float16
      --max-active 4 --batch-size 4 --io-workers 1 --pattern hotspot --seed 2026)
FILL=(--routes staged --compare-fill demand "${WORK[@]}" --hotspot-fraction 0.9
      --cache-bytes 262144 --admission-hits 1 --warmup-steps 8 --reuse-window-bytes 0
      --fill-workers 1 --fill-cq-mode serial)
python -S -m onload_tests.host_cache_matrix plan "${FILL[@]}" >"$OUT/fill-plan.json"
```

[开发机固定轨迹 CPU 对照](results/cpu-replay/cache-admission.json) 给出了可证伪的预测。每项为就绪命中次数 / 晋升次数。先按需、关闭两类预测，核对 trace 与调度摘要、HBM miss、就绪命中与准入量，再分析现场时间。

| 热点比例 | 查询分片 | 首次即准入 | 二次准入，窗口 0 | 二次准入，窗口 262144 |
|---|---:|---:|---:|---:|
| 0.9 | 53,938 | 37,656 / 16,282 | 37,456 / 6,476 | 36,988 / 864 |
| 0.5 | 109,946 | 4 / 109,942 | 26,802 / 39,730 | 0 / 0 |

窗口 0 关闭额外的字节复用距离上限，历史表仍有 4,096 项上限。`reuse-window-bytes`、进程缓存容量和 SDK 读写窗口是三个独立参数。热点 0.5 下有界复用距离可能抑制全部晋升，先用单独 `replay` 作策略实验。**零晋升不算双注册激活**。不得绕过 `--compare-fill` 对真实复制和注册填槽字节非零的要求。二次准入的第一次普通 GET 可能在 A worker 留下副本，另开 `--sample-worker-placement` 或矩阵 `--placement-diagnostic` 诊断轮，用 A/B worker 计数与逐口流量核对。

#### 现场仍为 cgroup v1 时

在现场已批准、预先建立的专用 v1 memory cgroup 里执行。下例只把新回放子进程加入既有 32 GiB 组，适合复核历史进程限额；优先用现有带时间序列采集的 `run_in_cap` 等效封装。每轮单独采样 `memory.limit_in_bytes`、`memory.usage_in_bytes`、`memory.max_usage_in_bytes`、`memory.failcnt`、`memory.use_hierarchy`、memsw 或其它无换页证据、cpuacct 与进程 CPU。若复用组，旧峰值不能作为新轮峰值，另建专用组或报告时间序列。单列 A worker、插件和 B owner，未进入该组的内存另算。两端 CPU 和硬件快照要与每次命令对齐。使用下面的 Bash 函数时，先在每次回放后的 JSON 中核验实际填槽和路径，再决定该对照能否继续。

```bash
: "${V1_GROUP:?预先批准的专用 memory cgroup 绝对路径}"
function run_hisparse_v1() (
    [[ $(<"$V1_GROUP/memory.limit_in_bytes") == 34359738368 ]] || exit 2
    printf '%s\n' "$BASHPID" >"$V1_GROUP/tasks" || exit 2
    exec "$@"
)
REPLAY=(python -m onload_tests.replay --backend datasystem --device cuda
        "${CLIENT[@]}" "${PROOF[@]}" "${WORK[@]}")
function run_hisparse_fill_pair() {
    local name=$1 fraction=$2 hits=$3 window=$4 workers=$5 cq=$6 phase arm
    local -a arms verify more
    mkdir "$OUT/$name" || return 1
    for phase in check r1 r2 r3; do
        arms=(copy dualreg)
        if [[ $phase == r2 ]]; then arms=(dualreg copy); fi
        verify=(--no-verify)
        if [[ $phase == check ]]; then verify=(--verify); fi
        for arm in "${arms[@]}"; do
            more=()
            if [[ $arm == dualreg ]]; then more=(--fill-workers "$workers" --fill-cq-mode "$cq"); fi
            run_hisparse_v1 "${REPLAY[@]}" --mode staged --hotspot-fraction "$fraction" \
                --host-cache-bytes 262144 --cache-warmup-steps 8 --measure-fill-cpu \
                --host-cache-fill "$arm" --host-cache-admission-hits "$hits" \
                --reuse-window-bytes "$window" --no-host-cache-group-lookahead \
                "${more[@]}" "${verify[@]}" --output "$OUT/$name/$phase-$arm.json" \
                >"$OUT/$name/$phase-$arm.stdout" 2>"$OUT/$name/$phase-$arm.stderr" || return 1
            python - "$OUT/$name/$phase-$arm.json" "$arm" "$phase" <<'PY_CHECK'
import json, sys
from onload_tests.staged_fill_probe import validate_counters
r = json.load(open(sys.argv[1]))
d, arm, check = r["data"], sys.argv[2], sys.argv[3] == "check"
c = d["host_cache"]
if (r["status"] != "OK" or r["verify"] != check or r["mode"] != "staged"
        or d.get("verified_attention_outputs", 0) != (10240 if check else 0)
        or c["fill_path"] != arm or c["quarantined_bytes"] or c["prefetch_failures"]
        or c["pipeline_failures"] or c["active_leases"] or d["sdk_current_window_bytes"]):
    raise SystemExit("incomplete replay or invalid cache state")
if arm == "dualreg":
    validate_counters(c, d["sdk"], r["system_page_bytes"], owner_fill=r["owner_fill"])
elif c["cpu_copy_bytes"] <= 0 or c["registered_fill_bytes"] or c["slab_registrations"]:
    raise SystemExit("copy path inactive or mixed")
PY_CHECK
        done
    done
}
if [[ $SLOT_RC == 0 ]]; then
    run_hisparse_fill_pair reference 0.9 1 0 1 serial
    run_hisparse_fill_pair thrash 0.5 1 0 1 serial
    run_hisparse_fill_pair second 0.5 2 0 1 serial
fi
# 只测准入策略，预期可能零晋升。也能在无 dualreg 时运行
run_hisparse_v1 "${REPLAY[@]}" --mode staged --hotspot-fraction 0.5 \
    --host-cache-bytes 262144 --cache-warmup-steps 8 --measure-fill-cpu \
    --host-cache-admission-hits 2 --reuse-window-bytes 262144 \
    --no-host-cache-group-lookahead --verify --output "$OUT/admission-window.json" >"$OUT/admission-window.stdout"
```

直接 `replay` 不发放正式矩阵验收回执。每臂 check 后核验内容、实际路径和计数，通过才采纳计时。排查零晋升时，可把上述策略命令用于任一 cgroup 的独立诊断轮。只做 staged/required 纯路径时，省去所有缓存参数，按以下示例先验证再交错计时。缺 required 时仅跑 staged，标明原因。按 `route-plan.json` 中每个 cell 的 **完整参数** 生成相同 `replay` 命令，在 v1 上补齐 31 个点。每个点都核对实际生效参数，尤其是受控 miss 数。保留直接 replay 文件，独立计算和作图。

```bash
for phase in check r1 r2 r3; do
    modes=(staged)
    if [[ $ROUTES == both ]]; then
        modes=(staged required)
        if [[ $phase == r2 ]]; then modes=(required staged); fi
    fi
    verify=(--no-verify)
    if [[ $phase == check ]]; then verify=(--verify); fi
    for mode in "${modes[@]}"; do
        run_hisparse_v1 "${REPLAY[@]}" --mode "$mode" --hotspot-fraction 0.9 \
            --cache-warmup-steps 8 "${verify[@]}" --output "$OUT/$phase-$mode.json" \
            >"$OUT/$phase-$mode.stdout" 2>"$OUT/$phase-$mode.stderr"
    done
done
```

#### 具备统一 cgroup v2 时

按 [scope 脚本约定](rh2d-campaign.md#同条件采集与实验顺序) 配好 `HS_A_WORKER_START`、`HS_A_WORKER_FINISH`、`HS_MEMORY_MAX_BYTES` 与 `SCOPE_RUNNER`。先释放 gate 的专用 A 实例。每轮从启动起记账全新 A worker 和客户端，核验 memory.max/high/peak/events、无 swap、cpu.stat 和 worker 归属。已有 v1 结果仍单列。

```bash
: "${SCOPE_RUNNER:?}" "${HS_MEMORY_MAX_BYTES:?}"
if [[ $SLOT_RC == 0 ]]; then
    python -m onload_tests.host_cache_matrix run "${FILL[@]}" "${SITE[@]}" "${COUNTERS[@]}" \
        --scope-runner "$SCOPE_RUNNER" --gate "$GATE" --out "$OUT/fill1"
    python -m onload_tests.host_cache_matrix compare --out "$OUT/fill1" >"$OUT/fill1-review.json"
fi
ROUTE_OUT="$OUT/routes"
if [[ $ROUTES == both ]]; then
    SWEEP=(python -m onload_tests.field_campaign sweep --out "$ROUTE_OUT" "${SITE[@]}"
           --gate "$GATE" --scope-runner "$SCOPE_RUNNER")
    "${SWEEP[@]}" --cell split
    "${SWEEP[@]}" --all-cells
fi
```

重复 `FILL` 时替换目标字段和新目录。另用 `host_cache_matrix run --routes both` 去掉 `--compare-fill`、`--fill-workers`、`--fill-cq-mode`、`--site-counters`，比较缓存关闭、按需、组内预取和下一层预取。required 冷行直写与缓存热行 H2D 分账。纯 staged 也可以使用 `--routes staged`。只具备 staged 时 `field_campaign sweep` 不可用，改用按同一计划展开的 staged 诊断。


### 容量、用户时延与参数覆盖

至少覆盖五种回放布局、不同 head 数和维度（含等字节不同形状）、dtype、16/64/256 行页、单源/多源 256 KiB、首次冷装与稳态 miss 0–4、重复选行、IO 1/2/4、batch 1/2/4、active 1/2/4/8、热点 0.5/0.8/0.9/0.95、移动窗口和均匀访问。选择有代表性的点加真实 top-k `--pattern recorded --row-trace`、突发与稳定到达。对比实际 miss、去重选行、物化和注册字节、页表命中、A worker 副本及物理流量。受控 0 miss 仍可能有第一步冷装。

以下计划以 32 GiB A 限额、5 GiB 非 KV 预留、48 GiB 可用 B 容量和 64 MiB SDK 窗口为例，先按现场实测和配置修正。只执行计划中可容纳的组合，先小后大。旧 #41 SDK 窗口和当轮预算应从实际配置恢复，不要把本例代入旧结果。

```bash
CAP_OUT="$OUT/capacity"
mkdir "$CAP_OUT"
python -S -m onload_tests.capacity_sweep plan --out "$CAP_OUT" \
    --host-limit-bytes 34359738368 --a-non-kv-reserve-bytes 5368709120 \
    --pool-budget-bytes 51539607552 --pool-window-bytes 67108864 \
    --context-rows 16384 --context-rows 32768 --context-rows 65536 \
    --active-high 2 --active-high 4 --requests 8 --steps 8 >"$CAP_OUT/plan.json"
```

v1 使用现场 `run_degraded_cap.sh` 的隔离和采样方法，在新目录按本轮计划独立展开 `replay`。例如 10 GiB 高并发验证命令为 `run_hisparse_v1 python -m onload_tests.replay --case capacity-10g --device cuda --backend datasystem --mode staged "${CLIENT[@]}" "${PROOF[@]}" --batch-size 4 --io-workers 1 --max-active 4 --verify --output "$OUT/staged-high-check.json"`。正式对照需按实际 `point.json` 对齐所有参数，包括 IO、batch 与到达。仅统一 v2 使用以下批量执行和作图工具。

```bash
python -m onload_tests.capacity_campaign --plan "$CAP_OUT/plan.json" --gate "$GATE" \
    --scope-runner "$SCOPE_RUNNER" --routes "$ROUTES" "${SITE[@]}"
if [[ $ROUTES == both ]]; then
    python -m onload_tests.performance_curves --routes "$ROUTE_OUT" --capacity "$CAP_OUT" --out "$OUT/analysis"
else
    python -m onload_tests.performance_curves --capacity "$CAP_OUT" --capacity-modes staged --out "$OUT/analysis"
fi
```

- 对照 local-serial、local-low、staged-low/high、required-low/high。先标定本地 packed/spans 与可行并发上限，若预算允许补测三路，避免凭两路成功和四路超限断言三路不可用。比较相同 active 下的池化代价、增大 active 的排队收益、各自最佳可行配置。10 GiB × 4 路目标驻留 40 GiB，8 请求累计创建 80 GiB。用 `max_live_requests × request_kv_bytes`、实际峰值、无换页/溢出、B 副本与驱逐证明压力。不得以故意 OOM 作为性能基线。输出以单请求/峰值 KV、payload、miss、batch、active、热点为横轴的换入与排队时延、ITL、TTFT 代理、TPOT、token/s、CPU ms/token 和满足 SLO 请求/s 曲线。没有业务 SLO 时报告原始曲线。
- 按 [流式客户端方案](hisparse-request-timing.md) 对确实可加载的推理模型另开轮次。核对 vLLM 连续前缀导入和 SGLang 精确换入能否在实际同进程 CUDA 组合运行，记录真实路由、模型/布局限制、共享前缀、私有尾页写回、取消、同一步补齐与译码输出。收集客户端到达、首 token、各步、末 token 和 DONE。若只能回放，说明回放从已有 KV 开始，未覆盖真实 prefill、完整模型算子、通信、逐 token 尾页写回和网络响应。回放 TTFT/TPOT 与真实引擎数据分开。

### 自主定位、实现和复测

1. **检查对照。** 每臂先 `--verify`，内容及路径均通过才开始 `--no-verify`。三对计时交错顺序，另做同版本 A/A。核对同一输入、trace、批次顺序、真实 KV 大小、预算、版本、profile、设备计数和副本初态。报告各轮数据、配对差值、范围和样本 CV。CV 超过 5% 或方向不稳追加独立轮次，保留退化点。稳态换入取含 miss 的 batch-layer，ITL 从预热后相邻 token 计算，TPOT 是每请求首末 token 间隔除以（生成 token 数 − 1）。每轮每臂每指标至少 256 个有效样本才给 p99。32 请求、8 请求均不足以给请求级 p99，批内共享时钟的样本注明相关性。
2. **从慢 token 回溯。** 正式计时关闭逐层日志、perf 和其他重采样。另开 `--layer-trace "$OUT/独立新文件.jsonl"` 或 `route_matrix diagnose`，把慢请求排队、准入/回收穿插、HBM 判定、去重、查表、GET、填槽等待、按行提交、完成、attention 放到同一时轴。分别报整轮与 decode 活跃吞吐、A 回放主线程/全进程、A worker、B worker/owner 及插件 CPU ms/token。处理重叠范围，避免把进程 CPU、cgroup CPU 和累计线程墙钟重复相加。
3. **剖析可疑开销。** 先用低扰动 perf stat/record，再按需独立采集 sched、限时 strace、BPF/ftrace 和 ARM SPE。定位 futex/nanosleep 调用栈和等待原因、轮询线程 JFC、BLAS 线程池、CPU 迁移、NUMA、缓存行争用与指令热点。按 build-id 和符号做 annotate，给出 PMU 分母、复用比例、SPE 采样分母和丢事件。测量采集本身的扰动。禁止直接用 strace 时延替换无插桩基线。
4. **执行迭代。** 根据关键路径选影响最大的可改因素，在独立分支实现并写回归。优先检验私有对象往返/回收和填槽控制延迟。再依据证据考虑批量 RPC、注册复用、受限并发、分级轮询与唤醒、按行聚合或布局调整。Arm64 上记录实际 CPU 预算、绑核、线程数、队列所有权和内存可见性保证。只改一个因素，重新准入并复测原点、相邻负载、最差退化点和故障恢复。收益应超过 A/A 波动，检查 CPU、内存、尾延迟和吞吐的交换。无收益的改动保留证据并撤销本轮改动或默认关闭。缺少某种硬件能力时继续可用路径。
5. **交付。** 输出脱敏的版本与站点依赖表、完整命令及参数、各轮 JSON 索引和摘要、检查/失败/阻塞矩阵、分位数与有效样本、曲线、逐段瓶颈依据、提交或补丁、单测和端到端复测、回退方法及下一轮优先项。把独立探针、真实 SDK 回放、推理服务分别标注，列明哪些结论只能从汇总得到。现场保留私有配置、认证材料、设备描述符、原始 trace 和二进制。不要外发未脱敏数据。
