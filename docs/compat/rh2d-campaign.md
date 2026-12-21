# RH2D 现场验收、性能归因与请求时延

staged 缓存填充可选择 SDK 整页复制或 B 直接写入 A 的双注册槽。[实现和配套版本](staged-dualreg-design.md) · [持续 decode 的 p99、CPU 对照及现场 agent prompt](staged-dualreg-field.md)

测本地缓存时，先按本篇取得两个纯模式的准入，再执行[持续 decode 的分层缓存实验与现场 agent prompt](hisparse-host-cache.md)。该实验给出 B089、较新 SDK 和框架的配套提交，单列混合直通与纯直通。

主存池基线完成并释放设备后，就可以检验 RH2D。**可以开始配对计时的条件是两条读路径在同一 RH 发布物上分别通过实物检查。** compat 的 staged 成绩用于复核迁移；配对结果取自 RH 分支上重新采集的 staged 和 required。若要验证双 UDMA，任务开始时就在同一空闲窗口做短拓扑探针，再决定在哪些拓扑展开完整矩阵。物理成员、bond、两条逻辑连接分别登记。开发机没有现场 GPU 和 provider，不提供这两条链路的硬件 p99。

## 给现场 agent 的 prompt

**继续原 URMA 会话（建议）**。直接复制以下内容。

> 完成本轮 compat 验收、保存原始结果和制品标识，释放 A/B 测试实例后，在独立 checkout、租户和结果目录检出 bty/onload_tests 的 codex/rh2d-multirail，记录提交。按 docs/compat/rh2d-campaign.md 从“先验双 UDMA 能力”执行到“结果与优化”。沿用已确认的 B089 部署和现场知识。先采两口分别及共同写主存、写同一 GPU 子视图的短探针，归档逐口、逐 WR 和设备重叠证据。随后在已通的拓扑复验 staged 和 required 实物准入。双口受阻时继续验收单口。双臂均通过才跑同条件矩阵、六组容量实验和曲线；缺 required 时独立完成可用的 staged/本地实验，提交具体缺项。对最大尾延迟复现、拆解、改一个变量、重新验收；对可运行的真实引擎执行流式校准。最终交付每轮样本与证据、曲线、优化前后及尚未实测的结论。避免影响正在服务的实例。

**新开会话**。没有前序结果时，直接复制以下内容。

> 你负责双机 HiSparse onload 现场验收。A 挂 GPU，B 经 URMA 持有 DataSystem 完整 KV。目标是验证远端源页能否写入 A 调用方的 GPU 热槽，以及当 10 GiB/请求的工作集装不进 A 时，多接请求节省的排队是否值得。共享仓为 https://github.com/bitianyuan123/onload_tests.git，分支 codex/rh2d-multirail。现场稳定栈为 openEuler、UMDK B089、GPU driver 570.144；DataSystem 现场 RH 版为 bitianyuan123/yuanrong-datasystem 的 codex/rh2d-multirail-b089，提交 109b09233。框架配套提交 vLLM 16449ff05d、SGLang 58525140f4，仅在真引擎校准时需要。请取得先前 compat/hisparse-abbfde3-b089 的脱敏结果和私有部署资料，核对现场实际版本。先读本仓 docs/compat/rh2d-campaign.md、rh2d-provider-field.md 和 hisparse-capacity-field.md。环境仍占用时先做离线计划。设备空闲后先按 rh2d-multirail-field.md 运行六个短探针，现场核实两块物理 UDMA 同次写入一块 GPU 子视图及设备活动能否重叠；缺 provider 时按该指南独立验证已有驱动能力。再执行本篇命令，验证 B 独占、A 的真实 GPU 子视图、完成可见性及稀疏结果；再做单口双模式配对、受限 A 主存的六组实验、必要的双口测试和真实请求校准。自行定位、修复和复测证据明确的瓶颈，按文末要求产出脱敏报告。独立工具成功、CPU fixture、缺少 provider 或样本不足时，明确标记相应未测项。

## 先验双 UDMA 能力

先按现场枚举登记 A/B 的物理端口映射。如果只有一条可用连接，直接开始单口验收并记录第二路的缺项。两路可用时，在独立测试实例上先运行 `onload_tests.rail_probe_campaign plan`、`run`。详细命令含所需变量、计数器与异常处置。它依次试第一口、第二口和两口共同从 B WRITE 到 A 主存，再对 GPU 重复这三组；每组一次操作，GPU 每次使用一个带边界哨兵的实际子视图。两个单口均通过才尝试该目标的双口，主存专用注册接口缺失时仍可试 GPU。双口短探针以同一次分片交付区分“大块跨口”和“小块请求分流”。单个样本只作功能验收。[六个短探针与独立驱动测试](rh2d-multirail-field.md)

判断双口需要把证据放回**同一操作**。用 `gpu-both.json` 关联源租约、同一目的分配/区间及消费流的结果，再用 `onload_tests.rail_overlap` 对照 B 的 WR/CQE、两侧真实成员口和可用设备活动记录。若只观察到两个 WR 同时等待软件收割，可报告在途重叠；设备载荷活动区间有可靠时钟并出现重叠，才给物理同时传输结论。区分两块独立 UDMA、同一设备多端口和 bond。通过功能验收的单口可进入下列业务测试；双口仅有应用证据时可继续定位，报告标明其证据范围。某一臂出现错写、哨兵破坏或完成不明，先处理该测试实例并确认终态。[逐 WR 和设备记录格式与判定](rh2d-rail-overlap.md)

| 现场 agent 可执行的工作 | 入口和产出 |
|---|---|
| 驱动与拓扑 | 无 DataSystem 绑定时也能做独立 UDMA 主存 WRITE、复核已支持路径上的单口 GPU 写回。如原生工具只支持一个注册/连接，可在隔离的测试分支扩展同一分配的双设备注册和不相交分片，留存分配类型和版本。由此取得的结果归入驱动层。 |
| DataSystem 与算子正确性 | 用 `field_campaign gate` 验 prefill、连续前缀复用、私有 decode 页、流可见性和归还窗口。用两端原生计数核对成员口负载、大包分片、小包按请求分流、每 WR 的源 SGE 和每次收割的 CQE。 |
| 受控异常 | 使用测试端点支持的故障注入，验证乱序 CQE、单口终态失败、部分提交和迟到完成。检查已受理写的排空、热槽发布与租约回收。无现场注入能力的项目保留 CPU 回归结果，实际故障路径标为待验。 |
| 业务负载与容量 | 先单口跑下文 31 个用例，实测稳定的多口拓扑再用相同 trace、总队深与 GPU 条件配对。六组容量实验独立控制 A 主存、准入和 batch。先在 10 GiB/请求点验实际驻留，再选有差异的点扩样。 |
| 定位、优化和真实请求 | 选一个最慢 token 对齐控制消息、onload 和 attention，按 A/A 波动复测一个改动。交付改善点、退化点和硬件限制。能启动真实引擎时另跑流式客户端，给出该模型的 TTFT、TPOT 和请求总耗时。 |

## 单口准入

1. 在 A、B 固定相同的共享包和适配制品，使用 B089 配套 SDK/worker。保存原 compat 的 SHA、构建开关、限额、绑核和基线，同时保留 RH release 的 A/A 重复。先在测试租户启动 B owner 和 A 测试 worker。现场的 B 注册器、认证控制面、A 导出器须支持本次 GPU allocator 的实际子视图及消费流。交付包中独立分配、单路 WRITE 的结果可用于定位注册问题。[对应的接口、生命周期和构建](rh2d-provider-field.md)
2. 从 RH checkout 根目录执行。使用能加载现场 SDK、torch、本仓和站点插件的同一个 Python。准备一份私有 A 配置，profile 开启，首轮只配置一条真实连接。匹配 worker 实际二进制、拓扑和观测策略生成部署清单；证据密钥至少 32 个随机字节，在需要配对的各轮保持一致。A_ID/B_ID 取目录返回值。结果所在文件系统留足空间，尤其是独立的逐层诊断。[清单字段与生成方式](hisparse-route-comparison.md#准备现场清单与私钥)

```bash
set -euo pipefail
umask 077
: "${OUT:?新的私有绝对目录}" "${A_CONFIG:?}" "${A_ID:?}" "${B_ID:?}"
: "${ENV_ID:?部署别名}" "${DEPLOYMENT_MANIFEST:?}" "${EVIDENCE_KEY_FILE:?}"
mkdir -p "$OUT"
git rev-parse HEAD >"$OUT/onload.commit"
ROUTE_OUT="$OUT/routes/port0"
SITE=(--config "$A_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID" --environment-id "$ENV_ID"
      --deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE")
python -S -m onload_tests.route_matrix plan >"$OUT/matrix.json"
rc=0
python -m onload_tests.field_campaign gate --out "$ROUTE_OUT" "${SITE[@]}" >"$OUT/gate.json" || rc=$?
cat "$OUT/gate.json"
case "$rc" in 0) ;; 77) echo '现场能力待补，见逐步证据';; *) exit "$rc";; esac
GATE=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["report"])' "$OUT/gate.json")
```

每臂有独立 run ID 和逐步 stdout/stderr。gate 先预检，然后用非默认消费流检查 GPU 子视图、256 B 选中行、320 B 边界哨兵和未选槽，验证 prefill 三页写回、跨请求 24 token 连续前缀、私有 decode 回写和 attention，最后离线清理本次三页。staged 必须出现主机物化，required 必须有直写完成、零 A 主机物化、零 fallback、读后抽查无 A 副本，释放后窗口归零。成功状态为 `PAIRED_FUNCTIONAL_READY`。77 可据具体步骤补插件、allocator 支持等；数据错误或提交/排空状态不明时先固定现场，完成设备终态对账并由端点回收，再复用实例。若 smoke 在写回后失败，使用报告里该臂的 run ID，仅在该测试租户确认排空后按原配置执行 `two_host --phase purge --backend datasystem --device cpu --source pool --mode <该臂> --run-id <该次> --rows 8 --width 16 --pages 3 --config <原配置>` 清理对应前缀。

## 同条件采集与实验顺序

每次采集在 A 建新的 cgroup v2，将专用 worker 和客户端从启动时一同计入。B 继续提供同一池。先结束 gate 用的专用 A 实例，避免与新 worker 抢同一地址或带入旧副本。可复用已有 `SCOPE_RUNNER`，它接收整条命令，追加真 cgroup 路径和本轮 A worker PID，等待回放和 worker 正常收尾后返回。仓内提供 systemd 入口。使用它时将下列三个变量 export 给子进程。

| 变量 | 现场提供的值 |
|---|---|
| HS_MEMORY_MAX_BYTES | A 的有限硬上限，十进制字节。脚本同时设 MemorySwapMax=0。 |
| HS_A_WORKER_START | 可执行绝对路径。在当前 scope 启动专用 A worker 并等到 ready，将全部需计入的 worker PID 逐行写到第一个参数指定的文件。若重启生成新 A 身份，把目录确认的新 ID 写到第二个参数指定的文件；B 的身份和 A/B 的物理位置保持固定。 |
| HS_A_WORKER_FINISH | 可执行绝对路径。接收 PID 文件与采集退出码，处理部分启动，确认设备排空，回收本次 A 实例，成功才返回 0。无法确认写完成时保留相关资源、返回非零并记录人工对账入口。 |

```bash
SCOPE_RUNNER=${SCOPE_RUNNER:-"$PWD/onload_tests/field_scope.sh"}
export SCOPE_RUNNER
SWEEP=(python -m onload_tests.field_campaign sweep --out "$ROUTE_OUT" "${SITE[@]}"
       --scope-runner "$SCOPE_RUNNER" --gate "$GATE")
# 先确认 split 的工作量与对照，再扩大矩阵。
"${SWEEP[@]}" --cell split
"${SWEEP[@]}" --cell warm --cell one-miss --cell three-miss --cell cold \
  --cell batch-one-fixed-io --cell batch-two --cell single-reader --cell readers-four \
  --cell active-two --cell active-eight
"${SWEEP[@]}" --all-cells
```

每个用例 8 次独立采集，先做两臂的内容检查，再做三对交错顺序的计时；正式轮保持相同 trace、软件、配置、资源和观测开关。全矩阵 31 个用例共 248 次采集，能复用同一目录内已成功的轮次。可按可用窗口分批完成。检查失败先定位失败文件；孤立文件、未确认 scope 完成或摘要不符均需保留。修复、更换制品/拓扑/限额后建新目录并重做 gate。单口和双口各留一套完整原始结果。要作物理多口结论，另对齐每口硬件计数器、WR/SGE、完成字节与时间窗口，分别测主存和 GPU，确认两个端口能导入同一 GPU 分配。[端口对照与双口证据](rh2d-multirail-field.md)

| 实验问题 | 对照和需观察的量 |
|---|---|
| 哪类布局或形状更贵 | split K/V、linear、padded、plane-major、head-major；固定 heads 扫 head_dim，固定 head_dim 扫 heads，比较同字节数的两种形状。看行宽、分片数、地址连续度、每 WR 的 SGE。 |
| 需要取多少数据 | 冷启动与稳态 miss 0/1/2/3/4 分开。按实际 miss、选中字节、完整源页字节和物化放大判读；比较 16/64/256 行页、同一 256 KiB 选量的单源/多源。 |
| 并行度和局部性如何影响尾部 | 分别改变准入、decode batch 上限、IO worker，核对实际批次分布；固定热点区域扫 50%/80%/95%，比较移动窗口、重复行和已有生产 top-k 回放。热点命中以实际 miss 直方图为准。[实测行轨迹格式](hisparse-workload-replay.md) |
| 读路径还是排队决定用户体验 | 同并发的 staged/required 比 miss 批次层 p99；另记录 ITL、每请求 TPOT、TTFT 代理、请求总耗时、token/s 和 SLO goodput。每项列逐轮样本数。 |

## 10 GiB 工作集与本地 pinned 对照

固定到达流、层数、完整 KV 页布局、选行、GPU、A 硬限额和非 KV 预留，用真实分配加压。每请求 65,536 个历史 token × 40 层 × 8 个 KV 头 × 128 维 × FP16 × K/V = **10 GiB**。例如 A 限 26 GiB、预留 5 GiB，B 有 48 GiB 可用，窗口 64 MiB，可以试本地低准入 2 与池化高准入 4。现场先据实际 worker、SHM/pinned 和 HBM 校正预算，再生成计划。

| 要回答的问题 | 同一个点取哪些对照 |
|---|---|
| 本地小 batch 是否已经足够 | local-serial（准入/batch/IO 均 1）与 local-low；扫描可行的本地准入及 packed/spans，保留最快且满足 SLO 的本地结果。 |
| 同并发的换入代价 | local-low、staged-low、required-low 三组准入、batch 和 IO 上限相同。 |
| 多接请求节省多少排队 | staged-low 对 staged-high、required-low 对 required-high；local-low 对两个 high 是业务部署取舍，单列排队、服务、稳定 decode ITL、吞吐与 SLO。 |

运行[容量计划、冻结参数与现场批量命令](hisparse-capacity-field.md#在-rh-分支生成并执行容量扫描)。先做 2.5/5/10 GiB 梯度和相邻准入，资源充足再做 15 GiB。首轮 8 请求用于验证实际驻留及吞吐；10 GiB × 256 请求每组每轮累计创建 2.5 TiB 历史，现场按预算决定扩样的点。保留 A 实际 memory.max/peak 与 worker 归属、B 实际 KV/副本/驱逐和设备显存。高臂实测同时活跃完整历史须超过 A 的整个上限，且无换页/OOM/未计费驻留。区分目标并发所需 KV、实际峰值活跃 KV 与全轮累计创建量。没有压力的点用于小规模对照。

对上述计划执行六组采集时可直接运行以下命令，四组 staged 实验选择 `--routes staged`。

```bash
python -m onload_tests.capacity_campaign --plan "$CAP_OUT/plan.json" --gate "$GATE" \
  --scope-runner "$SCOPE_RUNNER" --routes both "${SITE[@]}"
```

## 结果与优化

```bash
# ROUTE_OUT 为单个拓扑，CAP_OUT 为对应的容量实验目录。分析使用新输出目录。
python -m onload_tests.performance_curves --routes "$ROUTE_OUT" --capacity "${CAP_OUT:?}" --out "$OUT/analysis"
# 单独诊断一个慢点。trace 轮单列，每条路径各做一次。
for mode in staged required; do
  "$SCOPE_RUNNER" "$(command -v python)" -m onload_tests.route_matrix diagnose \
    --out "$ROUTE_OUT" "${SITE[@]}" --cell split --mode "$mode"
done
```

可以分别仅传 `--routes` 或 `--capacity`。只具备 staged 时，显式传 `--capacity "$CAP_OUT" --capacity-modes staged` 做四组容量报告。分析从原始 capture 重验对照条件，输出 `rounds.csv`、`report.json` 和有至少两个受控横轴点时的 `curves.pdf`（需要 matplotlib）。PDF 横轴包括单请求/目标总量/实际峰值 KV GiB、payload、miss、batch、IO 并行度和局部性等；纵轴给换入、请求/稳态 token 时延和吞吐。正式 p99 每轮、每臂、每个指标至少 256 个相应样本；样本不足的指标留空并保留可解释的 p50、样本数和吞吐。三轮范围是观测波动。各组原样报告，包含变慢、未形成交点和能力受限的情形。

慢点从该请求真实 token 间隔入手。诊断的 `itl.json`、`ttft.json` 对齐同一时间线的自有批次、竞争批次、层外等待及层内 plan/onload/attention/其余开销。staged 另看 acquire、gather submit、drain/release 与物化放大；required 的多连接适配在诊断轮单列源租约、export/bind、post 应答、CQ 等待、可见性与 release。接口计时含 RPC/排队，线程可以重叠；报阶段分布与慢请求的实际重叠。按证据选一个改动，例如小报文的批量提交、CQ 收割/唤醒、页大小、pinned 拼接策略或 NUMA 绑定，再独立采 A/A 和改动前/后。保持原始制品可复现，记录改动 SHA、计时开关和负收益点。先修内容/终态错误，再复验同一个慢点和相邻反例，收益应超过 A/A 波动，并复查内存、CPU、吞吐和其他 SLO。[细分瓶颈与优化次序](hisparse-performance-optimization.md)

**真实请求另测。** 回放覆盖多步、多层、实际 gather/attention 和排队。其 TTFT 会包含人为准备大历史的时间；另看活跃请求集合稳定期间的 ITL。回放省略完整模型 prefill、投影/FFN、并行通信、采样和对外响应。按[流式客户端与独立轮校准](hisparse-request-timing.md)固定模型、真实输入和到达，以客户端发送、首个 token、末 token 和 DONE 实测 TTFT、逐请求 TPOT、端到端，再用留出轮报告误差。若 4090D 仅能跑小模型，报告该模型的客户端结果及其实际路由，将目标长上下文模型的服务时延列为未测。

**开发机验证。** 在 4C8G 开发机固定单核，分别加载 B089 和较新 DataSystem SDK 运行共享仓回归。加入双 UDMA 探针后，两套各 245 项，均通过 242 项，跳过 3 项 CUDA 用例。现场 gate 在开发机因缺 CUDA 停于 preflight（77）。另用确实缺少 transport 的配置执行拓扑 run，四次单口尝试均返回缺能力，对应双口未启动，保留结果及依赖状态。流式客户端以本地 HTTP/SSE 服务验证。

**曲线示例。** 单核、CPU 普通内存与进程内 DataSystem fixture 在行宽、稳态 miss 和 batch 三个轴分别做了三点扫描，共 54 次独立计时。每个条件另核对 128 个 attention 输出。行宽 256 B、batch 上限 2 时，稳态 miss 从 1 增到 4，本地有 miss 批次层的 p50 从 0.200 增至 0.547 ms，fixture 从 0.359 增至 0.812 ms（均取三轮 p50 的中位数）。可对照现场图表阅读口径。[三轴曲线 PDF](results/cpu-replay/onload.pdf) · [逐轮数据 CSV](results/cpu-replay/rounds.csv)

交付脱敏表，包括版本与拓扑别名、每臂准入状态、每轮样本/工作量/校验、三轮差值和 A/A 波动、容量上限与排队收益、关键慢请求拆解、改动前后，以及哪些数来自真实服务、硬件回放或 CPU fixture。现场保留私有配置、密钥、端点、原始标识及完整 trace。
