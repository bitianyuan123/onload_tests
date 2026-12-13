# 主机内存受限时，池化能否提高有效服务能力

这个实验比较同一台计算节点 A 在相同主存上限、同一到达和选行轨迹下完成一组请求的表现。使用完整物化的 KV 历史、实测的换入和合成 attention。延迟中包括构造历史、写入主存或远端池的时间。另列只计 decode 批次的吞吐。测得的首 token 指标是回放代理值；对真实模型 TTFT、TPOT 的结论还需在目标引擎测量。

| 实验组 | A 的历史 KV | 可同时驻留的请求 | 回答的问题 |
|---|---|---|---|
| local-low | 每个已准入请求完整驻留 A，CUDA 默认使用 pinned host | 按 A 的可用容量计算，超出者排队 | 同一内存预算下，本地服务能完成多少请求，排队要多久 |
| pool-low | 历史在 B，A 持有读窗口、稀疏热槽及 worker 产生的副本 | 与 local-low 相同 | 固定并发时，池化访问和发布要多花多少时间 |
| pool-high | 与 pool-low 相同 | 增至 A 单机无法驻留的活跃集规模 | 降低排队是否足以抵消池化额外开销，哪些 SLO 能满足 |

**固定批大小上限、IO 并行度、shape、布局、dtype、行选择、到达队列、步数及 GPU。** 允许实际批大小随可准入请求数改变，记录每批活跃数。使用同一 worker、CPU/NUMA 绑核、GPU 时钟、驱动和网络连接，性能轮采用相同 PROF 开关。分三类到达强度复测，例如突发、稳定低速和接近饱和。每种负载均为独立的三组对照。利用小规模实验在 `--local-copy packed`、`spans` 以及实际框架的本地换入中校准已可用的最快本地策略，记录选择与额外 scratch、CPU 开销，再固定它测试容量。额外部署一组放宽 A 上限的 local-high，可估计给本机增加 DRAM 的上界收益，因预算不同，单列结果。

## 在 RH 分支生成并执行容量扫描

下例扫描单请求历史行数和池化目标并发的组合。计划器只使用 Python 标准库，保留每个点的页布局、真实对象大小、选行参数和六个变体；4C8G 开发机可直接运行 plan。现场先在已校验的单口拓扑和独立测试实例上采集。以下 26 GiB A 上限、5 GiB A 非 KV 预留、48 GiB B KV 可用预算、64 MiB SDK 窗口均为示例，请先按实际加载的驱动/worker、预留及池占用替换。[规划与单次采集工具](../../onload_tests/capacity_sweep.py)

```bash
set -euo pipefail
: "${CAP_OUT:?使用新的结果目录}"
mkdir -p "$CAP_OUT"
python -S -m onload_tests.capacity_sweep plan --out "$CAP_OUT" \
  --host-limit-bytes 27917287424 --a-non-kv-reserve-bytes 5368709120 \
  --pool-budget-bytes 51539607552 --pool-window-bytes 67108864 \
  --context-rows 16384 --context-rows 32768 --context-rows 65536 \
  --active-high 2 --active-high 4 --requests 8 --steps 8 >"$CAP_OUT/plan.json"
```

保持页大小 256 行、每行 K + V 为 4,096 B、40 层，三种 context 分别实际创建每请求 2.5、5、10 GiB 历史。单请求 10 GiB 点在高并发 4 时，**同时驻留**的目标为 40 GiB；一轮 8 个请求**累计创建**80 GiB；实际生命周期重叠量用 `data.max_live_requests × request_kv_bytes` 核实，两者分开作图。A 预算先扣非 KV 预留；packed 本地策略再计入拼接行和索引的 pinned 缓冲。低并发默认取预算能容纳的整请求数与高并发减一的较小值。若现场 B 确认有充足可用空间，还可增加 `--context-rows 98304`，获得 15 GiB/请求；四路高准入单计同时在用的历史便需 60 GiB，48 GiB 示例预算仅允许其中两路。在所有请求本可驻留的控制点，规划的低并发表示选定的对照。要验证压力提升，必须在真实测量中看到高并发活跃历史字节超过 A 的整个硬限额。建议单独复验相邻可行的 `--active-low` 和可用的 `--local-copy packed|spans`，避免把人为降低的本地并发当作上限。

每个点的 `point.json` 包含六组配置，四阶段的执行顺序由 plan 输出的 `order` 给出。`local-serial` 使用一个完整本地 pinned 历史、batch=1、IO=1。另五组使用同一 batch 大小和 IO 上限；`local-low`、`staged-low` 和 `required-low` 准入相同，`staged-high` 和 `required-high` 一同升高。同一个高低配对中的访存轨迹、每个请求的真实历史、SDK 窗口和形状保持一致。计划将不满足本地 pinned、A 窗口或 B 历史预算的组标为 blocked。B 的预算是现场可用于 KV 载荷的容量，须用实测占用、位置、回收/掉盘情况核对；推理层的预计活跃字节不能代替物理链路和内存计数。

在现场一次执行一个变体。A 端如前所述须为本轮新建 scope 并自启动时将 A worker 与采集进程放入该 scope。先做 `check` 核对逐行数据和 attention，再按 `r1/r2/r3` 交错执行同条件独立计时。使用同一份 `A_CONFIG`、身份清单与 HMAC 密钥。本地变体显式使用 pinned 历史，A worker 在场以对齐记账。`--print-command` 可在无 GPU 时检查展开的参数；现场通过原 `run` 入口执行，分配前它会核对实际 A 限额、worker 归属以及配置中的窗大小。[部署与证据准备](hisparse-route-comparison.md#准备现场清单与私钥)

```bash
: "${PHASE:?check/r1/r2/r3}" "${VARIANT:?}" "${A_CONFIG:?}" "${A_WORKER_PID:?}"
POINT="$CAP_OUT/ctx-65536-high-4/point.json"
CGROUP="/sys/fs/cgroup$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)"
python -m onload_tests.capacity_sweep run --point "$POINT" --phase "$PHASE" --variant "$VARIANT" \
  --config "$A_CONFIG" --owner-id "$B_ID" --consumer-id "$A_ID" --environment-id "$ENV_ID" \
  --deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE" \
  --cgroup "$CGROUP" --a-worker-pid "$A_WORKER_PID"
```

运行产物位于同一个 point 目录，名称形如 `check-staged-low.json` 或 `r2-local-serial.json`。更换配置、策略或样本数时另设 `CAP_OUT`。8 请求用于高成本容量闭环；正式 p99 至少需要每个计时轮次 256 个对应指标的样本，随报告给出实际样本数及三个独立轮次。例如每请求 10 GiB、256 请求时，每变体每轮累计生成 2.5 TiB 的历史数据，必须单列历史准备成本和 decode 结果。现场资源不支持该规模时，可以保留 10 GiB 的容量与吞吐结果，在较小规模做正式尾延迟验证。

### 批量执行和只完成 staged 时的分析

现场 agent 取得相同发布物、拓扑和配置的单口 readiness.json 后，在专用结果目录执行下列命令。`SCOPE_RUNNER` 每轮新建有限 A cgroup，从启动时将 A worker 和采集程序置于其中，待采集完成后回收本次实例。gate 的 staged 已通过而 required 受阻时设 `ROUTES=staged`；两臂都通过时设 `ROUTES=both`。配置或制品改变时在新目录重做 gate 与采集。

```bash
set -euo pipefail
: "${SCOPE_RUNNER:?}" "${ROUTES:?staged 或 both}" "${GATE:?本次 readiness.json}"
python -m onload_tests.capacity_campaign --plan "$CAP_OUT/plan.json" --gate "$GATE" \
  --scope-runner "$SCOPE_RUNNER" --routes "$ROUTES" --config "$A_CONFIG" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --environment-id "$ENV_ID" \
  --deployment-manifest "$DEPLOYMENT_MANIFEST" --evidence-key-file "$EVIDENCE_KEY_FILE"
```

批量入口核对冻结的阶段和变体顺序，把发布物、配置、scope 启停程序与计划固定在 `capacity-campaign.json`，并跳过对应预算下不可行的变体。每个 capture 开始前写同名 `.pending`；采集程序、worker 回收都成功且证据经过复核后，保存包含原始 JSON 的 SHA-256 的 `.scope-ok` 并清除 pending。恢复执行时仅复用摘要匹配且没有 pending 的 capture。若遇进程异常退出、启停程序失败或缺少回收确认，先对账在途 WR/租约、worker 和 scope，保留整个原目录，再在新目录复跑。有遗留 capture、pending 或不匹配的回执时不会自动补发。人工逐次 run 可用于故障诊断；批实验的归档采用此入口以记录 scope 的最终状态。

当 required 缺少现场 provider，仍可对已完成的本地与 staged 逐轮比较。需要同一 workload 的三份成功 capture。下面**一轮对应三个不同且受相同预算约束的 scope**。收集 check 与三个计时重复后先核对逐字节/attention、工作量、轨迹和正确性，再比较每轮结果。

```bash
set -euo pipefail
POINT_DIR="$CAP_OUT/ctx-65536-high-4"
python - "$POINT_DIR" <<'PYRECEIPTS'
from pathlib import Path
import sys
from onload_tests.capacity_sweep import verify_receipt
for phase in ("check", "r1", "r2", "r3"):
    for variant in ("local-low", "staged-low", "staged-high"):
        verify_receipt(Path(sys.argv[1]) / f"{phase}-{variant}.json")
PYRECEIPTS
for phase in r1 r2 r3; do
  rc=0
  python -m onload_tests.replay_pressure compare \
    --local-low "$POINT_DIR/$phase-local-low.json" --pool-low "$POINT_DIR/$phase-staged-low.json" \
    --pool-high "$POINT_DIR/$phase-staged-high.json" --require-pressure \
    >"$POINT_DIR/$phase-staged-pressure.json" || rc=$?
  case "$rc" in 0|77) ;; *) exit "$rc" ;; esac
done
```

`BOUNDED_HOST_REPLAY` 支持该轮同 A 限额下的三臂容量结论。`FUNCTIONAL_ONLY`（77）输出缺失的物理压力、放置或计量证据，在本来就能全部驻留的小规模控制点是预期结果。每份 8 请求的结果可用于容量和吞吐诊断；正式 p99 另达到相应样本数。local-serial 改变了 batch、IO 以及准入，单列为串行部署基线；三臂容量判读用 local-low 保持这些控制相同。缺 required 时汇报其能力缺项与待测指标，已有 staged 容量结果可独立归档。

## 用实际分配核算规模

在两分支的共享仓库根目录均可运行。以下是现场示例，10 GiB 模型形状仅在显式执行回放时物化。开发机先用 `--describe` 查看尺寸。

```bash
python -m onload_tests.replay --case capacity-10g --describe
GiB=$((1024**3))
python -m onload_tests.replay_pressure plan \
  --host-limit-bytes "$((28*GiB))" --a-non-kv-reserve-bytes "$((6*GiB))" \
  --request-bytes "$((10*GiB))" --pool-budget-bytes "$((48*GiB))" \
  --pool-window-bytes "$((64*1024**2))" --active-high 4
```

默认形状为 65,536 个历史 token × 40 层 × 8 个 KV 头 × 128 维 × 2 字节 × 两个平面，单请求 10 GiB。若改用 padded、其他 dtype 或页尾未填满，请把 `--describe` 的 `request_kv_bytes` 填入 plan。历史在整个回放中保持固定；decode 多步读取和热槽替换已计入，逐 token 封页写回见独立的 two_host 功能测试。例中的 28 GiB 限额、6 GiB 运行时预留、48 GiB owner 可用 KV 和 64 MiB 读窗口是实验参数。先以现场基线修订：A 的预留要包括加载后 runtime、worker、SHM 注册、额外 pinned 分配与预期副本，B 需为数据、索引、在途、allocator 及旧对象回收留出空间。GPU 热集、临时张量和 attention 工作区另以显存预算核对。上述参数给出本地上限 2、池化上限 4；当真实并发达到 4，仅完整历史就需要 40 GiB。

## 在同一个限额内运行 A client 与 A worker

每个 arm 使用全新测试进程、对象命名空间、结果文件和专用 cgroup v2。需要 worker 的组使用独立测试实例。B 在另一台机器。A 的 worker 和 client 必须从初始化开始就在同一受限子树内，页的内存 cgroup 记账可能保留给首次分配或首次触页的进程。迁入一个已预分配共享池的 worker 会使限额失真。显式 HugeTLB、外部共享内存分配服务、驱动锁页和同一 GPU 上的其他任务要额外核实。无法核实的轮次保留为功能结果。

例如在具备 systemd 测试权限的 A 上打开独立 scope，随后在这个 shell 内前台或后台启动新的 A 测试 worker（使用现场已验证的指令）。在 scope 外启动服务，再将 Python 放入 scope，会漏计 A worker 的缓存和副本。每轮结束后由测试人员正常关闭两端对应实例，下一轮开新的 scope。

```bash
# 每个 arm 重开一次。这里的 28G 应与 plan 一致。
systemd-run --scope -p MemoryMax=28G -p MemorySwapMax=0 bash
# 以下在 scope 中执行
CGROUP="/sys/fs/cgroup$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)"
cat "$CGROUP/memory.max" "$CGROUP/memory.swap.max"
```

先做一次小尺寸的 `--verify` 正确性轮，检查每层结果；正式计时使用 `--no-verify`。先在额外的原生本地部署中复验选定的最快策略：A 只运行回放 client，使用相同内存限额、CPU 亲和性与 GPU，核对 cgroup 进程清单。记录该轮本地读策略（`LOCAL_COPY=packed` 或 `spans`）和 pinned 内存条件。这一结果用于评估实际部署的取舍。另跑三组均带 A worker 的对照，以便归因到换入路径。

两个 pool 轮使用同一份现场制品清单和比较密钥。命令中的 `DEPLOYMENT_MANIFEST`、`EVIDENCE_KEY_FILE` 按[生成并核对现场身份](hisparse-performance-optimization.md#field-identity)准备；两组 A/B 端点、CPU 亲和性和启用的链路保持一致。本地直读组只需要其原有的环境和资源记录。每次以 capture 直接启动本轮 replay。

以下每次只运行一组，环境变量在新 scope 中传入或设置。令 `ARM` 为 local-low、pool-low 或 pool-high，`A_WORKER_PID` 是本轮**实际** A worker PID，`ENV_ID` 指向本轮共用的软件、网络、GPU、内存及绑核清单。常规三组均启动同配置的 A worker，本地组保持空闲；额外本地轮令 `ARM=local-low LOCAL_CLIENT_ONLY=1`，在新 scope 中仅启动 client。A_CONFIG 指向 A 读 B 的测试实例，并设置 plan 所用的 `window_bytes`。B 上检查池内存足够、磁盘 spill 和 L2 是否符合目标。URMA 主存池选 staged 并确认真实 worker 路径。RH2D 选 required 并另按硬件直写方案验证零 A 端物化及设备可见性。

```bash
set -euo pipefail
: "${OUT:?}" "${ARM:?}" "${CGROUP:?}" "${ENV_ID:?}"
mkdir -p "$OUT"
source_args=(--backend local --local-copy "${LOCAL_COPY:-packed}")
result="$OUT/$ARM.json"
if [[ $ARM == local-low && ${LOCAL_CLIENT_ONLY:-0} == 1 ]]; then
  accounting=(--local-client-only)
  result="$OUT/local-native.json"
else
  accounting=(--a-worker-pid "${A_WORKER_PID:?}")
fi
case "$ARM" in
  local-low) active=2 ;;
  pool-low|pool-high)
    active=2
    if [[ $ARM == pool-high ]]; then active=4; fi
    source_args=(--backend datasystem --config "${A_CONFIG:?}" --owner-id "${B_ID:?}" --consumer-id "${A_ID:?}"
                 --mode "${MODE:-staged}" --deployment-manifest "${DEPLOYMENT_MANIFEST:?}"
                 --evidence-key-file "${EVIDENCE_KEY_FILE:?}") ;;
  *) exit 2 ;;
esac
python -m onload_tests.replay_pressure capture --arm "$ARM" --output "$result" \
  --environment-id "$ENV_ID" --cgroup "$CGROUP" "${accounting[@]}" -- \
  python -m onload_tests.replay --case capacity-10g "${source_args[@]}" --device cuda \
  --requests 8 --steps 8 --seed 2026 --arrival-interval-ms 0 --max-active "$active" \
  --io-workers 1 --batch-size 4 --no-verify
```

三轮以上独立重复，交替三组的执行顺序；每个重复使用一个全新的 OUT。固定回放种子与到达时刻，可再按单独 trace 比较热点漂移、不同 miss 数、IO 并行。业务给出 TTFT、TPOT 门限时对三组同时传 `--ttft-slo-ms` 与 `--tpot-slo-ms`，报告满足两者的请求数与每秒完成的合格请求数。

```bash
python -m onload_tests.replay_pressure compare --local-low "$OUT/local-low.json" \
  --pool-low "$OUT/pool-low.json" --pool-high "$OUT/pool-high.json" --require-pressure \
  >"$OUT/comparison.json"
python -m onload_tests.replay_pressure compare --local-low "$OUT/local-native.json" \
  --pool-low "$OUT/pool-low.json" --pool-high "$OUT/pool-high.json" --require-pressure \
  >"$OUT/comparison-deployment.json"
```

结果的 `comparison_kind=path_matched` 表示同配置 A worker 均在场，`deployment_level` 表示本地组省去了 worker。两个池化组都需要实际 A worker 的归属证据。

## 判读结果

- `BOUNDED_HOST_REPLAY` 表示三组完成了相同请求与选行轨迹，读到了相同有限 A 主存上限、禁用 swap、各组所需 A worker 与回放进程的归属证据，无新增 OOM。pool-high 运行中同时活跃的完整历史字节数必须严格超过 A 的**整个**硬限额。程序还核对入池前的位置与读后 A 副本抽样。该判定刻意采用保守下界，不能单凭准入参数推导实际内存不足。
- 结合 `local_admission` 判断本地基线。只有实测本地同时驻留数达到所设上限 C，且 (C+1) 份完整实分配历史的字节数单独就**严格大于**同一硬限额时，`scope=maximum_full_history_concurrency` 才表示本地按此形状最多可驻留 C 份。其余情况为 `selected_concurrency_only`，只能对这次选定的低并发作比较。扫描相邻可行准入数、CPU 拷贝策略和 SLO goodput，在同限额内找最优本地表现。即使证明了容量上限，达到上限也未必得到最佳尾延迟或 SLO。
- `FUNCTIONAL_ONLY` 给出缺失证据，带 `--require-pressure` 时退出 77。未强制硬限额、CPU fixture、实际并发不足、漏计 worker、检查不到读后副本、验证与计时混用等只能用于功能或逻辑配额分析。参数或 trace 不匹配、异常退出及请求未完成会导致比较失败，不能计为完成相同工作量。
- 报告 A 的 `memory.current/peak`、anon、shmem、unevictable、memory.events 的 high/max/oom、A 端读窗口峰值、采样中的 A 副本数及进程最大 RSS；重用 scope 的 `memory.peak` 含先前运行，须单独标记。不要将 PID RSS 相加充当主机物理内存。记录 B 的实际缓存占用、工作集活动、回收与掉盘，以及 `nvidia-smi` 与 PyTorch 的显存峰值。A 端检查只能覆盖已归属该 cgroup 的资源；存在外部记账、复用旧页、溢出到磁盘、后端静默回退时，人工降级结论。
- 先比较 local-low 与 pool-low 的服务时间和 token 间隔，再比较 local-low 与 pool-high 的排队、TTFT 代理、逐请求 TPOT、各 token 间隔、端到端 token/s 与 SLO goodput。同时报告 decode 批次内 token/s，避免 10 GiB 历史的初始化成本掩盖换入差异。池化获益的判据取决于具体门限；如果更高并发降低等待却提高 token 间隔，分别报告二者。若目标是首 token，可从逐请求数据比较节省的排队时间和增加的 admit→first 服务时间；TPOT、ITL 和 SLO goodput 各自独立判定。8 个请求仅够跑通容量逻辑。给出 p99 前需增加独立请求/轮数并列出请求数、间隔数、各轮分位数和冷暖状态。
