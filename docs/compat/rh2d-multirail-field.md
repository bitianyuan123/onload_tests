# 现场验收多 UDMA 同时直写 GPU 显存

在完整 HiSparse 矩阵开始前，先回答两个问题。每个独立 UDMA 设备能否单独写到 A 的 GPU？两设备能否在**同一次 gather、同一 GPU 分配的同一子视图**中写各自负责的区间，并且两条路径在设备上确实同时活动？每项能力和相应的性能收益分别记录。双口有数据但 p99 变慢也是有效结果。现场 RTX 4090 D 配备 24 GB GDDR6X。报告将这一目标写作“GPU 显存”，并保留实际卡型；换用 HBM 卡后按新拓扑复验。[RTX 4090 D 显存规格](https://www.nvidia.cn/geforce/graphics-cards/40-series/rtx-4090-d/)

## 现场原有证据

| 私有交付包中的记录 | 该记录实际覆盖的范围 | 本轮待验证 |
|---|---|---|
| `01_docs/p2r5c_result.md`、`04_tests/p2r5_rwbw_matrix_20261211.txt` | 一条 UDMA 连接从 B 写 A 的 GPU BAR1 映射，A 上 GPU 读回与 BAR1 校验通过。该次 PCIe Gen4 ×8，连续大包 WRITE 约 11–11.6 GB/s。 | 第二个物理设备能否注册并导入同一 GPU 分配、设备能否并发、实际稀疏行与消费流是否正确。 |
| `01_docs/p2r11_result.md` | bond 的双流增益来自**主存 READ**。同一版本的 bond GPU 段注册返回成功，远端导入失败，记录指向缺少成员段描述。 | 两个独立 UDMA 设备各自注册、建立独立连接。若升级了 bond 的注册/导入接口，使用独立拓扑别名重复验收 bond。 |
| `01_docs/p2r6_result.md` | OBMM/UB.MEM 映射和普通主存有不同的注册约束。 | 记录 B 端源页的实际内存类型、每个设备的可注册性及失败位置。 |

上述路径均相对于现场已有的 `ub_log-main-onload/onload/deliverables/`。另记录 A、B 当前两口到 GPU 的 NUMA 与 PCIe 关系、实协商速率和宽度。引用当时实测值时保留方向、机型和负载。[多连接设计与版本](../hisparse-rh2d-multirail.md) · [B089 多口选路](../hisparse-rh2d-multiport.md)

## 给现场 agent 的启动 prompt

> 待正在运行的 URMA 内存池验收结束，归档基线并释放设备。保留稳定 B089 制品，检出 onload_tests 的 codex/rh2d-multirail 目标提交。先按本页准备 A/B 两端、清点两个物理 UDMA 设备和独立连接，运行早期主存与 GPU 探针。交付每个单口和双口的内容/哨兵、每口 WR/CQE 字节、实际目标设备分配与子区间、物理成员 B TX/A RX 以及同一轮的时间证据。分别报告设备活动重叠、仅在途重叠、双口写入成功但时序未知、或注册/导入/完成受阻。单口通过后可独立开展该口的 staged/required 稀疏对照；双口物理结论只覆盖有对应证据的配置。随后按总指南完成可用路径的参数矩阵、10 GiB 容量对照、慢 token 分析、单因素优化和复测，提交逐轮样本与脱敏结论。provider 尚未安装时先做独立链路验证和可用的 staged/本地测试，并列明接通所需的实际接口。[业务实验与优化任务](rh2d-campaign.md)

## 准备两端

1. 在 A、B 记录仓库提交、DataSystem SDK 和 worker 版本、安装的 UMDK/transport 版本。记录 GPU 驱动、CUDA、实际协商的 PCIe 速率和宽度，以及每条连接在两端对应的物理设备、成员端口和 NUMA 节点。为每个 A 端物理 RX 计数器和对应的 B 端物理 TX 计数器记录单位与背景流量。
2. 在 A 检出 onload_tests 的 `codex/rh2d-multirail`，安装共享包 `python -m pip install -e . --no-deps`。DataSystem 使用本分支设计文档列出的配套 SDK，请用同一环境的 Python 实测导入。B 上部署 transport 的认证 owner 服务和 DataSystem 读取端，确认只对本次测试租户和不可变分片授权。池端的 [RegisteredWriteQueue / OwnerWriteGroup](../../hisparse_onload/urma_owner.py) 可对已注册、已绑定的连接提交 WRITE 和收集 CQE。认证、GPU 分配注册和消费流可见性由现场绑定提供。A 端配置中的 `local` 指向 A，`owner` 指向 B。普通 CPU 对照也要使 B 提供真实源页。
3. 在 A 复制已知可用的阶段一 JSON 为 `A_CONFIG`。保留认证参数及 owner/reader 配置，设置 `rh2d_mode="required"`、`rh2d_provider="multirail"`、`profile=true`。其余字段的格式如下。transport 名及两条连接名以现场已安装绑定为准。验证两个独立名字对应不同的物理成员。大的字节用例需要 `window_bytes` 和 B 的全页租约预算至少容纳最大对象。attention 默认 256 轮首次读取会写入约 75 MiB 的测试分片，还需预留相应元数据和 worker 缓存。

```json
{
  "rh2d_multirail": {
    "transport": "installed-site-transport",
    "rails": ["connection0", "connection1"],
    "stripe_threshold_bytes": 262144,
    "max_wr_bytes": 1048576,
    "max_src_sge": 4,
    "queue_depth": 16,
    "completion_timeout_s": 30
  }
}
```

现场 agent 在 A 准备 `A_CONFIG`、`A_WORKER_ID`、`B_WORKER_ID`、`RAIL_0`、`RAIL_1`、`RX_0`、`RX_1` 和 `COUNTER_UNIT_BYTES`。两个 worker ID 需不同。两个 RX 文件均须来自同侧同方向的真实成员口，且单位一致。在 A 和 B 同步开启以单调时间戳记录的逐口采样，记录站点的运行标识与测量边界，并保留设备端点的每条连接、每个 WR、提交及完成时间和同一组任务标识。设备后端由受信安装包提供，列出安装项即可确认名称。

```bash
git rev-parse HEAD
python -c 'from importlib.metadata import entry_points; print([(e.name, e.dist.version) for e in entry_points(group="hisparse_onload.rail_transports")])'
python -c 'import torch; from yr.datasystem.hisparse import HiSparseStore; print(torch.cuda.is_available(), torch.version.cuda, hasattr(HiSparseStore, "device_read_stats"))'
```

## 在长时间回放前做短探针

在 A 的 RH checkout 根目录运行。`DUAL_CONFIG` 使用上节两条独立连接的配置，已开启 required 和 multirail。使用明确超过分片阈值并且可拆成多笔 WRITE 的负载。下面 8 MiB 配合上例 256 KiB 分片阈值与 1 MiB 单 WR 上限，先用并发请求数 1 隔离同一分配的分片。先前的单口、双连接同一物理口和 bond 分别使用其他结果目录。两口硬件计数使用空闲背景基线与对应 B TX/A RX 检查，记录各自的字节换算单位。诊断计时的端点、计数文件、注册描述符和原始时间线保存在现场。

```bash
set -euo pipefail
umask 077
: "${DUAL_CONFIG:?}" "${PROBE_OUT:?新的私有绝对路径}" "${B_ID:?}" "${A_ID:?}"
: "${RAIL_0:?}" "${RAIL_1:?}" "${RX_0:?}" "${RX_1:?}" "${COUNTER_UNIT_BYTES:?}"
RUN=$(python -c 'import uuid; print(uuid.uuid4().hex)')
PROBE=(--config "$DUAL_CONFIG" --out "$PROBE_OUT" --owner-id "$B_ID" --consumer-id "$A_ID"
       --run-id "$RUN" --rail "$RAIL_0" --rail "$RAIL_1" --traffic-counter "$RX_0"
       --traffic-counter "$RX_1" --counter-unit-bytes "$COUNTER_UNIT_BYTES"
       --message-bytes 8388608 --total-depth 2)
python -m onload_tests.rail_probe_campaign plan "${PROBE[@]}"
rc=0
python -m onload_tests.rail_probe_campaign run "${PROBE[@]}" || rc=$?
test ! -f "$PROBE_OUT/summary.json" || cat "$PROBE_OUT/summary.json"
case "$rc" in 0) ;; 77) echo "探针能力受限，按已通过的目标继续";; *) exit "$rc";; esac
```

按主存 first/second/both、GPU first/second/both 顺序读取回执。GPU 用例以 `rail_field --target gpu --single-gpu-view` 发出一次隔离的 gather。两个逻辑名字映射到两块独立物理设备，每个单口与双口用相同方向、大小和总队列深度。先看是否逐字节通过、目标两侧哨兵完好、消费流能读取新数据、B 的源在首读前独占、A 的 SDK 物化计数为零。将端点选择的源、注册授权的 GPU 页和实际 WR 目的逐一对应，保留分配类型与 PCIe/UDMA 路径记录。校验后的显存读回是测试观察步骤；统计 A 端中转字节时单列这笔读回。短探针的总队列深度为 2，下面的性能轮另设经协商的深度。双口还要求**同一次操作**中两口都有成功的 WR、CQE 和有效字节，两路目的区间不交叠、并集等于子视图。把同一测量窗口内的成员计数与空载流量对比，独立核实两对 B TX/A RX 的映射和活动。`gpu-both.json` 给出应用侧证据。具备原生绑定时再将该次分配和 WR 等关联到现场原生 trace，详见下节。

| 观察 | 允许推进的工作 |
|---|---|
| 某端点无普通 DRAM 导出支持 | 记录主存插件缺项，另用下文的主存 WRITE 工具。GPU 导出能力若已就绪，继续两条 GPU 单路探针。 |
| 第二个设备 GPU 段注册/导入不成功 | 保留第一口已通过的证据及第二口失败阶段；继续第一口的完整 GPU 子视图、前缀、稀疏换入和性能矩阵。 |
| 同一分配两路均写对，但原生时序或真实成员口归因不足 | 记录已实测的双路功能，可继续采集诊断；“两个物理端口同时直写”标记待证。 |
| 同一分配、字节、终态与设备时间区间均有证据 | 在单口与双口分别重做总指南的 `field_campaign gate`；各拓扑通过后再做正式配对计时、故障恢复与优化。 |
| 数据、哨兵、路径计数或设备终态异常 | 保存具体 WR、子范围、设备和错误，完成在途写排空与端点对账后复现故障，再覆盖同一问题及相邻用例。 |

### 可选的端点错误与恢复验证

现场插件若提供专用测试会话的可控故障注入，先在双口健康轮通过后单独运行以下检查。让两路故意乱序完成；再让一条连接在接收下一笔 WRITE 前明确拒绝，检查已接受的 WR 均进入终态、错误传回调用方，下一轮独立请求能正常换入。若测试端点可以模拟完成通知迟到，记录超时后仍保留的租约、注册和目标视图，确认完成/排空后才解除占用。各次记录选中行、WR ID、CQE、窗口与回收计数，检查 GPU 哨兵和消费流。只有 CPU 注入或现场没有该接口时，保留开发机回归结果，在现场硬件故障一栏填“未测”。这类实验单独归档，正式 p99 使用正常路径。

### 区分双口写入与设备同时活动

同一进程/同一时钟上两条 WR 从提交到软件收割 CQE 的时间有交集，只能说明两条请求可能同时在途。收割批处理或线程晚醒可制造较长的软件观察区间。要报告硬件重叠，使用同一时基且误差已知的设备活动区间，关联到相同分配、目标子视图、这两条连接的具体 WRITE 和成功完成，重叠时长须大于时钟误差。A、B 各自的 monotonic 时间自启动起点不同。共同墙钟吞吐、两口字节上升、两个服务端进程起止相交可用于辅助定位。

将 A exporter 的本次子视图授权与 B owner 的源租约、WR 偏移、CQE 对回同一个 run，保存原始设备日志，生成离线检查需要的清单。只使用实际采集的设备活跃时间，缺时保留当轮可确认的观察层级。以下示例在 A 分析两个独立物理 UDMA 设备，`OWNER_EVIDENCE`、`OWNER_WR_LOG` 由现场端点提供。`DEVICE_ACTIVITY_LOG` 有可对应到 WR 的真实硬件活动记录时设置。设备日志的来源、时间误差和 schema 见[同一 GPU 分配的并行证据](rh2d-rail-overlap.md)。

```bash
trace=(--smoke "$PROBE_OUT/gpu-both.json" --evidence "${OWNER_EVIDENCE:?}"
       --owner-log "${OWNER_WR_LOG:?}" --require-distinct-devices)
if [[ -n ${DEVICE_ACTIVITY_LOG:-} ]]; then trace+=(--device-log "$DEVICE_ACTIVITY_LOG"); fi
rc=0
python -S -m onload_tests.rail_overlap "${trace[@]}" >"$PROBE_OUT/overlap.json" || rc=$?
cat "$PROBE_OUT/overlap.json"
case "$rc" in 0) ;; 77) echo "保留已证实的能力层级";; *) exit "$rc";; esac
```

`DEVICE_PAYLOAD_OVERLAP` 表示记录支持两个设备传输有效载荷的时间有交集。`OWNER_OUTSTANDING_OVERLAP` 或 `DUAL_PORT_GPU_DELIVERY` 分别保留软件在途或双口交付证据；按工具输出补实物证据，重复执行同一探针。若暂缺物理计数，可单独以 `rail_field --target gpu --single-gpu-view --endpoint-only` 诊断实际 allocator，上报功能结果。

### 无 DataSystem 设备 provider 时可先做什么

主存用 `urma_perftest write_bw`；独立 GPU 单路优先使用现场已授权的台架及其 `04_tests/test_methods.md` S1。源码中 A 的 `bar1_dmabuf.cu` 使用一块 CUDA VMM 分配，持有 DMA-BUF 及注册至远端排空，`holdraw` 分支读取 **argv[1] 的本地设备 EID 和 argv[2] 的模式**。A 的 `p2r3_server` 与 B 的 `ubgpu_urma_writer rwrite` 用 `UBGPU_URMA_DEV` 选择各自本机的设备；段长度、目标授权和连接均取本轮的实际导出值。复验每条独立路径时在对应设备建立新的有效注册和导入，并以 GPU 读回核对。归档命令里的地址、token 和旧设备编号留作私有日志，不复用。

独立工具的当前实现每次只持有一个该探针的设备注册和一个 writer 上下文。启动两份原版 GPU 探针会分配两块显存。若现场要在 provider 接线前完成原生双设备验证，可在专用测试适配中让一个 GPU 进程持有**同一分配和生命周期**，经两个设备各自获得授权并导入，分别提交区间不同、内容可区分的 WRITE，统一等待两路终态并在 GPU 检查全部字节与保护区。实际 allocator 尚不支持双注册时记录具体边界。原生验证通过后，再用 DataSystem 的真实 B 租约和 A 调用方 GPU 子视图重做探针及准入。两项结果分开归档。

## 通过短探针后测主存、GPU 和稀疏 onload 性能

下面在 A 的 onload_tests 根目录运行。先将结果目录放在测试区，使用新的 run。每个规模和模式各跑三次。脚本把总在途 WR 预算设为 16，单路配 16，双路各配 8，两种模式保持相同的工作负载并发数。`--total-depth` 要求每条实际连接都有足够的额度，协商深度不足会得到 BLOCKED。记录设备上限，如需降低总深度应对三个模式重跑整组。

```bash
set -euo pipefail
RUN=$(python -c 'import uuid; print(uuid.uuid4().hex)')
OUT="${RESULT_DIR:-$PWD/results}/$RUN"
mkdir -p "$OUT"

measure() {
  local target=$1 size=$2 topology=$3 rep=$4
  local tag="$target-$size-$topology-$rep" rc
  local -a links workload
  if [[ $target == onload ]]; then workload=(--require-sge); else workload=(--message-bytes "$size"); fi
  case "$topology" in
    first)  links=(--rail "$RAIL_0" --traffic-counter "$RX_0");;
    second) links=(--rail "$RAIL_1" --traffic-counter "$RX_1");;
    both)   links=(--rail "$RAIL_0" --traffic-counter "$RX_0" --rail "$RAIL_1" --traffic-counter "$RX_1");;
  esac
  if python -m onload_tests.rail_field --target "$target" --config "$A_CONFIG" \
      --owner-id "$B_WORKER_ID" --consumer-id "$A_WORKER_ID" --run-id "$RUN-$tag" \
      "${workload[@]}" --total-depth 16 --iterations 256 --warmup 8 --concurrency 2 \
      --counter-unit-bytes "$COUNTER_UNIT_BYTES" --min-traffic-bytes 1 "${links[@]}" \
      >"$OUT/$tag.json" 2>"$OUT/$tag.stderr"; then
    return 0
  else
    rc=$?
    cat "$OUT/$tag.json" >&2
    return "$rc"
  fi
}

for target in dram gpu onload; do
  sizes=(4096 65536 1048576 8388608)
  if [[ $target == onload ]]; then sizes=(sparse); fi
  for size in "${sizes[@]}"; do
    for rep in 1 2 3; do
      for topology in first second both; do
        measure "$target" "$size" "$topology" "$rep"
      done
    done
  done
done
```

`MEASURED` 表示该配置通过了驱动内的数据与计数断言。现场现有归档尚无通过验收的双物理设备 GPU 端点。缺少安装项、CUDA 目标或预检明确报告分配不受支持时输出 77（`BLOCKED`）。鉴权失败、错误配置、WR/CQE 错误、数据或计数断言失败均输出 1（`FAIL`）。遇到非零退出码时，脚本保留已完成的样本并停止。DRAM 目标若仅因 transport 未实现普通主机分配注册而受阻，可先按下一节跑主存对照，记录该限制，再单独执行 `gpu onload` 两阶段。GPU 单路径验证受阻时，双路径或 onload 的依赖项标记为待验。排空状态不明的失败需要由设备服务确认在途写已收回后再复用资源。

主存和 GPU 用例在 B 放置同一确定性对象，A 读取前核对对象位置。每次写入新填充的目标视图，前、后各保留 64 B 哨兵，逐字节核对有效区。GPU 用例经过生产 PageTransfer 和消费流。onload 用例调用已有 two_host 稀疏 attention benchmark，4 个源页、top-k=8、每行 144 个 float32，每页每平面取 1,152 B。它验证逐行数据、attention 和 A 的零载荷物化。开启 `--require-sge` 后，至少一个连接测量期的 `posted_sges` 必须大于 `posted_wrs`，证明至少一笔工作请求携带了多个源段。端点只支持单 SGE 时可另跑关闭此标志的路径对照，单列该能力缺失。多个 CQE 是否在一次 wait 中返回，需要从原生端点的完成批长度和 WR ID 记录核对。单路与双路的 bulk 测试都使用 B→A WRITE，不要把反向 READ 的带宽填入此表。

## 无设备读插件时的主存对照

独立主存网络基线可以直接使用两端系统自带的 B089 `/usr/bin/urma_perftest write_bw`。以下示例只针对两个可达的独立设备。两端先以 `write_bw --help` 核对现场版本，令 `DEV_0`、`DEV_1` 指向本机对应物理端口的设备名，`CTRL_PORT` 和后一端口取当前测试保留的 TCP 端口，`A_ADDR` 为 A 的控制面地址。先在 A 启动 receiver，再在 B 启动 sender。按 `first`、`second`、`both` 分别运行，确认每次接收端就绪后开始计时。A、B 选用相同的消息尺寸、总操作数和总队列深度。

```bash
# A 设置 ROLE=receiver，B 设置 ROLE=sender。每次两端设置相同的 MODE 和 SIZE。
(
  set -euo pipefail
  case "$MODE" in
    first) ids=(0);;
    second) ids=(1);;
    both) ids=(0 1);;
  esac
  devices=("$DEV_0" "$DEV_1")
  jobs=()
  opts=()
  if [[ $ROLE == sender ]]; then opts=(-S "$A_ADDR"); fi
  begin=$(python -c 'import time; print(time.monotonic_ns())')
  for i in "${ids[@]}"; do
    /usr/bin/urma_perftest write_bw -d "${devices[i]}" --ctp --tp_aware -p 0 \
      -P "$((CTRL_PORT+i))" -s "$SIZE" -n "$((131072/${#ids[@]}))" \
      -T "$((16/${#ids[@]}))" -N "${opts[@]}" >"$OUT/$ROLE-$MODE-$SIZE-$i.log" 2>&1 &
    jobs+=("$!")
  done
  ok=1
  for job in "${jobs[@]}"; do wait "$job" || ok=0; done
  end=$(python -c 'import time; print(time.monotonic_ns())')
  [[ $ok == 1 ]]
  if [[ $ROLE == sender ]]; then
    echo "payload_bytes=$((131072*SIZE)) command_wall_ns=$((end-begin))"
  fi
)
```

该网络基线的共同墙钟含建连和退出，应另记录两成员口同期 TX/RX、设备在途时间及各工具给出的稳定段。两个客户端各自的带宽不能直接相加。它可定位双口写主存是否扩展。GPU 分配授权、GPU 数据可见性和 DataSystem 租约仍由前面的用例验证。

## 交付结果

输出每个模式、尺寸和重复次数的原始 JSON，以及一张对照表。单口以两个独立结果中表现较好的一个为基准，保留较慢口的数据用于定位 NUMA 和拓扑差异。

| 目标 | 路径 | 页/行有效字节 | 总队列深度 | 每口 RX/TX 和 WR/SGE/CQE | 共同窗口有效 MiB/s | p50/p95/p99 µs | 正确性及端点证据 |
|---|---|---:|---:|---|---:|---|---|
| DRAM / GPU / onload | first / second / both | | | | | | |

仅在同一分配范围、同一时间窗内同时具备已授权硬件端点的 WR/CQE 记录、两个物理端口的活动及交付字节后给出“双路硬件传输通过”的结论。比较 `result.latency_us.p99` 和 `result.wall_useful_MiB_per_s`，后者含验证时间。每组列出三次 p99，避免平均成合并分位数。端口门槛 1 B 用于发现完全空闲的口，背景流量、bond 汇总口、同侧重复计数应独立排除。若归因仍不清晰，可在同一 UDMA 设备上验证双连接作为对照，区分增加队列数和增加物理链路的影响。若连续 GPU 写变快而稀疏 p99 上升，结合有效字节、每 WR 的 SGE 数、两条路径最慢 CQE 及每请求实际路径定位。将现场硬件配置、地址和原始日志留在测试区，只回传脱敏摘要。
