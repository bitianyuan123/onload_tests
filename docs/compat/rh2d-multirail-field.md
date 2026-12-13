# 给双机测试 agent 的执行任务

2026-12-13 的迭代增加了控制请求合并 A/B 和物理计数缺失时的功能诊断。复测时两份指南配合使用。[本轮现场任务](rh2d-field-20261213.md)

请在现场 A（GPU、消费端）和 B（池节点、源端）验证同方向的单口与双口 WRITE。依次交付主存、GPU 和稀疏 attention 三组对照。每组分别给出只用第一口、只用第二口、两口同时工作的数据。使用现场批准的 DataSystem 测试实例和独立命名空间。请保留每次运行的原始结果。若某条路径无法导入分配，写明失败的设备、阶段和版本。

使用合成 KV 在单卡上复验每行结果。测量输出中的 onload p99 是一次合成 decode 操作取回所选 K、V 并完成一层 attention 的延迟。[多连接实现、版本与安装接口](../hisparse-rh2d-multirail.md) · [B089 的多端口选路和历史证据](../hisparse-rh2d-multiport.md) · [双机测试配置](field-agent-prompt.md)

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

## 顺序执行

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

仅在同一分配范围、同一时间窗内同时具备已授权硬件端点的 WR/CQE 记录、两个物理端口的活动及交付字节后给出“双路硬件传输通过”的结论。比较 `result.latency_us.p99` 和 `result.wall_useful_MiB_per_s`，后者含验证时间。每组列出三次 p99，避免平均成合并分位数。端口门槛 1 B 用于发现完全空闲的口，背景流量、bond 汇总口、同侧重复计数应独立排除。若连续 GPU 写变快而稀疏 p99 上升，结合有效字节、每 WR 的 SGE 数、两条路径最慢 CQE 及每请求实际路径定位。将现场硬件配置、地址和原始日志留在测试区，只回传脱敏摘要。
