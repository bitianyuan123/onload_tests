# R9 v13 现场任务 ｜独立验证 DS 原生 READ，保留 RH2D 研究对照

你负责两台独占主机的构建、部署、核验、性能对比、故障分析和本地迭代。可以沿用掌握 UB、BAR1 和现场 provider 的原会话。新会话从这里开始。授权范围内的配置、任务服务重启、编译、追踪、修改和复验自行完成，只有宿主机重启先征得用户同意。禁止上传、推送或向外传输现场文件。多条路线独立推进。缺少硬件、权限、认证或出现无法证明完成的 DMA 时，隔离相应路线并保留证据，继续不依赖它的项目。

## 1　先确定验收对象

阅读 [v13 设计](r9-v13-design.md)、[上游边界](r9-upstream-boundaries.md)、[UB 与 RH2D 环境](rh2d-environment.md)、[BAR1](r9-bar1-read.md)、[上轮现场任务](r9-v12-field.md)、[v11 现场复核](r9-v11-return.md)和[系统诊断](r9-v8-observe.md)。

A 挂 GPU，B 持有远端 KV。本轮验证 DS 自己能否管理单边 READ 的授权和回收。重点对照同一对 DS Worker 上的普通 packed、Worker 按需 READ、Worker 准入预授权 READ。前者可能是 B WRITE 或其他实际后端，须查传输计数。后两者由 A Worker 读回主存，仍有本地 Get 和 payload 返回。全热批次目标是没有同步 QueryMeta 及 A→B 取数控制 RPC。另做 A 主动 READ 直达 GPU、B WRITE 直达 GPU 与 A 客户端 READ 到双注册主存的原研究路线回归。不能混称同一种 READ。

## 2　版本、环境和构建

两端使用同一提交，每个软件版本独立工作目录。先验证 B089。下列 Bash 变量取现场路径，ONLOAD_REPO 指向 bitianyuan123/onload_tests，DS_REPO 指向 bitianyuan123/yuanrong-datasystem，RUN_ROOT 为新的绝对路径。若已有本地源码未推送，保留原目录及补丁。从旧现场工作树导入 provider 需单独记录版本和差异。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REPO:?}" "${DS_REPO:?}" "${RUN_ROOT:?}"
[[ "$RUN_ROOT" = /* ]]
mkdir -m 700 "$RUN_ROOT"
export PRIVATE="$RUN_ROOT/private" OUT="$RUN_ROOT/evidence"
mkdir "$PRIVATE" "$OUT"
code=cc783f15b2cfe9025a234ba151cf60dc8deba4bf
case "${DS_LINE:-b089}" in
  b089) ds=1c379690e04a79d8c802fab7baac2859c5880797 ;;
  mainline) ds=35c6422f075d48afc3006b3936ea0a8022f41780 ;;
  *) exit 2 ;;
esac
checkout_r9() {
  local repo=$1 branch=$2 rev=$3 dst=$4 remote=${REMOTE:-bty}
  git -C "$repo" remote get-url "$remote" >/dev/null 2>&1 || remote=origin
  git -C "$repo" fetch --no-tags "$remote" "refs/heads/$branch"
  git -C "$repo" merge-base --is-ancestor "$rev" FETCH_HEAD
  git -C "$repo" worktree add --detach "$dst" "$rev"
  test "$(git -C "$dst" rev-parse HEAD)" = "$rev"
}
checkout_r9 "$ONLOAD_REPO" codex/hisparse-r9-compat "$code" "$RUN_ROOT/core"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
checkout_r9 "$DS_REPO" "codex/hisparse-r9-compat-${DS_LINE:-b089}" "$ds" "$RUN_ROOT/ds"
cd "$RUN_ROOT/core"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

1. 检查磁盘、IPC、memlock、日志余量、NUMA、CPU 集、PCIe 协商速率、GPU 驱动、UB 栈、EID、独立 UDMA 与 bonding。沿用已验证的内核和软件栈。按对应 DS 的构建流程重新生成协议、编译安装 Worker、原生客户端、Python 扩展和 SDK。核对运行进程、DSO build ID 和实际 import 文件，不能复用旧 Worker 配新 Python。共享算子、原生队列及 GPU 环境按 v12 第二节后半段构建，跳过旧版本 checkout。运行 [开发机验证记录](r9-v13-design.md) 中的目标测试。
2. 先确认旧模式默认配置可用。随后停止本试验独立 owner 控制服务，记录去标识化进程和监听端口类别。任何现场辅助服务都要说明是否参与授权。DS Worker B 及其原生服务端点必须保留。以 DS 匹配的系统 AK/SK 和租户认证启动。较新线还需确认 WorkerWorkerOC 的 BRPC 鉴权代理已注册。禁止通过关闭检查或外发全池注册描述符“修通”协议。
3. 两端启用 URMA、`--urma_register_whole_arena=true`、`--hisparse_worker_read_lease_bytes=536870912`、`--hisparse_worker_read_lease_entries=8192`。这是试验起点，先核对实际 SHM 余量，必要时同比缩小负载。诊断用 `--hisparse_owner_hint_trace=true`，第一次禁用普通 owner hints，第二次沿用最优 hints 配置。主计时关闭 trace。采集系统密钥开关状态即可，绝不输出密钥。
4. A 侧 DS_JSON 使用独立的原生配置文件，含 local、owner、namespace、window_bytes 和现场认证来源。B 为固定写入端点，A 为消费端点。建议 window_bytes 64 MiB 起，durable=false、rh2d_mode=staged。删除其中的 read_transport、rh2d_provider、rh2d_multirail、host_cache、row_cache、worker_read、packed_intervals 和固定读策略，后续由测试设置。A_ID、B_ID 使用目录实际返回的 Worker 身份。按 `onload_tests/replay_evidence.py` 当前字段准备 MANIFEST、EVIDENCE_KEY，记录真实版本、配置和实际加载组件，区分设备 provider 未使用与资料缺失。

## 3　无 GPU 协议与故障门槛

在 A 上执行。A_INFO 为 A Worker 当前 INFO 文件。未提供日志时可以先执行无关联诊断的探针，但缺失日志的轮次不能确认授权复用。一次只运行一个关联诊断。

```bash
: "${DS_JSON:?}" "${A_ID:?}" "${B_ID:?}" "${A_INFO:?}"
export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0
unset HISPARSE_WORKER_READ HISPARSE_WORKER_PREPARE HISPARSE_READ_TIMING HISPARSE_REPLAY_GC_TRACE
unset HISPARSE_APPEND_MODE HISPARSE_APPEND_WORKERS HISPARSE_READ_ISSUER
probe=(--config "$DS_JSON" --owner-id "$B_ID" --consumer-id "$A_ID" --warmup 4 --iterations 128)
python3 -B -m onload_tests.r9_worker_probe "${probe[@]}" --worker-log "$A_INFO" --output "$PRIVATE/demand.json"
python3 -B -m onload_tests.r9_worker_probe "${probe[@]}" --preauthorize --worker-log "$A_INFO" --output "$PRIVATE/prepare.json"
```

- 两个 36,864 B 的 data3 对象，反序非对齐首批 86 B，稳态每批六个 576 B 区间、3,456 B，再读两整页、退役并重新获取最后一字节。核对 135 个 READ，预授权独立发生。按需首批 acquired=2，预授权先有 worker_prepare 的两键授权，随后首批 acquired=0。两组稳态和整页都应 acquired=0，退役后重取为 1。五次检查 B 独占副本，窗口清零、对象已清理。返回 77 表示缺少能力，返回 1 表示失败。旧配置日志格式不匹配要修正解析并补测试，不能取消证据检查。
- 用同一批次 trace 关联 A 的 `HiSparse packed` 中 cold、hits、owners、query_ns，`HiSparse worker_read` 中 acquired、events、grant_us、alloc_us、elapsed_us，B 的服务入口、pin/release 计数与端口字节。数据面无 B CPU 处理不代表没有 UB 数据。目录与 B 侧缺少计数时先补诊断，再作零 RPC 结论。
- 隔离命名空间验证旧 SDK、新旧 A/B、默认关闭、缺少系统认证、租户不匹配、非远端来源、重叠和越界、混合键部分失败、重复退役、退役回执丢失、两客户端共享同一页、超过额度及有界逐出。客户端失联验证 RefreshMeta 退役。测试连接换代、取消、未知完成和停流，证明旧地址不会被复用。A Worker 自身丢失可能留下 B 孤立固定，记录残留和处置，不将超时当作排空。故障后在独立干净实例继续性能轮。

## 4　GPU 持续 decode 配对

三组均使用相同 seed、布局、缺行、并行、写回、作用域合批、完整性及 packed singleton。这里 staged 臂也开启 packed，作为原生普通 packed 对照。packed 臂在 aa 组重复基线，在 demand/prepare 组开启新能力。必须按策略和回执解释标签。先做 screen，证据通过后才做 origin。命令使用 fresh 的 PRIVATE 目录。

```bash
: "${MANIFEST:?}" "${EVIDENCE_KEY:?}" "${HISPARSE_OPS_LIBRARY:?}"
python3 -B - "$PRIVATE" <<'PY'
import json, sys
from pathlib import Path
out = Path(sys.argv[1])
base = dict(HISPARSE_PACKED_INTERVALS=1, HISPARSE_PACKED_SINGLETONS=1,
            HISPARSE_INTEGRITY_MODE=1, HISPARSE_READ_POLICY=3,
            HISPARSE_BATCH_ACQUIRE=1, HISPARSE_SCOPED_READS=1,
            HISPARSE_PRIVATE_TAIL_BYTES=65536)
for name in ("aa", "demand", "prepare"):
    other = dict(base)
    if name != "aa":
        other.update(HISPARSE_WORKER_READ=1, HISPARSE_WORKER_PREPARE=int(name == "prepare"))
    with (out / (name + "-policy.json")).open("x") as f:
        json.dump({"staged": {"env": base}, "packed": {"env": other}}, f)
for case, count, steps, warm in [("screen", 4, 20, 4), ("origin", 16, 128, 8)]:
    with (out / (case + "-work.json")).open("x") as f:
        json.dump(dict(requests=count, steps=steps, cache_warmup_steps=warm, decode_writeback=True,
                       batch_size=4, max_active=4, layers=4, page_rows=16, context_rows=512,
                       heads=2, head_dim=32, hot_rows=16, topk=8, seed=2026), f)
PY
compare_worker() {
  local trial=$1 shape=$2 name=$3 rounds=$4
  shift 4
  local opts=(--arms staged,packed --case "$shape" --rounds "$rounds"
    --workload "$PRIVATE/$shape-work.json" --policies "$PRIVATE/$name-policy.json" "$@")
  python3 -B -m onload_tests.residency_matrix plan "${opts[@]}" > "$PRIVATE/$trial-plan.json"
  python3 -B -m onload_tests.residency_matrix run "${opts[@]}" \
    --config "$DS_JSON" --owner-id "$B_ID" --consumer-id "$A_ID" \
    --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY" \
    --out "$PRIVATE/$trial" > "$PRIVATE/$trial-result.json"
  python3 -B -m onload_tests.residency_matrix compare --out "$PRIVATE/$trial" > "$PRIVATE/$trial-review.json"
}
compare_worker diagnostic screen prepare 1 --diagnostic --system-interval-ms 100
```

关闭详细日志和系统剖析，重启对应任务服务后重新记录部署清单。逐项运行以下命令，若某项失效先排查后单独复跑，输出目录取新名字。

```bash
for name in aa demand prepare; do compare_worker "short-$name" screen "$name" 1; done
for name in aa demand prepare; do compare_worker "paired-$name" origin "$name" 3; done
```

1. 正确性轮核对输出、每层真实 miss、同一步补齐、每步新增行及最后一行、跨请求隔离、作用域回收。检查 read_capabilities.read_authority、worker_read_confirmed、prepared_keys、evictions、released_keys、live_keys、retiring、inflight 和真实发送字节。拒绝隐藏回退。诊断轮、性能轮和故障轮分开。
2. 先做 A/A 判断噪声。screen 只用于筛选，origin 单独报告稳态 ITL、层级 onload、attention、writeback、退役和端到端吞吐。计入准备、排空、发布与回收。样本不足 256 时不下对应 p99 结论。TTFT proxy 和合成 TPOT 不当作模型指标。
3. 分别改变 batch、并发、请求 KV、页行数、split-kv/linear/padded、热点、重复源、真实 miss 和每对象区间数。用 `tail_bytes ≥ max_active × layers × page_bytes` 重算窗口并核对物理预算。每次只改一个因素。通过后加入跨层写回、选区缓存、异步退役及原有最优参数。检查全热、混合、冷批以及缩小 A DRAM 后降低并发的 pinned 对照，避免只看单行命中率。
4. 重启独立设备实验环境，保留同一版软件，开启现场 provider。按 [v12 第三、四节](r9-v12-field.md) 的通道验证、4.1、4.3、4.5 复测 pull-host、pull-gpu、required 和 hbm/pinned/ds-local。需要追加写回时单独执行 4.2，区分逐步提交与请求私有可见性。使用单独 DS_BASE、设备配置和新输出目录，不在这些配置里传 worker_read，不重置本轮代码版本。来源租约、BAR1 有界映射、目标事件和 GPU 可见性必须可追溯，记录单口及多口的独立设备计数。相同写协议、选择、环境和负载才允许横向比较。

## 5　归因、优化和交付

按 [v12 第五、六节](r9-v12-field.md) 执行多轮本地优化和保留集验收。先拆开准入、目录、B pin、A 本地 Get、SHM 分配、READ 投递、CQ、响应、解包、H2D、attention、追加及最终退役。用统一批次 ID 对齐 A/B 和 CUDA event，不能相加重叠耗时或直接相减两机未校准的时钟。分开观测 perf stat/record 的周期、指令、cache miss 和函数热点，SPE 的访存位置，BPF/ftrace 的 futex、系统调用、唤醒、off-CPU、迁核、中断及 NUMA。权限不足要明确缺少什么，避免把 futex 全归因于 RPC。记录剖析扰动。

先按贡献和可优化上限排序。目录重复优先查预授权覆盖、配额与版本。热批已免远端 RPC 而 A CPU 高时，检查本地 payload、分配、连接和 Jetty 申请次数，比较目标复用及 WR list 与 SGE 分别带来的收益。慢层同时出现在全 HBM 时检查公共提交、调度及 GPU 队列。写回占比高时独立验证分组、流水和退出排空，不得改变可见性伪造加速。每轮保留基线、假设、反证、最小补丁、回归和同负载独立配对。能复现且无明显退化才更新基线。无收益记录并回退。最后从干净基线重放补丁并复验未参与调优的负载。

全部原始数据只保存在现场受控目录。最终只在本机整理脱敏 UTF-8 文本，合计不超过 50 个文件，每文件不超过 5000 行、每行不超过 16 KiB。禁止包含可执行文件、perf.data、二进制转码、地址、原始配置、令牌、凭据、真实标识及业务样本。按版本、参数摘要、run ID、事件相对时间、批次及校验摘要串联证据。保留各轮原始分位输入的代表样本和尾部样本、摘要统计、负结果、跳过项、命令、可重放文本补丁和复验状态。不向外发送文件，不向远端仓库推送现场内容。
