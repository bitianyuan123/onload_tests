# 现场 Agent 任务　R9 v8 之后的逐步写回、READ 长尾和异步回收

> 本页是 v9 历史任务，保留写回与故障复现实验。新一轮请使用 [v10 现场任务](r9-v10-field.md)和[多请求 READ 设计](r9-read-fusion.md)。

请优先继续执行 R9 v8 的原会话。直接在现场独立完成部署、验证、数据采集、瓶颈定位、修改代码、多轮复测、保留集复验及补丁归档。新会话也可以从本页开始。**本次必须复测写回与回收。** 已有 v8 的单口硬件结论，恢复成功后不重复全部穿刺。上一版任务仅用作恢复手册，本页的版本、优先级和验收条件优先。

独占测试双机，A 挂 GPU，B 是远端 owner。使用合成数据。除重启宿主机需事先确认外，常规部署、编译、服务停启、绑核、诊断、修复、复测、回滚均已授权，不要因某一项受阻停下等用户。遇到阻塞先记录最小反例，再独立推进其他路径。保留现场旧版本可恢复。只允许从远端拉取源码，禁止外传文件、上传日志、推送提交和发送补丁。所有原始数据、配置、凭据和改动留在本地。

## 一　先读事实，统一计时边界

读[设计与 API](r9-step-write.md)、[R9 v8 表格复核](r9-v8-return.md)、[Lab V9 复核](r9-lab-v9-evidence.md)、[私有 READ 协议](r9-private-decode-read.md)和[系统剖析手册](r9-v8-observe.md)。缺现场背景再查[旧任务的环境和工厂接入](r9-bar1-field.md)、[BAR1 目的区](r9-bar1-read.md)。

- 上轮表 09 的 pull-gpu / pull-host 为 79.49 / 72.18 token/s，steady 357.90 / 267.77，批 p95 63.32 / 15.80 ms。两个 READ 臂 sealed 差 4,608 B。single → joined 降低 p50，但 p95 从 16.34 升至 63.65 ms。必须把相位、来源、调用次数和 CPU/GPU 拆开。每次按真实指标名、单位、轮次记录，解释表 02 与 09 的 steady 差异，核对探针 session_read_ns 单位。
- g4d1 按页封存，允许本机尾页更早可见。CoW 和 step 每次更新都确认。前两轮约 295 ms 的页边界差和 293 ms 的 32 次追加总和没有共同分母。分别测 prefill 历史建立、稳态 decode、步末确认和最终关闭。所有策略都必须纳入全程含拆除吞吐，不能把后台服务时间从关键路径直接扣掉。
- 目标是同语义下改善稳态批 p95/p99、CPU/token、全程吞吐和内存峰值。性能不占优时保留反例、条件和可解释的瓶颈。不要把模拟 TPOT/TTFT 报成真实模型结果。

## 二　两端独立安装

以下命令在每台机器的同一 Bash 环境按段执行。ONLOAD_REPO 和 DS_REPO 使用现场两个已有仓库的绝对路径，RUN_ROOT 为新的绝对路径。需要时从 bitianyuan123/onload_tests 和 bitianyuan123/yuanrong-datasystem 克隆。先用 B089，另一版本使用新的目录、客户端环境和匹配的 Worker。禁止覆盖旧工作树。任何段失败都先诊断修复再续跑。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REPO:?}" "${DS_REPO:?}" "${RUN_ROOT:?}" "${URMA_INCLUDE_DIR:?}" "${URMA_LIBRARY:?}"
[[ "$RUN_ROOT" = /* ]]
mkdir -m 700 "$RUN_ROOT"
export PRIVATE="$RUN_ROOT/private" OUT="$RUN_ROOT/evidence"
mkdir "$PRIVATE" "$OUT"
code=54c49c9b13b4613ff7c17186cd517b88c4e2e92f
case "${DS_LINE:-b089}" in
  b089) ds=4db9395d3c56193adcc05c5fd1460defa4e2755d ;;
  mainline) ds=4fcd2cf66886ed9f211525fa6e62240fec6a81e8 ;;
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

复用 v8 的 B089 配套二进制、UB 驱动、GPU 驱动、官方注册接口、设备和 Worker 参数。两版 SDK 相对各自上轮只改 Python 协议及测试文档，可在隔离虚拟环境副本中替换同版本已安装的 yr/datasystem/hisparse.py，保留其余包与本地 DSO。检查上轮私有修改，有冲突先合并并记录差异。开发机测试用的内置 page_store 不能代替现场 SDK。A、B 两端重启本次任务相关进程并在进程内验证实际加载文件。新版无法部署时至少用对应源码和夹具验证协议，列出与硬件验证的差距。

```bash
python3 -B - "$RUN_ROOT/ds/python/yr/datasystem/hisparse.py" <<'PY'
import pathlib, sys
from yr.datasystem import hisparse as s
print(s.__file__)
assert pathlib.Path(s.__file__).read_bytes() == pathlib.Path(sys.argv[1]).read_bytes(), "verify merged private changes separately"
for k in ("begin_bound_write", "query_commits", "discard_batch", "bound_ref"):
    assert callable(getattr(s._PrivateStore, k))
PY
```

按[原任务第 1 节](r9-bar1-field.md)用本次 core 编译两端需要的 URMA 库及 A 端 CUDA/行引擎，不要执行旧版 checkout。保持当前主线的 vLLM 原生 pinned 对照。核对 Python、DSO、构建选项、Worker 开关、设备以及加载的 provider，全程保存现场私有 manifest。

```bash
cd "$RUN_ROOT/core"
cmake -S hisparse_onload/native -B "$RUN_ROOT/urma-native" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_URMA=ON -DBUILD_TESTING=OFF -DURMA_INCLUDE_DIR="$URMA_INCLUDE_DIR" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build "$RUN_ROOT/urma-native" --target hisparse_urma_writes -j2
export R9_URMA_LIB="$RUN_ROOT/urma-native/libhisparse_urma_writes.so" HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE_DIR"
cmake -S hisparse_onload/native -B "$RUN_ROOT/row-native" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_ROW_ENGINE=ON -DPython3_EXECUTABLE="$(command -v python3)"
cmake --build "$RUN_ROOT/row-native" -j2 --target _hisparse_rows _hisparse_read_plan hisparse_copy test_host_copy
ctest --test-dir "$RUN_ROOT/row-native" --output-on-failure
export PYTHONPATH="$RUN_ROOT/row-native:$PYTHONPATH"
bash onload_tests/compile_cuda.sh shared "$RUN_ROOT/hbm-native"
export HISPARSE_OPS_LIBRARY="$RUN_ROOT/hbm-native/libhisparse_copy.so"
export HISPARSE_READ_PLANNER=native HISPARSE_ROW_ENGINE=native HISPARSE_ROW_NATIVE_UNPACK=1
python3 -B -m pytest -q -rs onload_tests/test_{step_delta,private_retirement,pull_join_groups,read_segments,urma_pull,read_replay,private_read,async_seal,replay_lifecycle,seal_groups,read_extent_index,replay_targets}.py
HISPARSE_REPLAY_BATCH_INDEX=1 HISPARSE_RETIRE_BYTES=16384 HISPARSE_ASYNC_CLOSE_DEPTH=2 \
  python3 -B -m onload_tests.r9_private_loopback --steps 128 --join-read --delta-layers 2 --bound > "$PRIVATE/loop.jsonl"
```

## 三　重建 v8 通道与硬件门槛

1. 复用现场 sitev8 和 v8owner 的实际源码、会话管理、B 私有 ACL 和 A 持有方映射器，记录私有适配的摘要与 diff。上次 B 只有接口摘要，缺失时依照 open_private_owner、open_private_reader 和测试恢复。A/B 都运行新树。不要重打旧三份补丁。仅针对已验证的 provider，在 NativePullBinder 的 queue 参数中加入 `zero_length_read_cqe=True`，成功长度为零时计为计划字节。两端传给 open_private_owner / open_private_reader 的 limits 都加 `overlap_segments=True`，B 首轮设置 chunk_bytes 为系统页长，单层探针直接建立 ReadPoolImports 时也要同步。将这两个选项固定在现场 provider 的能力配置，纳入 provider_build 和证据指纹。分别保留严格模式拒绝测试。
2. 单口同名配对开始。复测 H2H、B WRITE 到 GPU、A READ 到主存、A READ 到 GPU。按原任务第 2 节跑 guarded、isolated、clustered 三类及 `--verify-bar1`。逐字节核对 B 真源、A 毒值哨兵、非默认流消费、独立 D2H。区分实报长度和 inferred_cqes / inferred_bytes。失败状态、错误 rail、重复、非零短完成必须隔离。注册重叠时确认有效对象范围不重叠、注册预算含重复部分、关闭后窗口和 ticket 为零。跨设备对和双独立口要分别有字节与错误计数证据。第二口不可用时继续单口主任务。
3. DS_BASE 沿用 v8 已验收的 B WRITE multirail 配置及 owner device_gather_limit，移除固定读策略、读插件和额外缓存。A_ID、B_ID 是本次实际 Worker。DS_PULL_GPU 和 DS_PULL_HOST 为只有 read_transport 的私有覆盖文件。固定 owner 为 B，ds-local 在 A。A/B 两端使用一致的 standard 完整性和 D1，B 的私有 reader 在构造时也要启用 D1。按现场真实加载的代码生成 MANIFEST 和 EVIDENCE_KEY。持有方工厂按需传 GPU_TARGET_FACTORY。
4. 先核实 DS 小对象具备只读 SHM 映射，检查小于单页、跨页、共享映射、分片两类。若小对象仅能以内联副本返回，记录阈值，复验 G=2/4/8 和更宽真实布局。禁止把 A 或 B 额外拷贝记为零拷贝，禁止把 B WRITE 回退记为 A READ。按 plan.read_capacity 和上限设置双方 max_entries、max_segments、max_bytes、max_registered_bytes、SDK 窗口和 reserve，留出在途退役、对齐、并发读和注册重叠预算。

## 四　按顺序执行对照

先执行下面的定义。每次重新运行使用新标签。返回 75 时检查 field_budget。仅可恢复签名完整且还未计时的验证任务，已有计时任务需另建标签重做。诊断开关只在子 shell 打开。

```bash
cd "$RUN_ROOT/core"
: "${DS_BASE:?}" "${A_ID:?}" "${B_ID:?}" "${MANIFEST:?}" "${EVIDENCE_KEY:?}" "${DS_PULL_GPU:?}" "${DS_PULL_HOST:?}"
export PRIVATE="$RUN_ROOT/private"
export R9_SHARED="$PRIVATE/shared-seal.json"
printf '%s\n' '{"env":{"HISPARSE_READ_POLICY":3,"HISPARSE_INTEGRITY_MODE":1,"HISPARSE_NATIVE_NX_BATCH":0}}' > "$R9_SHARED"
python3 -B - "$PRIVATE" "$DS_PULL_GPU" "${DS_PULL_HOST:-}" <<'PY'
import json, sys
from pathlib import Path
for name, filename in zip(("gpu", "host"), sys.argv[2:]):
    if not filename:
        continue
    spec = json.loads(Path(filename).read_text())["read_transport"]
    assert spec.get("foreground", "read") == "read"
    spec.setdefault("options", {})["private_decode"] = True
    with (Path(sys.argv[1]) / ("decode-" + name + ".json")).open("x") as out:
        json.dump({"read_transport": spec}, out)
PY
export HISPARSE_REPLAY_BATCH_INDEX=1 HISPARSE_REPLAY_GC_POLICY=0
unset HISPARSE_PULL_JOIN_REQUESTS HISPARSE_DELTA_LAYERS HISPARSE_DELTA_BOUND HISPARSE_DELTA_PREPARE_STEP
unset HISPARSE_REPLAY_GC_TRACE HISPARSE_READ_TIMING
printf '%s\n' '{"requests":4,"max_active":2,"batch_size":2,"context_rows":64,"layers":2,"heads":4,"page_rows":8,"steps":16,"decode_writeback":true,"cache_warmup_steps":2,"pattern":"window","locality_rows":16}' > "$PRIVATE/tiny.json"
printf '%s\n' '{"requests":8,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":917}' > "$PRIVATE/sweep.json"
printf '%s\n' '{"requests":40,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":4807}' > "$PRIVATE/holdout.json"

run_step() {
  local tag=$1 routes=$2 shape=$3 work=$4 policy=$5 repeats=$6 budget=$7
  shift 7
  local grid="$PRIVATE/grid-$tag" trial="$RUN_ROOT/$tag"
  local route=(--pull-gpu-config "$PRIVATE/decode-gpu.json")
  if [[ "$routes" == full ]]; then route+=(--pull-host-config "$PRIVATE/decode-host.json"); fi
  if [[ -n "${GPU_TARGET_FACTORY:-}" ]]; then route+=(--gpu-target-factory "$GPU_TARGET_FACTORY"); fi
  python3 -B -m onload_tests.r9_step_grid --case "$shape" --join-requests "${JOIN_LIMIT:-0}" --shared-policy "$R9_SHARED" \
    --workload "$work" --out "$grid" || return $?
  local opts=(--case "$shape" --workload "$work" --group strategy --read-matrix "$routes"
    --rounds "$repeats" --policies "$grid/$policy.json" "$@")
  python3 -B -m onload_tests.residency_matched plan "${opts[@]}" > "$PRIVATE/$tag-plan.json" || return $?
  python3 -B -c 'import json,sys; p=json.load(open(sys.argv[1])); print(p["arms"],p["read_capacity"])' "$PRIVATE/$tag-plan.json"
  local launch=(python3 -B -m onload_tests.residency_matched run "${opts[@]}" --out "$trial"
    --config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID" "${route[@]}"
    --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY")
  local rc=0
  "${launch[@]}" --budget-seconds "$budget" > "$PRIVATE/$tag-review.json" 2> "$PRIVATE/$tag-progress.log" || rc=$?
  if ((rc == 75)); then
    python3 -B -m onload_tests.field_budget "$trial" > "$PRIVATE/$tag-budget.json"
    if tail -n 1 "$PRIVATE/$tag-progress.log" | grep -Eq '"resumable":[[:space:]]*true'; then
      "${launch[@]}" --budget-seconds "$((budget*3))" --resume > "$PRIVATE/$tag-resumed.json" 2> "$PRIVATE/$tag-resumed.log" || return $?
    else
      return 75
    fi
  elif ((rc)); then
    tail -n 12 "$PRIVATE/$tag-progress.log" >&2
    return "$rc"
  fi
  python3 -B -m onload_tests.residency_matched compare --group strategy --out "$trial" \
    --trial-rows > "$PRIVATE/$tag-rows.jsonl" || return $?
  python3 -B -m onload_tests.field_budget "$trial" > "$PRIVATE/$tag-budget.json"
}

```

### 4.1　必须先过的最小闭环

```bash
unset JOIN_LIMIT
run_step tiny-page direct screen "$PRIVATE/tiny.json" page 1 600 --join-read
run_step tiny-row direct screen "$PRIVATE/tiny.json" row 1 900 --join-read
run_step tiny-close full screen "$PRIVATE/tiny.json" close 1 1200 --join-read
python3 -B -m onload_tests.r9_step_grid --workload "$PRIVATE/tiny.json" --shared-policy "$R9_SHARED" --out "$PRIVATE/cow"
for name in cow cow-retire; do
  python3 -B -m onload_tests.residency_matrix run --case screen --arms staged --rounds 1 \
    --workload "$PRIVATE/tiny.json" --policies "$PRIVATE/cow/$name.json" --config "$DS_BASE" \
    --consumer-id "$A_ID" --owner-id "$B_ID" --deployment-manifest "$MANIFEST" \
    --evidence-key-file "$EVIDENCE_KEY" --out "$RUN_ROOT/$name" --budget-seconds 900 > "$PRIVATE/$name.json"
done
```

要求所有 check 轮逐行和 attention 一致。tiny 的 4 请求 × 2 层 × 16 步共 128 次层级追加，逻辑宽 512 B，净新增 65,536 B。row 128 个对象，close 64 个。两者均 64 次请求步确认、32 个批确认。末步也必须验证。校验 t 只能读小于 t 的增量，下一步能读最新行，每个分片的大小和摘要正确。新路径无旧页读取、无私有尾页、确认字节等于新增字节。沿用 V8 插件时另看 B 端 record_get_calls，绑定组只允许历史查记录。READ 的 pull_write_prepared_objects 等于 decode_commits，demand prepare、fallback、未确认 CQE、活跃票据、泄漏窗口与 quarantine 在成功轮全部为零。g4d1 另列私有尾页、封页来源量和未封余量。CoW 同步对异步只变退役，分别统计旧页回读、删除 RPC、backpressure、inline 回退、提交和清空成本。

复测[SDK 测试](https://github.com/bitianyuan123/yuanrong-datasystem/blob/4db9395d3c56193adcc05c5fd1460defa4e2755d/tests/python/test_hisparse.py)中的提交和销毁异常。在现场隔离的合成会话定向注入 ACK 丢失、部分 NX 成功、错误 owner、错误摘要、逻辑号复用、授权超时、关闭前有读者、队列饱和、删除部分失败、未完成 DMA、请求取消及跨请求交替退役。能确认的已提交项不得重复写，失败步不得发布。未知 DMA 只能隔离，确认排空后才可拆注册和销毁凭据。验证注入不污染正式进程。两版 SDK 都做可执行部分。

### 4.2　缩短筛选，分清单项收益

```bash
for profile in pipe grant group bound close nx publish page-close; do
  run_step "short-$profile" direct screen "$PRIVATE/tiny.json" "$profile" 1 900 --join-read
done
run_step page-alone direct screen "$PRIVATE/sweep.json" page 1 1800
JOIN_LIMIT=2 run_step page-two direct screen "$PRIVATE/sweep.json" page 1 1800 --join-read
run_step page-all full screen "$PRIVATE/sweep.json" page 1 3000 --join-read --five
```

- row 对 pipe 只改深度 1→2。pipe 对 grant 只改分组授权为步尾合并，比较 prepare RPC 与末层等待。pipe 对 group 只改跨层打包。group 对 bound 只改提交协议。bound 对 close 只改请求级异步退役。close 对 nx 考查并发 NX。publish 同时变更历史并发与分层，若有收益，拆成两个单变量再验。page 与 page-close 检查退役对旧语义的影响。
- 路径按同策略比较，full 包含 staged、packed、pull-host、required 和 pull-gpu，加 --five 同时覆盖 HBM、vLLM 原生 pinned、ds-local。另对首选逐步确认方案重复三种 join 宽度及八臂。对照时同时检查 trace_id、batch_schedule_id、历史/增量 sealed 来源、所选行、真实性能路径、owner、有效字节、实际对象和提交水位。相同 selected、不同 sealed 只能说明整体方案差异。
- 逐步扩大逻辑行宽、层数、并发和工作集。至少覆盖 1/2/4/8 请求，1/2/4/8 层及 40 层短程，G=1/2/4/8，连续窗口、热点、随机、不同 topk/miss、跨页分散、split-kv 和 padded。先核对 ReplaySpec 支持的模式，非线性布局去掉原生 pinned 或单列代理。按真实逻辑行和压缩频率复现 C4，禁止用普通 MHA 改名冒充 C4。10 GiB 级容量场景先查 A 主存、B 池、元数据、注册与 BAR1 余量，再做小批本机 pinned 和池化大并发的同 SLO 对照，保持总请求数与到达轨迹相同。
- 每个阶段优先使用一次 check、一轮短筛。不要反复重建同版本环境，避免按所有维度做笛卡尔积。小样本淘汰不安全、有明确退化或预算不可行的候选，留存原因。直通受阻仍继续 staged、CoW、增量提交和退役优化。筛选不得给出 p99 排名。

## 五　对慢批做归因，动手优化，再复测

按下述方法跑独立诊断轮。代码热路径保留开关，正式性能轮关闭系统跟踪、逐层日志与详细诊断。每次重新开始使用新标签。若 close 未通过，先用已通过的 step 策略定位。

```bash
(
  export HISPARSE_REPLAY_GC_TRACE=1 HISPARSE_READ_TIMING=1
  run_step diag-step full screen "$PRIVATE/sweep.json" close 1 3000 --join-read --diagnostic --system-interval-ms 50
)
for arm in staged packed pull-host required pull-gpu; do
  trial="$RUN_ROOT/diag-step/r1-$arm"
  python3 -BS -m onload_tests.r9_step_profile --result "$trial.json" --trace "$trial.jsonl" > "$PRIVATE/step-$arm.json"
  python3 -BS -m onload_tests.r9_gc --result "$trial.json" --trace "$trial.jsonl" --slow-us 1000 > "$PRIVATE/gc-$arm.json"
  case "$arm" in
    pull-*) python3 -BS -m onload_tests.r9_read_profile --result "$trial.json" --trace "$trial.jsonl" > "$PRIVATE/read-$arm.json" ;;
  esac
done
```

1. 以 run、批号、请求步、层、单调时钟对齐。每批总时间拆 planning、onload、attention、writeback、其他。writeback 内拆 pack/enqueue、等 future、集中 prepare、安装。后台拆队列、D2H event 等待、租约、摘要、intent、NX、确认、B 位置和 lease、注册、授权、回收。分开报告独立耗时与交叠区间。commit_while_onload_ns 是同机时间交集。D2H 等待不代表 GPU 复制本身时长，另用 CUDA event 与 NVTX 验证 stream wait、copy、index 和 consumer。跨机时钟不同步时按关联号和各自持续时间对照。
2. 必须另跑 page 的诊断轮，按步号对 page_rows 取模分层，分离首步、封页前后、非封页、准入退出、稳态换批和最终 drain。用 `python3 -BS tools/r9_batch_tail.py "$RUN_ROOT/page-all/r1-pull-gpu.json"` 复算批间隔，再用 r9_gc、r9_read_profile 分析诊断轮，step 专用分析器只用于增量组。取最慢批、相同相位正常批和随机普通批，比较 p50/p95/p99、wr/post、SGE/WR、推定完成、空轮询、CQE/批、门铃、可见性、ticket、绑定重用、实际 H2D/CPU 拷贝量与端口字节。无法量到的指标标明未知。
3. 执行[系统剖析手册](r9-v8-observe.md)的 perf stat、record、report、annotate、Arm SPE、BPF 和独立 ftrace 操作。在真实活跃窗口按 PID/TID 覆盖 A 提交、写入、退役、A/B Worker、B owner 和中断核。按线程采集 user/kernel CPU、IPC、频率、cache/TLB miss、缺页、NUMA、迁核、上下文切换。将 futex 等待栈和唤醒者对应到 Condition、任务队列、GIL、RPC、CUDA 同步或 SDK guard。保留 runqueue p95/p99、off-CPU 栈和 syscall 分布。按 build-id 下钻至函数、指令和访存类型，记录样本分母、复用率和丢失。SPE 不可用时标记原因，以可用 PMU 和符号采样补充。不能用平均 IPC 证明没有调度或访存瓶颈。独立对照同 NUMA 绑核、提交与回收分核、IRQ 避让、默认调度，保持 CPU 配额相同。
4. 按证据优先处理最大可消除等待。完成至少三轮不同瓶颈的判断、反证、实现与复测，若早收敛则提供剩余上界和停止理由。每轮只保留一个主要变量，记录假设、反例、代码补丁、异常与恢复测试、成对结果和回滚点。可改共享算子、SDK、Worker 和私有 provider。优先检查 B 授权/本地 lease 重复、历史并行、慢组阻塞、关闭等待和 CPU 核竞争。原先仅把 post_chain 放大到 16 没有实质增益，先确认实际链长、队列信用及瓶颈。拒绝以关闭校验、漏写、延迟可见、未清空后台或牺牲另一端 CPU 来换取收益。

## 六　决选和交付

候选冻结前先做 A/A 噪声基线。至少 5 对独立进程试验，交替 AB/BA 或随机顺序。以整轮为重采样单位报告差值、比值及区间，逐轮保留异常和排除原因。每轮至少 256 个独立稳态批才使用批 p99，决选宜超过 1,000 个，禁止用同一批多个请求复制样本数。先用训练轨迹，冻结后仅一次打开保留集。下面两个 5 轮汇总只用于保留集复验，不能替代前面的交替配对。决选示例中 BASELINE 和 WINNER 换成本轮真实同语义策略。两者用相同 JOIN_LIMIT 和 join 选项，若要测 join 本身则单独配对。若最优涉及新代码，先在干净工作树重放补丁。

```bash
: "${BASELINE:?}" "${WINNER:?}"
run_step reserve-before full origin "$PRIVATE/holdout.json" "$BASELINE" 5 14400 --join-read --five
run_step reserve-after full origin "$PRIVATE/holdout.json" "$WINNER" 5 14400 --join-read --five
```

逐轮给出总体、含 teardown、decode 活跃和 steady token/s，稳态批、ITL、onload、writeback 分位，TTFT proxy、TPOT proxy、CPU/token、峰值内存、WR/SGE/CQE、增量读写放大、注册峰值、队列与回收。正确性、授权及回收全通过，收益超过噪声且主要指标无显著回退才保留。若吞吐与尾延迟相反，同时给出两个适用范围和阈值。每个版本分别结论。

现场最终目录只留 UTF-8 文本，最多 50 个文件，每文件最多 5,000 行，每行最多 16 KiB。禁止二进制、压缩包、perf.data、原始 trace、地址、设备唯一标识、IP、密钥、实际私有路径、用户数据。不要联网上传或推送。原始文件只保存在现场私有目录。交付保留运行方式、版本与配置摘要、覆盖和缺口、逐轮表、近似原始的脱敏慢样本与匹配正常样本、直方图及分母、失败反例、过程、补丁和重放校验。文本补丁超限按完整提交或文件拆开。交付前自动核对格式、实际行数、补丁顺序、干净树可重放性与回归。最后汇报实测、推断、尚未验证项，以及下一轮优先级。不要停在建议列表。
