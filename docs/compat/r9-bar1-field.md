# 现场 Agent 接续任务 · r9-seal 已归档，开始 r9-bar1

请继续原现场会话并直接执行。本轮替代旧版 `r9-bar1-field-prompt.md`，无需重跑 `r9-seal-field-prompt.md`。封页测试已结束，R9 的 A 主动 READ 尚未开测。确认上一轮的 GPU 消费、DMA、连接、排队写入和读租约排空，保存可回退环境，另建工作树和结果目录。不要覆盖原始归档。

你负责独占双机的开发、验收、分析、优化和复验。A 挂 GPU，B 提供远端 KV。使用合成数据。部署、编译、停启本任务服务、现场适配、隔离故障、临时调优、复测及回滚无需用户确认。只有重启宿主机需先获用户同意。出错后自行定位并继续其他有效任务。命令示例中的环境变量需从上轮私有目录和实际部署恢复，缺少脚本或插件时在授权范围内自行补齐。不要把阻塞项记成通过。只在已授权的受控目录工作，只从批准的仓库拉取，禁止 push、上传或向外传输任何文件、代码、配置、日志或补丁。不得放宽认证、设备保护或内核安全策略，禁止将 BAR/MMIO 当普通 DRAM pin，不操作 hisparse-lab。

## 已知事实和执行顺序

1. 先读[封页复核](r9-postseal.md)、[BAR1 接口和证据](r9-bar1-read.md)、[源池与控制协议](r9-pull-control.md)、[原生队列](r9-pull-native.md)。现场查找 `10_urma/07_a_side_initiated_read_direct.md`、`puncture_run/probes/p2r23`、`records/a_side_read_direct_p2r23.md`。有单口 A 发起 READ 的硬件探针记录。R9 持有方、DS SHM、持续 decode、双物理口必须分别验。按[环境复原](rh2d-environment.md)和[原任务](r9-pull-field.md)查缺补漏，版本与优先级以本任务为准。
2. 上轮是 `ed77138` + B089 `e4abc8c`，没有新增源码补丁。复用其已验证的 provider、私有配置和 CPU/NUMA 放置。旧 required 是 **B 发起 WRITE**，旧 staged 没有开启 packed。上轮 g4d1 的 staged / B WRITE 整体吞吐为 19.638 / 27.649 tok/s，活跃批 p99 为 168.772 / 95.730 ms，每组 3 轮。只用作回归线索，不能与本次 portable 单层探针混算。
3. **先验 A READ，不等长测。** 先完成第 1、2 节和第 3 节的短对照。若现场适配阻塞，在定位期间先执行第 3.1 节的独立写入探针和已有读路径。随后补封页短测、按证据选取第 4 节实验，最后才进入决选与独立保留集。不要先跑全量 origin 或重复上轮全部矩阵。每阶段写下通过项、阻塞项、下一步和预计耗时，无需等待回复。

## 1　创建独立工作树

两端在上一轮已验证的虚拟环境中设置 `ONLOAD_REPO`、全新绝对路径 `RUN_ROOT`、`URMA_INCLUDE_DIR`、`URMA_LIBRARY`，按现场实际调整 remote。以下代码块按顺序在同一 Bash 会话执行。出错要保存脱敏原因、修复和续跑，不要把 shell 退出视为完成。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REPO:?}" "${RUN_ROOT:?}" "${URMA_INCLUDE_DIR:?}" "${URMA_LIBRARY:?}"
[[ "$RUN_ROOT" = /* ]]
mkdir -m 700 "$RUN_ROOT"
export OUT="$RUN_ROOT/evidence"
mkdir "$OUT" "$RUN_ROOT/private"
branch=codex/hisparse-r9-compat
code=4a4cc3726da52c76b87fed280f9577f97e64cf1a
remote=${REMOTE:-bty}
git -C "$ONLOAD_REPO" remote get-url "$remote" >/dev/null 2>&1 || remote=origin
git -C "$ONLOAD_REPO" fetch --no-tags "$remote" "refs/heads/$branch"
git -C "$ONLOAD_REPO" merge-base --is-ancestor "$code" FETCH_HEAD
git -C "$ONLOAD_REPO" worktree add --detach "$RUN_ROOT/core" "$code"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
cd "$RUN_ROOT/core"
test "$(git rev-parse HEAD)" = "$code"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
python3 -B -c 'import hisparse_onload,yr.datasystem.hisparse as s; print(hisparse_onload.__file__,s.__file__); assert callable(s.ReadLease.shm_region)'
cmake -S hisparse_onload/native -B "$RUN_ROOT/urma-native" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_URMA=ON -DBUILD_TESTING=OFF -DURMA_INCLUDE_DIR="$URMA_INCLUDE_DIR" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build "$RUN_ROOT/urma-native" --target hisparse_urma_writes -j2
export R9_URMA_LIB="$RUN_ROOT/urma-native/libhisparse_urma_writes.so"
export HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE_DIR"
for sym in register_read_bar1 register_read_local register_read_pool import_read_pool bind_read_pool post_read_vector_chain poll_many bind_gpu_slot; do
  nm -D --defined-only "$R9_URMA_LIB" | grep -E " hso_urma_${sym}$"
done
```

主线仓库为 https://github.com/bitianyuan123/onload_tests.git 。配套 DataSystem B089 `e4abc8c60d0808ece9b27cb0b581005e8e406cff`，新版 `3cc528f1c426a578e22ccb9f16acde42eea6710b`，vLLM `bc0c5ce6da5296238aff340b3981d209461cc10c`。优先复用封页轮已确认的 B089 二进制和实际生效的私有补丁。必要时按上一轮第 1 节单独恢复 SDK 和 Worker。新版不强行覆盖已配套环境。核对两端实际进程加载的库、Python 模块、Worker 的 URMA 配置和设备，禁止旧 so 遮盖新入口。

A 端适配进程和 B 端 server_b 同时确认 PYTHONPATH 优先使用新树，记录实际模块路径的脱敏版本号。不要只换 A。复用封页轮验证的 B089 wheel 与 Worker。确需重编时复用正确的 DS_OPENSOURCE_DIR，避免第三方缓存路径改变。保持上轮共享内存配置、整池注册、stripe 8192、SGE 4、链长 8、merge 2 作为 Worker 起点。B WRITE 保持 device_gather_limit=32，A/B 策略为 READ_POLICY=3、INTEGRITY_MODE=1。不要复用旧 policy2+strict。核实实际 worker 参数和 B 端授权配置，独立的 READ Jetty 仍从深度 1、单 SGE 开始。

**先查链路。** 先用现场已验证的官方工具和正确 EID 做回环、跨机同名口、跨名口、bonding 的 H2H 小矩阵，记录可达性及错误码。上轮跨机仅同名设备对和 bonding 已证实可用。优先沿用同名对，第二口独立再验。单独的 ping 成功无法证明指定物理口可达。遇到 status 4，先区分普通 H2H 也失败、仅 GPU 目的失败、仅某条 rail 失败，再查路由、权限、tseg 和映射。避免先花时间重编整套二进制。对每次疑似 DMA 超时先隔离并安全排空。

A 端继续执行。B 端只需其实际服务依赖。仅把脱敏摘要带入归档。

```bash
cd "$RUN_ROOT/core"
cmake -S hisparse_onload/native -B "$RUN_ROOT/row-native" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_ROW_ENGINE=ON -DPython3_EXECUTABLE="$(command -v python3)"
cmake --build "$RUN_ROOT/row-native" -j2 --target _hisparse_rows _hisparse_read_plan hisparse_copy test_host_copy
ctest --test-dir "$RUN_ROOT/row-native" --output-on-failure
export PYTHONPATH="$RUN_ROOT/row-native:$PYTHONPATH"
bash onload_tests/compile_cuda.sh shared "$RUN_ROOT/hbm-native"
export HISPARSE_OPS_LIBRARY="$RUN_ROOT/hbm-native/libhisparse_copy.so"
export HISPARSE_READ_PLANNER=native HISPARSE_ROW_ENGINE=native HISPARSE_ROW_NATIVE_UNPACK=1
python3 -B -m pytest -q -rs onload_tests/test_pull_native.py onload_tests/test_pull_transport.py \
  onload_tests/test_read_segments.py onload_tests/test_urma_read_queue.py onload_tests/test_urma_pull.py \
  onload_tests/test_r9_read_probe.py onload_tests/test_r9_pull_compare.py onload_tests/test_portable_onload_probe.py
python3 -B -m pytest -q -rs onload_tests/test_seal_groups.py onload_tests/test_async_seal.py \
  onload_tests/test_batch_publication.py onload_tests/test_replay_lifecycle.py onload_tests/test_field_budget.py \
  onload_tests/test_residency_matched.py onload_tests/test_growing_replay.py
```

## 2　单口先行，验证本地目的注册

复用 p2r23 已授权的持有方映射。A CPU 用本机 Jetty 投递 URMA_OPC_READ，B 是已固定的远端只读源。A 目的必须是同一个投递 uctx 注册的本地 tseg，用户映射 VA 加窗内偏移。检查映射所有权、页对齐、代次、线性覆盖和消费者屏障。旧 B WRITE 的 self-EID import 不能作为本地 READ 目的。禁止用 CUDA 指针、物理地址、普通主存 pin、任意地址探测或静默降级来凑通过。只在已确认窗口内从小到大测。返回状态 4 时保留证据，先核对本地注册、口与上下文，不能在状态不明时重投、撤映射或复用热槽。

自主补齐现场私有适配，保留脱敏差异。公共仓库不含专用设备映射、鉴权连接和真实 CUDA 可见性屏障。核对以下接口。

- 使用[映射示例](r9-bar1-read.md)提供 `map_bar1(target, *, stream, rails, generation) -> Bar1Window`。只向 binder 交付新租约，`bar1_max_bytes` 至少为每个已授权窗的字节数乘独立注册口数之和，记录实占和预算上限。禁止同时传 `borrow_gpu`。每口独立 Jetty/CQ，`ep.library` 取本次构建的 `R9_URMA_LIB`。按原生手册实现 `is_live / wait_reusable / wait_activity / confirm_drained`，每步确认旧消费者退出和新数据对指定流可见。
- 若普通 torch.empty 不在持有方映射中，现场实现 `site_holder:target(nbytes=...)`，返回上下文管理器，在当前 GPU 上交付精确长度的一维连续 torch.uint8 张量。它要别名到持有方的真实分配。用非零子区间测试并检查窗外哨兵。所有对照路径共用此工厂，注册租约与分配租约分开，先注销后归还分配。缺少安全映射时记录 BLOCKED，独立执行 staged、B WRITE 和其他可行项。
- B 用可信准入授权和 `OwnerReadPool` 固定真实 B 端 DataSystem SHM，A 用 `ReadPoolImports`。检查 `owner_id`、隔离、认证和真实对象位置，禁止用 A 上已有副本或预先复制到独立缓冲代替正式 DS 组。只在 prepare、增量、撤权、关闭时使用控制通道。对照测试保留 B WRITE 独立服务与原先的 owner 合批。
- 接好 `site_read:make_probe(target=..., source=..., destination_bytes=...)`、`site_write:make_probe`。参阅[探针](../../onload_tests/r9_read_probe.py)及其[集成样例](../../onload_tests/test_pull_native.py)。工厂返回 target、generation、session、reset(byte)、snapshot()、control_counts()。使用多段注册时 `WindowReadSession(session, view, ref, after_close=...)` 把 C4 三元组翻译到已授权源段。保持 view 到 session.close()，成功后关闭绑定、窗口和租约。每步 reset 同步写毒值，snapshot 经 CUDA D2H 回读整段，不计入传输计时。独立验证真实消费核和非默认流。
- 对 GPU READ 另提供无参 `verify_bar1()`。在完成检查后、释放前独立回读，返回字典 `destination="local_non_pin"`、`same_context=True`、`read_cqe_errors=0`、`bar1_snapshot` 为末步 5,696 B 实读 bytes、`source_snapshot` 为 B 端 37,440 B 实读 bytes。不可从期望值生成回执。只在现场私有连接传递验证数据，不写归档。稳态计数 `owner_rpc / worker_get / query_meta` 必须齐全且增量为零，禁止常量桩。验证 RPC 放在计数范围外。

先测一次同窗 H2H 健康基线。先单口 0，再单口 1，再双独立口。切口前完整排空，按唯一标签重新建立连接。初始设置 SGE=1、post_chain=1，队列深度从 1 起，先证逐笔正确，再按能力扩大。

```bash
direction_r9() {
  local tag=$1 method=$2 dst=$3
  shift 3
  python3 -B -m onload_tests.r9_read_probe --factory "site_${method}:make_probe" \
    --target "$dst" --route "$method" --iterations 32 --warmup 0 "$@" > "$OUT/$tag.json"
}
direction_r9 port0-read-host read host
direction_r9 port0-write-gpu write gpu
direction_r9 port0-read-gpu read gpu --verify-bar1 --pattern clustered --layout guarded
direction_r9 port0-read-gap read gpu --verify-bar1 --pattern isolated --layout guarded
direction_r9 port0-read-linear read gpu --verify-bar1 --pattern linear --layout compact
```

退出 77 表示 provider 或证据缺失，1 表示失败。先查清异常并排空，能修复的自行修复复测。失败、未知和跳过不能记成功。核对 A 的 opcode、每口 post/WR/SGE/CQE/字节、B 的源完整性、GPU 数据和保护区、无额外 H2D、无回退。用端口空载差分与进程证据核对每口流量，只有逻辑 rail 计数时保留物理口归因未证实。双口需证明同一足够大的批次两口均实际出流。记录单口与双口固定总在途、每口相同在途两个口径。

## 3　同轨迹比较五条读路径

按[原任务第 3 节](r9-pull-field.md)准备四份独立私有配置，实际 namespace 来自启动进程。保持相同 A、B Worker、源位置、数据形状、完整性策略、CPU 与内存预算。每个进程单独启动，前台先关闭页池、行池和后台回填。确保没有其他轮的缓存副本和旧环境变量。工厂注册在 `hisparse_onload.pull_transports` 的 `site_pull` 入口，`make_pull(reader=..., owner=..., mode=..., profile=..., namespace=..., options=...)` 返回 PullTransport。库版本以进程实际加载为准。

| 参数 | 独立 JSON 需生效的设置 |
|---|---|
| `DS_STAGED` | 同一份 staged 配置供 rounds 和 packed 复用。删除 JSON 中的 packed_intervals 字段，由独立子进程分别选择 0/1。去掉 read_transport 和 WRITE provider |
| `DS_PULL_HOST` | pull-host，staged + `"read_transport":{"provider":"site_pull","foreground":"read"}`，固定双注册 pinned slab |
| `DS_REQUIRED` | write，required + 既有 B multirail WRITE 和 owner 批量，启用有界 device_gather_limit，去掉 read_transport |
| `DS_PULL_GPU` | pull-gpu，required + 上述 READ 插件，staging=None，map_bar1 开启，关闭 demand_prepare，不加载 WRITE provider |

如果使用持有方固定分配，先设 `GPU_TARGET_FACTORY=site_holder:target`。只有现场映射器能覆盖进程实际分配时才可留空。启动下列严格对比前必须通过第 2 节。若某一种 staged 暂不可用，可先删掉相应臂并注明原因，至少保留一种。若 packed 路线失败，保留 rounds 继续推进，定位失败后再补同轨迹对照。缺任一直通方向时不运行严格组，改用原任务中已具备的独立路线，继续修复阻塞。只验两种 staged 时可用下方相同的导出环境，运行 `python3 -B -m onload_tests.r9_pull_compare --arm rounds "$DS_STAGED" --arm packed "$DS_STAGED" --steps 128 --warmup 0 --seed 917 --out "$OUT/staged-only"`。此结果独立归类，仍需检查实际位置、压紧和字节。单轮预算为启动下个独立进程前的软截止，75 表示本轮不完整，分析耗时后以新标签补测，不杀在途 DMA。

```bash
cd "$RUN_ROOT/core"
export HISPARSE_INTEGRITY_MODE=1 HISPARSE_READ_POLICY=3
unset HISPARSE_PACKED_INTERVALS HISPARSE_PACKED_SINGLETONS HISPARSE_SHARE_RANGES
export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 HISPARSE_DIRECT_DEPTH=1
export HISPARSE_BATCH_ACQUIRE=1 HISPARSE_STAGED_PIPELINE=0 HISPARSE_UVA_MIN_SPANS=0
unset HISPARSE_STAGED_CACHE_BYTES HISPARSE_STAGED_LEASE_BYTES HISPARSE_STAGED_RANGE_CACHE_BYTES
unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
arms=(--arm rounds "$DS_STAGED" --arm packed "$DS_STAGED" --arm pull-host "$DS_PULL_HOST" --arm write "$DS_REQUIRED" --arm pull-gpu "$DS_PULL_GPU")
target=()
if [[ -n "${GPU_TARGET_FACTORY:-}" ]]; then target=(--gpu-target-factory "$GPU_TARGET_FACTORY"); fi
compare_direct() {
  local label=$1
  shift
  python3 -B -m onload_tests.r9_pull_compare --require-rh2d "${arms[@]}" "${target[@]}" \
    --out "$OUT/$label" --budget-seconds "${R9_ROUND_SECONDS:-420}" "$@"
}
c4=(--layout c4 --page-rows 64 --row-bytes 584 --objects 8 --ranges 4 --fanout 1)
compare_direct p0-smoke --steps 8 --warmup 0 --pattern mixed --seed 917
compare_direct p0-cold --steps 128 --warmup 0 --pattern mixed --seed 917
compare_direct p0-prepared --steps 128 --warmup 0 --prepare-bar1 --pattern mixed --seed 917 --reverse
compare_direct p0-trace --steps 128 --warmup 0 --prepare-bar1 --diagnostic "${c4[@]}" --pattern spread
compare_direct p0-burst --steps 128 --warmup 0 --prepare-bar1 "${c4[@]}" --pattern burst --reverse
```

这组 portable 测试只测换入，没有封页。逐项对比 rounds→packed 的原生调用、A 端压紧拷贝与等待，packed→pull-host 的准入与稳态控制面，pull-host→pull-gpu 的 H2D、重复读取和 BAR1 成本，write→pull-gpu 的 B 端控制与通知。两种 DS staged 的 `capabilities.intervals` 必须分别为 rounds、packed。查看 `summary.json` 的 `arms.*.reader` 和分臂报告中的 `cold_group_bytes / planned_source_bytes / measured_source_bytes`，三者均应等于唯一源字节。记录 B 的位置与实际每口数据，区分发起方 CPU 和 Worker 内部复制。128 步 mixed 的 CPU fixture 给出 rounds 512 次、packed 128 次模拟调用，现场以实际计数为准。

每组检查 `summary.json` 和分臂报告。输出 `SOFTWARE_CHECK_ONLY` 仅说明字节、路径、计数与清理通过，物理证据单独保存。首轮用 `pull_bar1_windows / pull_bar1_registered_bytes` 确认运行时为正、关闭后归零。预注册轮 `admission.transfer.pull_bar1_registrations` 应等于预期注册数，计时轮新增为零。比较 `target_ns`、`bar1_prepare_ns`、`admission_ns`、首步和 teardown，预注册耗时已包含在 admission 中。检查 `pull_bind_remaps`、`pull_bind_hits`、实际注册次数、CPU 消耗与内存水位。在不同顺序和子集、同源跨请求、连接换代、目标复用下验证。

默认 mixed 每步 4 个对象、2 个消费者、每消费者 3 行，每行 576 B。每步唯一源为 9,216 B，选中目的为 13,824 B。对比中需分列未选择行、重复源、缓存回填和重试。二者之比不是整页物化放大。C4 8 个对象各选 4 行，目标有效数据 18,688 B，分别核对 value、scale 与 padding。检查所有 arm 输出摘要、保护区、空计划、无回退、清理状态、B 源完整性和 GPU 可见性。不能用 A 本地副本代替远端组。

### 3.1　分离历史发布与持续 decode，限定复测成本

复用现场旧版 `DS_BASE` 及对齐后的 `A_ID`、`B_ID`，按本轮软件、库和部署重新生成 `MANIFEST`，准备本地 `EVIDENCE_KEY`，全部用绝对路径。保留同一份 A/B 私有 worker 配置。禁止在 DS_BASE 里写死 packed、另一套校验模式、读缓存或 READ 插件。这个小节只用于原生 staged 和 B WRITE。私有易失数据、无 chunk 索引，B089 分布式 Master 禁止 NX MultiPublish，不再浪费时间尝试开启。

```bash
cd "$RUN_ROOT/core"
: "${DS_BASE:?}" "${MANIFEST:?}" "${EVIDENCE_KEY:?}" "${A_ID:?}" "${B_ID:?}"
export R9_SHARED="$RUN_ROOT/private/shared-seal.json"
printf '%s\n' '{"env":{"HISPARSE_READ_POLICY":3,"HISPARSE_INTEGRITY_MODE":1,"HISPARSE_NATIVE_NX_BATCH":0}}' > "$R9_SHARED"
probe_seal() {
  local label=$1 mode=$2
  shift 2
  python3 -B -m onload_tests.r9_seal_probe --config "$DS_BASE" --integrity-mode "$mode" \
    --pages 16 --page-bytes 4096 --rounds 7 "$@" > "$OUT/seal-$mode-$label.jsonl"
}
for mode in strict standard; do
  probe_seal sync "$mode" --group 1
  probe_seal d1sync "$mode" --group 1 --receipt
  probe_seal verify4 "$mode" --group 4 --receipt
  probe_seal nx4 "$mode" --group 4 --workers 4 --receipt
  probe_seal nx16 "$mode" --group 16 --workers 4 --receipt
done
```

核对计时内 `timed_sdk_calls`，strict 按顺序 80/48/36/36/33，standard 96/64/40/40/34。后者 `write_confirm_calls` 为 16/16/4/4/1，`write_confirm_bytes` 每轮 65,536 B。偏离时查重试、拆分和配置，不能把逻辑调用当真实 RPC。逐组报告 wall、进程 CPU、intent/data/receipt 的 set 与 verify、confirm 时间。不要为节省开销关掉 standard 所需的写后确认。

执行以下函数前先核实 g4d1 的运行条件。用全新标签，不改写已有测量。读取环境与写回由矩阵按策略传给子进程。

```bash
run_seal_case() {
  local tag=$1 shape=$2 candidate=$3 repeats=$4 budget=$5
  local grid="$RUN_ROOT/private/grid-$tag" trial="$RUN_ROOT/$tag"
  python3 -B -m onload_tests.r9_seal_grid --case "$shape" --extended --shared-policy "$R9_SHARED" --out "$grid"
  local opts=(--case "$shape" --group strategy --rounds "$repeats" --policies "$grid/$candidate.json")
  local launch=(python3 -B -m onload_tests.residency_matched run "${opts[@]}" --out "$trial"
    --config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID"
    --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY")
  local rc=0
  "${launch[@]}" --budget-seconds "$budget" > "$trial-review.json" 2> "$trial-progress.log" || rc=$?
  if ((rc == 75)); then
    python3 -B -m onload_tests.field_budget "$trial" > "$trial-budget.json"
    if tail -n 1 "$trial-progress.log" | grep -Eq '"resumable":[[:space:]]*true'; then
      "${launch[@]}" --budget-seconds 3600 --resume > "$trial-resumed.json" 2> "$trial-resumed.log" || return $?
    else
      return 75
    fi
  elif ((rc != 0)); then
    return "$rc"
  fi
  python3 -B -m onload_tests.residency_matched compare --group strategy --out "$trial" \
    --trial-rows > "$OUT/$tag-$candidate.jsonl"
  python3 -B -m onload_tests.field_budget "$trial" > "$trial-budget.json"
}
run_seal_case short-a screen g4d1 1 600
run_seal_case short-b screen d1sync 1 600
run_seal_case short-c screen g4d1fence 1 600
run_seal_case short-d screen g4d1pub4 1 600
run_seal_case short-e screen g4d1layers4 1 600
```

- g4d1 固定两键收据、借用尾页、异步深度 16、提交线程 1、每组至多 4 页、默认一次 poll、NX 串行，required 额外启用 direct async。origin 尾页预算 128 KiB。不要误设 NX=4。d1sync 保留两键并改同步，g4d1fence 只在同一策略上增加边界排空。观察 `seal_submitted/confirmed/inline`、每组实际页数、排队、wait、fence、release、窗口峰值和回收。单独验证反压、不足四页、提交失败、取消、旧引用和错序完成。
- g4d1pub4 只加历史发布并行度，g4d1layers4 只合并已就绪的同请求历史层。若两者各有收益，再测 `run_seal_case short-f screen g4d1pub4layers4 1 600`。累积核对 `history_write_*` 与 `decode_write_*`、确认字节、历史发布、准入、首步、预热、普通步、边界、退役和资源峰值。每个完整 512×4 历史请求 128 个对象；窗口足够时两类确认各 4→1，写入对象数不变。检查前台等历史写窗口的时间，禁止用增加无界 DRAM 换取吞吐。
- screen 只筛选，不做 p99 决选。若写方案有明显收益或出现回归，再单独做一次 `run_seal_case long-a origin g4d1 3 3600` 和入选候选的同条件对照。封页主线只比较能成对复现的同策略。单项 origin 仅两个 check 就曾耗时 334 + 255 秒，计时进程另算。长时按 `python3 -B -m onload_tests.field_budget "$trial"` 查看进度，trial 替换为对应目录。只在两次任务之间停；75 不代表成功。只有本版本完成 check 前缀、首个计时尚未开始、现场未变、且明确返回 resumable=true 才能续跑。脚本已自动尝试一次。不可续跑则先分析成本再换新标签，禁止拼接计时轮或复用旧版检查点。
- 逐轮保留 `--trial-rows` 输出、标签到 plan_id 的映射和排除原因，缺失分布不得从均值反推。旧版 3 个候选各 3 轮不能合成 9 对。上轮约一半节省时间在相邻稳态批窗口外，需用本轮分阶段证据验证。逐请求 token 时刻、活跃批、相邻批和逐层 onload 四个口径分别报告。


## 4　找出何时直通有收益

先复现短测并汇报简短状态，再按证据筛选下列实验。不要做无差别全排列。每换一套端口、内存或配置使用新标签和全新命名空间。

- **带宽上限。** 用现场方向探针先复核 64 B、4 KiB、64 KiB、1/2 MiB，d1 时延和多在途带宽分开。4 KiB 先 d16/32/64，能力允许再 d128，1 MiB d4，2 MiB d2。区分 B 端普通页、确认的 hugetlb 2 MiB 和实际 DS SHM，不能由地址对齐推断大页。记录 d1 时延、每秒包数、有效字节/s、实际在途 WR 峰值。p2r23 的 13.6 GB/s、同窗 H2H 44.56 GB/s 是观察基准。单个短批没有足够 WR 时，增大配置深度不会提高实际并发。先单窗再多独立授权窗，严禁越界。
- **提交与通知。** 每个远端连续源可散写多段本地目的。先比较相同字节的目的 SGE 1/2/4，再独立扫 WR list 1/4/8/16、CQ batch 1/8/16/32 和有界 spin。取实际 Jetty、JFC 和设备上限的交集。逐 WR CQE，报告 WR/post、SGE/WR、实际 doorbell、空轮询、通知、CPU 和尾延迟。不能按 post 数猜门铃数。双口先等总信用，再等每口信用。短批按请求分流，长批比较 contiguous 与原策略。后台和前台不得共用 CQ。
- **工作负载。** 线性 576/1,024 B、C4 拆平面、热点和长扫描、burst/spread/phase/onehot、1/4/16 个请求、miss 1/4/16/32、fanout 1/2/4。对同一条轨迹比较拉到本机一次再分发与向多个 GPU 目的重复直读的交点。按上轮第 4.1–4.3 节再测无池、整页和行池，容量 1/32、1/8、1/2，冷读绕过与串并行。缓存组单用 `r9_pull_compare` 的相应 cache/rows arm，去掉 `--require-rh2d`。A READ 直通不会自动留下 DRAM 副本。独立后台 READ 先禁用，再限至同形状前台实测带宽的 1%/5%/10%，看前台 p99、总字节、整批命中及无效回填。
- **持续 decode。** 复用上轮第 5 节保留下来的回放和封页配置。先验证 2 层 × 16 步，随后 16/32 层 × 128 步。先判驻留、只补真实 miss、完成后才让 attention 消费、每层每步只写新增行。历史发布一次，分开报告准入、首步、稳态、跨页、退役和全生命周期。与 HBM、原框架 pinned、DS 本地、两种 staged 和两种直通按同一轨迹比较。现有 residency_matched 的 required 必须提供 B WRITE 收据，不能将 pull-gpu 填入该臂。现场在独立分支为持续回放增加单列 READ，或使用已有等效独立入口。保留相同轨迹、工作量、热槽和写策略；准入时 prepare 历史页，确认新页后增量 prepare，旧代引用排空后 retire。按第 3 节逐批核验 READ 字节与 CQE、注册生命周期、消费者可见性、稳态无同步 prepare 和无逐批 B WRITE，并保存补丁。无法接入时分列单层与多步实测，不把不同工具的 p99 拼成一张排名表。容量实验延续本地 DRAM 受限、每请求 10 GiB 级合成 KV，比较降低并发分波与远端池维持并发。缩放后写明真正驻留量。无真实模型时只报模拟 TPOT、TTFT 及假设。

## 5　分析、改进和保留集

按进程、步、层、批和逻辑 rail 关联。先量不带重型剖析的基线，用相同输入单独跑诊断。分离 resolve/prepare、B 取租约、注册/导入、页表和授权核验、计划与重排、目标等待、post、CQ、CUDA 可见、H2D、封页反压及回收。同步统计 A/B 线程和进程 CPU、每口收发量和 GPU 负载。核对稳态两端 owner_rpc、Worker Get、QueryMeta 真实增量，缺计数即写未证明。发现长尾按同次事件关联，不能相加不同阶段的 p99 或直接相减两机未校准的单调时钟。

用 perf stat/record/report/annotate、ARM SPE、BPF 或 ftrace 分别验证指令、缓存、访存、系统调用、锁等待、唤醒、调度和 IRQ。平台不支持则记录原因和替代证据。先找占比最大或决定 p99 的环节，提出可被反证的预测，单改一项并补回归。验证乱序、单口故障、短完成、超时、旧代次、窗口越界、部分注册失败、撤权和重连。危险异常用软件注入，不能以实际 MMIO pin、释放在途窗口等方式制造事故。任何错误不得将半写数据交给 attention。未知完成必须隔离，确认硬件排空后才能回收。

至少 3 组 A/A 估计噪声，候选决选至少 5 对独立进程，正反顺序交替，每进程预热后至少 1,000 个样本。以下是通过筛选后的示例，使用同一套已核验的分臂配置。一次只跑一组，按队列安全边界调整软预算。

```bash
for pair in 1 2 3 4 5; do
  order=()
  if ((pair % 2 == 0)); then order=(--reverse); fi
  compare_direct "final-$pair" --prepare-bar1 --warmup 32 --steps 1024 \
    --seed "$((1400 + pair))" --pattern mixed "${order[@]}"
done
compare_direct holdout-c4 --prepare-bar1 --warmup 32 --steps 1024 --seed 4807 \
  "${c4[@]}" --pattern phase --reverse
```

报告 `rh2d_comparison.baseline_over_gpu_read`。数值大于 1 表示该基线 p99 高于 A READ。分别看 wall 和调用线程 CPU，并列 B 端 CPU，不能据调用线程单项预测总成本。以独立试次为单位报告成对差、置信区间、样本数和各轮 p50/p95/p99/max。少于 1,000 步、诊断轮只作探索。不能把多轮 p99 均值当成总体 p99。仅保留通过正确性、回收、故障、收益超出 A/A 波动且关键负载无明显回退的修改。保存失败实验和反例，回滚无效项，围绕新瓶颈继续多轮。最后在干净工作树按顺序重放保留补丁，使用未调过的种子、负载和反向次序独立复验。

## 6　现场归档与汇报

归档只留在现场。最终交付目录不超过 50 个文件，每个最多 5,000 行、每行最多 16 KiB，只用可读 UTF-8 文本。禁止二进制、压缩包、Base64、perf.data、原始 trace、认证信息、原始配置、主机标识、物理/虚拟地址、段描述符和令牌。中间数据与交付目录分离。按[原任务第 7 节](r9-pull-field.md)保留可重放命令、版本和补丁顺序、覆盖矩阵、每轮结果、代表性逐步原始样本、丢样与筛选规则、正常及慢样本时间线、端口证据、资源水位、热点、保留与回滚差异和复验清单。检查编码、数量、行长、脱敏和文件摘要。不要向外传输。

现场最终答复分别说明硬件穿刺、SDK 接入、持续 decode、多口、CUDA 消费和回收的证据等级。给出基线与最优组合、适用范围、反例、未完成原因及最小复现步骤。若直通没有胜出，用数据区分控制开销、重复源、BAR1 上限和等待成本。无需询问是否继续。
