> 本页归档 v10 任务。继续验收请使用 [v11 现场任务](r9-v11-field.md)，上一轮结果见[归档复核](r9-v10-return.md)。

# 现场 Agent 任务　R9 v10 多请求 READ 与本机原池映射

请在独占的双机测试环境独立完成本轮工作。建议复用已有 v8/v9 会话、同版 UB 环境和私有 provider。如使用新会话，先恢复本机已有记录、部署脚本和 provider，再执行本文。以本轮固定提交和验收条件为准。目标包括两版 DataSystem 的正确性与故障验收、性能配对、系统级归因、现场修改、多轮复测和可重放的本地文本归档。不要停留在执行脚本或输出建议。

A 有 GPU，B 是远端 DS owner。使用合成数据。除重启宿主机之外，常规编译、部署、测试服务停启、诊断、绑核、改代码、调参和回滚均已授权。不要等待常规操作确认。保留旧环境和非本任务进程。失败先定位并修复，暂不可恢复的路径明确记录阻塞和复现方法，独立推进其他项。只允许从远端拉取代码。禁止外传任何现场文件、上传日志、推送提交、发送补丁或将敏感信息贴入回复。私有代码、配置、原始样本和凭据留在现场。

## 一　要回答的工程问题

先读同目录的 [r9-read-fusion.md](r9-read-fusion.md)、[逐步写回](r9-step-write.md)、[v8 实测](r9-v8-return.md)、[Lab V9 分析](r9-lab-v9-evidence.md)、[私有 READ 协议](r9-private-decode-read.md)和[系统剖析](r9-v8-observe.md)。缺环境时读[UB 与 RH2D 复原](rh2d-environment.md)、[BAR1 与持有方](r9-bar1-read.md)、[硬件探针与工厂](r9-bar1-field.md)。第二节从远端分支提取配套文档到 RUN_ROOT/docs/compat，代码提交固定在文档提交之前。旧任务仅用于查环境、CLI 和硬件证据，不照旧切换版本。

1. 保持逐步可见性、相同缺行和授权的前提下，staged 跨请求合批减少多少 CPU 和等待？WR 数、post 数、CQ 轮询、GPU scatter 和端口带宽分别发生什么变化？区分 READ 逻辑调用、注册段、WR、门铃和 CQE。
2. 同一 GPU 输入下，设备缺行队列与 C++ 发起各节省多少？回放器还要上传 CPU 生成的 top-k 计划，分别给出输入组装、提交、等待、记录解析、页规划和发起成本。切勿把 CPU 夹具结果当硬件收益。
3. A 原池 SHM 租约加设备页表何时优于每步本地 DS 获取或框架 pinned？长期租约的内存、阻止驱逐、注册与回收成本是多少？远端只保留有界行缓存，禁止提前复制全部历史到 A。
4. 混合命中下，逐段提交、批量 scatter、冷热重叠以及第二次 READ 回填各有什么盈亏条件？分别测 staged 主存中转、B WRITE、A READ 直达 GPU。v8 中 pull-gpu 的稳态吞吐更高，但批 p95 达 63.32 ms，pull-host 为 15.80 ms，且 sealed 来源不完全一致。先复现再归因。
5. 逐步提交、D2H、授权或回收若仍占主导，继续优化，保证 t 步只读历史和已确认的增量，t+1 可读 t 写入，最终退出全部回收。页边界封存与逐步 ACK 分开统计。TTFT、TPOT 均写明回放代理指标。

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
code=ae6f4a96ee6a8f0c35b7a8b4f13f4e4d00a0aa70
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

复用 v8 的 B089 配套二进制、UB 驱动、GPU 驱动、官方注册接口、设备和 Worker 参数。本轮复用两版已有 R9 SDK，未改 DS Worker ABI，可在隔离虚拟环境副本中替换同版本已安装的 yr/datasystem/hisparse.py，保留其余包与本地 DSO。检查上轮私有修改，有冲突先合并并记录差异。开发机测试用的内置 page_store 不能代替现场 SDK。A、B 两端重启本次任务相关进程并在进程内验证实际加载文件。新版无法部署时至少用对应源码和夹具验证协议，列出与硬件验证的差距。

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
unset HISPARSE_READ_ISSUER HISPARSE_READ_TIMING HISPARSE_REPLAY_GC_TRACE
python3 -B -m pytest -q -rs onload_tests/test_{step_delta,private_retirement,pull_join_groups,read_segments,urma_pull,read_replay,private_read,async_seal,replay_lifecycle,seal_groups,read_extent_index,replay_targets}.py
HISPARSE_REPLAY_BATCH_INDEX=1 HISPARSE_RETIRE_BYTES=16384 HISPARSE_ASYNC_CLOSE_DEPTH=2 \
  python3 -B -m onload_tests.r9_private_loopback --steps 128 --join-read --miss-queue --delta-layers 2 --bound > "$PRIVATE/loop.jsonl"
HISPARSE_TEST_DEVICE=cuda python3 -B -m pytest -q -rs onload_tests/test_{read_fusion,joined_staging,mapped_history,native_read_issuer,row_overlap}.py
python3 -B -m onload_tests.r9_join_plan_bench --groups 40 > "$PRIVATE/plan-cpu.jsonl"
python3 -B -m onload_tests.r9_native_issue_probe > "$PRIVATE/issuer-cpu.jsonl"
```

只在 A 做 CUDA 编译、Triton 与 GPU 测试。B 仅编译其所需组件。检查 A 的 Python 扩展、Triton 和 CUDA DSO 均来自本轮环境。正式复测前记录架构、内核、UB/UMDK/驱动、CUDA、DS 二进制与代码点。SDK 不能混用。loop.jsonl 应有四行，每行验证 1,024 行、1,024 个 attention 输出、8,384 B 需求，逐请求和合批 pull_calls 分别为 1,024 和 512，结束 live_scopes=0。CPU 夹具没用硬件。硬件专项跳过项必须核实原因并补测。

## 三　重建 v8 通道与硬件门槛

1. 复用现场 sitev8 和 v8owner 的实际源码、会话管理、B 私有 ACL 和 A 持有方映射器，记录私有适配的摘要与 diff。上次 B 只有接口摘要，缺失时依照 open_private_owner、open_private_reader 和测试恢复。A/B 都运行新树。不要重打旧三份补丁。仅针对已验证的 provider，在 NativePullBinder 的 queue 参数中加入 `zero_length_read_cqe=True`，成功长度为零时计为计划字节。两端传给 open_private_owner / open_private_reader 的 limits 都加 `overlap_segments=True`，B 首轮设置 chunk_bytes 为系统页长，单层探针直接建立 ReadPoolImports 时也要同步。将这两个选项固定在现场 provider 的能力配置，纳入 provider_build 和证据指纹。分别保留严格模式拒绝测试。
2. 单口同名配对开始。复测 H2H、B WRITE 到 GPU、A READ 到主存、A READ 到 GPU。按原任务第 2 节跑 guarded、isolated、clustered 三类及 `--verify-bar1`。逐字节核对 B 真源、A 毒值哨兵、非默认流消费、独立 D2H。区分实报长度和 inferred_cqes / inferred_bytes。失败状态、错误 rail、重复、非零短完成必须隔离。注册重叠时确认有效对象范围不重叠、注册预算含重复部分、关闭后窗口和 ticket 为零。跨设备对和双独立口要分别有字节与错误计数证据。第二口不可用时继续单口主任务。
3. DS_BASE 沿用 v8 已验收的 B WRITE multirail 配置及 owner device_gather_limit，移除固定读策略、读插件和额外缓存。A_ID、B_ID 是本次实际 Worker。DS_PULL_GPU 和 DS_PULL_HOST 为只有 read_transport 的私有覆盖文件。固定 owner 为 B，ds-local 在 A。A/B 两端使用一致的 standard 完整性和 D1，B 的私有 reader 在构造时也要启用 D1。按现场真实加载的代码生成 MANIFEST 和 EVIDENCE_KEY。持有方工厂按需传 GPU_TARGET_FACTORY。
4. 先核实 DS 小对象具备只读 SHM 映射，检查小于单页、跨页、共享映射、分片两类。若小对象仅能以内联副本返回，记录阈值，复验 G=2/4/8 和更宽真实布局。禁止把 A 或 B 额外拷贝记为零拷贝，禁止把 B WRITE 回退记为 A READ。按 plan.read_capacity 和上限设置双方 max_entries、max_segments、max_bytes、max_registered_bytes、SDK 窗口和 reserve，留出在途退役、对齐、并发读和注册重叠预算。

5. 本轮 A 端原生发起必须走 NativePullBinder、RegisteredReadGroup 和同一个加载了 hso_urma_post_read_vector_chain、hso_urma_poll_many 的 CDLL。按现有 SDK 接口建立每口独立 Jetty/CQ。启用 GPU 行缓存时，fill_lanes 与前台使用同名 rail 和不同 Jetty/CQ，单独注册 A 端回填槽，并保留 wait_activity、confirm_drained、wait_reusable、generation 校验。缓存变体要求前台不临时 prepare。staged 的接收 slab 是同一块 CUDA pinned 和 URMA 注册内存。无法提供独立回填队列时，继续纯直通与 staged 试验，标出缺口。
6. 在可信隔离的 A 本地池确认 lease.shm_region()、只读映射、页对齐以及显存别名。不能用一般字节串或 A 的远端副本。长租约预算按并发历史的实际对齐区间和 SDK 窗口分别算，保留写入空间。确认设备最小独立写粒度，若主存和 GPU 不同则分轮选择保守共同粒度。未知时只跑串行，不自行假定 128 B 支持并发。标记不可用和未实测的项目。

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
unset HISPARSE_REPLAY_GC_TRACE HISPARSE_READ_TIMING HISPARSE_READ_ISSUER
unset HISPARSE_JOIN_ROW_BYTES HISPARSE_JOIN_FILL_BPS HISPARSE_JOIN_ROW_SCATTER HISPARSE_MAPPED_HISTORY_BYTES
printf '%s\n' '{"requests":4,"max_active":2,"batch_size":2,"context_rows":64,"layers":2,"heads":4,"page_rows":8,"steps":16,"decode_writeback":true,"cache_warmup_steps":2,"pattern":"window","locality_rows":16}' > "$PRIVATE/tiny.json"
printf '%s\n' '{"requests":8,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":917}' > "$PRIVATE/sweep.json"
printf '%s\n' '{"requests":40,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":4807}' > "$PRIVATE/holdout.json"

fusion_trial() {
  local tag=$1 routes=$2 shape=$3 work=$4 policy=$5 repeats=$6 budget=$7
  shift 7
  local grid="$PRIVATE/grid-$tag" trial="$RUN_ROOT/$tag"
  local route=(--pull-gpu-config "$PRIVATE/decode-gpu.json" --pull-host-config "$PRIVATE/decode-host.json")
  local extras=()
  for flag in "$@"; do
    if [[ "$flag" == --five ]]; then extras+=(--local --mapped-bytes "${MAPPED_BYTES:-67108864}"); fi
  done
  if [[ -n "${GPU_TARGET_FACTORY:-}" ]]; then route+=(--gpu-target-factory "$GPU_TARGET_FACTORY"); fi
  python3 -B -m onload_tests.r9_fusion_grid --case "$shape" --workload "$work" --routes "$routes" \
    --write "${WRITE_POLICY:-group}" --shared "$R9_SHARED" --join-limit "${JOIN_LIMIT:-2}" \
    --row-bytes "${ROW_BYTES:-1048576}" --fill-bps "${FILL_BPS:-268435456}" --granule "${GRANULE:-128}" \
    "${extras[@]}" --out "$grid" || return $?
  local opts=(--case "$shape" --workload "$work" --group strategy --read-matrix "$routes"
    --rounds "$repeats" --policies "$grid/$policy.json" "$@")
  python3 -B -m onload_tests.residency_matched plan "${opts[@]}" > "$PRIVATE/$tag-plan.json" || return $?
  python3 -B -c 'import json,sys; p=json.load(open(sys.argv[1])); print(p["arms"],p["read_capacity"])' "$PRIVATE/$tag-plan.json"
  if [[ "${PLAN_ONLY:-0}" == 1 ]]; then return 0; fi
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

### 4.1　正确性和短筛

先查看计划并配置两端上限。WRITE_POLICY 默认 group，固定增量按层组提交。若 v9 已有通过的正确性与性能基线，可固定相同协议另跑。每次在新目录生成计划。新矩阵用策略文件明确设置两个 READ 路径的合批开关，勿另加旧版 --join-read。pull 只比较两个 A READ，full 加原生 staged、packed 和 required 的 B WRITE，--five 再加 HBM、原生 pinned 和 ds-local。

```bash
PLAN_ONLY=1 fusion_trial check-limits full screen "$PRIVATE/sweep.json" joined 1 900 --five
fusion_trial tiny-serial pull screen "$PRIVATE/tiny.json" serial 1 600
fusion_trial tiny-joined pull screen "$PRIVATE/tiny.json" joined 1 600
fusion_trial tiny-native pull screen "$PRIVATE/tiny.json" native 1 600
fusion_trial tiny-queue pull screen "$PRIVATE/tiny.json" queue-native 1 600
fusion_trial tiny-local pull screen "$PRIVATE/tiny.json" joined 1 900 --five
fusion_trial tiny-mapped pull screen "$PRIVATE/tiny.json" mapped 1 900 --five
```

- tiny 4 请求 × 2 层 × 16 步，逻辑行 512 B，128 次层追加，65,536 B 新数据，64 个请求步确认。group 每步每请求两层合一，共 64 个增量对象。必须核对末步、下一步最新行、跨请求释放和槽重用。强制队列全命中、真实 miss、重复行、同槽冲突、重绑、混合冷热、越界、非默认流和错误后禁止继续。对照源字节、写入区间外毒值、独立 D2H、注意力输出、最后对象和解码总量。纯热没有远端样本，不绕过正式验收器，用专项测试和独立正确性回放。
- 注入错误 generation、owner、跨 scope 的同一 ref、撤销、部分 post、乱序/重复/短 CQE、单路失败、活动等待超时、ACK 丢失、删除失败和未知 DMA。确认拒绝后已接受前缀排空，未知完成不复用，隔离失败进程，干净进程可复测。长租约未释放时验证销毁受阻。对齐复用、跨页、SHM 证明缺失、映射失败回滚、超预算和关闭时流等待都要测。参照两版 DS tests/python/test_hisparse.py 和 R9 单测。
- 所有成功组均要求无 fallback、未经授权访问、错误完成、未确认写、剩余映射或泄漏。核对 owner 的 live_scopes、live_objects、注册、ticket、SDK window、回填和退役待办全部归零。steady 的 demand prepare、远端元数据查询、同步指令 RPC 分开计数。允许写入新增授权和回收 RPC，不能混入 READ 调用数。

若 GPU READ 或背景队列阻塞，使用已生成的计划单独跑 pull-host。下面从 tiny-native 的已展开策略提取单臂，保留签名和验证，不纳入双路径排名。若连 GPU overlay 都不可用，直接用 r9_fusion_grid 和 residency_matched plan 生成布局与策略，只给单臂 run 传真实 host overlay。局部受阻继续测其余组件。

```bash
python3 -B - "$PRIVATE" <<'PY'
import json,sys
from pathlib import Path
root=Path(sys.argv[1])
p=json.loads((root/'tiny-native-plan.json').read_bytes())
(root/'host-only.json').write_text(json.dumps({'pull-host':p['policies']['pull-host']}))
PY
python3 -B -m onload_tests.residency_matrix run --case screen --arms pull-host --rounds 1 \
  --workload "$PRIVATE/tiny.json" --policies "$PRIVATE/host-only.json" --config "$DS_BASE" \
  --consumer-id "$A_ID" --owner-id "$B_ID" --pull-host-config "$PRIVATE/decode-host.json" \
  --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY" \
  --out "$RUN_ROOT/only-host" --budget-seconds 900 > "$PRIVATE/only-host-review.json"
```

### 4.2　固定协议，逐项比较

先跑一轮筛选，避免无效组合反复重建。串行缓存和并行缓存固定同一对齐。GRANULE 只能填写已确认安全的共同粒度。ROW_BYTES 受 staged 固定注册池限制，MAPPED_BYTES 另受 DS 窗口和 memlock 限制。FILL_BPS 是额外主存 READ 字节每秒的上限。按现场证据设置后再启动缓存段，无法提供时跳过对应段并继续纯 READ。

```bash
for policy in serial bounded joined native queue queue-native; do
  fusion_trial "read-$policy" pull screen "$PRIVATE/sweep.json" "$policy" 1 1800
done
fusion_trial local-control pull screen "$PRIVATE/sweep.json" joined 1 2400 --five
fusion_trial local-table pull screen "$PRIVATE/sweep.json" mapped 1 2400 --five
```

```bash
: "${GRANULE:?set confirmed granule in bytes}" "${ROW_BYTES:?set registered row budget}" "${FILL_BPS:?set background byte rate}"
for policy in cache-legacy cache overlap native-overlap combined; do
  fusion_trial "cache-$policy" pull screen "$PRIVATE/sweep.json" "$policy" 1 1800
done
fusion_trial all-paths full screen "$PRIVATE/sweep.json" combined-mapped 1 3600 --five
```

| 对比 | 单独核对 |
|---|---|
| serial / bounded / joined | 逐请求、限宽 2、整批。扫 1/2/4/8/整批，校验 pull_join_groups、peak_requests、实际冷批、跨请求数、native_plans、tiles 和 scatter。强制超小接收池验证分片不读间隙。目标槽对齐和 CPU 预算固定 |
| joined / native，queue / queue-native | planner 固定 native，仅切换 issuer。每个有流量的前台与后台队列要求 native_issues 等于 batches。比较每个 post 的 WR、每 WR 的 SGE、CQE/轮询、空转、活动等待、可见性和 CPU。另用 READ_PLANNER=python 与 native 单测规划成本，勿与 issuer 收益混合 |
| joined / queue，native / queue-native | 队列产生批数等于 attention 批数。记录数按请求头加去重缺行，record_bytes = 8 × (requests + miss_rows)，检查 native_groups、replay_input_bytes、produce、consume、上传、事件等待和实际 PCIe 计数。显式说明当前为 eager+合成输入 |
| joined / mapped，含 --five | 仅比较 ds-local。核实无逐层历史 Get，原池 leases、SHM、注册区数、峰值、plan_wait、gather、未映射尾页和关闭时间。额外按同一批完成口径比较 HBM、原生 pinned、原始 DS |
| cache-legacy / cache / overlap | 固定行缓存，分别测原提交、批量 scatter、冷热并行。检查 row_scatter_cuda_kernels、descriptor_bytes、row_overlap_batches、冲突和真实时间交集。仅开启开关或缺失部分命中均不能证明并行 |
| overlap / native-overlap / combined | 依次加入 C++ issuer 和 GPU 队列，检查是否出现规划、绑定、锁、带宽或 GPU 资源竞争。复测纯直通和无缓存的最佳策略，允许每种模式有不同优胜者 |

逐项对账。需求字节 = 前台冷选中字节 + 行命中字节 + 私有尾页字节。staged 的前台有效 READ 为源区间并集，缓存填入已注册行槽。GPU 前台按实际目标扇出计字节。两者再加独立 fill 字节才是请求的总 READ 载荷，分别与每口计数对照。协议开销另列。报告消费行、唯一源行、整页项、整请求和全批命中率及分母。全批避开远端才可能省掉完整的传输等待。主动 READ 不能计入 B WRITE，混合 GPU 命中需同时标注 A 主存贡献。

### 4.3　负载和生命周期

- 先复用已验收的写回策略。没有前轮验收时用 tiny 做 row、group、bound、close 短测。通过后再尝试 nx、publish。page 单独统计未封尾页，另按 [v9 写回任务](r9-v9-field.md)复测 CoW 与异步退役。初始历史只装一次，区分 prefill、首步、稳态、页边界、换批、收尾和最终 drain。
- 用 ReplaySpec 支持的字段生成新 workload 文件，保证请求、来源、seed、写协议、热槽和缺行轨迹一致。至少覆盖 batch 和并发 1/2/4/8、1/4/8 层与 40 层短测、工作集小于/接近/超过缓存，top-k、实际 miss 数和稀疏度、连续与跨页、hotspot/window/uniform/controlled、linear 和 split-kv。padded 先确认实现支持，真实 C4 使用独立布局探针。非线性布局不支持原生 pinned 时去掉 --five 或单列代理。选取确定存在冷热混合的轨迹再测 overlap。
- 每个真实设备先单口，再双独立口，同配置对比 H2H、GPU 和稀疏读。保留单路失败、每 rail 物理证据。调 post_chain、cq_batch、max_dst_sge、queue_depth、spin_polls 和跨口阈值时只改一个变量。端口证据不足不认定实际物理分流。
- 先估算内存和对象数再扩大到每请求约 10 GiB 的长上下文。固定总请求数、到达轨迹、A 可用主存和延迟 SLO，比较低并发本地 pinned 与高并发池化。报告排队、SLO 内完成请求数和峰值资源，无法容纳时列出理论与实测上限，禁止把缩小负载写成已验证原规模。不要直接做全部参数的笛卡尔积。

```bash
for w in row group bound close page; do
  WRITE_POLICY="$w" fusion_trial "write-$w" pull screen "$PRIVATE/tiny.json" joined 1 900
done
```

## 五　对慢批归因，独立优化并复测

正式试验保持诊断关闭。诊断轮用通过验收的增量写策略和缓存组合。下例测 combined-mapped，必要时改成通过的变体，使用独立标签。page 诊断不用 step 专用分析器。

```bash
(
  export HISPARSE_REPLAY_GC_TRACE=1 HISPARSE_READ_TIMING=1
  fusion_trial diag-fused full screen "$PRIVATE/sweep.json" combined-mapped 1 3600 --five --diagnostic --system-interval-ms 100
)
for arm in staged packed pull-host required pull-gpu; do
  trial="$RUN_ROOT/diag-fused/r1-$arm"
  python3 -B -m onload_tests.r9_step_profile --result "$trial.json" --trace "$trial.jsonl" > "$PRIVATE/step-$arm.json"
  python3 -B -m onload_tests.r9_gc --result "$trial.json" --trace "$trial.jsonl" --slow-us 1000 > "$PRIVATE/gc-$arm.json"
  case "$arm" in
    pull-*) python3 -B -m onload_tests.r9_read_profile --result "$trial.json" --trace "$trial.jsonl" > "$PRIVATE/read-$arm.json" ;;
  esac
done
```

1. 以 run、批、步、层、单调时钟对齐。分解 planning、GPU 缺行、分组、授权、目录、源段、绑定、锁、WR、post、CQ 等待及处理、设备可见、H2D、attention、D2H、ACK、回收。对照慢批、相同相位正常批和随机普通批。不能相加并行区间和分位数。用 CUDA event、NVTX 和系统时间线独立验证并发。本地映射正式轮的 onload_ns 包含异步提交，执行可能落在 attention。诊断轮核对 mapped_history_timed_calls、device_ns、fence_ns 和 gather_submit_ns，吞吐仍用无诊断的同边界实测。
2. 依照 [r9-v8-observe.md](r9-v8-observe.md) 实际运行 perf stat、record、report、annotate、Arm SPE、BPF 和独立 ftrace。覆盖 A 提交、写入、退役、A/B Worker、B owner、IRQ 核。按 TID、NUMA 和稳定时窗采集 CPU、IPC、频率、cache/TLB miss、缺页、迁核、上下文切换、off-CPU、runqueue、futex 唤醒者和 syscall 分布。按 build-id、符号和偏移下钻访存、函数和指令热点。记录复用率、样本分母和丢失。不可用工具明确原因和替代证据。对约 270 ms 周期性干扰用 HBM 空载、单独 GPU 事件、GC、调度与采集开关反证。
3. 先处理可消除时间占比最高的段。完成至少三轮独立优化或以剩余上界说明收敛。每轮明确假设、反证和验收阈值，先加最小测试，改一个主要变量，正确性与失败验证后执行独立配对复测。可改共享库、CUDA、SDK、Worker、私有 provider 和部署配置。优先检查混合命中的并行收益、描述符量、限宽与队头阻塞、队列同步、冷热竞争、低收益回填、写与回收争用。CPU 对照同 NUMA、IRQ 避让、发起与回收分核及默认调度，保持配额一致。
4. 保存每轮基线、命令、状态、补丁、结果与回滚点。超过 A/A 噪声且无显著正确性、资源或 p99 退化才保留。负结果记录后回滚，更新基线，再找下一瓶颈。禁止丢校验、漏写、少算后台、篡改门槛或用另一端的隐性 CPU 换取胜出。

## 六　决选与本地归档

筛选轮不作性能排名。每个候选至少五对独立进程 AB/BA 交替，先同配置 A/A 再 A/B。按整轮做配对重采样，报告差值、比值与置信区间。每轮目标至少 1,000 个独立稳态批、层和 ITL，不能按同一批中的请求数凑样本。核对 compare 的 exclusions。EXPLORATORY_ONLY 保留原标记。用未见过的种子冻结后一次开启保留集。下例只做保留集，独立配对另做。BASELINE 和 WINNER 选择已通过的同写协议策略。若两路最优不同，用各自的最佳策略再组成同配置 full 对照，保留生成文件和差异。任何代码修改先在干净树重放再复核。

```bash
: "${BASELINE:?}" "${WINNER:?}"
fusion_trial reserve-before full origin "$PRIVATE/holdout.json" "$BASELINE" 5 14400 --five
fusion_trial reserve-after full origin "$PRIVATE/holdout.json" "$WINNER" 5 14400 --five
```

现场最终交付目录 OUT 仅保留脱敏 UTF-8 文本，总计最多 50 文件，每文件最多 5,000 行，每行最多 16 KiB。无二进制、压缩包、perf.data、原始 trace、物理地址、私有路径、设备唯一编号、IP、密钥和真实用户数据。私有原始资料留在现场独立目录，禁止上传或向外搬运。补丁按提交或完整文件拆分，交付前自动核对格式、行数、摘要、重放顺序、干净树重放和回归。

交付索引要能从结论回溯到版本、命令、配置差异、试验编号、轨迹摘要、逐轮数据、失败样本和补丁。保留每组直方图与分母、足以复算 p99 的有序尾样本、最慢及匹配正常层的原始阶段计数、双端系统热点和不可观测项。列出吞吐、含退出吞吐、批/层/ITL 分位、TTFT/TPOT 代理、CPU/token、内存峰值、有效与实际字节、读写放大和生命周期。分别给出 B089 与新版、各并发和容量范围的结果，区分已实测、推断和未验证。最后在现场汇报脱敏摘要、最终建议、回滚条件和遗留风险。
