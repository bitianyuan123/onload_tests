# 现场 Agent 完整任务 · R9 从 a529585 迁移，定位封页长尾、稳态取数与动态行调度

你负责 A、B 双机上的独立开发和验收。收到任务后直接执行，持续进行假设、修改、对照复测、保留或回滚和独立复验。现场 A 是有 GPU 的推理节点，B 是历史 KV 的远端 DRAM 池。长期主线为 `onload_tests/codex/hisparse-r9-compat`，包含 staged 和 RH2D。hisparse-lab 由另一位开发者负责，不切换、不修改、不合并其工作树。已有人在做 A 发起的 GPU READ 穿刺，先找该工作的当前状态和可信交付，避免干扰运行或重复修改驱动。

**本轮优先闭环写回。** 先看[295 ms 原始计数对账](r9-seal-evidence.md)、[协议、代码和本机对照](r9-private-seals.md)。再按需读[旧轮重算](r9-a529585-evidence.md)、[现场修复](r9-field-fixes.md)、[读取优化](r9-adaptive.md)和[开发机反例](r9-adaptive-results.md)。从现场 a529585 的部署接续，使用独立目录和下方固定提交。优先复用原会话的部署、私有 provider 和权限信息。新会话自行恢复，不能等待操作者提供历史记忆。

归档中五路 DS 三臂最慢的 80 个批间隔合计 720/720 落在封页步。合并两组保留集后，18 个远端计时轮中，边界比普通步平均长 295.858 ms，16 个串行 commit 可解释 292.829 ms。这个数字是待复核的旧回放结果。不能将其当作一次 RPC、每个 token 的代价或异步化后的必得收益。先完成第 1 节，在原有 staged 和 B WRITE 上优先执行第 5 节。将减少确认次数、真正多键发布、隐藏等待、消除尾页复制分开测。检查等待是否转移到下一层、首次读取、反压、回收或下个请求。除写回外，固定写策略后按第 2–4 节继续 READ、聚合、原生计划、动态旁路对照，再执行第 6、7 节的自主优化与独立复验。

上一轮 hot 指访问分布，all_hit_unchanged 只验证空计划，10 GiB 短轮没有封页。旧保留集 staged P2 相比 P0 少物化约 89%，native 调用总量却为 P0 的 2.42 倍，P0 还形成 A 端副本。不能用这些结果替代新版持租 A READ、逐行缓存、跨请求封页或 pinned 直写的实测。

## 工作边界和优先级

- 现场独占。在本任务内，除重启任一宿主机必须先获用户同意外，部署、编译、复现、开发、回滚、隔离测试、停启本任务的进程或服务、绑核、调优及采集无需等待确认。优先可恢复的操作，保留原配置和恢复步骤。现有 R5 或穿刺仍在跑时，先只读观察，使用独立目录完成不争用硬件的准备，待设备可用后继续。不要中断别人的任务。
- 只使用合成 KV。仅从批准的仓库拉取。任何文件、日志、数据和代码都不得传出现场，禁止推送、上传、外发补丁或开放外部访问。仅在批准的现场受控目录留存。每次用全新命名空间，不能以清库、放宽认证或跨租户注册换取成功。
- 第一轮先给可解释的短测结果。优先跑已配套 B089，完成 A 主存 READ、B WRITE、独立 A GPU READ 能力判定。GPU READ 未通过时继续测 packed、A READ staged、B WRITE 与 B WRITE 加后台主存 READ，修复独立问题。必要时同时推进新版 SDK 构建。硬件不支持、软件缺失、测试未跑和执行失败要分别记录。
- 优先复用已掌握现场状态的会话。首次接手读取[融合主线设计](r9-pull-design.md)、[环境重建](rh2d-environment.md)、[源池注册](r9-pull-native.md)、[控制协议](r9-pull-control.md)、[后台回填](r9-pull-cache.md)。[前一轮手册](r9-lease-field.md)仅用于复用原始 B WRITE、Worker、五路驻留和工具用法。版本、顺序和交付以本页为准。
- 首轮需要回答三个问题。准备好源后 128 步中还发生多少同步查询与传输 RPC。相同真实缺行下各路径端到端 p99、CPU 和总有效带宽如何。在相同 DRAM 和链路预算下，整页或逐行回填在哪些复用距离和压力下净受益，何时损害前台。不得将同机 owner 数据、CPU 模拟或一次微基准推广到真实推理。

## 1　固定版本，重建可回退环境

先查两机已有仓库、服务、进程和私有配置。若使用 HTTPS，可从 https://github.com/bitianyuan123/onload_tests.git 及同一组织的对应仓库 fetch。需要时从 `git@github.com:bitianyuan123/onload_tests.git`、`git@github.com:bitianyuan123/yuanrong-datasystem.git`、`git@github.com:bitianyuan123/vllm.git` 建本地 clone。根据实际路径填好下面的仓库根变量，每次选一个全新的绝对路径 `RUN_ROOT`。两机使用同一套源码。A 需要 vLLM，B 可以省略。命令按段执行，失败先诊断再恢复，不能把 shell 退出当成工作结束。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REPO:?}" "${DS_REPO:?}" "${RUN_ROOT:?}"
mkdir -m 700 "$RUN_ROOT"
export OUT="$RUN_ROOT/evidence"
mkdir "$OUT"
branch=codex/hisparse-r9-compat
code=ed77138064bbeeb2b6d44dfb96e33ab03ccc173e
vcode=bc0c5ce6da5296238aff340b3981d209461cc10c
flavor=${DS_FLAVOR:-b089}
case "$flavor" in
  b089) dcode=e4abc8c60d0808ece9b27cb0b581005e8e406cff ;;
  mainline) dcode=3cc528f1c426a578e22ccb9f16acde42eea6710b ;;
  *) exit 2 ;;
esac
checkout_r9() {
  local repo=$1 name=$2 sha=$3 target=$4 remote=${REMOTE:-bty}
  git -C "$repo" remote get-url "$remote" >/dev/null 2>&1 || remote=origin
  git -C "$repo" fetch --no-tags "$remote" "refs/heads/$name"
  git -C "$repo" merge-base --is-ancestor "$sha" FETCH_HEAD
  git -C "$repo" worktree add --detach "$target" "$sha"
  test "$(git -C "$target" rev-parse HEAD)" = "$sha"
}
checkout_r9 "$ONLOAD_REPO" "$branch" "$code" "$RUN_ROOT/core"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
checkout_r9 "$DS_REPO" "$branch-$flavor" "$dcode" "$RUN_ROOT/ds"
if [[ -n "${VLLM_REPO:-}" ]]; then
  checkout_r9 "$VLLM_REPO" "$branch" "$vcode" "$RUN_ROOT/vllm"
fi
cd "$RUN_ROOT/core"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

使用 `$RUN_ROOT/docs/compat` 中的新手册。确认 openEuler、内核、GPU 驱动、CUDA、UMDK、URMA 用户态与内核、provider、Jetty、UBMEM、GPU 映射能力、IOMMU、PCIe 实际协商速率和宽度、NUMA、MTU、EID/口对应、bonding 或独立口、CPU/GPU 温频和空载噪声。按[环境复原](rh2d-environment.md)和[B089 部署](urma-b089.md)保留已配套软件栈。记录脱敏拓扑和固件、构建参数、动态库路径对应的版本摘要。检查 A、B Worker 及其日志确实开启 URMA，确认业务端口流量，不能凭编译选项判断。

使用原环境已成功的构建流程，在新目录配套构建、安装同版 DataSystem Worker、客户端、Python 包和 pybind。两机复核进程映射、实际 import 和动态库，无旧 PYTHONPATH 污染。新版若缺配套硬件，只做能验证的最小回归并单列原因。`URMA_INCLUDE_DIR` 和 `URMA_LIBRARY` 取现场实际头文件目录和运行库路径。

```bash
cd "$RUN_ROOT/core"
python3 -B - <<'PY'
import hisparse_onload, yr.datasystem.hisparse as sdk
print(hisparse_onload.__file__, sdk.__file__)
assert callable(sdk.ReadLease.shm_region)
for k in ("acquire_scoped_reads", "acquire_cached_read_guard", "resolve_snapshot"):
    assert callable(getattr(sdk.HiSparseStore, k))
PY
test -r "$URMA_INCLUDE_DIR/urma_api.h"
test -r "$URMA_LIBRARY"
cmake -S hisparse_onload/native -B "$RUN_ROOT/urma-native" \
  -DHISPARSE_WITH_URMA=ON -DBUILD_TESTING=OFF \
  -DURMA_INCLUDE_DIR="$URMA_INCLUDE_DIR" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build "$RUN_ROOT/urma-native" --target hisparse_urma_writes -j2
export R9_URMA_LIB="$RUN_ROOT/urma-native/libhisparse_urma_writes.so"
for sym in bind_gpu_slot register_read_pool import_read_pool unimport_read_pool register_read_local bind_read_pool post_read_vector_chain poll_many; do
  nm -D --defined-only "$R9_URMA_LIB" | grep -E " hso_urma_${sym}$"
done
export HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE_DIR"
cmake -S hisparse_onload/native -B "$RUN_ROOT/row-native" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_ROW_ENGINE=ON -DPython3_EXECUTABLE="$(command -v python3)"
cmake --build "$RUN_ROOT/row-native" -j2 --target _hisparse_rows _hisparse_read_plan hisparse_copy test_host_copy
ctest --test-dir "$RUN_ROOT/row-native" --output-on-failure
export PYTHONPATH="$RUN_ROOT/row-native:$PYTHONPATH"
export HISPARSE_ROW_ENGINE=python HISPARSE_ROW_NATIVE_UNPACK=0 HISPARSE_READ_PLANNER=python
python3 -B -c 'import _hisparse_rows as r, _hisparse_read_plan as w; print(r.__file__,w.__file__); assert r.ABI == 1 and callable(w.plan) and all(callable(getattr(r,k)) for k in ("unpack","features","reserve","publish","admit","transfers","separate_slots","separate_targets"))'
HISPARSE_READ_PLANNER=native HISPARSE_ROW_ENGINE=native HISPARSE_ROW_NATIVE_UNPACK=1 \
  python3 -B -m pytest -q -rs onload_tests/test_row_engine.py onload_tests/test_row_cache.py \
  onload_tests/test_row_overlap.py onload_tests/test_r9_row_cost.py onload_tests/test_row_compare.py \
  onload_tests/test_adaptive_rows.py onload_tests/test_native_read_plan.py onload_tests/test_async_seal.py \
  onload_tests/test_r9_adaptive_field.py onload_tests/test_owner_gather.py onload_tests/test_host_cache_transport.py
python3 -B -m onload_tests.r9_row_primitives --loops 500 --trials 6 > "$OUT/primitives.jsonl"
HISPARSE_ROW_ENGINE=native HISPARSE_OPS_LIBRARY="$RUN_ROOT/row-native/libhisparse_copy.so" \
  python3 -B -m onload_tests.r9_row_cost --mode pull packed --cache rows --planes --move-targets \
  --steps 100 --warmup 20 --pattern burst spread > "$OUT/cpu-tail-check.jsonl"
python3 -B -m pytest -q -rs onload_tests/test_pull_*.py onload_tests/test_background_read.py \
  onload_tests/test_read_segments.py onload_tests/test_urma_read_queue.py onload_tests/test_r9_shm_owner_check.py
python3 -B -m pytest -q -rs onload_tests/test_row_cache.py onload_tests/test_row_compare.py onload_tests/test_r9_row_history.py
python3 -B -m onload_tests.r9_row_hot_probe | diff -u "$RUN_ROOT/docs/compat/r9-row-hot.jsonl" -
python3 -B -m onload_tests.r9_row_replay > "$OUT/history-one.jsonl"
python3 -B -m onload_tests.r9_pull_loopback > "$OUT/software-check.jsonl"
```

CPU 回放只校验软件。B 的 `DS_B_LOCAL` 指向 B 独占 Worker 的私有配置，`B_ID` 从实际 Worker 查询。在 B 单独检查四个 C4 对象的地址、内容、授权和回收。

```bash
python3 -B -m onload_tests.r9_shm_owner_check --config "$DS_B_LOCAL" --owner-id "$B_ID" \
  --steps 128 --chunk-bytes 65536 --max-registered-bytes 8388608 --output "$OUT/shm-check.json"
```

对照[真实 SHM 检查说明](r9-pull-shm.md)。确认完整载荷只读视图可借用，切片、错版本、已释放租约拒绝，四页在 B、无 A 镜像。CPU 模拟注册范围只作容量规划。实际 MR 锁页用设备计数、进程与内核指标交叉验证。

### 现场私有 provider 和配套环境

- 按[现场补丁与部署说明](r9-field-fixes.md)核查 A/B 的实际 import 路径和进程加载库。C 端已内置 GPU slot 绑定，不要叠加旧 stash。私有 dualreg_site/server_b.py 不在公共仓库；先做反向检查，只有确实先做整对象校验再切片的 provider 才能按文档补丁改记 verified。保留 strict 的错账拒绝和未验证负例。旧档按 256 B 向上对齐的 9,216→12,288 B 需保留为 1.33×。不得通过将 raw 改成 planned 绕过 exact 校验。本次 exact+standard 的 provider 必须按真实选中区间返回，无法满足时隔离旧版对照。
- 实测 A 设备、B 设备、应用和 Worker 生效环境。逐进程检查 DS_UB_DEV_NAME。旧现场客户端明确 pin 到已验证设备后消除了 bonding 默认选择造成的 status 4。新环境按实际枚举选择，不硬套设备名。切 rail 后先排空并重启本任务 server_b，首个 session_init 携带目标全部口。校验两端 read policy、integrity、认证和 API 版本。Worker 重启后刷新 placement ID 并等就绪。B 可用系统 python3。
- 旧双口 required 只见 rail_1 完成 384 WR。双口可配置与双口同时出流分列。每个口独立运行，再用足够大的可分片请求核对两口均有完成字节、CQE 和匹配硬件计数。保留实际物理口标签映射的脱敏版本。单次 SIGBUS 未定因，先核对共享段容量、驻留、生命周期和映射撤销时序。

## 2　先证明方向和可见性

复用现场穿刺中的可信通道、设备映射和同步实现。`site_read:make_probe` 与 `site_write:make_probe` 是要在现场适配的工厂，接口和实例见[方向探针](../../onload_tests/r9_read_probe.py)、[方向对照与现有接口](r9-direct-read-design.md)及[原手册的 A 主动 READ 与 B WRITE 小节](r9-lease-field.md)。缺失时直接在现场隔离分支开发，并保留脱敏补丁。不要用 CPU 模拟、地址常量、无操作屏障、静默回退或从 B 反向读 GPU 代替证据。

```bash
probe_r9_direction() {
  local method=$1 dst=$2 tag=$3 rc=0
  python3 -B -m onload_tests.r9_read_probe --factory "site_${method}:make_probe" \
    --route "$method" --target "$dst" --pattern clustered --layout guarded \
    --iterations 32 --warmup 0 > "$OUT/$tag-$method-$dst.json" || rc=$?
  printf '%s %s %s %s\n' "$tag" "$method" "$dst" "$rc"
  return "$rc"
}
probe_r9_direction write host first || echo "inspect host WRITE"
probe_r9_direction read host first || echo "inspect host READ"
probe_r9_direction write gpu first || echo "inspect GPU WRITE"
```

A 主存 READ 完成且 GPU 本地目的映射、写权限、保护区和排空机制已确认后运行 `probe_r9_direction read gpu first`。先单口 0、单口 1，后双独立 UDMA，固定总队列额度，再做每口同额度。按条件追加 linear、isolated、compact。验证 A 发起、B 源 DRAM、A 本地 GPU 为目的的 opcode 和真实注册，A 的 CUDA 消费流直接做地址相关校验，每轮改变毒值，覆盖非默认流、块边界、C4 scale/padding、乱序完成、旧数据及目标复用。先验证小范围再扩容。禁止将 BAR/MMIO 当普通主存 pin。若尚无安全可用映射，标记缺失层级并继续主存 READ 和 B WRITE。

每个方向记录注册/导入/绑定/操作/完成/可见性/释放在哪一环成功或失败。核对每口 post、WR、SGE、CQE、CQ poll、实际完成字节、两端端口计数差、无载噪声和进程归因。CQE 未给可靠长度须标为未验证。双口要分别证明有同一批的有效载荷，扣除心跳和其他服务。只有逻辑 rail 数或总带宽时保留“物理口归因未证实”。退出码 77 为未具备能力，其他错误追到根因处理，不把未执行算通过。

## 3　接通换入主线

1. B 为每条已鉴权连接创建一个 `OwnerMetadata` 与 `OwnerReadPool`。授权只能来自可信写入/准入路径。按 `(key,size,digest)` 查本地 `(scope_token,ref,handle)`，检查连接、命名空间、role、代次、权限和对象存活。传实际 `owner_id=B_ID` 做独占放置校验。只在隔离专用池使用 `isolated=True`，先设 64 KiB 分片、有限注册预算和 SDK 周转空间。禁止单凭 A 上报的对象名授权。
2. 复用鉴权控制连接，按[双端协议](r9-pull-control.md)接 `OwnerReadControl / ReadControl`，只在准入、增量、退役和关闭时交互。双边统计调用次数、字节和耗时。本机授权复核不得调用远端。准备回复丢失时先隔离并对账。单对象 ticket 退役后段仍可能有效，换租户或重用不可信空间前先彻底排空和注销。
3. 依[原生装配示例](r9-pull-native.md)安装现场 Python 包入口 `[project.entry-points."hisparse_onload.pull_transports"]` 下的 `site_pull = "site_pull:make_pull"`。工厂参数 `reader, owner, mode, profile, namespace, options`，返回 `PullTransport`。连接代次、过期、GPU 目的 slice、Jetty/CQ、完成、CUDA 消费屏障与 revoke 由现场接入，使用 `NativeReadPoolExporter/Importer` 和 `NativePullBinder`。主存使用专用页对齐的一维 pinned uint8 slab。同一地址同时有 CUDA 与 URMA 注册。对齐和区间不足时明确拒绝。若目标为 GPU，验证 grant 与真实张量地址及字节完全一致。`is_live` 只查本地状态。前台和后台必须使用不同 Jetty、CQ，先以一页后台在途验证。
4. B WRITE 继续使用现有 multirail 服务、相同 `device_gather_limit` 和读策略签名，先完成[原手册第 4 节](r9-lease-field.md)的 owner 批量取数和回执。切换旧配置前确认上轮已排空。不要拿 R9 的主动 READ 插件替代 WRITE provider。
5. 各臂创建独立私有配置。共用 `local=A, owner=B`、窗口、namespace 规则、`durable=false`、`integrity_mode="standard"`。便携探针每进程分配随机 namespace，现场 provider 需接收该实际值。正式基线关闭 `demand_prepare`。不要把含凭据和地址的实际文件带入交付。

| arm | 配置变量 | 生效要求 |
|---|---|---|
| `packed` | `DS_STAGED` | staged，原生 packed_intervals，关闭 host_cache 和 read_transport |
| `write` | `DS_REQUIRED` | required，原有 B multirail WRITE，owner 批量，无缓存 |
| `pull-host` | `DS_PULL_HOST` | staged，加 `"read_transport":{"provider":"site_pull","foreground":"read"}`，移除 WRITE provider、rh2d_multirail 和 host_cache |
| `pull-gpu` | `DS_PULL_GPU` | 上一配置改 required，仅在 A GPU READ 通过后使用 |
| `write-cache` | `DS_WRITE_CACHE` | 在 write 上按[完整增量配置](r9-pull-cache.md)加前台 write 与双注册后台 READ，保留 WRITE provider |
| `pull-cache` | `DS_PULL_CACHE` | 在 pull-gpu 上加同一 host_cache，前台仍为 read |

## 4　先建立可用路线的对照

在 A 编译和核对 CUDA 算子。可独立先跑主存能力与 B WRITE，原始 vLLM 扩展未编译时并行修复，不阻塞其他组。沿用原 vLLM 的 C4 换入算子独立测一次，分别对比设备已有计划、CPU 计划上传、逐片复制、UVA 预建和动态计划。记录真实加载库、stream、设备、H2D 字节和保护区。下列命令须在 A 同一 shell 中按已验证能力构建参数。没有对应能力的可选变量留空，记录原因。若某臂在运行时失败，先保存状态、排空和恢复，再用新标签对其余臂补跑。

```bash
cd "$RUN_ROOT/core"
bash onload_tests/compile_cuda.sh shared "$RUN_ROOT/hbm-native"
export HISPARSE_OPS_LIBRARY="$RUN_ROOT/hbm-native/libhisparse_copy.so"
nm -D --defined-only "$HISPARSE_OPS_LIBRARY" | grep hisparse_gather_uva
python3 -B -m onload_tests.hbm_pair_probe --rows 64 --miss 16 --batch 1 \
  --row-bytes 576 --warmup 10 --steps 100 --seed 917 --output "$OUT/hbm-first.json"
export HISPARSE_INTEGRITY_MODE=1 HISPARSE_READ_POLICY=3 HISPARSE_PACKED_INTERVALS=1
export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 HISPARSE_DIRECT_DEPTH=1
export HISPARSE_BATCH_ACQUIRE=1 HISPARSE_STAGED_PIPELINE=0 HISPARSE_UVA_MIN_SPANS=0
unset HISPARSE_STAGED_CACHE_BYTES HISPARSE_STAGED_LEASE_BYTES HISPARSE_STAGED_RANGE_CACHE_BYTES
unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
arms=(--arm packed "$DS_STAGED")
add_r9_arm() {
  if [[ -n "$2" ]]; then test -r "$2"; arms+=(--arm "$1" "$2"); fi
}
add_r9_arm write "${DS_REQUIRED:-}"
add_r9_arm pull-host "${DS_PULL_HOST:-}"
add_r9_arm pull-gpu "${DS_PULL_GPU:-}"
add_r9_arm write-cache "${DS_WRITE_CACHE:-}"
add_r9_arm pull-cache "${DS_PULL_CACHE:-}"
compare_r9() {
  local label=$1
  shift
  python3 -B -m onload_tests.r9_pull_compare "${arms[@]}" --out "$OUT/$label" "$@"
}
compare_r9 smoke --steps 16 --budget-seconds 180
compare_r9 verify --steps 128 --diagnostic --reverse --budget-seconds 420
HISPARSE_UVA_MIN_SPANS=1 compare_r9 uva --steps 128 --budget-seconds 420
reports=("$OUT/verify/packed.json")
if [[ -f "$OUT/verify/pull-host.json" ]]; then reports+=("$OUT/verify/pull-host.json"); fi
python3 -B -m onload_tests.r9_decode_read_audit --reports "${reports[@]}" > "$OUT/reader-audit.jsonl"
```

末条默认检查 packed 和已完成的 pull-host。UVA 组用同一轨迹筛选映射内存 kernel。核对 `read_uva_batches`、`read_uva_spans` 和 GPU trace，超过 128 段、地址不可用或符号缺失时可能回到逐片复制，不能仅据开关判定生效。预算为批间软限制，75 表示已到安全边界。检查当前慢项是启动、建池、注册、历史发布、等待、退出还是每步 gather 后再恢复。不可强杀在途 DMA。若启动很慢，先按两臂复测，优先给第一份 16 步证据。诊断运行有逐步快照，性能决选去掉 `--diagnostic`。

- 默认 mixed 轨迹是线性 64×576 B，每步 4 对象、2 消费者、每消费者 3 行，唯一源 9,216 B，目标 13,824 B。每轮校验所有有效行与哨兵、全命中空计划、清理结果和相同输出摘要。staged READ 按唯一源取数。GPU READ 允许相同源写往两个不同目标，默认每步实际选中 13,824 B。额外的 4,608 B 是分发成本。不能从源区间无空洞宣称没有重复流量。混合组还要累计后台字节。
- `r9_pull_compare` 检查软件阶段、路径和 READ 计数。`physical_transport_verified=false` 保留原值，另附硬件证明。`measured_source_bytes=null` 表示需补 B 端实测。只有 A/B 双端控制计数、Worker Get、QueryMeta 和设备证据同时完整，才允许给出稳态零同步元数据与零传输 RPC 的结论。`pull_prepare_calls`、`pull_demand_prepare_calls` 和 `pull_retire_calls` 在固定源计时区间应为 0。WRITE 冷批仍有授权和转发请求。
- 给出首步、扣首步、hot、cold、全体的 p50/p95/p99/max，端到端、提交线程、CPU 核秒、吞吐、实际入 HBM 字节、每批 WR/SGE/post/CQE、每口完成字节、主存复制量、峰值和回收。单列发布、resolve、准入、首次 bind、每步、退役和关闭。16/128 步仅作筛选。每轮同步 GPU 并逐字节比较的探针不代表持续模型的 TPOT。

### 4.1　同预算比较无缓存、整页池和页内行池

本轮必须实测这一节。先用线性 576 B，旧页池与行池相同容量，后台同限速。较大容量要同时扩大实际工作集。若图省事只反复选同一组 token，第二次起几乎全命中，不能判断混合访问时的收益。选择 `sticky` 保留部分固定行，其他行逐步变化。补 `hot`、`cold` 和 `mixed`，按复用距离复核是否真的冷。便携驱动从 HBM miss 后起测，不会自动模拟 HBM 命中。

先对已接通的路线建私有配置。`DS_WRITE_CACHE` 与 `DS_PULL_CACHE` 应已经按第 3 节配置独立主存 READ 通道。即使 GPU READ 不成立，也要用验证好的 A 主存 READ 配合 B WRITE。若暂时只有 packed，先跑 packed 的两臂。所有示例变量均为现场私有 JSON 的绝对路径，保留已有 provider、认证与连接参数，涉及相对引用的路径先改为绝对路径，避免派生配置失效。禁止把该目录打包。`pull-host-rows` 需要 `site_pull` 提供已锁页、注册、长度至少等于 `capacity_bytes` 的 staging 区。`write-rows` 与 `pull-gpu-rows` 需要前台设备目标，staging 为空，后台单独注册行池。所有 READ 路线的 `binder.check_live()` 或 `control.check_live()` 均须可用且只检查本地状态。禁止用恒真桩。按原生接入示例检查 `NativePullBinder`。

```bash
mkdir -p -m 700 "$RUN_ROOT/private"
make_r9_cache_case() {
  local tag=$1 base=$2 route=$3 kib=$4 threshold=$5 protected=$6
  local cfg="$RUN_ROOT/private/$tag.json"
  python3 -B - "$base" "$cfg" "$route" "$kib" "$threshold" "$protected" <<'PY'
import json, sys
from pathlib import Path
src, dst, route, kib, hits, pct = sys.argv[1:]
c = json.loads(Path(src).read_text())
cap = int(kib) * 1024
direct = route in ("write-rows", "pull-gpu-rows", "write-cache", "pull-cache")
if direct:
    assert c["read_transport"].get("foreground", "read") == ("write" if route.startswith("write") else "read")
elif route == "pull-host-rows":
    assert c["read_transport"].get("foreground", "read") == "read"
else:
    assert route == "packed-rows" and not c.get("read_transport")
    c["packed_intervals"] = True
assert not c.get("durable", False) and c.get("integrity_mode", "standard") == "standard"
c["rh2d_mode"] = "required" if direct else "staged"
bg = dict(rate_bytes_per_sec=67108864, burst_bytes=65536, max_pending_bytes=min(cap, 131072))
pages = c.pop("host_cache", None)
assert "row_cache" not in c
if route.endswith("-rows"):
    cfg = dict(capacity_bytes=cap, slot_bytes=576, admission_hits=int(hits),
               protected_percent=int(pct), history_entries=8192)
    if direct:
        cfg["background_read"] = dict(bg, max_batch_bytes=65536)
    c["row_cache"] = cfg
else:
    assert pages["fill_path"] == "dualreg" and pages["allow_required_hits"] is True
    pages.update(capacity_bytes=cap, admission_hits=int(hits), reuse_window_bytes=cap,
                 background_read=dict(bg, min_observations=int(hits)))
    c["host_cache"] = pages
with open(dst, "x", encoding="utf-8") as out:
    json.dump(c, out)
PY
  add_r9_arm "$route" "$cfg"
}
r9_cache_grid() {
  local tag=$1 kib=$2 staged_hits=$3 protected=$4
  arms=(--arm packed "$DS_STAGED")
  make_r9_cache_case "$tag-packed" "$DS_STAGED" packed-rows "$kib" "$staged_hits" "$protected"
  if [[ -n "${DS_PULL_HOST:-}" ]]; then
    add_r9_arm pull-host "$DS_PULL_HOST"
    make_r9_cache_case "$tag-host" "$DS_PULL_HOST" pull-host-rows "$kib" "$staged_hits" "$protected"
  fi
  add_r9_arm write "${DS_REQUIRED:-}"
  if [[ -n "${DS_REQUIRED:-}" && -n "${DS_WRITE_CACHE:-}" ]]; then
    make_r9_cache_case "$tag-wp" "$DS_WRITE_CACHE" write-cache "$kib" 2 0
    make_r9_cache_case "$tag-wr" "$DS_WRITE_CACHE" write-rows "$kib" 2 "$protected"
  fi
  add_r9_arm pull-gpu "${DS_PULL_GPU:-}"
  if [[ -n "${DS_PULL_GPU:-}" && -n "${DS_PULL_CACHE:-}" ]]; then
    make_r9_cache_case "$tag-gp" "$DS_PULL_CACHE" pull-cache "$kib" 2 0
    make_r9_cache_case "$tag-gr" "$DS_PULL_CACHE" pull-gpu-rows "$kib" 2 "$protected"
  fi
}
r9_cache_grid small 64 2 75
compare_r9 sticky-smoke --pattern sticky --steps 16 --objects 4 --fanout 2 --ranges 3 --seed 917 --budget-seconds 240
compare_r9 sticky-64 --pattern sticky --steps 128 --diagnostic --reverse --budget-seconds 480
r9_cache_grid medium 256 1 75
compare_r9 sticky-256 --pattern sticky --steps 128 --diagnostic --budget-seconds 480
```

以上两档用于快速找异常，不得将容量和阈值同时变化的结果当成单因素实验。`r9_cache_grid` 每次使用新 tag，`compare_r9` 每次使用新输出标签，已有结果不覆盖。时间紧先按相同 seed 只保留同一路线的对照，再扩展。控制每轮规模，首次长耗时先查初始化与准入。`compare_r9` 自动为两种混合路径增加 `--hybrid`。全冷纯直通与混合组分表，不要把本地命中算成 RH2D 传输。

1. **正确性和命中**。新四臂的 `host_fill` 必须为 `rows`。查 `summary.json` 的 `row_cache` 与每臂 `evidence.transfer`。对三种有复用的轨迹至少做一次含冷热混合的证明，检查相同页中已命中的行确实没有再发远端读取，冷行未被漏读，双目标、C4 value/scale 与跨步目标换位正确。核对 `row_unique_hits / row_unique`、`row_hits / row_requests`、`row_unique_hit_bytes / row_unique_bytes`、`row_full_hit_batches / row_batches`、部分命中、未命中和首次可用步。`read_host_cache_pages` 只算选中行全中的请求项。整页组按相同输入还原选中行和全批指标。空分母写未定义。
2. **等预算与反例**。分路线选代表组合，在 64、256 KiB 内分别固定其他变量测 staged 准入 1/2、保护比例 0/75。直通先 2，再试 3/4，另做相同距离窗口和关闭距离限制的对照。试 8/32 对象和超过缓存的轮换序列，反证纯扫描是否增加 CPU 和流量。扩大前先核对 B 授权和 SDK 周转空间。保留旧 staged 页池控制组，按 `residency_matched` 的实际回放比较；便携工具没有 staged 页池标签，不能拿 RH2D 的页池替代。跨工具必须对齐工作轨迹和测量边界，必要时在现场添加独立驱动。记录每个 reader 的槽数、临时区、有效字节、历史目录、锁页、注册和 SDK/Worker 增量。固定实际总本机 DRAM 后再选优。
3. **核账**。packed 冷物化和 `pull_staged_bytes` 分别应等于对应臂的唯一冷字节。记录 `row_sdk_copy_bytes`。GPU READ 冷传输按剩余消费者算，B WRITE 从 B 提交记录与设备补齐。合计前台、`pull_fill_bytes`、重试和失败传输，不能再把 `row_fill_bytes` 加一次。分开报告 H2D、URMA 和内存复制。主动 READ 需要核验双注册实际目的偏移与槽范围。无缓存同轨迹作为收益分母。保留工作集切换和冷流量不降的结果。
4. **反复优化**。按 `row_plan_ns`、`row_lookup_queue_ns`、`row_sdk_get_ns`、`row_sdk_copy_release_ns`、`row_scatter_ns`、`row_background_ns` 和 CPU/GPU 观测定位。关注小池频繁淘汰、多消费者 CPU 构造、UVA 失败回退、锁竞争、临时槽分批放大、后台挤占与停顿。对突发和 `max_batch_bytes` 单独试小值；验证 `row_rate_skips`、`row_budget_skips`、`row_foreground_overlaps`、`row_fill_errors`、`row_inflight`。用 CPU 参考重放检查计数，真机计时不能在每步等待回填。发现超时、授权变化、短读、scale 不完整或槽复用错误先修正确性。至少复测行池关闭的对照，若时延收益不稳或 p99 退化，维持关闭。
5. **真实业务的决定性对照**。执行第 5 节多步 decode，与无缓存和整页缓存使用相同 HBM 淘汰、同一批次边界与相同请求到达。先确认每步 `gather_batch` 实际经行目录，真实缺行逐步对齐；若适配器仍绕开该路径，先修复适配与测试。保持首步、持续 decode、整请求和撤销排空四套口径。最后给出推荐容量、阈值、应关闭的负载和证据不足的场景。

### 4.2　必须执行的 C4 长尾、原生规划和分平面对照

本轮决定是否保留优化的主要实验。第 4.1 节创建的线性配置继续保留。下面命令在同一 shell 使用 `r9_cache_grid` 和 `compare_r9`，为 C4 生成独立配置。C4 对象含 64 个 value、64 个 scale 和 64 B padding。`--layout c4 --row-bytes 584` 启用分段几何，单写 `--row-bytes 584` 仍是线性。每批 8 对象各 4 行、32 个移动目的，交替校验全部 18,688 B 及目标保护区。用不同行号、不同步和地址相关源字节核查设备消费与空计划。

```bash
cd "$RUN_ROOT/core"
r9_cache_grid c4 64 1 75
c4_base=("${arms[@]}")
row_variants() {
  local tag=$1 engine=$2 planes=$3 unpack=$4 sg=$5 dg=$6
  local i arm src dst
  arms=()
  for ((i=0;i<${#c4_base[@]};i+=3)); do
    arm=${c4_base[i+1]}
    src=${c4_base[i+2]}
    if [[ "$arm" == *-rows ]]; then
      dst="$RUN_ROOT/private/$tag-$arm.json"
      python3 -B - "$src" "$dst" "$engine" "$planes" "$unpack" "$sg" "$dg" "$arm" <<'PY'
import json,sys
src,dst,engine,planes,unpack,sg,dg,arm=sys.argv[1:]
with open(src, encoding="utf-8") as f:
    c=json.load(f)
r=c["row_cache"]
r.update(slot_bytes=584,engine=engine)
if int(planes):
    r["slot_segments"]=[576,8]
if arm=="packed-rows":
    r["native_unpack"]=bool(int(unpack))
if c["rh2d_mode"]=="staged":
    r["staged_overlap_granule_bytes"]=int(sg)
else:
    r["overlap_granule_bytes"]=int(dg)
with open(dst,"x",encoding="utf-8") as f:
    json.dump(c,f)
PY
      src=$dst
    fi
    add_r9_arm "$arm" "$src"
  done
}
run_c4_pair() {
  local tag=$1 steps=$2
  shift 2
  local pattern
  for pattern in burst spread; do
    compare_r9 "$tag-$pattern" --layout c4 --page-rows 64 --row-bytes 584 \
      --objects 8 --ranges 4 --fanout 1 --warmup 20 --steps "$steps" \
      --seed 917 --pattern "$pattern" "$@"
  done
}
row_variants py python 0 0 0 0
run_c4_pair py-check 40 --diagnostic --budget-seconds 480
row_variants native native 0 0 0 0
run_c4_pair native-check 40 --diagnostic --reverse --budget-seconds 480
row_variants planes native 1 0 0 0
run_c4_pair planes-check 40 --diagnostic --budget-seconds 480
```

如十路同时启动总耗时过长，先缩减 `c4_base` 至同一路径的成对参数，例如 `c4_base=(--arm packed "$DS_STAGED" --arm packed-rows "$RUN_ROOT/private/c4-packed.json")`。使用新 tag，保留同次进程启动、注册、发布、首步、冷批与回收时间。必须覆盖已具备的每一种路线，不能只测最快的一种。旧版复验以 `b0c0149` 的隔离工作树加本版 `portable_onload_probe.py` 和 `r9_pull_compare.py` 为相同测量入口。用该版未带新字段的配置，只保留 `slot_bytes=584` 等旧字段。两版使用同一份实际 CUDA 复制库，禁止在原有现场验收目录覆盖脚本。

| 实验 | 预期和核对方式 |
|---|---|
| `burst` 与 `spread` | 每 20 步分别集中换入 32 行和每步换入 1～2 行。计时步数取 20 的倍数。首次准入、64 KiB 行池、已预热的 staged 参考组应为 95% 唯一命中，整批全中分别约 95% 和 0%。其他准入、RH2D 后台和页池使用实测值。两轨迹不能混作配对重复，按相同轨迹比较各臂输出哈希 |
| 原版 → Python → 原生 | `row_native_batches == row_batches`，缺模块不能记为通过。拆 `row_plan_ns / row_lookup_queue_ns / row_remap_ns / row_scatter_ns`。核查框架及 `AdmittedPrefix` 的前置校验。CPU 探针从 `PageTransfer.gather_batch` 起测，不能直接比较跨入口的绝对值 |
| 交错槽 → 分平面 | `row_planar_batches` 等于有效批数。以同样大小的 slab 比较 slot 与实际 A DRAM 地址。核对 `row_cold_segments`、`row_direct_slot_bytes`、read bytes、SGE、WR、post、CQE。只允许双连续段合并。按页孤立一行与连续 4/8/16 行分组，禁止把 SGE 减少直接写成更少的 WR 或门铃 |
| packed 解包 | 仅 packed-rows 对比 `row_variants unpack native 1 1 0 0`。在同一组命令下复跑 `run_c4_pair` 及 `compare_r9 unpack-partial --layout c4 --row-bytes 584 --objects 8 --ranges 4 --fanout 1 --pattern sticky --steps 128 --warmup 20`。检查 `row_native_unpack_calls`、`row_sdk_copy_bytes`、`row_sdk_get_ns` 和 `row_sdk_copy_release_ns`。CPU 的 partial 负例必须复现或解释。仍有一次 SDK 数据到槽的复制 |
| 真实 READ 直填 | 源 B 的被授权只读页、A 的 slab 与槽偏移要和 MR、实际 DMA 目的、CUDA 消费地址相符。检查地址关系后只归档布尔结果、长度和归一化偏移。要求没有相同冷载荷的 CPU 重排。前台 READ 与混合后台分开举证 |
| 热冷交叠 | 阅读[完成协议](r9-row-overlap.md)。只有已证实设备并发粒度和映射安全时，分别给 `row_variants` 的第 5、6 个参数传入实际主存、GPU 粒度，其余保持 0。先 `sticky` 混合负载，再 `spread`。对照串行、仅主存、仅 GPU、通过后组合。若只能独占整片注册区，禁止强开 |

```bash
# 仅在相应方向的隔离能力验证通过之后执行，未验证方向保持 0。
sg=${VERIFIED_HOST_GRANULE:-0}
dg=${VERIFIED_GPU_GRANULE:-0}
if ((sg > 0 || dg > 0)); then
  row_variants overlap native 1 0 "$sg" "$dg"
  compare_r9 overlap-mixed --layout c4 --row-bytes 584 --objects 8 --ranges 4 --fanout 1 \
    --pattern sticky --steps 128 --diagnostic --budget-seconds 480
  run_c4_pair overlap-check 100 --diagnostic --budget-seconds 480
fi
```

检查 `row_partial_batches`、`row_overlap_batches`、`row_overlap_conflicts`、`row_staged_conflicts`、`row_overlap_prepare_ns`、`row_overlap_cold_ns`、`host_cache_drain_release_ns` 和 `row_overlap_wall_ns`。时间线要证明热 GPU 操作与冷 DMA 有交集。只缩短主机等待、混合批全部串行、后台填充为零时均不得宣称物理并行成功。测试跨 granule 的 value、共享 granule 的 scale、非默认流、目标先写后复用、重叠 view、冷端超时、热事件失败、双边失败和关闭。失败状态下不能发布半行、复用未知在途槽或继续 attention。

对所有具备条件的路线，带入第 5 节持续 decode。分别记录历史行和 decode 新增行同时需要换入的步骤，统计每步 swap/gather 次数。若实现本来已合并，注明证据。若有两次调用，在同层、相同可见性与授权边界内尝试一次提交，分别对关闭池和行池做消融。对不同完成依赖和跨层行禁止强行提前合并。比较总冷字节、页版本替换、CoW、写回和整步 p99。把冷批分布变化和调用次数变化分开。不要人为制造每四步一次的周期去替代真实请求。

诊断轮保留慢样本索引、各批实际缺行和跨页数、计时边界及各阶段原始差分。以完整试次为单位分层重采样，分别汇报 p50/p95/p99、慢批比例、提交线程和全进程 CPU、按 0/1/2/3～8/9～31/32+ 个冷行分组的条件分布。至少保留 p99 对应的真实慢样本。比较同一批样本中的独占阶段，避免各阶段 p99 相加。决选关闭逐步记录，至少 5 对独立进程，每次 ≥1,000 个有效步。启动时间异常时先出短测和定位，不能以 40 步宣称 p99 有效。

### 4.3　原生 READ、动态准入与并行独立对照

第 4.2 节的 `c4_base`、`row_variants` 和 `compare_r9` 在同一个 shell 中使用。先保留一对无池和同路径行池，避免无变化的对照反复启动。每种路径独立生成标定文件，可用同名环境变量 `R9_COST_TABLE` 指定本机 JSON，格式为 arm 名到 [Costs 参数](r9-adaptive.md) 的字典。缺省值只供试通流程。每次复测使用新 tag 和输出目录。

```bash
cd "$RUN_ROOT/core"
schedule_cases() {
  local tag=$1 sample=$2 sg=$3 dg=$4 reread=$5
  row_variants "$tag" native 1 0 "$sg" "$dg"
  local i arm cfg
  for ((i=0;i<${#arms[@]};i+=3)); do
    arm=${arms[i+1]}
    cfg=${arms[i+2]}
    if [[ "$arm" != *-rows ]]; then continue; fi
    python3 -B - "$cfg" "$arm" "$sample" "$reread" <<'PY'
import json, os, sys
from pathlib import Path
path, arm, sample, reread = sys.argv[1:]
c = json.loads(Path(path).read_bytes())
table = os.environ.get("R9_COST_TABLE")
cost = json.loads(Path(table).read_bytes())[arm] if table else {}
direct = c["rh2d_mode"] == "required"
cost.update(scratch_slots=0 if direct else 32, sample_every=int(sample),
            max_reread_bytes=int(reread) if direct else 0)
c["row_cache"]["adaptive"] = cost
Path(path).write_text(json.dumps(c))
PY
  done
}
run_schedule() {
  local tag=$1 pattern=$2 n=$3
  shift 3
  compare_r9 "$tag" --layout c4 --row-bytes 584 --page-rows 64 --objects 8 --ranges 4 \
    --fanout 1 --seed 917 --pattern "$pattern" --steps "$n" --warmup 20 --budget-seconds 480 "$@"
  local log
  for log in "$OUT/$tag/"*-rows-steps.jsonl; do
    if [[ -f "$log" ]]; then
      python3 -B -m onload_tests.r9_row_diagnose "$log" > "${log%.jsonl}-diagnosis.json"
    fi
  done
}
sg=${VERIFIED_HOST_GRANULE:-0}
dg=${VERIFIED_GPU_GRANULE:-0}
row_variants wr-ref native 1 0 0 0
export HISPARSE_READ_PLANNER=python
run_schedule wr-python phase 128 --diagnostic
export HISPARSE_READ_PLANNER=native
run_schedule wr-native phase 128 --diagnostic --reverse
schedule_cases fixed-scratch 1 0 0 0
run_schedule fixed-scratch phase 128 --diagnostic
schedule_cases admit-only 16 0 0 0
run_schedule admit-only phase 128 --diagnostic --reverse
schedule_cases adaptive 16 "$sg" "$dg" 0
run_schedule adaptive phase 128 --diagnostic
run_c4_pair adaptive-tail 100 --diagnostic --budget-seconds 480
if [[ -n "${DS_WRITE_CACHE:-}${DS_PULL_CACHE:-}" ]]; then
  run_schedule uncapped-control onehot 128 --diagnostic
  schedule_cases capped 16 "$sg" "$dg" 1168
  run_schedule capped onehot 128 --diagnostic --reverse
fi
```

1. `phase` 每 64 步切换固定热集、连续扫描、新热集、半热半冷，目的槽每步移动。检查新热点几步后真正命中。补 hot、sticky 和跨请求 fanout。onehot 保持相邻两步仅 1 个共同源行，另外 31 行连续扫描，核查实际行池命中数。上限组必须加同样输入的 0 B 组。如果没有触发 bypass，就写未触发。GPU READ 尚未通时用 B WRITE 加主存后台 READ 测混合。
2. 先用 `wr-python` 与 `wr-native` 单独确认 WR、SGE、post、CQE、各 rail 字节、输出一致，`pull_staged_native_plans`、`pull_gpu_native_plans` 或 `pull_fill_native_plans` 与对应实际 batches 相等。若只跑 packed 或 B WRITE 前台，不得声称测过原生 READ。检查 NumPy 输入兼容回退。再固定引擎和布局，比较相同临时槽预算的固定准入、动态准入、固定并行、动态并行及限额重读。
3. 用独立训练 seed 和固定 CPU/GPU 频率，分别按冷行数、连续区间数、扇出、页数扫固定字节，再固定区间数扫字节。拟合 `cold_fixed_ns + run_ns × R + bytes × 1000 / cold_bytes_per_us`。热路径用全热条件和独立 DMA 事件估计，额外流提交、粒度检查与两路 join 计入 overlap_ns。按每个实际新增入池行估算 admission_ns。系数非负，带宽至少 1 B/µs，保存每臂参数、样本范围、残差与 A/A 噪声。冻结参数后更换 seed 和访问阶段，不要在留出数据上调参。
4. 检查各模式 `row_policy_ns` 决策开销、`row_source_runs/row_cold_runs`、`row_policy_stream/sample/reheat/no_room/bypass`、`row_reread_bytes/row_reread_unique_bytes`、`row_parallel_candidates`、实际重叠和保护区冲突。归档时展开缩写，写出各计数器原名。决策估计值不要与实测相加。`row_e2e_ns` 含内部冷调用，`row_nested_read_ns` 单列。对触发旁路的批逐批验证原始 HBM miss、热行重读上限、逻辑扇出、唯一源字节、额外后台流量和零回退。默认与 staged 组要求热行重读为 0。
5. 对每个候选做控制变量优化，保留收益、反例及不适合的负载。特别复核单行路径和热点突变。所有组合先做逐步诊断，决选改为无逐步记录的独立进程。真实 GPU timeline 未证明重叠时只报并行尝试次数。若短测仍以 Python 为主，先看命中步骤的 guard、计划、描述符和 CUDA 提交，再看冷步的分组、地址翻译、WR 编排、ctypes 到 post 和 CQ 循环。按真实开销选择下一处原生改造，保留过期版本、错误代次、无效 CQ 和回收测试。

## 5　覆盖实际 HiSparse 工作负载

### 5.1　先分离写入和确认成本

不必等新的 GPU READ provider。检查实际进程使用的 Worker、SDK、pybind、owner 路由、Master 模式和校验策略。下例使用既有五路径的私有 `DS_BASE`、`MANIFEST`、`EVIDENCE_KEY`、`A_ID`、`B_ID`。重新核验这些配置与新版本的匹配。私钥、身份文件和原始配置留在现场私有目录。首轮单独开 shell，恢复第 1 节的路径和匹配运行库，清除其他试验的环境变量。使用明确指向 A reader 和 B writer 的非持久配置。若旧配置含自定义 provider，纯写探针只保留必须的 SDK 连接、安全、布局与完整性参数。两机均确认 owner 位于 B。重复一组 owner 在 A 的本地对照，目录分开。

```bash
cd "$RUN_ROOT/core"
mkdir -p -m 700 "$RUN_ROOT/private" "$RUN_ROOT/seal-probes"
python3 -B - <<'PY'
import yr.datasystem.hisparse as h
from yr.datasystem.kv_client import KVClient
from hisparse_onload.pull_transport import PullTransport
assert callable(h._PrivateStore.commit_sealed_batch)
assert hasattr(KVClient, "set_immutable_group") and hasattr(KVClient, "supports_immutable_group")
assert callable(PullTransport.prepare_scoped)
print(h.__file__)
PY
python3 -B -m pytest -q -rs onload_tests/test_seal_groups.py onload_tests/test_async_seal.py \
  onload_tests/test_tail_arena.py onload_tests/test_growing_replay.py onload_tests/test_owner_gather.py
python3 -BS -m unittest tools.test_r9_seal_evidence
probe_writer() {
  local label=$1
  shift
  python3 -B -m onload_tests.r9_seal_probe --config "$DS_BASE" --pages 16 --page-bytes 4096 \
    --rounds 7 "$@" > "$RUN_ROOT/seal-probes/$label.jsonl"
}
probe_writer original --group 1
probe_writer receipt --group 1 --receipt
probe_writer verify4 --group 4 --receipt
probe_writer nx4 --group 4 --workers 4 --receipt
probe_writer nx16 --group 16 --workers 4 --receipt
```

1. 首先读服务端实际配置。**B089 默认分布式 Master 明确禁止 NX MultiPublish**。此时以兼容 NX 为主，另用隔离命名空间做一次预期拒绝测试，验证失败后无可见错误版本、无在途租约和漏删。不得去掉 NX、修改原部署的 Master 模式或把拒绝当成链路失败。已经可用的单主测试集群、新版 Worker 在绑定与服务能力验证通过后，追加 `probe_writer multi4 --group 4 --receipt --multi` 与 `probe_writer multi16 --group 16 --receipt --multi`。需要时使用 DataSystem 测试环境的 `test_kv_cache_client.TestKVClientMethods.test_hisparse_fixed_owner_sealed_group`。B089 既有单主部署设置 `HISPARSE_TEST_SEAL_GROUP=single`。新版要求同一提交的完整依赖，开发机旧二进制存在 ThreadPool/HixlTransport ABI 差异。
2. 每组预热 1 次再计时，核对每轮 16 项独立作用域、同名操作、16 项读取校验、0 残留窗口。保留每轮 wall_ns、process_cpu_ns、记录字节、`write_{intent,data,receipt}_set_{keys,calls,ns}`、`write_{intent,receipt}_verify_{calls,ns}`、`write_confirm_{calls,bytes,ns}`、`write_multi_publish_calls`。严格校验下，旧三键、两键、两键 4 页批回读、两键 16 页批回读各为 80、48、36、33 个 SDK 调用。真正两键 MultiPublish 的 4/16 页组分别为 12/3。不能把 SDK 调用数直接当网络包数。标准或抽样校验另有数据确认。每次变更都要记录实际协议、落点和复制量。
3. 分别从 A 的 submit/等待和 B 的 create/publish/目录更新定位原约 3–4 ms 子操作的构成。用同一标记串联 SDK、pybind、Worker、Master 及实际传输，关联 RPC 排队、服务处理、响应、futex 被唤醒到重新运行、GIL 和 CPU 亲和性。对比同 owner 的批量 get、逐键 NX、受限并发和原生多键。没有可关联的下层时间时单列未解释部分。纯写探针不含生成 KV、D2H、attention 与释放，不能据此报告 TPOT 或现场模型收益。

### 5.2　同条件回放 staged 和 required

使用通过旧验收的 B WRITE 与 staged 服务，先固定共享读策略。不要混用 P0 和 P2 的本地副本。下列函数只在现场受控工作目录产生中间文件。更换新标签重试，禁止覆盖已有轮次。`R9_SHARED` 只放读策略，去掉所有封页、尾页模式和私有收据开关。若模板里有 `HISPARSE_NATIVE_NX_BATCH=1`，先单独固定为 0，避免旧的 GIL 外串行分片改变 NX 并发度。

```bash
cd "$RUN_ROOT/core"
seal_grid() {
  local tag=$1 case_name=$2 rounds=$3 workload=${4:-}
  local dir="$RUN_ROOT/private/seals-$tag" item out
  local args=(--case "$case_name") shared=() extra=() diagnose=()
  if [[ -n "$workload" ]]; then args+=(--workload "$workload"); fi
  if [[ -n "${R9_SHARED:-}" ]]; then shared+=(--shared-policy "$R9_SHARED"); fi
  if [[ "${R9_SEAL_TRACE:-0}" != 0 ]]; then
    extra+=(--trace-limit "$R9_SEAL_TRACE")
    diagnose+=(--diagnostic)
  fi
  python3 -B -m onload_tests.r9_seal_grid --extended "${args[@]}" "${shared[@]}" "${extra[@]}" --out "$dir"
  for item in ${R9_SEAL_CASES:-sync g4d1}; do
    out="$RUN_ROOT/$tag-$item"
    local opts=("${args[@]}" --group strategy --rounds "$rounds" --policies "$dir/$item.json" "${diagnose[@]}")
    python3 -B -m onload_tests.residency_matched plan "${opts[@]}" > "$out-plan.json"
    python3 -B -m onload_tests.residency_matched run "${opts[@]}" --out "$out" \
      --config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID" \
      --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY" \
      --budget-seconds "${R9_SEAL_BUDGET:-600}" > "$out-review.json"
    python3 -B -m onload_tests.residency_matched compare --group strategy --out "$out" > "$out-recheck.json"
    python3 -BS tools/r9_batch_tail.py "$out"/r[0-9]*-*.json > "$out-tail.jsonl"
  done
}
seal_grid boundary-smoke screen 1
R9_SEAL_CASES="one g4fence g4 g4nx" R9_SEAL_TRACE=64 seal_grid boundary-diag screen 1
```

| 目的 | 首选对照，按需通过 R9_SEAL_CASES 传入 | 判断 |
|---|---|---|
| 复现旧长尾与删减独立收据 | sync、d1sync | 对照 4 请求 × 4 层 × 4 KiB，页内与满页分开。先记录 history、decode 与回收。对齐旧轨迹后再比较累计量 |
| 异步、单页借用和组提交 | d16、d16w2、d16w2borrow、one、g4、g4fence | one 是单线程借用逐页提交。g4 保持相同提交池并每 4 页成组。g4fence 在每个满页层末排空，保留提交成本，测等待隐藏量 |
| 兼容模式首选 | g4、g4d1、g4nx、g4nxfence、g16nx | 从三键到两键、单线程到 4 线程、4 页到 16 页。评估更大的组是否推迟发送。观察核时增幅和吞吐 |
| 允许多键 NX 时 | g4d1、g4multi、g4multifence、g16multi | 核对实际 MultiPublish 调用与 B 计数。不可在不支持时静默换路径 |
| 预分配 | g4nx、g4nxhost、g4nxpin，或 g4multi 对应 host/pin | 核对锁页限额、实际 CUDA pinned、槽位复用、尾页 D2H 直写以及额外 CPU 复制。普通 host 可能更慢 |

- 每种方案先过正确性与故障门槛。必须覆盖同名跨请求、同键重试、不同内容冲突、丢回执、半组失败、错误 owner、准备授权失败、P/D 交接、取消、仍有引用时回收、窗口不足、被借用槽位不能覆盖、单慢线程和读未完成。A READ 另要确认按组 prepare 后各作用域独立撤销，常驻对象不重新授权。GPU 必须实际通过 `test_tail_arena.py` 的 CUDA 测试。不能把跳过计为通过。
- 诊断轮按 `data.seal_group_trace` 关联组号和 `step_key=[request,step,layer,plane]`。时间戳均为本进程单调 ns。用 submit 减 queued 得组装等待，start 减 submit 得线程池等待，commit 减 start 得提交服务时间，prepared 减 commit 得授权准备，installed 减 prepared 得调用线程观察到完成的滞后。每组 sdk 保存本组各写阶段，不能重复加到总时延。仅多页组记录，实际记录最多 R9_SEAL_TRACE 组。单页按逐层事件和 SDK 累计分析。禁止把原始大 JSON 直接放入交付目录。
- 128 KiB 是原 shape 的等额尾页预算。核对 `seal_submitted == seal_confirmed`、`seal_inline`、`seal_batch_groups/pages`、`seal_copy_bytes`、`seal_borrowed_bytes`、`seal_peak`、`seal_wait_ns`、`seal_fence_ns`、`seal_backpressure_ns/events`、`seal_release_ns`、`tail_arena_*`、`write_tail_pinned_bytes` 以及排空、回收和新请求首步。应用不同预算时确保留出活跃页和在途页、CoW 及设备临时内存。严禁把异步入队成功当作持久化完成。以真实计数判断生效。
- 区分同相和错相。先复现 512 行起步、16 行一页、4 层、4 请求同相、80 步，再改并发 1/4/16、层数、页行数、K/V 双对象、C4 存储行数和压缩倍率。现有 required 回放要求对齐历史，不能用非对齐 CoW 冒充直通。错相用真实适配器或补充有每请求起始步差的调度器。跨过至少两个满页边界，并覆盖请求在边界前后退出、释放是否阻塞下一批。10 GiB 旧轮只有 12 步、256 行页，不能作为封页证据。
- 诊断轮关闭重型采样后才能正式复测。先短筛，例 `R9_SEAL_CASES="sync d1sync g4d1 g4nx g16nx" seal_grid seal-screen screen 1`。再用 `R9_SEAL_CASES="sync g4d1" seal_grid seal-final-a origin 3`，后续新标签反向交替。按第 6 节做 A/A 与留出集。预算退出 75 时保留完成数据，按单项重跑未完成组，禁止杀死持有租约的进程。批间隔脚本仅适用于满载同批、无轮转且可还原时间戳的轮次。其他调度使用逐批 trace。正式判定同时看提交总工作量、可见等待、下一请求、资源成本及端到端 p99。
- 原始五操作串行归档才用 `tools/r9_seal_evidence.py`。新轮禁止把累计异步服务时间直接除以 80 后归为前台阻塞。保留最慢步及其前后各两步、普通步对照、分组时间线和不利结果，按第 7 节脱敏精简。随后继续下方全链路工作。

### 5.3　读取、框架与容量

本轮还需验证 CPU 规划、H2D 和真实设备并行。按主瓶颈选择实验，避免全笛卡尔积。每个新增变量都要有相同轨迹的对照，记录未跑项和原因。优先向模型靠拢。

| 实验 | 第一轮 | 按证据扩展 |
|---|---|---|
| 去重和读放大 | `--fanout 1/2`、`--ranges 1/3/16`、4 对象 | 1/4/16/64 对象，1/2/4/8 路共享。固定唯一字节后扫段数，再固定段数扫字节 |
| 稀疏和冷热 | `--pattern hot/mixed/cold/sticky`，记录工作集和真实复用距离 | 增大 `--cold-groups` 使冷区超过缓存。补顺序、随机、滑窗、Zipf、热点漂移、同一前缀跨请求和不同 TP 分片。cold 轨迹会循环，不能假定次次冷读 |
| 实际布局 | 线性、C4 的 576+8 B 与 64 B padding | 热区 block stride、MHA 双平面、不同 dtype/shape、跨页、尾页、value/scale 独立区、错位和边界。便携探针已支持线性和 C4，MHA 等使用推理回放或补现场驱动 |
| 双口和通知 | 单口、另一单口、双口等总信用 | 固定总深度后扫小请求分流、大批条带，SGE 1/2/4，WR list 1/4/8/16，CQ batch 1/8/16/32，深度和 spin 受设备能力约束。与原厂 bonding 分开 |
| 缓存 | 关闭、WRITE+回填、可用时 READ+回填 | 热缓存为工作集 1/32、1/8、1/2。重复阈值 2/4/8，复用距离默认容量，再设 0 做反证。后台起测额度为测得同形状带宽的 1%、5%、10%，小突发，从一页开始 |
| 并发与容量 | batch 1、4、16，多个独立请求共享池 | 逐步增加请求、进程、队列和层数，按卡和端口分摊前后台总额。每请求 10 GiB 以上合成历史，容量不足时分级缩放并标记实际物理驻留量 |

### 持续 decode 与生命周期

1. 按[原手册第 5 节](r9-lease-field.md)的 `residency_matched` 先复现 HBM 全驻留、原生框架 pinned、本地 DS、远端 staged、远端 B WRITE 五组。用 `residency_breakdown` 和 `replay_diagnose` 拆解。新 READ 组用本轮工具先作配对。老脚本的策略白名单、owner 回执、读计数和路由校验不涵盖新 READ，扩展时增加独立标签和对应校验，不得伪装成旧 owner/packed。检查 [ReplayKV](../../onload_tests/replay_kv.py) 的私有授权生效和收尾，必要时在现场补相同版本适配与单测。
2. prefill 只写一遍历史，独立计写窗口、D2H、commit、manifest 可见、跨请求连续前缀命中。随后执行多层多步，建议先 2 层 × 16 步，再 16/32 层 × 128 步。每层先判驻留，只补真实 miss，消费 GPU 数据，生成一行并写回。覆盖尾页追加、整页封存、异步完成、页替换、CoW、取消、共享引用先后退出、重装。加入实测 attention 计算或可调计算负载。关闭逐步人工等待回填，固定 GPU stream 依赖。模拟器结果标记 proxy。真模型的 TTFT、TPOT、端到端请求 p99 只从真实请求到达与 token 可见时间计算。
3. 同时给出稳态换入、活跃 decode、含历史发布与退役的全生命周期。以相同到达序列、并发需求和本机 DRAM 上限，比较小 batch 本地 pinned 排队分波与远端池维持高并发。计所有本地常驻、Worker 缓存、共享映射实际驻留、CUDA pinned、MR、紧凑区、页表和内存峰值，避免对同一物理页重复求和。按总 KV、单请求 KV、batch、真实 miss 和有效 payload 画吞吐与 p99 曲线。HBM 放不下时标为不可行，不外推成实测。
4. 比较 `pull_gpu_bytes + pull_fill_bytes + retry_bytes` 与无缓存同轨迹，以及前台有效带宽、缓存完整批次命中率、后台未消费页、被挤出的热页、排队与重叠数。C4 每页 37,440 B，若只节约一行 584 B，至少还需要约 65 次单行命中才按字节回本。前台和后台争用时，先降低后台速率和 burst，再提高复用门槛，最后比较独立口。每个进程独立限速时，记录总和。软件优先级不能抢占已经 post 的 WR。
5. 所有最优路线都必须复测完整性及故障。至少覆盖错误 owner、跨会话、过期代次、重复 ticket、缺对象、源迁移、租约释放、预算不足、目标重叠、短传输、重复或乱序 CQE、单口失败、超时、可见性失败、后台取消、进程退出。先注入软件故障，物理故障在隔离任务内实施。验证没有未完成字节进入 attention，没有悄悄改走 staged，没有提前复用地址。排空不确定时隔离源和目标并确认设备撤权，禁止简单通过释放或重试掩盖。

## 6　深度诊断和自主优化

先做无重型工具的基线，记录按运行、请求、步、层、批、连接和 WR 关联的单调时间。跨主机时间未校准时使用本机区间及往返差，不能直接拼接。单独测一次只开轻量计数的扰动，再开展下表实验。

| 成本 | 证据与反证实验 |
|---|---|
| 元数据和准入 | resolve、QueryMeta、位置批次、A/B Get、逻辑租约、本地 permit、B 预借、SHM 段去重、注册/导入/退役、窗口与 MR 峰值。分别注入慢 prepare/retire，验证已授权对象的前台读取可推进 |
| CPU 构造与通知 | 比较 `pull_plan_ns`、`pull_lookup_and_queue_ns`、`pull_bind_ns`、分组、排序、地址翻译、描述符构造、post、门铃、poll、CQE 处理、空轮询、唤醒和排空。计数不足处加可关闭的打点。WR list、SGE、CQ 批取和 CQE 数是不同量 |
| 数据面和 GPU | 记录唯一源、冷区间并集、实际物化、软件复制、有效提交、重试、物理口增量、GPU 目标、回填和可见性。用 CUDA event 配合 CPU 时钟分离 host submit、流排队、DMA、gather kernel、attention、消费屏障和写回。同一行多目标造成的重复传输单列 |
| 系统干扰 | A/B 同时用 perf stat 分组测 cycles、instructions、cache miss、上下文切换、迁移和缺页。perf record/report/annotate 定位函数和指令，ARM SPE 查 load 延迟、远端内存和缓存层级。BPF 或 ftrace 关联 futex 地址、等待调用栈、唤醒方、调度延迟、IRQ 和软中断。注明权限、PMU 支持、复用比例与丢样。工具不可用时记录原因并用同类证据替代 |
| 共同长尾 | 对 HBM 和其他路径用同一时间线检查历史约 270 ms 周期尖峰，按 GPU 执行、CPU 提交、运行队列、频率、电源、定时任务等逐项反证。不要直接把 futex 等同于网络耗时，也不要相加各段 p99 |

每轮从端到端占比和慢样本定位一个主因，写下预测变化及可否定它的对照。修改前保存基线，补实现、回归和故障测试，交叉次序跑 A/B 与 B/A，再看瓶颈是否转移。可尝试提前借用和段复用、减少物化或描述符开销、前后台分队列、紧凑行聚合、GPU 已有地址计划、异常慢锁和 NUMA/IRQ 调整、异步封页或减少逐步同步。一次主实验只变一个因素，最后再测组合。

先做至少 3 组 A/A 独立进程估计噪声。决选至少 5 对独立进程，每进程预热后至少 1,000 个有效样本，p99 样本不足时增加轮数。用相同 seed、请求轨迹和配置配对，以独立试次为单位给出差值和置信区间。保留各轮样本数和分位数，不把各轮 p99 的均值当总体 p99。首轮用 `--steps 128 --warmup 0`，决选例如 `compare_r9 final-ab-01 --steps 1024 --warmup 32 --seed 917`，再换标签加 `--reverse`。诊断与计时分开。统计首轮开销是否被移入预热。对缓存命中不充分、初次注册、混合冷热和拥塞保留反例。

只有正确性、故障、资源回收均通过，收益明显超过 A/A 波动，且关键 p99、CPU、吞吐和容量没有不能接受的回退时才能保留修改并更新基线。否则保存实验结论和对应补丁，回滚该项，继续下一个瓶颈。在仍有可验证高价值方向时持续迭代。最后在干净 worktree 上按顺序重放保留补丁，核验基线 SHA、构建、执行新种子和未参与调优的负载复验，原始对照和最终版都保留。

## 7　现场归档和最终答复

现场最终交付目录总计 **不超过 50 个文件，每个文件最多 5,000 行、每行最多 16 KiB，全部为可读 UTF-8 文本**。禁止二进制、压缩包、Base64、perf.data、trace 原文件、内存转储、真实数据、主机标识、IP、EID、物理或虚拟地址、凭据、令牌及注册描述符。临时测量留在现场私有工作区，严格遵循现场保留规则。不得向外传文件或代码。参考[归档工具与检查](field-archive.md)。所有补丁脱敏、可应用、带顺序和基线，必要时按独立提交拆分并在总文件预算内重放。

归档优先保留版本与拓扑、命令和复现说明、覆盖矩阵、原始短测、各轮汇总和内存水位、代表性正常与慢样本的分段时间线、分布和分位原始值、端口与 WR/CQE 记录、perf/SPE/BPF/ftrace 文本摘录、失败和负收益、每轮假设与配对差、保留和回滚补丁、重放与保留集证明。按 run_id 关联。精简时按时段均匀采样并保留尾部、丢样数及筛选规则，不只保留最快或最慢样本。给每个文件做行数、最长行、编码、敏感字段和 SHA-256 检查。

归档额外保留同一轨迹的行和页命中、完整批次命中、每种模式实际读取字节、CPU 重排与失效回收证据，以及推荐和否决配置的原始配对记录。

最终在现场会话汇报能力结论、证据等级和缺口，推荐配置和适用负载，按相同口径给出各路径 p50/p95/p99、CPU、吞吐、内存、总流量、放大、首步和生命周期，说明每项改动的收益与代价以及保留集复验结果。只报告脱敏摘要、受控目录和检查结果。不要停在“是否继续优化”的询问。
