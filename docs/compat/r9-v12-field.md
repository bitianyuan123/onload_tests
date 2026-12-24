# 现场 Agent 任务　R9 v12 私有增量 WRITE、按需 READ 与异步封存

请在独占的双机测试环境独立完成本轮工作。优先接续刚完成 v11 的会话、同版 UB 环境和私有 provider。如使用新会话，先恢复本机已有记录、部署脚本和 provider，再执行本文。以本轮固定提交和验收条件为准。目标包括两版 DataSystem 的正确性与故障验收、性能配对、系统级归因、现场修改、多轮复测和可重放的本地文本归档。不要停留在执行脚本或输出建议。

A 有 GPU，B 是远端 DS owner。使用合成数据。除重启宿主机之外，常规编译、部署、测试服务停启、诊断、绑核、改代码、调参和回滚均已授权。不要等待常规操作确认。保留旧环境和非本任务进程。失败先定位并修复，暂不可恢复的路径明确记录阻塞和复现方法，独立推进其他项。只允许从远端拉取代码。禁止外传任何现场文件、上传日志、推送提交、发送补丁或将敏感信息贴入回复。私有代码、配置、原始样本和凭据留在现场。

## 一　要回答的工程问题

主仓库 bitianyuan123/onload_tests，分支 codex/hisparse-r9-compat。先看 [v11 复核](r9-v11-return.md)、[设计与范围](r9-v12-design.md)、[注册和可见性](r9-append-urma.md)、[DataSystem SDK](r9-append-sdk.md)。重建时参考 [UB 与 RH2D](rh2d-environment.md)、[BAR1](r9-bar1-read.md)、[硬件探针](r9-bar1-field.md)、[私有 READ](r9-private-decode-read.md)和[系统剖析命令](r9-v8-observe.md)。第二节会从远端提取整组文档。旧文档仅用于环境与原理，版本以本任务为准。

1. v11 的 combined-mapped 诊断中，pull-host / pull-gpu 逐步写回等待占 82.85% / 82.56%，约 46.33 / 47.48 ms 每批。89% 是 v10。之前的 A/A 决选走 group/queue-native，吞吐 45.15 / 44.97 tok/s，GPU ITL p99 不稳定。上一轮只有摘要表，未拿到可以定位 futex 或引用释放的调用栈。先复现并把 commit、prepare、后台释放和最后排空拆开。不要以改 GRANULE 代表改写入批次。
2. 现场先验证双注册与可见性，再比较三种写回承诺。强约束组每步提交可读的 DS 对象。append-private 每步 A WRITE 到 B 请求独占槽，整个批次确认后 A 才能读到新行，结束回收。append-owner 在同样可见性之上由 B 异步提交冻结段并在结束时回收。后两者只比较同一请求的正确性、性能和资源，不能声称有相同的逐步容灾、公开前缀或接管能力。历史保持原有不可变对象，不允许少写、只保留 HBM 副本或跳过最后一行。
3. 任何路线先验证只补真实 miss、历史只准入一次、步 t 的旧 KV 最多读到 t−1、所有层与请求完成、随后 attention 和退出正确。复测 A READ 到主存再 H2D、A READ 直达 GPU。required 的 B WRITE 到 A GPU 是另一条回填路径。新增的 A WRITE 向 B DRAM 写回，方向相反。原八臂用共同的原写策略另测。合成回放、真实框架小链路和真实模型分开标注。
4. 本轮硬件接入允许补齐现场私有 provider 与回调。先用 4 请求短测检查计数，有效后才扩大。每个步骤都要执行、保存状态和失败原因。某一组合不可用时继续其他组合，不能以静默降级冒充原组合。遇到不明 DMA、错误设备或错误授权，立即隔离该配置。

## 二　两端独立安装

以下命令在每台机器的同一 Bash 环境按段执行。ONLOAD_REPO 和 DS_REPO 使用现场两个已有仓库的绝对路径，RUN_ROOT 为新的绝对路径。需要时从 bitianyuan123/onload_tests 和 bitianyuan123/yuanrong-datasystem 克隆。先在两端检查 df -h、df -i、日志增长速度、memlock、IPC 与 socket 残留。历史首跑出现 RPC 超时和磁盘耗尽。预算不足时缩短诊断窗，保留基线、原始记录、证据和失败目录。先用 B089，另一版本使用新的目录、客户端环境和匹配的 Worker。禁止覆盖旧工作树。任何段失败都先诊断修复再续跑。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REPO:?}" "${DS_REPO:?}" "${RUN_ROOT:?}" "${URMA_INCLUDE_DIR:?}" "${URMA_LIBRARY:?}"
[[ "$RUN_ROOT" = /* ]]
mkdir -m 700 "$RUN_ROOT"
export PRIVATE="$RUN_ROOT/private" OUT="$RUN_ROOT/evidence"
mkdir "$PRIVATE" "$OUT"
code=87396004e66c05b6997b50687d338b60b07d57fd
case "${DS_LINE:-b089}" in
  b089) ds=59ad3d39e59b09593c77793b5dfbd4e3ed6f8b5c ;;
  mainline) ds=902acd8106d1c5906c1ae06147ade1af11bb9339 ;;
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

复用 v11 稳定内核、UB、驱动、注册接口、设备和 Worker 参数。本轮两版增加 Python SDK 的追加租约和封存，C++ 引用释放合批来自上一轮。先用原二进制做短对照，再沿用对应版本现场构建流程重编安装客户端、绑定和依赖 DSO。核对 A、B 的进程映射、构建 ID、SDK 文件和 provider，重启任务服务。单换 hisparse.py 无法启用本轮减引用改造。Worker 协议保持原状。确认固定 owner 客户端支持 supports_immutable_group、底层 SetImmutableGroup 和实际多键发布。若暂不支持，先做 both-bound 与 both-nx 并继续修复组提交环境。检查上轮私有修改，有冲突先合并并记录差异。开发机测试用的内置 page_store 不能代替现场 SDK。A、B 两端重启本次任务相关进程并在进程内验证实际加载文件。新版无法部署时至少用对应源码和夹具验证协议，列出与硬件验证的差距。

```bash
python3 -B - "$RUN_ROOT/ds/python/yr/datasystem/hisparse.py" <<'PY'
import pathlib, sys
from yr.datasystem import hisparse as s
print(s.__file__)
assert pathlib.Path(s.__file__).read_bytes() == pathlib.Path(sys.argv[1]).read_bytes(), "verify merged private changes separately"
assert callable(s.PrivateAppendArena)
for k in ("commit_append_batch", "begin_bound_write", "query_commits", "discard_batch", "bound_ref"):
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
unset HISPARSE_READ_ISSUER HISPARSE_READ_TIMING HISPARSE_REPLAY_GC_TRACE HISPARSE_READ_THREAD
unset HISPARSE_MISS_SIGNAL HISPARSE_INDEXER_QUEUE HISPARSE_DELTA_WORKERS HISPARSE_HISTORY_BOUND
unset DATASYSTEM_ASYNC_RELEASE_BATCH HISPARSE_SEAL_MULTI_PUBLISH
unset HISPARSE_APPEND_MODE HISPARSE_APPEND_WORKERS HISPARSE_APPEND_NATIVE_SINGLE HISPARSE_APPEND_DEPTH HISPARSE_APPEND_CHUNK_STEPS
nm -D "$R9_URMA_LIB" > "$PRIVATE/urma-symbols.txt"
for sym in hso_urma_bind_append_window hso_urma_append_one hso_urma_coherent_cpu_acquire; do
  grep -w "$sym" "$PRIVATE/urma-symbols.txt"
done
python3 -B -m pytest -q -rs onload_tests/test_{append_urma,append_decode,append_policy,r9_append_profile,r9_v11_evidence}.py
HISPARSE_APPEND_NATIVE_SINGLE=1 python3 -B -m pytest -q -rs onload_tests/test_append_urma.py
python3 -B -m onload_tests.r9_append_bench --pairs 5 > "$PRIVATE/append-host-cost.jsonl"
HISPARSE_APPEND_WORKERS=2 python3 -B -m onload_tests.r9_append_loopback --steps 128 --chunk 33 > "$PRIVATE/append-loop.jsonl"
python3 -B -m pytest -q -rs onload_tests/test_{bound_history,r9_pair_trials,r9_v10_evidence,step_delta,private_retirement,pull_join_groups,read_segments,urma_pull,read_replay,private_read,async_seal,replay_lifecycle,seal_groups,read_extent_index,replay_targets}.py
HISPARSE_REPLAY_BATCH_INDEX=1 HISPARSE_RETIRE_BYTES=16384 HISPARSE_ASYNC_CLOSE_DEPTH=2 \
  python3 -B -m onload_tests.r9_private_loopback --steps 128 --join-read --miss-queue --delta-layers 2 --bound > "$PRIVATE/loop.jsonl"
HISPARSE_TEST_DEVICE=cuda python3 -B -m pytest -q -rs onload_tests/test_{read_fusion,joined_staging,mapped_history,native_read_issuer,row_overlap}.py
HISPARSE_TEST_DEVICE=cuda python3 -B -m pytest -q -rs onload_tests/test_indexer_queue.py -k 'not cuda_signal'
python3 -B -m onload_tests.r9_write_loopback > "$PRIVATE/write-cpu.jsonl"
python3 -B -m onload_tests.r9_join_plan_bench --groups 40 > "$PRIVATE/plan-cpu.jsonl"
python3 -B -m onload_tests.r9_native_issue_probe > "$PRIVATE/issuer-cpu.jsonl"
```

append-loop.jsonl 应有四行，每行 read_rows=1016、verified_bytes=8192、attention=1024、hardware=false。private 为 4 reserve 和 4 release，owner 再加 16 seal。两端各自在对应 DS 仓库运行 python3 -m pytest -q tests/python/test_hisparse.py -k PrivateAppendTest。不要在 CPU 模拟阶段覆盖硬件配置。

append-host-cost 只测同进程 C 夹具的提交开销，跟真实链路结果分表。

只在 A 做 CUDA 编译、Triton 与 GPU 测试。B 仅编译其所需组件。检查 A 的 Python 扩展、Triton 和 CUDA DSO 均来自本轮环境。正式复测前记录架构、内核、UB/UMDK/驱动、CUDA、DS 二进制与代码点。SDK 不能混用。loop.jsonl 应有四行，每行验证 1,024 行、1,024 个 attention 输出、8,384 B 需求，逐请求和合批 pull_calls 分别为 1,024 和 512，结束 live_scopes=0。CPU 夹具没用硬件。硬件专项跳过项必须核实原因并补测。

write-cpu.jsonl 每版 8 行，每行 2,048 个 attention、2,048 行验证、1,024 个设备计划分组的 CPU 模拟、零残留。group 到 both-batch 的 intent 从 1,024 到 0，data 从 1,024 到 256，owner_get 从 260 到 0，prepare 仍为 256。再在 A 单独执行 `HISPARSE_TEST_DEVICE=cuda python3 -B -m pytest -q -rs onload_tests/test_indexer_queue.py -k cuda_signal`。不支持流写的驱动只能记录信号不可用，继续事件模式。对出现 timeout 或断言的设备上下文隔离并重建。

## 三　复核 v11 通道与硬件门槛

1. 复用 v11 验证过的现场 sitev8 和 v8owner 的实际源码、会话管理、B 私有 ACL 和 A 持有方映射器，记录私有适配的摘要与 diff。上次 B 只有接口摘要，缺失时依照 open_private_owner、open_private_reader 和测试恢复。A/B 都运行新树。不要重打旧三份补丁。仅针对已验证的 provider，在 NativePullBinder 的 queue 参数中加入 `zero_length_read_cqe=True`，成功长度为零时计为计划字节。两端传给 open_private_owner / open_private_reader 的 limits 都加 `overlap_segments=True`，B 首轮设置 chunk_bytes 为系统页长，单层探针直接建立 ReadPoolImports 时也要同步。将这两个选项固定在现场 provider 的能力配置，纳入 provider_build 和证据指纹。分别保留严格模式拒绝测试。
2. 单口同名配对开始。复测 H2H、B WRITE 到 GPU、A READ 到主存、A READ 到 GPU。按原任务第 2 节跑 guarded、isolated、clustered 三类及 `--verify-bar1`。逐字节核对 B 真源、A 毒值哨兵、非默认流消费、独立 D2H。区分实报长度和 inferred_cqes / inferred_bytes。失败状态、错误 rail、重复、非零短完成必须隔离。注册重叠时确认有效对象范围不重叠、注册预算含重复部分、关闭后窗口和 ticket 为零。跨设备对和双独立口要分别有字节与错误计数证据。第二口不可用时继续单口主任务。
3. DS_BASE 沿用 v11 已验收的 B WRITE multirail 配置及 owner device_gather_limit，移除固定读策略、读插件和额外缓存。A_ID、B_ID 是本次实际 Worker。DS_PULL_GPU 和 DS_PULL_HOST 为只有 read_transport 的私有覆盖文件。固定 owner 为 B，ds-local 在 A。A/B 两端使用一致的 standard 完整性和 D1，B 的私有 reader 在构造时也要启用 D1。按现场真实加载的代码生成 MANIFEST 和 EVIDENCE_KEY。持有方工厂按需传 GPU_TARGET_FACTORY。
4. 先核实 DS 小对象具备只读 SHM 映射，检查小于单页、跨页、共享映射、分片两类。若小对象仅能以内联副本返回，记录阈值，复验 G=2/4/8 和更宽真实布局。禁止把 A 或 B 额外拷贝记为零拷贝，禁止把 B WRITE 回退记为 A READ。按 plan.read_capacity 和上限设置双方 max_entries、max_segments、max_bytes、max_registered_bytes、SDK 窗口和 reserve，留出在途退役、对齐、并发读和注册重叠预算。

5. 本轮 A 端原生发起必须走 NativePullBinder、RegisteredReadGroup 和同一个加载了 hso_urma_post_read_vector_chain、hso_urma_poll_many 的 CDLL。按现有 SDK 接口建立每口独立 Jetty/CQ。启用 GPU 行缓存时，fill_lanes 与前台使用同名 rail 和不同 Jetty/CQ，单独注册 A 端回填槽，并保留 wait_activity、confirm_drained、wait_reusable、generation 校验。缓存变体要求前台不临时 prepare。staged 的接收 slab 是同一块 CUDA pinned 和 URMA 注册内存。无法提供独立回填队列时，继续纯直通与 staged 试验，标出缺口。
6. 在可信隔离的 A 本地池确认 lease.shm_region()、只读映射、页对齐以及显存别名。不能用一般字节串或 A 的远端副本。长租约预算按并发历史的实际对齐区间和 SDK 窗口分别算，保留写入空间。确认设备最小独立写粒度，若主存和 GPU 不同则分轮选择保守共同粒度。未知时只跑串行，不自行假定 128 B 支持并发。标记不可用和未实测的项目。

### 3.1　接入现有的现场 provider

先翻看 core 下的 onload_tests/test_append_urma.py 的 test_control_exchange_staged_and_device_abi，及 r9_append_loopback.py。公开仓库没有现场认证通道或真实 Jetty 工厂。必须在本机接入已有 provider，CPU fixture 不能作为硬件结果。保留原 open_private_owner / open_private_reader 通道，在独立、可靠、保密、有防重放和超时的 RPC 通道分派追加消息。按 session 配对两端对象，保护 frame 长度与用户隔离。B 的 authorize_scope 只放行同一已准入的、新建 D1 单写者，不接受请求自报的 scope。重新连接后更换会话并撤销旧授权。

以下为接线模板，变量名对应现场对象。不要打印 ticket 或消息。按矩阵的 plan.append_capacity 和实际主机页长、上下文个数、当前可用内存、memlock 和 DS 窗口核算预算。B 端对每条连接持有 arena、backing、handler 的强引用。

```python
# B，root 是固定 B 为 expected_owner_id、standard、非持久化的新 D1 SDK
from functools import partial
from mmap import mmap
from yr.datasystem.hisparse import PrivateAppendArena
from hisparse_onload.append_control import AppendOwner, rounded
from hisparse_onload.append_urma import AppendWindow
slot = rounded(steps * layers * row_bytes)
backing = mmap(-1, max_active * slot)
arena = PrivateAppendArena(backing, slot_bytes=slot)
handler = AppendOwner(arena, session=session_id, authorize_scope=authorize_scope, store=root,
    open_window=partial(AppendWindow, contexts=contexts, write_library=lib, sync_for_cpu=sync_for_cpu))
# B 的认证 dispatcher 在已验证的会话内调用 handler(message)，回复返回字典
```

```python
# A，tx 为原私有 PullTransport，importer 和 binder 使用原 READ 连接及同一 CDLL
import os
from hisparse_onload.append_control import AppendProvider
if os.getenv("HISPARSE_APPEND_MODE"):
    tx.append_provider = AppendProvider(exchange_append, session=session_id,
        queues=borrow_write_queues, importer=importer, binder=binder, write_library=lib,
        is_live=grant_is_live, step_rpc_count=observed_extra_step_rpcs,
        max_wr_bytes=max_wr_bytes, queue_depth=depth, max_src_sge=max_src_sge,
        post_chain=chain, cq_batch=cq_batch, spin_polls=spins,
        stripe_threshold_bytes=stripe_threshold, timeout_s=timeout)
```

- exchange_append(message) 允许多个请求的封页线程并发，校验 session、nonce、scope 及 generation。连接不可多路复用时用独立通道或串行化完整请求应答。grant_is_live(scope,generation) 只查本地会话状态，撤销与失联要同步生效。observed_extra_step_rpcs() 返回每次写后额外同步控制交互的单调累计数，覆盖取权、确认、flush、可见性 RPC，不计独立的 reserve、异步 seal 与 release。由实际调用点累加，禁止写常量。未能接入时传 None，报告 unaudited_append_provider，不能宣称已消除每步 RPC。
- borrow_write_queues(scope) 从现场预建队列池借出 HostWriteQueues，按请求独占 Jetty/JFC，和 READ 队列隔离。release 回调负责归还。provider 的 confirm_drained 必须证明 B 后续 READ 可见，sync_for_cpu 负责 B CPU 取数前的 DMA 同步。仅已证实一致性时传 None。无硬件栅栏时记录并另测有确认 RPC 的基线，禁止无条件成功。A→B 的零长度 WRITE CQE 需独立探针，不能继承 READ 结论。
- 单口先验证同一 B 槽同时注册 RW 和 R、A 以写和读两种权限导入、写后立即读、跨段及边界、缓存一致性、非默认流、退出后授权回收。检查实际 Jetty、每口字节、设备计数和 A/B 哨兵。用 8 B、512 B、2 KiB、20 KiB、64 KiB 与跨页非对齐步长，各 128 步。每步回读最近行和随机旧行，解码中间不允许以 B CPU 主动复制代替 READ。随后双独立口轮转和分片。底层验证可先在不启用 GPU 的链接上执行。
- 断开、过期、偏移越界、部分接受、旧 CQE、重复 ACK、单 rail 超时、窗口耗尽、B 提交失败、最后短尾被篡改均要注入。断连调用 handler.disconnect(fenced=False)，隔离旧槽。外部确认旧队列和所有在途设备访问排空后才可 fenced=True。正常退出核对 arena.stats() 和注册、JFC、旧引用均为零，之后释放 arena 与 backing。禁止在活动 DMA 存在时直接重用。
- 双注册不兼容时先保留失败证据。另开实验可在同一请求上做独立、最小权限的替代登记和隔离验证。不要放宽原只读校验。继续 strict、both-batch、引用释放与框架专项。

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
unset HISPARSE_MISS_SIGNAL HISPARSE_READ_THREAD HISPARSE_HISTORY_BOUND HISPARSE_DELTA_WORKERS HISPARSE_SEAL_MULTI_PUBLISH
unset HISPARSE_PULL_JOIN_REQUESTS HISPARSE_DELTA_LAYERS HISPARSE_DELTA_BOUND HISPARSE_DELTA_PREPARE_STEP
unset HISPARSE_REPLAY_GC_TRACE HISPARSE_READ_TIMING HISPARSE_READ_ISSUER
unset HISPARSE_JOIN_ROW_BYTES HISPARSE_JOIN_FILL_BPS HISPARSE_JOIN_ROW_SCATTER HISPARSE_MAPPED_HISTORY_BYTES
printf '%s\n' '{"requests":4,"max_active":2,"batch_size":2,"context_rows":64,"layers":2,"heads":4,"page_rows":8,"steps":16,"decode_writeback":true,"cache_warmup_steps":2,"pattern":"window","locality_rows":16}' > "$PRIVATE/tiny.json"
printf '%s\n' '{"requests":8,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":917}' > "$PRIVATE/sweep.json"
printf '%s\n' '{"requests":40,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":68113}' > "$PRIVATE/repeat.json"
printf '%s\n' '{"requests":40,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":91373}' > "$PRIVATE/holdout.json"

fusion_trial() {
  local tag=$1 routes=$2 shape=$3 work=$4 policy=$5 repeats=$6 budget=$7
  shift 7
  local grid="$PRIVATE/grid-$tag" trial="$RUN_ROOT/$tag"
  local route=(--pull-gpu-config "$PRIVATE/decode-gpu.json" --pull-host-config "$PRIVATE/decode-host.json")
  local extras=()
  if [[ "${WRITE_POLICY:-group}" = append-* ]]; then
    extras+=(--append-chunk-steps "${CHUNK:-64}" --append-depth "${DEPTH:-2}" --append-workers "${ISSUERS:-1}")
    if [[ "${SINGLE:-0}" == 1 ]]; then extras+=(--append-native-single); fi
  fi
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
  python3 -B -c 'import json,sys; p=json.load(open(sys.argv[1])); print(p["arms"],p["read_capacity"],p.get("append_capacity"))' "$PRIVATE/$tag-plan.json"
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

先查看计划并配置两端上限。WRITE_POLICY 默认 group，固定增量按层组提交。基线用 group 加 queue-native 匹配 v11。先确认旧结果量级，后面另测新组合。每次在新目录生成计划。新矩阵用策略文件明确设置两个 READ 路径的合批开关，勿另加旧版 --join-read。pull 只比较两个 A READ，full 加原生 staged、packed 和 required 的 B WRITE，--five 再加 HBM、原生 pinned 和 ds-local。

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

### 4.2　优先执行新增写回

下列命令在私有 provider 通过第 3.1 节后执行。使用 4.1 的原策略作同轨对照。每行命令独立记录，失败先定位并保存 progress、budget 和日志，不得删除目录假装 resume，也不得使用忽略返回值的封装。已运行的标签不要重用。HISPARSE_APPEND_MODE 由子进程按 plan 设置，勿全局预设。

```bash
PLAN_ONLY=1 WRITE_POLICY=append-owner fusion_trial append-size pull screen "$PRIVATE/sweep.json" joined 1 600
for w in append-private append-owner; do
  WRITE_POLICY="$w" CHUNK=5 fusion_trial "tiny-$w" pull screen "$PRIVATE/tiny.json" joined 1 600
  WRITE_POLICY="$w" CHUNK=5 fusion_trial "tiny-$w-q" pull screen "$PRIVATE/tiny.json" queue-native 1 600
done
```

tiny 必须核对每臂 4 个请求、64 次整步 WRITE、32 个批、128 条层行、65,536 B。控制交换 private 为 8 次，owner 在 chunk=5 时每请求 4 次 seal，共 24 次交换，最后一次只封 1 步。check 的 verified_bytes 等于 written_bytes，timed 没有额外摘要扫描。确认回读了增量行，窗口无残留，A 端 decode 的 intent/data set、逐步 prepare、SDK materialize、按需授权均为零。B owner 真实的提交、SDK 核验、回收单独统计。核对 provider_rpc_audited、传输端/进程探针和 B 请求日志，区分每步本地检查、异步 seal 与同步 RPC。若怀疑计时影响，关闭诊断并复测。小样本只做筛选。

```bash
for w in append-private append-owner; do
  WRITE_POLICY="$w" fusion_trial "$w-serial" pull screen "$PRIVATE/sweep.json" queue-native 1 1500
  WRITE_POLICY="$w" SINGLE=1 fusion_trial "$w-single" pull screen "$PRIVATE/sweep.json" queue-native 1 1500
  WRITE_POLICY="$w" ISSUERS=2 fusion_trial "$w-two" pull screen "$PRIVATE/sweep.json" queue-native 1 1500
  WRITE_POLICY="$w" ISSUERS=2 SINGLE=1 fusion_trial "$w-two-single" pull screen "$PRIVATE/sweep.json" queue-native 1 1500
done
for k in 1 16 33 128; do
  WRITE_POLICY=append-owner CHUNK="$k" fusion_trial "seal-k$k" pull screen "$PRIVATE/sweep.json" queue-native 1 1800
done
for depth in 1 4; do
  WRITE_POLICY=append-owner DEPTH="$depth" CHUNK=16 fusion_trial "seal-d$depth" pull screen "$PRIVATE/sweep.json" queue-native 1 1800
done
```

- 每次先读 plan。sweep 预期每臂 1,024 次 WRITE、8 个 reserve 和 8 个 release。默认 chunk=64，owner 另有 16 seal。chunk=1 只作每步封存的压力对照，不能描述为完全没有逐步交互。报告前台等待、后台排队、B 提交、最大在途、实写与预留、关闭时间。比较 private、owner 和逐步 DS 的物理副本数与内存峰值。分别确认 reserve 与 release 数匹配、已接受 WR 与成功 CQE 数匹配，每个进程、注册与 DS 对象都已释放。
- 单 WR 路径必须看到 native_single_calls，记录 hits、polls、空轮询和每次通知的完成数。多 WR 或多 SGE 分片会走通用提交，若全都分片就禁用 SINGLE 单独测。优先判断单个 2 KiB 量级请求由哪个固定开销主导。控制独立 Jetty/JFC 可用数量，扫 workers=1/2/4、batch=1/2/4/8。每个请求私有窗口在本版仍独立发起，不把多个请求计作单次硬件 post。
- 固定写方案后另测 joined、native、queue、queue-native、queue-worker 与通过信号探针的 signal-worker。append 限两个 pull 臂及 joined 目标，不支持 --five、full、serial、行缓存或其他独立提交协议。相同历史设置下用 group 判断增量路径影响，另与通过验收的最优严格方案比较。变化超过 A/A 噪声且无资源或长尾退化才保留。
- 可选上限实验以有界本地 pinned 私有尾页作对照，完整报告实际回写、最终未封行、跨节点可见性和峰值。禁止把未发远端写的结果混入 append。若负载从未回读新行，更换为 window 再验，按原负载另报。

### 4.2.1　原逐步提交的单因素对照与 DS 释放

先用两个 A READ 臂定位主因，把完整八臂放到保留集。按支持情况分别执行下列循环，单项失败先保存证据、修复或切出，切勿停止其他独立任务。sweep 的短样本只看功能、操作数、吞吐量级、p50 与 p95，不能用于 p99 排名。

```bash
for w in group bound both-bound both-nx; do
  WRITE_POLICY="$w" fusion_trial "step-$w" pull screen "$PRIVATE/sweep.json" queue-native 1 1800
done
for w in batch batch-bound both-batch both-layers both-pipe both-concurrent; do
  WRITE_POLICY="$w" fusion_trial "step-$w" pull screen "$PRIVATE/sweep.json" queue-native 1 1800
done
```

| 比较 | 应证实的变化 |
|---|---|
| group → bound → both-bound | 依次去掉增量和历史 intent 往返。保留摘要、实际放置和数据确认。B 必须验证 ACL、scope、对象和 ticket。检查历史与 decode 各自的 bound_objects、bound_bytes、confirm_bytes、intent_set、record_get_calls |
| group → batch，bound → batch-bound，both-bound → both-batch | 仅在同写法下看真多键发布，逐项确认，区分 SetImmutableBatch、SetImmutableGroup 和 RPC。固定 4 层、4 请求一组、单平面、无尾批时，每步一组，both-batch 的 data_set_calls 和 multi_publish_calls 应等于请求步总数除以 4。缺少组能力不得伪装命中 |
| both-bound → both-nx，both-batch → both-layers | 分离独立 NX 并发与按 4 层分组发布历史的收益，核对线程 CPU、队列、内存峰值及每批键数 |
| both-batch → both-pipe → both-concurrent | 4 层一组改成 2 层一组，再从 1 个提交线程改为 2 个。后两者步末只授权一次。检查 parallel_worker_ns、前台 wait、额外对象、读放大及早组失败后晚组不发布。单组或单键负载改用兼容策略 |

DS 释放默认 0。先在重编版本分别用 0、1、4、16 重启 A 客户端做短跑，B 固定，再固定 A 调 B，最后测组合。环境变量 `DATASYSTEM_ASYNC_RELEASE_BATCH` 在 SDK 初始化前设定，每次记录进程内实际值及 DSO。1 会走单键观测实现，并非完全无开销。采集两端退出时的 async_release_summary，检查 tasks、keys、peak、rpc_calls、rpc_keys、retained、skipped_stale、single_fallback、submit_fallback、queue_ns、service_ns、rpc_ns、errors。SHM 队列和可切换 worker 不保证合批。真实 RPC 不减少就保留 0。覆盖最后引用、多次借还、停服、换代、部分失败、队列饱和，发送结果不明不可整批重试。用原始 worker 引用和可驱逐字节验证最终回收。

### 4.3　固定写协议，逐项比较读路径

本节的常规矩阵与 4.4、第五节 full 保持原逐步 DS 对象写回，选择已通过的 group、both-bound 或 both-batch 并 export WRITE_POLICY。代码默认 group。保持历史和增量同一完整性、实际目标、资源和写协议。若最优方案要求 4 层或多请求，变更规模时先检查约束。

先跑一轮筛选，避免无效组合反复重建。串行缓存和并行缓存固定同一对齐。GRANULE 只能填写已确认安全的共同粒度。ROW_BYTES 受 staged 固定注册池限制，MAPPED_BYTES 另受 DS 窗口和 memlock 限制。FILL_BPS 是额外主存 READ 字节每秒的上限。按现场证据设置后再启动缓存段，无法提供时跳过对应段并继续纯 READ。

```bash
for policy in serial bounded joined native queue queue-native worker queue-worker; do
  fusion_trial "read-$policy" pull screen "$PRIVATE/sweep.json" "$policy" 1 1800
done
# 仅在 A 的流写探针成功后执行下面这一组
if [[ "${SIGNAL_OK:-0}" == 1 ]]; then
  for policy in queue-signal signal-worker; do
    fusion_trial "read-$policy" pull screen "$PRIVATE/sweep.json" "$policy" 1 1800
  done
fi
fusion_trial local-control pull screen "$PRIVATE/sweep.json" joined 1 2400 --five
fusion_trial local-table pull screen "$PRIVATE/sweep.json" mapped 1 2400 --five
```

```bash
: "${GRANULE:?set confirmed granule in bytes}" "${ROW_BYTES:?set registered row budget}" "${FILL_BPS:?set background byte rate}"
for policy in cache-legacy cache overlap native-overlap combined combined-worker; do
  fusion_trial "cache-$policy" pull screen "$PRIVATE/sweep.json" "$policy" 1 1800
done
fusion_trial all-paths full screen "$PRIVATE/sweep.json" combined-mapped 1 3600 --five
```

| 对比 | 单独核对 |
|---|---|
| serial / bounded / joined | 逐请求、限宽 2、整批。扫 1/2/4/8/整批，校验 pull_join_groups、peak_requests、实际冷批、跨请求数、native_plans、tiles 和 scatter。强制超小接收池验证分片不读间隙。目标槽对齐和 CPU 预算固定 |
| joined / native，queue / queue-native | planner 固定 native，仅切换 issuer。每个有流量的前台与后台队列要求 native_issues 等于 batches。比较每个 post 的 WR、每 WR 的 SGE、CQE/轮询、空转、活动等待、可见性和 CPU。另用 READ_PLANNER=python 与 native 单测规划成本，勿与 issuer 收益混合 |
| joined / queue，native / queue-native | 队列产生批数等于 attention 批数。记录数按请求头加去重缺行，record_bytes = 8 × (requests + miss_rows)，检查 native_groups、replay_input_bytes、produce、consume、上传、事件等待和实际 PCIe 计数。显式说明当前为 eager+合成输入 |
| native / worker，queue-native / queue-worker，combined / combined-worker | 分别只换提交线程。hso-read 的 thread_issues 必须等于有流量的前台和后台 batches。检查 thread_queue_ns、thread_cpu_ns、thread_wall_ns、调用线程及整个进程 CPU。开发机纯软件 16 WR 内联约 10 µs，跨线程约 36 µs，不能预设线程胜出 |
| queue-native / queue-signal，queue-worker / signal-worker | 只换通知。signal_batches 应等于 batches，统计 ready_wait_ns、signal_polls、signal_sleeps、decode_records_ns、native_batches。ready_wait 是 produce 的子区间。默认 2,048 次轮询预算，按驱动和 CPU 预算试 64、512、2,048，测超时、回退和绑核 |
| joined / mapped，含 --five | 仅比较 ds-local。核实无逐层历史 Get，原池 leases、SHM、注册区数、峰值、plan_wait、gather、未映射尾页和关闭时间。额外按同一批完成口径比较 HBM、原生 pinned、原始 DS |
| cache-legacy / cache / overlap | 固定行缓存，分别测原提交、批量 scatter、冷热并行。检查 row_scatter_cuda_kernels、descriptor_bytes、row_overlap_batches、冲突和真实时间交集。仅开启开关或缺失部分命中均不能证明并行 |
| overlap / native-overlap / combined | 依次加入 C++ issuer 和 GPU 队列，检查是否出现规划、绑定、锁、带宽或 GPU 资源竞争。复测纯直通和无缓存的最佳策略，允许每种模式有不同优胜者 |

逐项对账。需求字节 = 前台冷选中字节 + 行命中字节 + 私有尾页字节。staged 的前台有效 READ 为源区间并集，缓存填入已注册行槽。GPU 前台按实际目标扇出计字节。两者再加独立 fill 字节才是请求的总 READ 载荷，分别与每口计数对照。协议开销另列。报告消费行、唯一源行、整页项、整请求和全批命中率及分母。全批避开远端才可能省掉完整的传输等待。主动 READ 不能计入 B WRITE，混合 GPU 命中需同时标注 A 主存贡献。

追加方案的读优化单独执行以下短测。前提为追加硬件门槛通过，后续以实测选择合适的 chunk 和发起方式。

```bash
for reader in joined native queue queue-worker; do
  WRITE_POLICY=append-private fusion_trial "append-read-$reader" pull screen "$PRIVATE/sweep.json" "$reader" 1 1500
done
```

### 4.4　负载和生命周期

- 先复用已验收的写回策略。没有前轮验收时用 tiny 做 row、group、bound、close 短测。通过后再尝试 nx、publish。page 单独统计未封尾页，另按 [v9 写回任务](r9-v9-field.md)复测 CoW 与异步退役。初始历史只装一次，区分 prefill、首步、稳态、页边界、换批、收尾和最终 drain。
- 用 ReplaySpec 支持的字段生成新 workload 文件，保证请求、来源、seed、写协议、热槽和缺行轨迹一致。至少覆盖 batch 和并发 1/2/4/8、1/4/8 层与 40 层短测、工作集小于/接近/超过缓存，top-k、实际 miss 数和稀疏度、连续与跨页、hotspot/window/uniform/controlled、linear 和 split-kv。padded 先确认实现支持，真实 C4 使用独立布局探针。非线性布局不支持原生 pinned 时去掉 --five 或单列代理。选取确定存在冷热混合的轨迹再测 overlap。
- 每个真实设备先单口，再双独立口，同配置对比 H2H、GPU 和稀疏读。保留单路失败、每 rail 物理证据。调 post_chain、cq_batch、max_dst_sge、queue_depth、spin_polls 和跨口阈值时只改一个变量。端口证据不足不认定实际物理分流。
- 先估算内存和对象数再扩大到每请求约 10 GiB 的长上下文。固定总请求数、到达轨迹、A 可用主存和延迟 SLO，比较低并发本地 pinned 与高并发池化。报告排队、SLO 内完成请求数和峰值资源，无法容纳时列出理论与实测上限，禁止把缩小负载写成已验证原规模。不要直接做全部参数的笛卡尔积。

```bash
for w in row group bound close page; do
  WRITE_POLICY="$w" fusion_trial "write-$w" pull screen "$PRIVATE/tiny.json" joined 1 900
done
```

### 4.5　真实框架与 Graph

A 上使用现场 vLLM 和 SGLang 的源码仓库分别建立新工作树。复用第二节 checkout_r9 函数。两个框架分别在匹配的虚拟环境安装并编译对应版本的算子，包含 vLLM 的 HiSparse CUDA resolver、SGLang 的 DSA JIT。若环境间 Python ABI 不同，各自重编共享扩展。设置 VLLM_REPO 和 SGLANG_REPO 为两个仓库绝对路径，首次缺仓库从 bitianyuan123/vllm 与 bitianyuan123/sglang 拉取。先在各自进程检查框架、Torch、插件、DS 和共享算子的真实导入路径。不能复用另一个版本的同名动态库。

```bash
checkout_r9 "${VLLM_REPO:?}" codex/hisparse-r9-compat 1e6d8931b3c70f78b4e0d1dfa81cb578384e700d "$RUN_ROOT/vllm"
checkout_r9 "${SGLANG_REPO:?}" codex/hisparse-r9-compat ae2a15c985feefa9ed2a3ffbc79af20ed966eb43 "$RUN_ROOT/sglang"
```

```bash
(
  cd "$RUN_ROOT/vllm"
  export PYTHONPATH="$PWD:$RUN_ROOT/core:$RUN_ROOT/row-native:$PYTHONPATH"
  python3 -m pytest -q -rs tests/compile/test_graph_partition.py
  HISPARSE_TEST_DEVICE=cuda HISPARSE_PROFILE=1 python3 -m pytest -q -rs \
    tests/v1/kv_connector/unit/test_hisparse_external_source.py -k 'cuda_mapped_indexer or cross_worker_prefix_indexer'
  python3 -m pytest -q -rs tests/v1/kv_connector/unit/test_hisparse_{indexer,plan_export}.py
)
(
  cd "$RUN_ROOT/sglang"
  export PYTHONPATH="$PWD/python:$RUN_ROOT/core:$RUN_ROOT/row-native:$PYTHONPATH"
  TRITON_INTERPRET=1 python3 -m pytest -q test/manual/mem_cache/test_hisparse_datasystem_cpu.py
  HISPARSE_TEST_DEVICE=cuda python3 -m pytest -q -rs test/manual/mem_cache/test_hisparse_datasystem_graph.py
)
```

记录 Python、Torch、Triton、NumPy、CUDA 和驱动版本及失败完整栈。复查 vLLM 在 split_module 缺少 tuple_return 时单输出分区、共享索引和 Graph 重放。SGLang 解释器报错要保留具体输入和模块版本，按配套环境复现。框架专项没有默认启用追加器，不允许以回放成绩代替真实模型。

1. 阅读两个工作树的 docs/design/hisparse.md、docs/docs/advanced_features/hisparse_guide.mdx。小张量测试先确认无 skip，继而用真实本地 SHM、固定 owner、重复请求前缀、持续追加、部分页和 CoW 替换夹具。逐字节对照 pinned 的 KV、索引、padding 与 attention 输出。记录模型和输入约束。Graph 失败批必须阻断消费，未知 DMA 完成保留引用，重建损坏的 CUDA 上下文后继续其他组。
2. vLLM 在 kv_connector_extra_config 中与 hisparse_source_store 同级设置 mapped_history_bytes=33554432，先 eager，再 hisparse_graph_mode=piecewise。验证固定 copy stream 子图有 captures/replays，改变 shape、地址、槽及页内容，核对有效位、按需重录或 eager、共享事件和 FIFO 回收。SGLang 在 datasystem 中设 mapped_history_bytes=33554432，先关闭 Graph，再按专用本地模式去掉 --disable-cuda-graph，检查 raw_bs、padding、尾页、同槽换代、排空与预算重试。保持本地 staged、专用会话、足够的 DS window 和 memlock，关闭其他缓存、私有尾池、P/D 等互斥项。
3. 远端关闭映射，eager 模式以 HISPARSE_INDEXER_QUEUE=0/1 单独配对。再给 1 组加 HISPARSE_MISS_SIGNAL=2048，前提为信号探针通过。开 HISPARSE_PROFILE=1 作诊断，正式轮关闭。区分真实上游张量与 CPU 回放上传。统计有用缺行、每批请求头、实际字节、等待及 Python 授权。完整远端 Graph 尚未接入，禁止宣称无同步。逐条确认底层实际启用的 SDK 路径，框架缺少 A READ 工厂时只报告已跑组合，再独立验收共享回放。
4. 本地 Graph 验收必须实证同一图在不同内容、长度、请求槽和相同物理地址下不读旧值。检查 HBM/DRAM 峰值、每轮映射/注销、首次捕获摊销和连续稳态。补测 GPU 事件未完成时换页，退役积压时预算压力和关停，禁止提前释放。只有加载真实模型且经过服务端排队、采样和多步生成后才能报告真实 TTFT、TPOT、ITL。

## 五　对慢批归因，独立优化并复测

先对基线、append-private 和 append-owner 分别采集分段诊断。正式决选禁止混用有诊断的轮次。

```bash
(
  export HISPARSE_REPLAY_GC_TRACE=1 HISPARSE_READ_TIMING=1
  for w in group append-private append-owner; do
    WRITE_POLICY="$w" fusion_trial "diag-$w" pull screen "$PRIVATE/sweep.json" queue-native 1 1800 --diagnostic --system-interval-ms 100
    for arm in pull-host pull-gpu; do
      file="$RUN_ROOT/diag-$w/r1-$arm"
      tool=r9_step_profile
      if [[ "$w" == append-* ]]; then tool=r9_append_profile; fi
      python3 -B -m "onload_tests.$tool" --result "$file.json" --trace "$file.jsonl" > "$PRIVATE/$w-$arm-write.json"
      python3 -B -m onload_tests.r9_read_profile --result "$file.json" --trace "$file.jsonl" > "$PRIVATE/$w-$arm-read.json"
    done
  done
)
```

分开 warmup、mixed 和 steady。write_wall_ns 是批内发起和等待的墙钟，write_ns 是各请求服务时间总和，write_queue_ns 是排队总和，write_cpu_ns 是线程 CPU，不能叠加。规划、post、CQ 等待、处理和可见性只拆服务时间。seal 按收回 future 的批入账，owner_commit_ns 包含在交换内。outside_layers 汇总准入、尾封和排空。慢批按 offset_ns 回到原始 layer_end 和设备记录，检查尾部时间是否转移到关闭。A/B 主机各用本机单调时间及同一匿名编号关联，跨机时钟未校准时不相减。

正式试验保持诊断关闭。诊断轮用通过验收的增量写策略和缓存组合。下例测 combined-mapped，必要时改成通过的变体，使用独立标签。page 诊断不用 step 专用分析器。

```bash
(
  export HISPARSE_REPLAY_GC_TRACE=1 HISPARSE_READ_TIMING=1
  WRITE_POLICY=group fusion_trial diag-fused full screen "$PRIVATE/sweep.json" combined-mapped 1 3600 --five --diagnostic --system-interval-ms 100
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

先按 [系统剖析命令](r9-v8-observe.md)执行。v11 归档缺少逐批原始栈。核实 SPE 是否有内核噪声、BPF 是否覆盖所有 TID。新一轮对独立慢批和匹配正常批分别保留以下证据。对每个关键配置至少各保存 1 个慢窗、1 个相同 miss 和批大小的正常窗。优先用短窗，分开跑 profiler，正式对照不打开采样。

- 枚举 A/B 客户端、worker、ZMQ、kv-step、kv-step-nx、kv-issue、kv-seal、hso-read、async_release 和 IRQ 实际 TID、CPU 与 NUMA。记录配额、频率、task-clock、cycles、instructions、IPC、分支、迁移、缺页、上下文切换、可用 L1/L2/LLC/DTLB 事件和复用率。按每千条指令及每 token 归一。分开比较无绑核、同 NUMA、避开 IRQ、发起与释放分核。
- perf record/report/annotate 逐进程与 TID 定位用户态和内核态函数、调用链、符号内偏移及热点指令。用 BPF 对 syscall、futex wait/wake、off-CPU 栈、唤醒者、队列等待分布做聚合，区分 GIL、线程池、结果 future、ZMQ、provider 等待。ftrace 仅在短窗核对 sched_switch、sched_wakeup、IRQ、softirq。保留匿名关联编号。不能把 futex 总时长直接当 RPC 时间。
- SPE 先检查 PMU、CPU 掩码和用户态过滤，列出样本数、丢样、采样器开销。按符号、偏移、访存延迟、cache 层级、TLB、NUMA 和相对页内偏移查看热点。无法归因时明确缺失并用独立 perf stat、CPU 调度和访问步长对照。GPU 用 event、NVTX、时间线区分 CPU 提交、排队、执行与同步。双机时钟单独校准，禁止直接相减两机单调时间。
- 每一轮必须提出可反证的具体假设，给出预期改变的计数、对照和停止条件。写回优先核对真实 Set/Get 调用、排队、目录、传输、确认、引用服务时间及授权。读取注意相同下一层消费边界。若同步等待减少但 CPU/token 或 p99 上升，评估额外线程、轮询与回填抢占。连续两轮无可靠改善时转向下一项。至少完成两个独立瓶颈的多轮实验或逐项说明硬件阻塞，不因一次负结果结束。

1. 以 run、批、步、层、单调时钟对齐。分解 planning、GPU 缺行、分组、授权、目录、源段、绑定、锁、WR、post、CQ 等待及处理、设备可见、H2D、attention、D2H、ACK、回收。对照慢批、相同相位正常批和随机普通批。不能相加并行区间和分位数。用 CUDA event、NVTX 和系统时间线独立验证并发。本地映射正式轮的 onload_ns 包含异步提交，执行可能落在 attention。诊断轮核对 mapped_history_timed_calls、device_ns、fence_ns 和 gather_submit_ns，吞吐仍用无诊断的同边界实测。
2. 依照 [r9-v8-observe.md](r9-v8-observe.md) 实际运行 perf stat、record、report、annotate、Arm SPE、BPF 和独立 ftrace。覆盖 A 提交、写入、退役、A/B Worker、B owner、IRQ 核。按 TID、NUMA 和稳定时窗采集 CPU、IPC、频率、cache/TLB miss、缺页、迁核、上下文切换、off-CPU、runqueue、futex 唤醒者和 syscall 分布。按 build-id、符号和偏移下钻访存、函数和指令热点。记录复用率、样本分母和丢失。不可用工具明确原因和替代证据。对约 270 ms 周期性干扰用 HBM 空载、单独 GPU 事件、GC、调度与采集开关反证。
3. 先处理可消除时间占比最高的段。完成至少三轮独立优化或以剩余上界说明收敛。每轮明确假设、反证和验收阈值，先加最小测试，改一个主要变量，正确性与失败验证后执行独立配对复测。可改共享库、CUDA、SDK、Worker、私有 provider 和部署配置。优先检查混合命中的并行收益、描述符量、限宽与队头阻塞、队列同步、冷热竞争、低收益回填、写与回收争用。CPU 对照同 NUMA、IRQ 避让、发起与回收分核及默认调度，保持配额一致。
4. 保存每轮基线、命令、状态、补丁、结果与回滚点。超过 A/A 噪声且无显著正确性、资源或 p99 退化才保留。负结果记录后回滚，更新基线，再找下一瓶颈。禁止丢校验、漏写、少算后台、篡改门槛或用另一端的隐性 CPU 换取胜出。

追加路径若仍慢，按下列证据选择下一轮改动，不能执行完矩阵就停止。D2H 主导则查 stream 生产依赖、打包、逐请求 copy 和 event 等待，实测同一批的连续 slab 合并。提交或 CQ 主导则查 Python 调用、GIL、设备提交和空轮询，比较原生单 WR、自旋上限、独立队列。封存积压则查 B 的数据复制、摘要、对象批量和回收服务，尝试冻结段批量提交。准入主导则按真实输出长度分桶预算、对比复用空闲 pinned 内存和新分配。避免把仍有旧授权的窗口跨请求复用。调度或访存主导则先定位 TID 和访问来源，再改亲和性与内存放置。每项保留最小复现、回归测试、配对证据和回滚条件。

## 六　决选与本地归档

筛选轮不作性能排名。每个候选至少五对独立进程 AB/BA 交替，先同配置 A/A 再 A/B。按整轮做配对重采样，报告差值、比值与置信区间。每轮目标至少 1,000 个独立稳态批、层和 ITL，不能按同一批中的请求数凑样本。核对 compare 的 exclusions。EXPLORATORY_ONLY 保留原标记。用未见过的种子冻结后一次开启保留集。先用 repeat.json 在两个 A READ 臂做单因素五对独立交错试验。选定可部署的写协议和读策略后，保留集使用未参与选择的 91373 或新种子。使用同一写协议比较读差异，单独比较写协议，最后才把整体基线与赢家配对。每组另设 TAG。旧基线建议 group/queue-native，候选按证据选。对照 A 与 B 指策略，和两台主机名称无关。先用同策略做 A/A。

```bash
pair_five() {
  local prefix=$1 work=$2 routes=$3 before_w=$4 before_r=$5 after_w=$6 after_r=$7
  shift 7
  local i side order
  for i in 1 2 3 4 5; do
    order="a b"
    if ((i % 2 == 0)); then order="b a"; fi
    for side in $order; do
      if [[ "$side" == a ]]; then
        WRITE_POLICY="$before_w" fusion_trial "$prefix-a$i" "$routes" origin "$work" "$before_r" 1 7200 "$@" || return $?
      else
        WRITE_POLICY="$after_w" fusion_trial "$prefix-b$i" "$routes" origin "$work" "$after_r" 1 7200 "$@" || return $?
      fi
    done
  done
  python3 -B -m onload_tests.r9_pair_trials --before "$RUN_ROOT/$prefix-a"{1..5} \
    --after "$RUN_ROOT/$prefix-b"{1..5} > "$PRIVATE/$prefix-pairs.json"
}
```

```bash
: "${BEST_WRITE:?}" "${BEST_READ:?}"
# BEST_WRITE、BEST_READ 只含可用于 full 的严格写策略与匹配的读策略
pair_five noise "$PRIVATE/repeat.json" pull group queue-native group queue-native
pair_five confirm-write "$PRIVATE/repeat.json" pull group queue-native "$BEST_WRITE" queue-native
pair_five confirm-read "$PRIVATE/repeat.json" pull "$BEST_WRITE" queue-native "$BEST_WRITE" "$BEST_READ"
pair_five final "$PRIVATE/holdout.json" full group queue-native "$BEST_WRITE" "$BEST_READ" --five
```

以下比较专用于追加策略。选定通过验收的读策略 APPEND_READ，默认 queue-native。冻结 CHUNK、DEPTH、ISSUERS、SINGLE，两个追加候选使用同一套值。仅在相同操作口径下讨论收益，分别给出强约束和私有方案。先用开发集选策略，再用未用于调优的保留集一次性复验。

```bash
APPEND_READ=${APPEND_READ:-queue-native}
pair_five private-vs-step "$PRIVATE/repeat.json" pull group queue-native append-private queue-native
pair_five seal-cost "$PRIVATE/repeat.json" pull append-private queue-native append-owner queue-native
pair_five confirm-append "$PRIVATE/holdout.json" pull "$BEST_WRITE" queue-native append-owner "$APPEND_READ"
WRITE_POLICY=append-private fusion_trial private-final pull origin "$PRIVATE/holdout.json" "$APPEND_READ" 5 10800
WRITE_POLICY=append-owner fusion_trial owner-final pull origin "$PRIVATE/holdout.json" "$APPEND_READ" 5 10800
```

若某比较两边完全相同，仅保留一组 A/A。若双路径赢家不同，生成各自 arm 的合并策略文件再跑，检查展开后的 plan 和策略差异。跨方案涉及写协议变化时核对每步有效新增字节和 ACK，单列物理对象数。每次运行先核对 field_budget 和剩余空间。上述脚本每目录只有一轮，官方 compare 仍会保留单轮不足的标记。r9_pair_trials 重新读取十个目录校验轨迹、计划和样本数，输出五对差异、重抽样和去一敏感性，不提升资格。另对冻结的最终策略运行一次原生五轮整体 compare，检查 CV 和全部 exclusions。保留异常值，未达到门槛只交付探索结论。

```bash
WRITE_POLICY="$BEST_WRITE" fusion_trial final-repeat full origin "$PRIVATE/holdout.json" "$BEST_READ" 5 21600 --five
```

v11 的精简汇总丢失了关键原始数字。本轮必须在目录中保留可复算的逐轮表，每行至少含匿名试验编号、代码摘要、写协议和承诺、plan 与轨迹摘要、真实开关、样本数、有效字节、WR/SGE/post/CQE、授权与额外 RPC、封存和回收数、各分位及排除原因。每组留最慢 12 批和至少等量匹配正常批、对齐的线程与设备时间、perf/SPE/BPF/ftrace 文本聚合及样本覆盖率。另存紧凑的整轮分位秩与尾样本、每轮 checksum 和补丁的应用次序。私有原始日志留现场，不允许把整份二进制编码成文本。报告缺失与拒收项、测试耗时和未运行原因。

现场最终交付目录 OUT 仅保留脱敏 UTF-8 文本，总计最多 50 文件，每文件最多 5,000 行，每行最多 16 KiB。无二进制、压缩包、perf.data、原始 trace、物理地址、私有路径、设备唯一编号、IP、密钥和真实用户数据。私有原始资料留在现场独立目录，禁止上传或向外搬运。补丁按提交或完整文件拆分，交付前自动核对格式、行数、摘要、重放顺序、干净树重放和回归。

交付索引要能从结论回溯到版本、命令、配置差异、试验编号、轨迹摘要、逐轮数据、失败样本和补丁。保留每组直方图与分母、足以复算 p99 的有序尾样本、最慢及匹配正常层的原始阶段计数、双端系统热点和不可观测项。列出吞吐、含退出吞吐、批/层/ITL 分位、TTFT/TPOT 代理、CPU/token、内存峰值、有效与实际字节、读写放大和生命周期。分别给出 B089 与新版、各并发和容量范围的结果，区分已实测、推断和未验证。最后在现场汇报脱敏摘要、最终建议、回滚条件和遗留风险。

建议按索引与版本、运行脚本、逐轮数据、阶段样本、系统证据、迭代决策、按仓库补丁和复验记录分类。每个实验必须有成功、失败、未执行之一。现场原始文件建摘要索引，精简后仍要能重算关键结论。若超限先去除重复日志，保留负样本、对应正常样本、分位数分母和回滚证据。执行下面的本地归档检查，另做人工敏感信息检查。核验归档后在现场给出关键结论即可，禁止把现场文件传往外部。

```bash
python3 -B - "$OUT" <<'PY'
import hashlib, pathlib, sys
base = pathlib.Path(sys.argv[1])
entries = list(base.rglob("*"))
assert not any(p.is_symlink() for p in entries)
files = [p for p in entries if p.is_file()]
assert 0 < len(files) <= 50
for p in sorted(files):
    raw = p.read_bytes()
    text = raw.decode("utf-8")
    lines = text.splitlines()
    assert not any(ord(c) < 32 and c not in "\r\n\t" for c in text)
    assert len(lines) <= 5000 and all(len(s.encode()) <= 16384 for s in lines)
    print(hashlib.sha256(raw).hexdigest(), len(lines), p.relative_to(base))
PY
```
