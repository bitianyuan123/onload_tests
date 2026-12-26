# 现场 Agent 任务 · 从已完成的 v15 接续 R9 P/D、私有大分区、双口 READ 与持续 decode

请直接执行到完成，持续定位、修复、独立复测、归档和总结。**本轮只在现场使用 DataSystem B089。不要拉取、构建、部署或测试 DataSystem 新版。** v11 → v15 已完成，v15 之后的交接、规模、流水和分区实验都还没跑。本文包含所有接续步骤，无需补跑旧版任务书。先读 [v15 复核](r9-v15-review.md) 和站内前轮记录。复用原会话或新开会话均可，缺失的部署参数从站内运行目录核实。仅复用环境适配和可核实证据，不把旧试验结果记到新提交。以单口 snapshot 短回归、单口和双口 prepared、P/D 与真实增长回放为主，原池按需作对照。遇到单项阻塞，记录原因后继续不受影响的分组。

独占环境内可自行构建、配置、重启本实验服务、采集诊断、改实验工作树和反复试验。只有重启宿主机需要事先询问。一个组合受阻时保留状态、记录原因，继续其他独立任务。不要改变现有内核、驱动、UB 软件栈，不覆盖旧补丁，不强制撤销未排空的 DMA。禁止把现场数据、日志、补丁或代码发出现场，禁止 push、上传、PR、外部消息。只从指定仓库读入代码。原始记录留在受限目录，交付要求见最后一节。

## 1　目标和工作树

确认同一历史在 P 释放后仍由 D 正确寻址。两个 D 争抢只有一个赢，公共前缀可跨请求复用，无多余主 KV 快照，旧引用只在最后读者排空后回收。重点比较固定历史免同步查询与免取数 RPC、B 原池预注册、A 双注册中转和 A 主动 READ 直达 GPU，单口和两个独立 UDMA 设备分别归因。B WRITE 独立列为旧对照。P/D 是框架角色，A/B 是读端与数据端。不要把跨进程、跨主机、模拟和实模型混在同一结论中。

在 A/B 配好只读克隆的绝对路径 `ONLOAD_REPO DS_REPO`。A 另有 `VLLM_REPO SGLANG_REPO`。缺仓库时从 `git@github.com:bitianyuan123/` 下的 `onload_tests.git`、`yuanrong-datasystem.git`、`vllm.git`、`sglang.git` 新建单分支克隆，分支见下。远端可用对应只读 HTTPS。设置 `SIDE=A` 或 `SIDE=B`、新且不存在的 `RUN_ROOT` 和远端名 `REMOTE`，确认远端实际指向 bty 仓库。后续 Bash 块在对应机器同一环境运行。若拉取到本分支后续更新，仍用下面的固定提交建立试验基线。

```bash
set -euo pipefail
umask 077
: "${SIDE:?}" "${ONLOAD_REPO:?}" "${DS_REPO:?}" "${RUN_ROOT:?}"
[[ "$SIDE" == A || "$SIDE" == B ]]
[[ "$RUN_ROOT" == /* && ! -e "$RUN_ROOT" ]]
export RUN_ROOT SIDE DS_LINE=b089
mkdir -p "$RUN_ROOT"
export PRIVATE="$RUN_ROOT/private" OUT="$RUN_ROOT/evidence"
mkdir -m 700 "$PRIVATE" "$OUT"
checkout_pd() {
  local repo=$1 branch=$2 rev=$3 dest=$4 remote=${REMOTE:-bty}
  git -C "$repo" remote get-url "$remote" >/dev/null 2>&1 || remote=origin
  git -C "$repo" fetch --no-tags "$remote" "refs/heads/$branch"
  git -C "$repo" merge-base --is-ancestor "$rev" FETCH_HEAD
  git -C "$repo" worktree add --detach "$dest" "$rev"
  test "$(git -C "$dest" rev-parse HEAD)" = "$rev"
}
checkout_pd "$ONLOAD_REPO" codex/hisparse-r9-pd 648803262c6a05eaa41d206082e6a3df721846d8 "$RUN_ROOT/core"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
test -s "$RUN_ROOT/docs/compat/r9-pd-design.md"
checkout_pd "$DS_REPO" codex/hisparse-r9-pd-b089 73424cdcbaca4fb370b2b8b644374521e8b4526b "$RUN_ROOT/ds"
if [[ "$SIDE" == A ]]; then
  checkout_pd "${VLLM_REPO:?}" codex/hisparse-r9-pd e308078cf68e265738ef8d5aa575ef0298cca073 "$RUN_ROOT/vllm"
  checkout_pd "${SGLANG_REPO:?}" codex/hisparse-r9-pd 6ac928ab08ecaebfc77db249b69cf6d551bd8b00 "$RUN_ROOT/sglang"
fi
cd "$RUN_ROOT/core"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
unset HISPARSE_PD_PUBLIC_PAGES HISPARSE_PD_EXTENT_PAGES EXT_PIPELINE EXT_CHUNK
unset HISPARSE_PD_JOIN_READS HISPARSE_PD_PIPELINE HISPARSE_PD_LAYER_KEYS HISPARSE_PD_GRANT_KEYS
unset HISPARSE_PD_BATCH_SCOPES HISPARSE_PD_SCOPE_KEYS HISPARSE_PD_PUBLIC_BATCH HISPARSE_PD_INDEX_BATCH
unset HISPARSE_PD_OFFER_WORKERS HISPARSE_PD_REUSE_COMMIT HISPARSE_PRIVATE_DATA_RECEIPT
```

先读 `$RUN_ROOT/docs/compat/` 下的 `r9-v15-review.md`、`r9-pd-extent.md`、`r9-pd-scale.md`、`r9-pd-design.md`、`r9-v15-design.md`、`r9-v14-design.md`、`rh2d-environment.md`、`r9-native-rails.md`、`r9-bar1-read.md`。`r9-v15-field.md` 仅限本文明确提到的局部操作参考，不执行其版本选择、checkout 或整份计划。记录旧现场适配与此次基线的差异。先在无补丁状态试跑。确实必要的适配须独立保存并核对提交、源码摘要、二进制 Build ID、加载路径、启动实参。

## 2　硬件和软件基线

v15 的观测只用于复现。先核实 Worker 间 lease 请求的本地地址非空、Worker 重启后身份更新，需求式和预授权均做探针。上轮可达的物理口为 udma2:0 和 udma5:0，udma3 无对端。用 `urma_admin show topo`、现场官方 read_lat/read_bw 逐口确认后再合并。保留实际端口匿名映射，记录 B 端错误 CQE 按时窗、队列和 WR 标识关联的增量。上一轮正常的业务回读不足以证明其他 status 4 可忽略。先沿用原 OpenMP 配置建立一条部署对照，再固定线程数和亲和性。第 1 节导出的单线程配置属于新的受控实验，比较前先隔离该差异。

```bash
export DATASYSTEM_IMMUTABLE_GROUP_MODE=auto DATASYSTEM_IMMUTABLE_BATCH_WORKERS=1
```

先确认上一轮哪些 B089 部署方法已验证，再复用通过的步骤。首先在 A/B 核实内核、UB 库和头文件、设备/EID/路由、驱动、NUMA、memlock、PCIe、GPU 空闲显存、可映射 BAR1、磁盘和时钟。设置 `URMA_INCLUDE_DIR URMA_LIBRARY`，现场重建并加载此次 B089 SDK。Worker、master、协议和 DSO 与 v15 二进制逐项证明一致方可复用，否则同源全套重建。严禁 SDK 模拟镜像替代正式部署。复核 v15 旧私有适配没有重新引入独立 owner 服务或快照路径。

| EXPORT_CASE | B 的 `--hisparse_direct_read_partition` | B 的 `--hisparse_direct_read_preregister_bytes` | A 的 read_source |
|---|---|---:|---|
| partition | true | 0 | partition |
| prepared | true | 268435456 起步，按容量调整 | partition |
| snapshot | false | 0 | snapshot |

```bash
export EXPORT_CASE="${EXPORT_CASE:-snapshot}" PORTS="${PORTS:-1}"
[[ "$PORTS" == 1 || "$PORTS" == 2 ]]
case "$EXPORT_CASE" in
  partition) export READ_SOURCE=partition PRE_BYTES=0 PARTITION=true ;;
  prepared) export READ_SOURCE=partition PRE_BYTES="${WARM_BYTES:-268435456}" PARTITION=true ;;
  snapshot) export READ_SOURCE=snapshot PRE_BYTES=0 PARTITION=false ;;
  *) exit 2 ;;
esac
B_FLAGS=("--hisparse_direct_read_exports=true" "--hisparse_direct_read_partition=$PARTITION"
         "--hisparse_direct_read_preregister_bytes=$PRE_BYTES" "--hisparse_direct_read_preregister_rails=$PORTS")
printf '%s\n' "${B_FLAGS[@]}"
```

把 B_FLAGS 数组逐项加入 B Worker 的实际启动参数，B 使用的独立物理口数与 PORTS 一致。切换端口数时重新生成该数组，更新两端设备列表并重启。只读授权凭据在 DS 通用 arena 以外的独立 RM 上下文注册。核对同一段原池数据能在多个独立口上重复注册，只读属性是必须条件。在诊断环境验证 `tests/ut/common/shared_memory/read_partition_test.cpp`、`tests/ut/worker/object_cache/packed_read_lease_test.cpp` 以及 `tests/ut/common/rdma/urma_read_export_cpu.cc`。后者使用模拟 provider，只作 CPU 回归。

1. 先盘点软件指纹、磁盘和 inode、memlock、页长、NUMA、PCIe 速率、GPU 拓扑、UB 设备与可达对端。A/B 页长与 SDK ABI 必须一致。先记录前轮私有适配和环境指纹，在旧任务结束后停止旧 holder 和 owner，检查未完成 DMA。复用稳定 openEuler、UB、GPU 组合，不替换系统组件。按现场既有 DS 构建方法启用 USE_URMA，重新生成协议并编译部署匹配的 master、Worker、Client DSO、pybind 和 Python SDK。检查动态库 Build ID、进程实际加载路径、`KVClient.supports_direct_reads` 和 `prepare_direct_reads / release_direct_reads`。不能仅替换 Python。
2. 两端启用系统 AK/SK、租户认证、URMA、`--urma_register_whole_arena=true`。试验起点为两端 `--hisparse_worker_read_lease_bytes=536870912 --hisparse_worker_read_lease_entries=8192`，B 同时启用本节 B_FLAGS，A 不需要开启出口。若 CLI 未透传该 flag，核实真正的 Worker 启动命令。启用 `--hisparse_owner_hint_trace=true` 做短诊断，主计时关闭。快照组 B 的 DRAM 必须容纳 DS 对象与额外快照。原池组按真实 SHM 申请量、jemalloc 计费、未释放旧版本和预注册额度规划。预估注册为逐对象页对齐长度之和乘口数，不能只看逻辑总量。按实物余量调整窗口或减小试验规模，缺额必须报失败。
3. 两端 Worker 启动环境分别设置 `DS_HISPARSE_UDMA_RAILS` 为当地已确认可用、按对端可达顺序排列的 `设备名:EID索引` 逗号列表。首口对齐 `DS_UB_DEV_NAME / DS_UB_DEV_EID`。不要把 Worker 的多口环境全局注入 Client。先一个独立物理口，再两个。每次重建双方连接，检查 Worker `Packed UDMA rail` 记录。A 本地 issuer 的 `devices` 必须与 B 出口逐口匹配。先不使用 bonding。检查两个 Worker、无额外 B 侧授权服务、同一受信任网络和设备配额。
4. 单独准备 A 上的 `DS_JSON`。包括现场 `local`、`owner`、认证来源、namespace、window_bytes、durable=false。去掉其他 read_transport、worker_read、rh2d_provider、rh2d_multirail、host_cache、row_cache、packed_intervals 以及固定策略。A_ID、B_ID 取实际 Worker 身份。初始设 `rh2d_mode=staged`。另保留往期完整 B WRITE 配置为 `DS_WRITE_JSON`，仅在后面的对照中使用。生成私有部署清单 `MANIFEST` 和证据密钥文件 `EVIDENCE_KEY`，字段按 `onload_tests/replay_evidence.py`，部署或补丁更新后重新生成，记录所有实际加载组件。清单用 schema=1，按 SOFTWARE_FIELDS 与 DEPLOYMENT_FIELDS 核查实际版本和摘要，证据密钥至少 32 随机字节，同一次比较保持一致。填不全时按 evidence_gaps 降为探索结果。

在 A 构建共享原生库和 CUDA 算子。新建干净 shell 或根据前轮环境差异清单清理实验开关，保留已核实的部署变量。CPU、GPU 测试分开运行。若已有 vLLM pinned 基准，核实与历史版本一致。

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
unset GPU_TARGET_FACTORY HISPARSE_NATIVE_READ HISPARSE_WORKER_READ HISPARSE_WORKER_PREPARE
unset HISPARSE_MISS_SIGNAL HISPARSE_INDEXER_QUEUE HISPARSE_DELTA_WORKERS HISPARSE_HISTORY_BOUND
unset DATASYSTEM_ASYNC_RELEASE_BATCH HISPARSE_SEAL_MULTI_PUBLISH
unset HISPARSE_APPEND_MODE HISPARSE_APPEND_WORKERS HISPARSE_APPEND_NATIVE_SINGLE HISPARSE_APPEND_DEPTH HISPARSE_APPEND_CHUNK_STEPS
nm -D "$R9_URMA_LIB" > "$PRIVATE/urma-symbols.txt"
for sym in hso_urma_client_open hso_urma_client_close hso_urma_post_read_vector_chain hso_urma_poll_many hso_urma_register_read_bar1; do
  grep -w "$sym" "$PRIVATE/urma-symbols.txt"
done
python3 -B -m pytest -q -rs onload_tests/test_{client_lanes,client_gpu,ds_direct,ds_direct_native,pull_native,read_replay,r9_export_evidence}.py
python3 -B -m onload_tests.r9_client_loopback --steps 128 --source "$EXPORT_CASE"
python3 -B -m onload_tests.r9_client_loopback --steps 128 --ungrouped --source "$EXPORT_CASE"
```

有了 B089 环境后先执行以下控制面测试。进程探针对同一命名空间发起两个独立 D，会被授予控制权的进程只有一个。第一条进程命令和单测使用 CPU 模拟，第二条进程命令连接真实 DS。把二者的 simulated 和真实 Worker 证据分开。DS 自带单机集成用例使用 `tests/python` 相对路径寻找 `output/datasystem/service/worker_config.json`，先在隔离测试实例准备该文件与测试认证，不能为跑测关闭双机认证。

```bash
cd "$RUN_ROOT/core"
python3 -B - <<'PY'
import inspect
from yr.datasystem import hisparse as h
assert hasattr(h.ClaimedHandoff, "adopt")
assert "parent_ticket" in inspect.signature(h.HiSparseStore.claim_handoff).parameters
for name in ("seal_handoffs","claim_handoffs","adopt_handoffs","finish_adopted_handoffs","release_adopted_handoffs"):
    assert callable(getattr(h.HiSparseStore,name,None)),name
print(h.__file__)
PY
python3 -B -m pytest -q -rs "$RUN_ROOT/ds/tests/python/test_hisparse.py" onload_tests/test_pd.py onload_tests/test_pd_admission.py onload_tests/test_pd_probe_admission.py onload_tests/test_pd_extent.py
python3 -B -m onload_tests.r9_pd_process
python3 -B -m onload_tests.r9_pd_process --base "${DS_JSON:?}" > "$PRIVATE/pd-process.json"
(
  cd "$RUN_ROOT/ds/tests/python"
  python3 -B -m pytest -q -rs test_kv_cache_client.py::TestKVClientMethods::test_hisparse_adopted_handoff_keeps_original_payload \
    test_kv_cache_client.py::TestKVClientMethods::test_hisparse_group_handoff_adopts_original_private_sources
  HISPARSE_TEST_SEAL_GROUP=distributed DATASYSTEM_IMMUTABLE_GROUP_MODE=auto \
    python3 -B -m pytest -q -rs test_kv_cache_client.py::TestKVClientMethods::test_hisparse_fixed_owner_sealed_group
)
```

重复至少 20 次真实竞争，验证 winners=1、conflicts=1、after_finish_bytes=8192 和未泄漏对象/引用。确认 P 已结束交接后 D 能读。该探针用普通主机读验证交接有效，不能证明 GPU 零拷贝。再加取消先赢、丢 gate 回包、丢 adopt 回包、部分子域失败、重复 release、身份不匹配、D 进程中断和保留原公共页的并发请求。确认受限读者不能访问未列角色。失联不算 release，禁止重发新 nonce 强行接管。模拟故障优先在单独实例，避免污染计时用部署。

## 3　每种部署各自验证

先在单口 snapshot 做最短完整交接和增长回归。不同部署的脚本应使用独立结果目录。再做单口、双口 partition 和 prepared。双口 snapshot 只做短哨兵和同条件必要对照。每种部署先完成本节，再在该部署下做后面对应的实验，避免反复切换。每次变更参数或设备需排空、重建授权连接、切换新目录。prepared 的 `read_source=partition`，`preregistered` 必须用 B 侧成功记录核实。snapshot 用于复制开销对照。只在必要时做长矩阵，优先完成单口和双口的 prepared。

每次变更 `EXPORT_CASE`、`PORTS` 或二进制后，在两端指定**同一个未用过的** `ATTEMPT`，先排空和关闭旧会话，重新执行第 2 节的参数块、更新 B_FLAGS 和设备并重启，随后运行下面的目录块。首次也要执行。每组使用新的 `DS_JSON` 命名空间、`MANIFEST` 和日志窗口，重新核实 `A_INFO`、`B_INFO`、`CLIENT_DEVICES`。构建目录可以复用。`PRIVATE` 中允许保存现场复核所需私有材料，`OUT` 是待筛选证据，最终只归档第 6 节规定的脱敏子集。

```bash
: "${ATTEMPT:?choose a new attempt id}"
[[ "$ATTEMPT" =~ ^[A-Za-z0-9_-]+$ ]]
export CASE_ROOT="$RUN_ROOT/$EXPORT_CASE-p$PORTS-$ATTEMPT"
export PRIVATE="$CASE_ROOT/private" OUT="$CASE_ROOT/evidence"
mkdir -m 700 "$CASE_ROOT"
mkdir -m 700 "$PRIVATE" "$OUT"
unset ADMIT_BYTES ADMIT_REG_BYTES ADMIT_ENTRIES
unset DS_PULL_HOST DS_PULL_GPU GROUP_RETIRE ZERO_CQE DATASYSTEM_ASYNC_RELEASE_BATCH
unset WRITE_POLICY WORKER_CONTROL PLAN_ONLY HISPARSE_READ_ISSUER HISPARSE_READ_TIMING
unset GPU_MAPPING GPU_CONFIG IMPORT_SG_CAPACITY
export ADMIT_KEYS=128 GROUP_RETIRE=1 DATASYSTEM_ASYNC_RELEASE_BATCH=0 HISPARSE_REPLAY_GC_POLICY=0
export WRB=65536 STRIPE=65536
if [[ "$PORTS" == 2 ]]; then export STRIPE=2048; fi
export DATASYSTEM_CLIENT_LOG_DIR="$PRIVATE/sdk-logs"
mkdir -p "$DATASYSTEM_CLIENT_LOG_DIR"
```

A 配置 `CLIENT_DEVICES` 指向私有 JSON 文件，形式 `{"r0":{"device":"现场设备","eid_index":0,"priority":0}}`，双口加 r1，顺序与 B 出口对应。先导出 `A_INFO B_INFO A_ID B_ID` 各自的实际值。B 设置当前 INFO 文件路径。A 在当前目录生成一对客户端配置，每次 name 唯一。仅在已证明真实硬件返回零长度成功且独立核实长度、身份和故障边界后，才在专门试验显式设置 ZERO_CQE=1。

先验证本机双注册主存。实测设备 `max_msg_size=65536`，新设备以各口最小能力为上限。上轮成功 READ 的 CQE 长度为零，只有同一 B089 provider、有逐 WR 身份、状态、长度推断、回读与负测证据时才可显式 `export ZERO_CQE=1`。单列 inferred 计数，不能用在 WRITE 或忽略错误完成。

**事故约束。** 上轮原生 `dmabuf-mmap` 不可用。现场采用已核实的兼容库、`dmabuf-single`、单个 2 MiB 窗口。映射实际有 32 项，旧 8 项不够。现场曾将 1,022 项 ioctl 结构放入 16 KiB 内核栈引发 panic。只复用已修复成堆分配的现场模块。逐项核实已加载模块与现场源码、构建标识相符，含分配和所有退出分支的释放。未经确认严禁执行该 ioctl、探测错误 ABI、加载旧模块或改动内核。内核模块不在本仓库。没有可靠证据时只把受影响的 GPU 路径标为 BLOCKED，继续 staged 和其他诊断。

A 端仅在上述现场条件、独占 `/dev/dmabuf_import`、同一 CUDA 设备的 resource1、连续物理窗口和旧 holder 已退出全部核实后执行下段。`V15_COMPAT_DIR` 为站内验证过的兼容库目录，限独立实验进程，在进程映射中核对真正的 libcuda。以下断言由现场 agent 在核实证据后自行设置，不需要用户确认。不得并行运行多个持有窗口的进程。

```bash
: "${V15_COMPAT_DIR:?}" "${HOLDER_VERIFIED:?}"
[[ "$HOLDER_VERIFIED" == heap-1022 && -d "$V15_COMPAT_DIR" ]] || exit 2
export LD_LIBRARY_PATH="$V15_COMPAT_DIR${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
export GPU_MAPPING=dmabuf-single IMPORT_SG_CAPACITY=1022
```

用户态 `gpu.options.import_sg_capacity` 仅接受整数 8 或 1022，默认 8。两者参数大小分别为 152 与 16,376 B，不能互换。不要再打现场修改 `_Import` 的旧补丁。若使用其他已验证的匹配设备和映射实现，单独记录并重做连续性、边界、DMA 结束、flush 后同流与跨流可见性、超时隔离测试。默认 flush，不能以 CQE 成功替代 GPU 可见性证明。

```bash
export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0
export HISPARSE_READ_POLICY=3 HISPARSE_INTEGRITY_MODE=1 HISPARSE_READ_ISSUER=native
: "${READ_SOURCE:?}"
make_direct_config() {
  local name=$1
  python3 -B - "$PRIVATE" "$name" "$CLIENT_DEVICES" "$PORTS" "$R9_URMA_LIB" <<'PY'
import json, os, pathlib, sys
folder, tag, path, ports, library = sys.argv[1:]
ports = int(ports)
devices = json.loads(pathlib.Path(path).read_bytes())
assert 1 <= ports <= len(devices) <= 4
devices = {k: devices[k] for k in sorted(devices)[:ports]}
opts = dict(library=library, devices=devices, read_source=os.environ["READ_SOURCE"], batch_size=int(os.getenv("ADMIT_KEYS",128)),
            group_retire=os.getenv("GROUP_RETIRE","1")=="1", session_capacity=8,
            limits=dict(max_bytes=int(os.getenv("ADMIT_BYTES",536870912)),
                        max_registered_bytes=int(os.getenv("ADMIT_REG_BYTES",536870912)),
                        max_entries=int(os.getenv("ADMIT_ENTRIES",8192))),
            queue=dict(max_wr_bytes=int(os.getenv("WRB",65536)),queue_depth=int(os.getenv("DEPTH",16)),
                       max_dst_sge=int(os.getenv("SGE",1)),post_chain=int(os.getenv("CHAIN",8)),
                       cq_batch=int(os.getenv("CQ",16)),spin_polls=int(os.getenv("SPIN",0)),
                       stripe_threshold_bytes=int(os.getenv("STRIPE",2048 if ports==2 else 65536)),batch_routing="contiguous",
                       zero_length_read_cqe=os.getenv("ZERO_CQE","0")=="1"))
provider = os.getenv("GPU_MAPPING","dmabuf-mmap")
gpu = dict(provider=provider,bar1_max_bytes=268435456,visibility="flush",
           options={"exclusive":True,"import_sg_capacity":int(os.getenv("IMPORT_SG_CAPACITY","8"))}
           if provider=="dmabuf-single" else {})
if os.environ.get("GPU_CONFIG"):
    gpu = json.loads(pathlib.Path(os.environ["GPU_CONFIG"]).read_bytes())
for kind, values in (("host",dict(staging_bytes=8388608)),("gpu",dict(gpu=gpu,fill=True))):
    overlay = dict(read_transport=dict(provider="datasystem",foreground="read",options={**opts,**values}))
    with (pathlib.Path(folder)/(tag+"-"+kind+".json")).open("x") as f:
        json.dump(overlay,f)
PY
  export DS_PULL_HOST="$PRIVATE/$name-host.json" DS_PULL_GPU="$PRIVATE/$name-gpu.json"
}
make_direct_config pd
```

`r9_pd_probe` 先申请目的地并同步初始填充，再授权并建链，随后注册 GPU 窗口，最后 ACK。`prepare_ns` 为包围时间，`destination_init_ns / retain_reads_ns / gpu_map_ns` 为内部阶段。GPU 不能在首个物理授权前预映射。除逐字节核对外测故障注入，映射失败应回滚未确认交接，未排空则隔离整个上下文。

本节每个 `TAG` 对应一次独占的 B 日志窗口。先 B 标记，再 A 运行一次，再 B 读取 A 的四个计数并核对。不要把同一份追踪覆盖多个试验。TAG 使用本次唯一值，不能包含真实身份信息。`MODE=staged` 与 `MODE=required` 分别做 `JOIN=0/1`，保持部署、布局和序列不变。每次更改 JOIN 都新启进程。设置日志级别后核对 trace 实际生效。

```bash
# B，探针开始前
cd "$RUN_ROOT/core"
: "${TAG:?}" "${B_INFO:?}"
python3 -B -m onload_tests.r9_export_evidence mark --log "$B_INFO" --out "$PRIVATE/$TAG-before.json"
```

```bash
# A，逐次执行
cd "$RUN_ROOT/core"
: "${TAG:?}" "${MODE:?}" "${JOIN:?}"
[[ "$JOIN" == 0 || "$JOIN" == 1 ]]
case "$MODE" in
  staged) overlay=$DS_PULL_HOST ;;
  required) overlay=$DS_PULL_GPU ;;
  *) exit 2 ;;
esac
HISPARSE_PD_JOIN_READS="$JOIN" python3 -B -m onload_tests.r9_pd_probe --base "$DS_JSON" \
  --overlay "$overlay" --mode "$MODE" --steps 128 > "$PRIVATE/$TAG-result.json"
python3 -B - "$PRIVATE/$TAG-result.json" "$READ_SOURCE" "$MODE" "$JOIN" <<'PY'
import json,sys
r = json.load(open(sys.argv[1]))
assert not r['simulated'] and r['status']=='verified' and r['mode']==sys.argv[3]
assert r['digest']=='9615b7d08a0e813ebd6dc7d6f292c36d40d53489395b20ca4f5f738109253843'
assert (r['index_bytes'], r['single_row_bytes'], r['mixed_bytes'])==(2048,74752,2336)
t = r['transfer']
assert t['pull_ds_granted']==t['pull_ds_released']==r['original_kv_refs']==4
assert t['pull_unique_bytes']==77088 and not t['pull_ds_live_registered_bytes']
assert t['pull_calls']==132-3*int(sys.argv[4])
assert t['pull_ds_logical_bytes']==149760
assert t['pull_ds_snapshot_bytes']==(0 if sys.argv[2]=='partition' else 149760)
for label,k in zip("NLCQ",("granted","logical_bytes","registered_bytes","preregistered")):
    print(label+'='+str(t['pull_ds_'+k]))
PY
```

```bash
# B，填入 A 端本次输出 N、L、C、Q 的数值
: "${N:?}" "${L:?}" "${C:?}" "${Q:?}"
python3 -B -m onload_tests.r9_export_evidence mark --log "$B_INFO" --out "$PRIVATE/$TAG-after.json"
extra=()
if [[ "$EXPORT_CASE" == prepared ]]; then extra+=(--require-reuse); else test "$Q" -eq 0; fi
python3 -B -m onload_tests.r9_export_evidence summarize --log "$B_INFO" \
  --start "$PRIVATE/$TAG-before.json" --end "$PRIVATE/$TAG-after.json" \
  --expect "$READ_SOURCE" --rails "$PORTS" --grants "$N" --logical-bytes "$L" --charged-bytes "$C" \
  --preregistered "$Q" "${extra[@]}" --out "$OUT/$TAG-export.json"
```

- 稳定历史包括 128 次单行和 1 次跨四页的混合读。C4 有效行 64/64/64/22，检查 value、scale、未选位置及 padding 哨兵。D 已完成接管，P 已结束交接。合批只改变最后混合批的逻辑调用。模拟器的 posts、WR 和分口计数不规定真实硬件值。该探针每步 D2H 断言，仅作功能验证。
- 使用 A/B 两端短 trace、DS 调用计数、实际设备计数和 GPU 可见性证据独立证明无整页拉取、无逐层 QueryMeta/Get、无 prepare/release 增量和无逐次远端读 RPC。真实运行里的 `simulated_steady_sdk_calls={}` 表示未插桩。逐个证明 B 无 snapshot 和复制、同址 MR、A 无二次 CPU copy、required 无 H2D 中转。授权逻辑字节、页对齐注册额度、物理口字节、有效源字节、目标写入和控制面分开记。
- 先验证已支持的 DMA-BUF 映射和可见性，required 无法获得合法授权、GPU 映射或可见性时明确失败，隔离该组合，继续 staged。比较双口物理设备前后差，不能用软件分流计数替代。异步乱序、单口失败、迟到 CQE 和撤权失败必须保留源和未完成目的区间。不得以睡眠或超时推断成功。

## 3.1　先定位长上下文的准入瓶颈

本轮优先交付 P 发布、D 领取与引用转移、物理准备与导入、Indexer 恢复、首层、持续 decode、退出七段的独立证据。执行顺序为单口功能哨兵、容量核算、小规模逐项开关对照、每种模式可行的最大请求、真实框架、候选复测。保留负结果。首次运行不要直接跑 10 GiB。申请预算或设备条目超限时先缩小规模，其余任务继续。不要让一次超大探针阻塞整轮。

A 在上节同一目录执行。模拟队列不能使用需要真实 URMA 队列的 native issuer。仅在子 shell 清除发起方式，保留原生布局规划器。返回后核对真正的硬件路径仍为 `HISPARSE_READ_ISSUER=native`。以下预算盘点不连接 DS。每条模型曲线使用实际对象大小分布、层数、rank、N、S、I 和唯一 KV 字节重算。`--scopes` 省略时假设每对象一个私有域。

```bash
cd "$RUN_ROOT/core"
(
unset HISPARSE_READ_ISSUER HISPARSE_NATIVE_READ HISPARSE_READ_TIMING
python3 -B -m onload_tests.r9_pd_scale --cpu-matrix > "$PRIVATE/scale-cpu.jsonl"
HISPARSE_PRIVATE_DATA_RECEIPT=1 HISPARSE_PD_REUSE_COMMIT=1 HISPARSE_PD_JOIN_READS=1 \
HISPARSE_PD_GRANT_KEYS=16 HISPARSE_READ_PLANNER=native \
python3 -B -m onload_tests.r9_pd_extent --cpu-matrix > "$PRIVATE/extent-cpu.jsonl"
)
for keys in 128 1024; do
  for page in 37440 73728 1048576; do
    HISPARSE_PD_GRANT_KEYS="$keys" python3 -B -m onload_tests.r9_pd_scale \
      --plan-bytes 10737418240 --page-bytes "$page" --align "$(getconf PAGESIZE)" --rails "$PORTS"
  done
done > "$PRIVATE/scale-budget.jsonl"
export PD_BASE="$PRIVATE/pd-scale-base.json"
python3 -B - "$DS_JSON" "$PD_BASE" "$B_ID" <<'PY'
import json,pathlib,sys
src,out,owner=sys.argv[1:]
cfg=json.loads(pathlib.Path(src).read_bytes())
assert owner and cfg.get("expected_owner_id",owner)==owner and not cfg.get("durable")
cfg["expected_owner_id"]=owner
with open(out,"x") as f:
    json.dump(cfg,f)
PY
```

### 先验证 B089 的独立记录发布

v15 的 distributed master 拒绝多键 MSet NX。新 SDK 的 `set_immutable_group` 只接受可独立确认的不可变记录，不能当成原子多键事务。先用单独进程验证三种模式和线程数，每次以独立请求名回读。仅 `native` 出现与现场版本一致的“不支持”错误才计为已复现能力限制，其他错误均须定位。若正式部署本身支持 native，记录原生路径数据，不强制制造拒绝。

```bash
nx_trial() (
  set -euo pipefail
  export DATASYSTEM_IMMUTABLE_GROUP_MODE="$1" DATASYSTEM_IMMUTABLE_BATCH_WORKERS="$2"
  export HISPARSE_SEAL_MULTI_PUBLISH=1 HISPARSE_PRIVATE_DATA_RECEIPT=1
  python3 -B - "$PD_BASE" <<'PY'
from uuid import uuid4
from pathlib import Path
import json,sys
from hisparse_onload import open_store
from onload_tests.replay_evidence import resolve_client_options
from onload_tests.r9_seal_probe import probe
opts = resolve_client_options(json.loads(Path(sys.argv[1]).read_bytes()))
opts.update(namespace="nx-"+uuid4().hex, profile=True, integrity_mode="standard", rh2d_mode="staged")
root = open_store(opts, host_only=True)
try:
    for row in probe(root,pages=16,group=4,workers=1,rounds=3,page_bytes=4096):
        assert row["verified"]==16 and row.get("write_multi_publish_calls",0)>0
        print(json.dumps(row),flush=True)
finally:
    stats=root._writer.immutable_group_stats()
    print(json.dumps(stats),flush=True)
assert stats["group_keys"]+stats["batch_keys"]>0
PY
)
for pair in native:1 auto:1 batch:1 batch:2 batch:4; do
  if ! nx_trial "${pair%:*}" "${pair#*:}" >"$PRIVATE/nx-$pair.jsonl" 2>"$PRIVATE/nx-$pair.err"; then
    printf 'inspect NX trial %s before accepting results\n' "$pair" >&2
  fi
done
```

核对 `mode/effective/group_calls/group_keys/batch_calls/batch_keys/rejections/workers`，计数包含预热。auto 仅遇明确不支持才记忆切换。同一调用部分成功、结果不确定、错误混杂或超时，不允许整批盲重试。显式 batch 应仅走 SetImmutableBatch。线程增加应检查 GIL 释放、切批及 RPC 的实际并发，计数不能代替 B 端 NX 次数。`DATASYSTEM_IMMUTABLE_BATCH_WORKERS` 控制 SDK 内部批切分，和上层封页的 `--workers` 互相独立。在下节 P/D 多源交接、提交和根发布重复 auto 与显式 batch，核对 gate、每条收据、缺页和失败回收，确认根在所需子记录可见后才发布。若自动识别未生效，保留失败证据并显式用 batch 继续验收。不要修改 master 的分布式模式绕过问题。

确保 `B_ID` 是 `get_object_locations` 返回的目录身份。先核实双方 SDK、Worker 和物理内存限额、B 的 `hisparse_direct_read_preregister_bytes`、活动字节和条目上限、D 对应 overlay 的 limits、每口 MR、memlock、导入资源、索引临时空间、NUMA 和元数据 RSS。预算示例为 286,791 个 37,440 B 对象，双口仅注册计费就可能达 21.88 GiB（4 KiB 页）或 35.01 GiB（64 KiB 页）。同一 backing 注册多口不会产生两份 DRAM。必要时在安全水位内调整两端 Worker 和预注册额度，重新部署后在 A 导出 `ADMIT_BYTES ADMIT_REG_BYTES ADMIT_ENTRIES`，用 `make_direct_config scale2` 生成新 overlay 并核对实参。不能只改 A。单请求、并发合计都要核算，实际放不下时报告可行上限和哪个限额先触发。

下面在 A 的同一 shell 定义函数。每次使用独立 namespace。`scale_case` 最后一个参数 1 表示采集 SDK 调用计数，0 表示去掉 Python 包装单独计时。控制探针让 P、D 在同一进程使用不同会话，B 为真实远端。只做发布、领取、授权、接管、重复绑定、退役和 GC，不发送 KV READ。其 `required` 不能证明 GPU 直达。第 3 节 GPU 哨兵和第 4 节真实框架仍必须做。

```bash
scale_case() (
  set -euo pipefail
  local tag=$1 mode=$2 n=$3 scopes=$4 bytes=$5 group=$6 reuse=$7 grants=$8 chunk=$9
  local workers=${10} trace=${11} overlay="$DS_PULL_HOST" extra=()
  [[ "$tag" =~ ^[A-Za-z0-9_-]+$ && ! -e "$PRIVATE/scale-$tag.json" ]]
  [[ "$mode" == staged || "$mode" == required ]]
  if [[ "$mode" == required ]]; then overlay="$DS_PULL_GPU"; fi
  if [[ "$trace" == 0 ]]; then extra+=(--no-trace); fi
  export HISPARSE_PRIVATE_DATA_RECEIPT=1 HISPARSE_PD_BATCH_SCOPES="$group" HISPARSE_PD_SCOPE_KEYS=256
  export HISPARSE_PD_REUSE_COMMIT="$reuse" HISPARSE_PD_GRANT_KEYS="$grants" HISPARSE_PD_OFFER_WORKERS="$workers"
  export HISPARSE_PD_PIPELINE=0
  unset HISPARSE_PD_LAYER_KEYS
  if (( chunk > 0 )); then export HISPARSE_PD_PIPELINE=1 HISPARSE_PD_LAYER_KEYS="$chunk"; fi
  python3 -B -m onload_tests.r9_pd_scale --mode "$mode" --base "$PD_BASE" --overlay "$overlay" \
    --objects "$n" --scopes "$scopes" --page-bytes "$bytes" "${extra[@]}" > "$PRIVATE/scale-$tag.json"
  python3 -B - "$PRIVATE/scale-$tag.json" "$n" "$mode" "$PORTS" "$trace" "$READ_SOURCE" <<'PY'
import json,sys
path,n,mode,ports,trace,source=sys.argv[1:]
n=int(n)
r=json.load(open(path))
assert not r['simulated'] and r['status']=='verified' and r['mode']==mode
assert r['objects']==n and int(r['trace'])==int(trace)
t=r['reads']
assert t['pull_ds_rails']==int(ports) and t['pull_ds_granted']==t['pull_ds_released']==n
assert not any(t[k] for k in ('pull_ds_pending','pull_ds_live','pull_ds_live_registered_bytes'))
assert t['pull_ds_logical_bytes']==n*r['size']
assert t['pull_ds_snapshot_bytes']==(0 if source=='partition' else n*r['size'])
assert t['pull_pd_reused_refs']==n
assert set(r['phase']['reuse'])=={'elapsed_ns'}
print(mode,n,t['pull_ds_prepare_calls'],t['pull_ds_preregistered'],t['pull_ds_peak_registered_bytes'])
PY
)
for dest in staged required; do
  scale_case "$dest-scalar"  "$dest" 256 256 4096 0 0 128 0 1 1
  scale_case "$dest-batched" "$dest" 256 256 4096 1 0 128 0 1 1
  scale_case "$dest-proof"   "$dest" 256 256 4096 1 1 128 0 1 1
  scale_case "$dest-grant"   "$dest" 256 256 4096 1 1 256 0 1 1
  scale_case "$dest-one"     "$dest" 256   1 4096 1 1 256 0 1 1
  scale_case "$dest-workers" "$dest" 256 256 4096 1 1 256 0 2 1
  scale_case "$dest-large"   "$dest" 1025 257 37440 1 1 1024 0 1 1
  scale_case "$dest-split"   "$dest" 1025 257 37440 1 1 1024 256 1 1
  scale_case "$dest-timing"  "$dest" 1025 257 37440 1 1 1024 0 1 0
done
```

每条命令独立留状态、限时与原始输出。脚本遇错会停止本组，修复或记录后在干净子 shell 从下一个未测组合继续，不能用 `|| true` 覆盖错误。单独的追踪轮次一次只跑一条命令，用第 3 节的 B 日志窗口复核。先核对旧路径与预注册路径数据正确，再看控制面。

1. D1 合批前后检查 `phase.offer / claim / adopt / producer_finish / retire_sources / offline` 每种 API 的次数、键数和字节。`_keys` 是处理量，不加进调用次数。native RPC 数以 Worker、pybind 和客户端调用记录交叉核对。P 首次产生、二次复验、offer 单键依赖发布分别计费。固定 owner、原实例命中才预计 `handoff_reused_commit_bytes` 增长。重建等值引用、恢复、错误 owner、缺失和冲突都必须触发复验或拒绝。再保留普通非 D1 对照。
2. 同一 N 取 S=1、8、64、256、N，随后尝试 N=1、127、128、129、255、256、257、1024、1025、可用上限。容量足够时加 N=10001、S=1 的单源依赖边界。单独比较 `HISPARSE_PD_SCOPE_KEYS`、`HISPARSE_PD_OFFER_WORKERS=1/2/4`、`HISPARSE_PD_GRANT_KEYS=128/256/512/1024`。物理授权数量、实际导入成功数、释放数量、活跃上限和增量必须闭合。准备数至少按独立组与流水块向上取整。首授权、复用、过期、重建分别报告。
3. 跟踪 `prepare_rpc_ns / import_ns / prepare_publish_ns`、SDK prepare 子段、D 排队、B 位置查询、Pin、预注册领取及即时注册、CPU 调度、Indexer 导入和最终等待。`pull_pd_wait_ns` 在 `wait_grants` 内，`pregrant` 也可能已包含同步工作。不能相加重复计费。单独比较 prepared 与 partition 的 `produce + offer + admit` 总关键路径。首个领取者可能消费预注册，后续重领须重新核实。保留 B 端证据和每口性能计数。
4. 第 4 节真实框架验证 D1 复用时，两端配置继承 `PD_BASE` 中核实过的 `expected_owner_id`，双方明确 standard 和易失模式，沿用同一 compatibility_id，P 进程在创建 store 前导出 `HISPARSE_PRIVATE_DATA_RECEIPT=1 HISPARSE_PD_REUSE_COMMIT=1`，同时保留关闭复用对照。真实框架必须再做 `HISPARSE_PD_PIPELINE=0/1`，从 `HISPARSE_PD_LAYER_KEYS` 与 `HISPARSE_PD_GRANT_KEYS` 等值、两倍、四倍开始，再加更小块的反例。`HISPARSE_PD_INDEX_BATCH=32/128/512`，SGLang 加 `HISPARSE_PD_PUBLIC_BATCH=0/1`。记录 vLLM 的 claim、plan、grant_and_index、confirm、install，以及 SGLang 的 public_resolve、public_pin、local_page_table、index_prepare、index_gather、pipeline_wait、index_release。用同一请求时间线交叉核实两个阶段在途区间。只测控制探针不能得出流水加速。主 KV 刚好放得下但并持索引超额时，vLLM 验证串行恢复，SGLang 验证拒绝后关闭流水重试。不得提前公开部分历史。
5. 将网关接收、P 首 token 生成、首 token 对外可见、P 发布根、D 收票、D 可调度、首次 attention、第二 token 对外可见和退出排空打点。分别给 TTFT、首到次 token 间隔、后续 TPOT、交接空档和总吞吐。跨机禁止直接相减未校准时钟。先确定哪条关键路径让用户等待，再按第 5 节独立优化。把成因拆成每请求固定成本、每个私有源、每个对象、每口导入、每个必需字节和握手次数，先用等字节变 S 与等 S 变 N 的配对试验验证。禁止用模拟 SDK 计数预测实机加速比。

## 3.2　同一历史，分开验证源数、分区数和稳态精读

接续第 3.1 节。先查 [分区设计与容量](r9-pd-extent.md)。以下探针的 P、D 是同一进程的两个独立 store，A→B 为真实 DS Client READ。它固定私有历史，没有公共前缀、Indexer 和生成写回。下一节才在框架进程中联合验收。不要把控制探针 `r9_pd_scale` 或本节的逐层 D2H 哨兵回读当作真实推理性能。

**先做预算。** 只在 A 执行。核对 B 的当前可用内存、对象分配、预注册与活跃租约独立限额，A 的 `window_bytes`、`max_entries / max_bytes / max_registered_bytes`、BAR1 及预留余量。大分区覆盖的是数据源，不能为了匹配源大小把 GPU 映射窗口同步扩为整段。现有探针按最大对象乘对象数保守预检。C4 64 页需要 2,396,160 B 写窗口，线性 64 页需要 4,718,592 B。各宽度使用同一充足窗口，设置后重新创建进程。预算不足先减小实际页数或宽度，保留 10 GiB 规划结果，严禁将容量试算报成实测。

```bash
cd "$RUN_ROOT/core"
: "${PD_BASE:?}" "${PORTS:?}" "${DS_PULL_HOST:?}" "${READ_SOURCE:?}"
for layout in c4 linear; do
  for width in 1 4 16 64; do
    python3 -B -m onload_tests.r9_pd_extent --plan-bytes 10737418240 --layers 64 \
      --layout "$layout" --extent-pages "$width" --rails "$PORTS"
  done
done > "$PRIVATE/extent-budget.jsonl"
```

**在 A 定义下面的单次测试。** `tag mode layout layers pages_per_layer width scope steps misses trace`。先以 `trace=1` 数 SDK 操作，`trace=0` 独立复测。GPU 必须先通过第 3 节 ABI、单窗口和可见性检查。每次需要 B 端佐证时，沿用第 3 节 mark → A 单次执行 → mark → summarize，`TAG=extent-<tag>`，从本段输出读取 `N L C Q`。对 prepared 全命中目标单列覆盖率；不足时检查分区资格、预留预算、端口数、其他读者是否先领取，不能只看配置。

```bash
extent_case() (
  set -euo pipefail
  local tag=$1 mode=$2 layout=$3 layers=$4 pages=$5 width=$6 scope=$7 steps=$8 misses=$9
  local traced=${10} overlay="$DS_PULL_HOST" extra=()
  [[ "$mode" == staged || "$mode" == required ]]
  [[ "$tag" =~ ^[A-Za-z0-9_-]+$ && ! -e "$PRIVATE/extent-$tag.json" ]]
  if [[ "$mode" == required ]]; then overlay="${DS_PULL_GPU:?}"; fi
  if [[ "$traced" == 0 ]]; then extra+=(--no-trace); fi
  export HISPARSE_PRIVATE_DATA_RECEIPT=1 HISPARSE_PD_REUSE_COMMIT=1 HISPARSE_PD_BATCH_SCOPES=1
  export HISPARSE_PD_GRANT_KEYS="${ADMIT_KEYS:-128}" HISPARSE_PD_JOIN_READS=1
  export HISPARSE_PD_PIPELINE="${EXT_PIPELINE:-0}" HISPARSE_PD_LAYER_KEYS="${EXT_CHUNK:-128}"
  python3 -B -m onload_tests.r9_pd_extent --base "$PD_BASE" --overlay "$overlay" \
    --mode "$mode" --layout "$layout" --layers "$layers" --pages-per-layer "$pages" \
    --extent-pages "$width" --scope "$scope" --steps "$steps" --miss "$misses" \
    "${extra[@]}" > "$PRIVATE/extent-$tag.json"
  python3 -B - "$PRIVATE/extent-$tag.json" "$PORTS" "$READ_SOURCE" "$mode" "$traced" <<'PY'
import json,sys
path,ports,source,mode,traced=sys.argv[1:]
r=json.load(open(path))
t=r['reads']
assert not r['simulated'] and r['status']=='verified' and r['mode']==mode
assert r['trace']==bool(int(traced)) and set(r['phases']['replay'])=={'elapsed_ns'}
assert r['rails']==t['pull_ds_rails']==int(ports)
n=r['physical_objects']
assert n==r['layers']*((r['pages_per_layer']+r['extent_pages']-1)//r['extent_pages'])
assert t['pull_ds_granted']==t['pull_ds_released']==n
assert not any(t[k] for k in ('pull_ds_pending','pull_ds_live','pull_ds_live_registered_bytes'))
assert t['pull_ds_logical_bytes']==r['kv_bytes']
assert t['pull_ds_snapshot_bytes']==(0 if source=='partition' else r['kv_bytes'])
assert r['payload']==t['pull_unique_bytes']==t['pull_selected_bytes']
assert r['payload']==t['pull_gpu_bytes' if mode=='required' else 'pull_staged_bytes']
assert not t.get('pull_demand_prepare_calls',0)
print('digest',r['digest'],'payload',r['payload'],'planned_imports',r['planned_imports'])
for label,key in zip('NLCQ',('granted','logical_bytes','registered_bytes','preregistered')):
    print(label+'='+str(t['pull_ds_'+key]))
PY
)
extent_case s1 staged c4 2 32 1 extent 32 8 1
extent_case s4 staged c4 2 32 4 extent 32 8 1
extent_case s16 staged c4 2 32 16 extent 32 8 1
extent_case sl16 staged c4 2 32 16 layer 32 8 1
```

已通过 GPU 门槛后继续。单端口快筛，双口 prepared 做完整对照。每个部署目录独立。首次跑一个模式时保持相同 `DATASYSTEM_IMMUTABLE_GROUP_MODE / DATASYSTEM_IMMUTABLE_BATCH_WORKERS`，只在独立配对中变更。若某种宽度受阻，记录失败点和当前预算，继续同条件可运行组合。单次探针的 `gather_wait_ns` 包含目标流等待，`phases.replay` 还包括数据生成、校验和 D2H。没有 trace 时不能从空计数推断无 RPC。

```bash
for spec in 1:extent 4:extent 16:extent 16:layer; do
  extent_case "g-${spec%:*}-${spec#*:}" required c4 2 32 "${spec%:*}" "${spec#*:}" 32 8 1
done
python3 -B - "$PRIVATE" <<'PY'
import json,sys,pathlib
p=pathlib.Path(sys.argv[1])
rows=[json.loads((p/f'extent-{tag}.json').read_bytes()) for tag in (
    's1','s4','s16','sl16','g-1-extent','g-4-extent','g-16-extent','g-16-layer')]
assert len({r['digest'] for r in rows})==1
assert [r['physical_objects'] for r in rows]==[64,16,4,4]*2
assert [r['source_scopes'] for r in rows]==[64,16,4,2]*2
assert all(r['payload']==299008 for r in rows)
PY
```

1. 以相同轨迹分别跑 `linear`、C4，补每层 33 页、宽度 3/16 的残组，1/8/32 个 miss；至少覆盖完整连续、跨分区、同一 ref 在多处出现。增加到每层 64/256 页、2/4 层，按预算扩大。再用 `scope=layer` 固定 S 仅变 N，用 `extent/layer` 固定 N 仅变 S。观察 P 写入、offer、claim、assemble、首批授权、后续等待、映射、adopt 和回收。按 128 键起步，跨过 127/128/129 边界。准备流水设 `EXT_PIPELINE=1 EXT_CHUNK=128` 独立复测。探针没有 Indexer 重叠，不能用它宣称框架流水有效。
2. 同设备计数对齐 `pull_ds_granted / preregistered / registered_bytes`、每端口 import/unimport 成败、B 侧 copy/register/revoke、唯一读字节、实际 DMA 字节、端口字节、SGE/WR/post/CQE。`planned_imports` 是估算。只在同轨迹和等价结果上比较，不把预注册计费当 DRAM 实占量。第一组逐逻辑页 drop 时兄弟仍可读，最后一次才释放该组物理保护。会话和所有 owner 结束后核对泄漏、RSS 和滞留时间。
3. 准入收益按 `produce + offer + D 可运行` 与请求结束分别报告，给出相同大小和等量控制元数据的配对结果。若扩大分区令 prepare 减少但 produce 或 CoW 增加，先查整对象回读和窗口冲突。若 prepared 覆盖下降，排查 B 端注册预算和被提前领取。若主要时间仍花在 commit，进入第 5.2 节，不能以导入次数降低代替写路径优化。持续 decode 的 p99 必须来自独立回放和框架段，不取本节正确性探针的数字。

## 4　真实框架入口

用各自匹配的 Python 环境执行。下面的 CPU 测试在干净子 shell 运行，先清除真实设备和发起模式覆盖，结束后恢复正式配置。验证 import 路径落在固定工作树和 B089 SDK，确认原生库和 CUDA 算子与 ABI 匹配。先跑 CPU 再上 CUDA。不要让全局 GPU 映射开关改变交接模式。

```bash
(
 cd "$RUN_ROOT/vllm"
 unset HISPARSE_DS_CONFIG HISPARSE_READ_ISSUER HISPARSE_TEST_DEVICE HISPARSE_READ_POLICY HISPARSE_INTEGRITY_MODE
 export PYTHONPATH="$PWD:$RUN_ROOT/core:$RUN_ROOT/row-native:$PYTHONPATH"
 python3 -B -m pytest -q -rs tests/v1/kv_connector/unit/test_hisparse_{external_source,connector}.py -k pd_
)
(
 cd "$RUN_ROOT/sglang"
 unset HISPARSE_DS_CONFIG HISPARSE_READ_ISSUER HISPARSE_TEST_DEVICE HISPARSE_READ_POLICY HISPARSE_INTEGRITY_MODE
 export PYTHONPATH="$PWD/python:$RUN_ROOT/core:$RUN_ROOT/row-native:$PYTHONPATH"
 TRITON_INTERPRET=1 python3 -B -m pytest -q -rs test/manual/mem_cache/test_hisparse_datasystem_cpu.py -k pd
)
```

在 A 执行 CUDA 和实际 Indexer 的快速回归。按框架切换环境，清空无关实验配置。仅 `cuda_signal` 确实执行、结果一致且无跳过时才测 queue-signal 和 signal-worker。隔离 GPU 信号超时案例并确认排空。单算子图捕获、原生队列和完整 P/D 路径分别报告。P/D 先测支持的 eager 组合。

```bash
(
cd "$RUN_ROOT/core"
unset HISPARSE_READ_ISSUER HISPARSE_NATIVE_READ HISPARSE_DS_CONFIG
HISPARSE_TEST_DEVICE=cuda python3 -B -m pytest -q -rs onload_tests/test_{read_fusion,joined_staging,mapped_history,native_read_issuer,row_overlap}.py
HISPARSE_TEST_DEVICE=cuda python3 -B -m pytest -q -rs onload_tests/test_indexer_queue.py -k 'not cuda_signal'
HISPARSE_TEST_DEVICE=cuda timeout 180s python3 -B -m pytest -q -rs onload_tests/test_indexer_queue.py -k cuda_signal
)
```

```bash
(
  cd "$RUN_ROOT/vllm"
  unset HISPARSE_READ_ISSUER HISPARSE_NATIVE_READ HISPARSE_DS_CONFIG
  export PYTHONPATH="$PWD:$RUN_ROOT/core:$RUN_ROOT/row-native:$PYTHONPATH"
  python3 -m pytest -q -rs tests/compile/test_graph_partition.py
  HISPARSE_TEST_DEVICE=cuda HISPARSE_PROFILE=1 python3 -m pytest -q -rs \
    tests/v1/kv_connector/unit/test_hisparse_external_source.py -k 'cuda_mapped_indexer or cross_worker_prefix_indexer'
  python3 -m pytest -q -rs tests/v1/kv_connector/unit/test_hisparse_{indexer,plan_export}.py
)
(
  cd "$RUN_ROOT/sglang"
  unset HISPARSE_READ_ISSUER HISPARSE_NATIVE_READ HISPARSE_DS_CONFIG
  export PYTHONPATH="$PWD/python:$RUN_ROOT/core:$RUN_ROOT/row-native:$PYTHONPATH"
  TRITON_INTERPRET=1 python3 -m pytest -q test/manual/mem_cache/test_hisparse_datasystem_cpu.py
  HISPARSE_TEST_DEVICE=cuda python3 -m pytest -q -rs test/manual/mem_cache/test_hisparse_datasystem_graph.py
)
```

1. vLLM 阅读 `docs/design/hisparse.md` 和 `vllm/v1/hisparse/pd.py`。用单 rank 文本 MLA、eager、联合前缀、`eager_host_mirror`、独立 `HiSparseConnector`、kv_both、显式 host_pool_gib 和 `hisparse_pd_handoff=true`。不开 mapped_history、推测、LoRA、MultiConnector。`hisparse_source_store` 使用现场 DS_JSON 与当前读端配置，明确 staged 或 required。由真实 Request、调度分配、pd_offers、worker mirror、pd_receives、Indexer 和 attention 走完交接。P 给 `max_tokens=1` 和 `{"kv_transfer_params":{"hisparse_pd":{"role":"prefill"}}}`。D 原样传回 P 的 kv_transfer_params、相同 prompt 与 salt。首 token 已发送时追加该 ID，避免重复发出。验证本地不同 block 编号、完整公共前缀、未发布私有整页、部分尾、共享别名、CoW 和释放。统计 moved、copied、sealed，独占源要求相同 ObjectRef。
2. SGLang 阅读 `docs/docs/advanced_features/hisparse_guide.mdx` 和 `hisparse_datasystem_handoff.py`。启用 HiSparse、单 rank CUDA DSA、单步、未池化的 Indexer、关闭 radix cache 和 CUDA Graph，沿用本地 NIXL 或 Mooncake bootstrap。两端 `--hisparse-config` 内的 datasystem 使用相同 compatibility_id、namespace、几何和 `pd_handoff_secret_env` 指向现场安全生成的同一个 32 字节十六进制密钥。按 `pd_handoff_mode=copy/adopt` 分开部署，每轮使用新 room。核对 `req_to_token` 重映射、公共摘要、原尾和 D 新增行同页混合读、入口页归还、断开及清退。adopt 要求 D 私有主 KV 复制为 0，Indexer 与原生入口另计。
3. 两框架分别验证 `1 / 63 / 64 / 65 / 127 / 128 / 214` 及各自原生块边界前后，单步和增长 128 步。加入同 prompt 不同请求、重复前缀、不同采样结果、两 D 同票、取消中断。逐步比较基准 token、logits 容差、有效行与 KV 字节。收到错误票据或残缺页不能让 attention 读到旧槽。分开报告请求拒绝和显式重算。
4. 一张 GPU 放不下双引擎或原模型时，用小模型配置、确定性权重、真实框架调度与小张量、两个独立会话按顺序运行。按框架需要保留 P 进程履行交接，避免提前 shutdown 取消票据。编写最小可复现的现场适配脚本并留补丁。沿真实方法使用 CUDA 和 DS，不能只在 fixture 换标签。分别报告 CPU、独立进程真实 Worker、真实框架小张量、跨机 P/D、完整模型五类证据。没有实模型就不报告实测模型 TTFT 和 TPOT。

### 4.1　框架私有分区与公共前缀

**两进程均在启动前设置相同变量。** 先不设上限、宽度 1，复现旧路径；再在 P/D 都设 `HISPARSE_PD_PUBLIC_PAGES=0`，逐一试 `HISPARSE_PD_EXTENT_PAGES=1/4/16/64`。随后用上限 2 和业务本来的命中率重跑等价宽度。变量取单一整数，按请求历史长度和真实模型页长核算候选数。SGLang 使用 adopt，copy 保留旧配置对照。每次改变设置创建新进程、新票据和新采集目录。主 KV 不足两张完整私有页、窗口不够或全是公共候选，不能用来宣称分组有效。

- vLLM 记录每个 chunk 的 `pd_extents`、临时写回引用、真实共享数、block_hash、`extent_objects / extent_blocks` 增量、`moved / copied / sealed` 字节和首屏时间。单 chunk 和多 chunk 均测。验证先用普通请求热身后 PD 仍限本地复用范围、延迟发布不超界，已移走的页不会被后续请求误命中。覆盖共享后复制、别名写时复制、首次改写、取消、抢占和撤销。采 `write_extent_base_bytes / write_extent_slice_bytes`。不允许把整组复制记为免复制转移。
- SGLang 记录 `private_kv_objects_written / private_kv_objects / packed_logical_pages`、`state.pages / pd_extents`、尾页追加、非连续逻辑槽和 Indexer 校验。验证公共 manifest 跨请求复用、同页号不同请求不串读。宽度或前缀策略不匹配、越界、错误层、缺角色、重复目录、长度错误及过小窗口均需拒绝或安全回退。
- 对两框架检查旧请求释放一个映射时兄弟页与别名保持正确，最后 DMA、最后授权和最后对象引用有序排空。整组 MR 不能提供子页硬件撤权。需要独立撤权的对照保持单页。交接确认不明时仅同会话同票据恢复。模拟单口中断、映射失败、超时、B 重启、两个 D 抢同一请求和 P 取消。禁止未排空资源复用或让 attention 消费不完整历史。
- 优先真实框架调用链。受单卡、模型、编译或依赖限制时，用能执行的真实 scheduler、适配器、Indexer 和受控小张量分别验证。区分 CPU fixture、单进程实链路、独立进程 PD 和真实模型四类结果，不能把代码检查或 mock 填入硬件验收栏。

## 5　性能实验与优化

首先给出三个独立时间窗口。交付成本测 P 最后一次 mirror 至可见根、D claim、公共 retain、子域领取、授权、Indexer、确认、首个可运行步。稳态测既有历史与追加增长，区分新页授权、满页边界和历史读。退出测 drain、撤权、删除、恢复可用容量及未确认资源。单独记录 P 后台轮询。跨机使用各自主机的单调时钟，跨机差值要先校时并列误差。

### 5.1　复现 v15 与定位增长回放瓶颈

按部署使用不同目录。在 A 退出各框架虚拟环境并恢复核心环境。以下函数只读取本次提交和配置，生成的标签不得复用。保留 `DS_JSON` 与两个已验证过的 overlay、双方 Worker 身份、部署清单和证据密钥。若为规模测试更换过 overlay，先恢复本组的默认值。预算是防止任务失控的上限，无需等满。旧版 91373 已参与分析，另留未用种子。正式配对前禁止查看新保留集结果。

```bash
export DS_BASE="$DS_JSON"
unset HISPARSE_READ_POLICY HISPARSE_INTEGRITY_MODE HISPARSE_NATIVE_READ HISPARSE_READ_ISSUER
unset HISPARSE_WORKER_READ HISPARSE_WORKER_PREPARE HISPARSE_PACKED_SINGLETONS HISPARSE_PULL_JOIN
cd "$RUN_ROOT/core"
: "${DS_BASE:?}" "${A_ID:?}" "${B_ID:?}" "${MANIFEST:?}" "${EVIDENCE_KEY:?}" "${DS_PULL_GPU:?}" "${DS_PULL_HOST:?}"
: "${CASE_ROOT:?}" "${PRIVATE:?}"
export R9_SHARED="$PRIVATE/shared-seal.json"
printf '%s\n' '{"env":{"HISPARSE_READ_POLICY":3,"HISPARSE_INTEGRITY_MODE":1,"HISPARSE_NATIVE_NX_BATCH":0}}' > "$R9_SHARED"
export HISPARSE_REPLAY_BATCH_INDEX=1 HISPARSE_REPLAY_GC_POLICY=0
unset HISPARSE_MISS_SIGNAL HISPARSE_READ_THREAD HISPARSE_HISTORY_BOUND HISPARSE_DELTA_WORKERS HISPARSE_SEAL_MULTI_PUBLISH
unset HISPARSE_PULL_JOIN_REQUESTS HISPARSE_DELTA_LAYERS HISPARSE_DELTA_BOUND HISPARSE_DELTA_PREPARE_STEP
unset HISPARSE_REPLAY_GC_TRACE HISPARSE_READ_TIMING HISPARSE_READ_ISSUER
unset HISPARSE_JOIN_ROW_BYTES HISPARSE_JOIN_FILL_BPS HISPARSE_JOIN_ROW_SCATTER HISPARSE_MAPPED_HISTORY_BYTES
printf '%s\n' '{"requests":4,"max_active":2,"batch_size":2,"context_rows":64,"layers":2,"heads":4,"page_rows":8,"steps":16,"decode_writeback":true,"cache_warmup_steps":2,"pattern":"window","locality_rows":16}' > "$PRIVATE/tiny.json"
printf '%s\n' '{"requests":8,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":917}' > "$PRIVATE/sweep.json"
printf '%s\n' '{"requests":40,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":68113}' > "$PRIVATE/repeat.json"
printf '%s\n' '{"requests":40,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":941083}' > "$PRIVATE/holdout.json"

fusion_trial() {
  local tag=$1 routes=$2 shape=$3 work=$4 policy=$5 repeats=$6 budget=$7
  shift 7
  local grid="$PRIVATE/grid-$tag" trial="$CASE_ROOT/$tag"
  local route=(--pull-gpu-config "$DS_PULL_GPU" --pull-host-config "$DS_PULL_HOST")
  local extras=()
  if [[ "${WRITE_POLICY:-group}" == append-* ]]; then
    [[ "$routes" == pull && "${PRIVATE_APPEND_OK:-0}" == 1 ]] || return 2
    extras+=(--append-chunk-steps "${APP_CHUNK:-64}" --append-depth "${APP_DEPTH:-2}" --append-workers "${APP_WORKERS:-1}")
    if [[ "${APP_SINGLE:-0}" == 1 ]]; then extras+=(--append-native-single); fi
  fi
  if [[ "$routes" == client ]]; then extras+=(--worker-control "${WORKER_CONTROL:-prepare}"); fi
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

先跑计划、tiny、queue。单口 snapshot 和最终候选再跑完整对照。复核 `read_capacity`、每个标签的策略文件和实际计数。退出码 75 仅允许验证阶段可续时恢复，正式计时中断用新标签重跑。单个组合失败要定位并接续其他独立测试。所有脚本在有冲突时以当前源码的 CLI 和协议为准，记录必要改动。

```bash
PLAN_ONLY=1 fusion_trial preflight client screen "$PRIVATE/sweep.json" native 1 900 --five
fusion_trial tiny client screen "$PRIVATE/tiny.json" native 1 600
fusion_trial queue client screen "$PRIVATE/sweep.json" queue-native 1 900
WORKER_CONTROL=demand fusion_trial demand client screen "$PRIVATE/sweep.json" native 1 900
WORKER_CONTROL=packed fusion_trial packed-control client screen "$PRIVATE/sweep.json" native 1 900
WORKER_CONTROL=prepare fusion_trial prepared-control client screen "$PRIVATE/sweep.json" native 1 900 --five
fusion_trial grouped client screen "$PRIVATE/sweep.json" combined 1 900
```

`--five` 在 client 矩阵实际有六列，分别为 HBM、原生框架 pinned、DS 本地、DS 远端 Worker、staged Client READ 和 RH2D Client READ。固定总量、窗口、层数、行布局、命中和 miss 序列。Worker 列名 `packed` 不能代替实际路径证明，缺省为 prepare。没有原生 pinned 暂时去掉 `--five`，保留对应缺项。缺 GPU 直达映射时用 preflight 生成的主存策略单独运行，staged 的消费端仍需 CUDA。

```bash
python3 -B - "$PRIVATE/preflight-plan.json" "$PRIVATE/host-only.json" <<'PY'
import json, sys
p=json.load(open(sys.argv[1]))
with open(sys.argv[2],"x") as f:
    json.dump({"pull-host":p["policies"]["pull-host"]},f)
PY
python3 -B -m onload_tests.residency_matrix run --case screen --arms pull-host --rounds 1 \
  --workload "$PRIVATE/sweep.json" --policies "$PRIVATE/host-only.json" --config "$DS_BASE" \
  --consumer-id "$A_ID" --owner-id "$B_ID" --pull-host-config "$DS_PULL_HOST" \
  --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY" \
  --out "$CASE_ROOT/only-host" --budget-seconds 900 > "$PRIVATE/only-host-review.json"
```

### 5.2　提交、映射与退役

上一轮增长回放集中在单口 snapshot。先用 `group / queue-native` 建立同配置基线，复测 B089 的独立 NX 发布与先前受限的六个策略。单变量快筛在一个可用部署做一次，然后把有效候选移到单口和双口 prepared，按相同种子、策略与部署对比。分别统计历史写、增量行、逐步确认、满页与发布、退役的关键路径。

```bash
for w in group bound both-bound row both-nx close page; do
  WRITE_POLICY="$w" fusion_trial "write-$w" pull screen "$PRIVATE/sweep.json" queue-native 1 900 || printf 'inspect %s\n' "$w" >&2
done
for w in batch batch-bound both-batch both-pipe both-concurrent both-layers; do
  DATASYSTEM_IMMUTABLE_GROUP_MODE=batch DATASYSTEM_IMMUTABLE_BATCH_WORKERS=1 \
    WRITE_POLICY="$w" fusion_trial "nx-$w" pull screen "$PRIVATE/sweep.json" queue-native 1 900 || printf 'inspect NX %s\n' "$w" >&2
done
for work in tiny sweep; do
  for read in joined mapped; do
    fusion_trial "local-$work-$read" client screen "$PRIVATE/$work.json" "$read" 1 900 --five
  done
done
```

- 用 `both-batch` 隔离 SDK 调度，复试 `auto` 与 `batch`、1/2/4 线程。核对真实提交线程、单键 NX 总数和结果，单列 `both-pipe / both-concurrent / both-layers` 的跨层写入、重叠和授权数。`page` 只与同可见性规则比较。观察对象淘汰与 DMA 占用，不能降低逐步可见性换取吞吐。
- 复核分组撤权开启后 sessions、SDK 调用和真实 Worker 收到的撤销次数。`GROUP_RETIRE=0/1`、`ADMIT_KEYS=32/128/512` 每次改变都必须按第 3 节新标签执行 `make_direct_config`，保存新 overlay。上轮异步释放队列峰值为 1，只有到达分布改变才重扫 `DATASYSTEM_ASYNC_RELEASE_BATCH=0/1/4/16`，按 SDK 日志核对 tasks、keys、rpc_calls、retained、错误和积压。脚本结束后恢复默认 overlay。
- DS 本地先追查同策略 A/A 漂移，按 64–1024 对象补中间点，拆出长期映射建立、设备页表、稳态 gather 与撤销。复核不同 miss、扇出和读放大的切换点。用相同工作量对比单线程、限制 OpenMP 线程及 issuer/Worker 分核部署。版本变更前后保留独立的运行清单，不能混作同一运行时的证据。
- B 主动 WRITE 及请求私有追加仍需独立的可写凭据、配置和 provider。只读分区不能用于 WRITE。复核 v15 中的受阻项，有合规条件时按 `r9-v15-field.md` 第 4.2 节的独立目录和策略做增量写入，用现成 `DS_WRITE_JSON` 另测旧 B WRITE 的 64 WR 用例。缺条件明确 BLOCKED，禁止启动旧 owner 代替原生客户端主线。

### 5.3　慢批归因和多轮实测

```bash
HISPARSE_REPLAY_GC_TRACE=1 HISPARSE_READ_TIMING=1 fusion_trial trace client screen "$PRIVATE/sweep.json" native 1 1200 --diagnostic --system-interval-ms 100
for arm in packed pull-host pull-gpu; do
  file="$CASE_ROOT/trace/r1-$arm"
  python3 -B -m onload_tests.r9_step_profile --result "$file.json" --trace "$file.jsonl" > "$PRIVATE/trace-$arm-step.json"
  python3 -B -m onload_tests.r9_gc --result "$file.json" --trace "$file.jsonl" --slow-us 1000 > "$PRIVATE/trace-$arm-gc.json"
  if [[ "$arm" == pull-* ]]; then
    python3 -B -m onload_tests.r9_read_profile --result "$file.json" --trace "$file.jsonl" > "$PRIVATE/trace-$arm-read.json"
  fi
done
```

再用 `queue-native` 和最终候选重做诊断，换标签并同步更改分析输入目录。先解释慢批的 commit 48–49 ms，按主线程等待、封页线程拿到任务、构建、写入、验证、查询重试、确认、授权、调度和退出拆解。对齐两端 Worker 的 RPC 次数、队列等待、忙碌时间、响应和重试，列出正常批与慢批在同一阶段的区别。GC 重叠只作为关联线索。仅有 CPU 采样不能确认 off-CPU 归因。要求与固定历史、只有追加、只有读的对照相互验证。该回放不能代替真实 P/D 的交付计时。

- 新增交接性能组。原框架不启用交接、SGLang copy/adopt、vLLM 独占/共享、JOIN 0/1。固定历史和增长分别测。用真实框架批次或在功能探针另建计时副本，移除循环内 D2H 断言，保留前后字节等价、哨兵和完成检查。分别报告未修改功能探针与计时副本。每层至少一组把公共、私有、原尾、新尾放在同一目标内，报告逻辑批命中率、各域数、合批前后调用和实际 WR。单行轮询不能代表跨域混合批的收益。
- 小规模筛选时取层数 1/4/实际可行值，批 1/4/16，并发 1/4/可用上限，miss 0/1/4/16/64 与变长，热点窗口、均匀随机、顺序、突发冷页，线性和分平面，公共前缀比例 0/50/100%，各自实际提交粒度。固定总 KV 改私有源数、固定行数改分散程度。按显存、DS 授权数和注册内存真实容量筛选，勿跑全笛卡尔积。比较小并发本机、池化高并发，在相同到达序列和总请求数下报告吞吐、排队、峰值内存和 p99。容量不足如实记录，不能假设 10 GB × 多请求已实测。
- A/B 拆解 SDK、调度、Python、原生 issuer、位置解析、scope guard、行缓存拆组、plan、post、poll、可见性、H2D、attention、增量写回与释放。每口收集唯一源字节、目标字节、实际口字节、WR list 长度、SGE 数、每次 post、CQE、空轮询、重试、CPU cycles 与核占用。追踪和正式计时分开，按进程、阶段、请求别名、步层和批号关联，禁止输出真实票据。
- 诊断副本做 perf stat 和 perf record -g，保留 IPC、分支、cache/TLB miss、调度切换、迁核、页错误、函数和指令热点。可用时用 SPE 找 load/store 长时延、NUMA 和访存分布，用 BPF、perf sched 或独立 ftrace instance 找 futex 等待/唤醒双方、runqueue、off-CPU、系统调用和 IRQ 影响，CUDA event 与 Nsight 对照队列、kernel 和流依赖。只限实验 PID 与时窗。不支持的 PMU 或权限记录实际错误和替代证据。跨阶段重叠按关键路径计，不能直接加各段 p99。
- 按证据选择多个优化方向。准入慢先看按源往返与批上限、重复物理持有和 Indexer 释放时机。稳定慢先看碎片、跨请求合批、缓存开销、原生发起和 Python 等待。设备慢测单/双口、链长、SGE、CQ batch、深度与忙等、NUMA、IRQ 亲和性。写回慢看延迟封页、增量追加、异步退役和层间流水。每轮一个可反证假设、修改一处、加入回归、验证故障和可见性，再做独立 A/A 和 AB/BA。固定计时条件和预热，筛选从秒级小样本起，正式候选至少 5 对独立进程、每个统计分组至少 1000 个样本，另留独立种子集。报告 p50、p95、p99、吞吐、CPU、内存和配对区间。收益在噪声内、错误或明显退化就回滚并保留负结果。直到主要瓶颈都有实验证据，无法继续的组合列出具体限制。
- 禁止以取消数据校验、未等可见性、提前 ACK、只测热命中、漏算退出、降并发、减少有效输出或静默 fallback 换取收益。完整模型 TTFT 从入队到首个真正对用户可见 token，TPOT 用首 token 后的生成间隔，交接空档独列。回放只报对应阶段和模拟时延。

### 5.4　配对、回退与保留集

以下用 5 对新进程交错顺序，先估计 A/A 噪声，再拆分读、写候选。用实际通过验收的策略设置 `BEST_WRITE / BEST_READ`。模板支持同运行时比较，源码变更、DS 服务参数或 SDK 线程数变化时为每臂固定对应运行时，保留完整指纹和工具排除理由，另作跨版本分析。禁止隐瞒运行时差异。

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
  if [[ "${PLAN_ONLY:-0}" == 1 ]]; then return 0; fi
  python3 -B -m onload_tests.r9_pair_trials --before "$CASE_ROOT/$prefix-a"{1..5} \
    --after "$CASE_ROOT/$prefix-b"{1..5} > "$PRIVATE/$prefix-pairs.json"
}
```

```bash
pair_five aa "$PRIVATE/repeat.json" pull group queue-native group queue-native
: "${BEST_WRITE:?}" "${BEST_READ:?}"
if [[ "$BEST_WRITE" != group ]]; then
  pair_five confirm-write "$PRIVATE/repeat.json" pull group queue-native "$BEST_WRITE" queue-native
fi
if [[ "$BEST_READ" != queue-native ]]; then
  pair_five confirm-read "$PRIVATE/repeat.json" client "$BEST_WRITE" queue-native "$BEST_WRITE" "$BEST_READ" --five
fi
fusion_trial split-control client split "$PRIVATE/repeat.json" native 3 10800
```

最后在固定提交的干净工作树重放补丁、重建并核对故障测试和已冻结配置，才运行保留集。若无有效候选则按同策略 A/A 报告。split 与 C4 分开测，不为不匹配的布局填造 pinned 数据。

```bash
pair_five holdout "$PRIVATE/holdout.json" client group queue-native "$BEST_WRITE" "$BEST_READ" --five
```

## 6　站内交付

首表按 v15 已验、v15 未覆盖、新增 PD 与分区分别列出 PASS / FAIL / BLOCKED / 未测。至少给出 v15 同配置复现、单口和双口 prepared 增长回放、A READ 两落点、scope 和宽度配对、NX 负控和恢复、两框架入口、故障和回收、系统剖析、每轮正负结果和干净保留集。给出每个瓶颈最小复现实验、证据位置、影响上限、优化后实际变化、成本转移及下一步。测试期间固定源码和亲和性，调优对照更换目录并重建证据。禁止边改同一工作树边采正式样本。

只在现场保留归档。总数最多 50 个普通文本文件，每个最多 5000 行，每行最多 16 KiB。无二进制、压缩包、符号链接、原始 perf.data、SPE trace、密钥、票据、地址、主机名、用户输入、物理地址或原始环境转储。不得外传。原始大文件留在隔离区并按站内规定管理，归档包含脱敏提取方法、稳定运行别名和摘要以便本地复核。

按能力列 PASS、FAIL、BLOCKED、NOT_RUN 及理由。交付最少包含版本和实际加载清单、运行命令与适配、矩阵和失败列表、逐轮汇总及分位原始样本、正常与慢层的关联切片、授权及回收账、逐口与系统分析计数、性能归因、每轮正负结果、源码和测试补丁、保留集复验、待处理资源及下一步。补丁按仓库和依赖排序，在固定提交的干净工作树执行 git apply --check 后重放、重建、复测。提交最终站内摘要时明确哪些结论来自模拟、实机或完整模型，给出证据所在的文件与行号。
