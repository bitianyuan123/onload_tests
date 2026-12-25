# 现场 Agent 任务 · 接续 v11 → v15，验收 R9 P/D 大请求准入、双口 READ 和流水

请直接执行到完成，持续定位、修复、独立复测、归档和总结。**本轮只允许现场使用 DataSystem B089。不要拉取、构建、部署或测试 DataSystem 新版。** 若 v11 → v15 还在运行，保留在途 B089 试验及其证据，不接管其端口、命名空间、GPU、Worker 或目录，不启动其他 DS 版本。等这一轮 B089 排空并归档后再切换。先读取现场最近的运行记录、环境适配和负结果。上一轮已有完整可复核证据的项目仅做回归哨兵。原会话可以续跑，新会话凭本文独立启动。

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
checkout_pd "$ONLOAD_REPO" codex/hisparse-r9-pd 6343e9926c47bc73d849ba39b3805bfb2c3b529d "$RUN_ROOT/core"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
test -s "$RUN_ROOT/docs/compat/r9-pd-design.md"
checkout_pd "$DS_REPO" codex/hisparse-r9-pd-b089 8806cf307464dd03892ba86e97188b1e92fb990b "$RUN_ROOT/ds"
if [[ "$SIDE" == A ]]; then
  checkout_pd "${VLLM_REPO:?}" codex/hisparse-r9-pd f5b16d99da8476ed4b4e655fa022a29ead58ee9d "$RUN_ROOT/vllm"
  checkout_pd "${SGLANG_REPO:?}" codex/hisparse-r9-pd 7a4e1ad19fd58629d1829353d90a41faa8646d95 "$RUN_ROOT/sglang"
fi
cd "$RUN_ROOT/core"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
unset HISPARSE_PD_JOIN_READS HISPARSE_PD_PIPELINE HISPARSE_PD_LAYER_KEYS HISPARSE_PD_GRANT_KEYS
unset HISPARSE_PD_BATCH_SCOPES HISPARSE_PD_SCOPE_KEYS HISPARSE_PD_PUBLIC_BATCH HISPARSE_PD_INDEX_BATCH
unset HISPARSE_PD_OFFER_WORKERS HISPARSE_PD_REUSE_COMMIT HISPARSE_PRIVATE_DATA_RECEIPT
```

先读 `$RUN_ROOT/docs/compat/` 下的 `r9-pd-scale.md`、`r9-pd-design.md`、`r9-v15-design.md`、`r9-v14-design.md`、`rh2d-environment.md`、`r9-native-rails.md`、`r9-bar1-read.md`。`r9-v15-field.md` 仅限本文明确提到的局部操作参考，不执行其版本选择、checkout 或整份计划。记录旧现场适配与此次基线的差异。先在无补丁状态试跑。确实必要的适配须独立保存并核对提交、源码摘要、二进制 Build ID、加载路径、启动实参。

## 2　硬件和软件基线

先确认上一轮哪些 B089 部署方法已验证，再复用通过的步骤。首先在 A/B 核实内核、UB 库和头文件、设备/EID/路由、驱动、NUMA、memlock、PCIe、GPU 空闲显存、可映射 BAR1、磁盘和时钟。设置 `URMA_INCLUDE_DIR URMA_LIBRARY`，现场重建并加载此次 B089 SDK。Worker、master、协议和 DSO 与 v15 二进制逐项证明一致方可复用，否则同源全套重建。严禁 SDK 模拟镜像替代正式部署。复核 v15 旧私有适配没有重新引入独立 owner 服务或快照路径。

| EXPORT_CASE | B 的 `--hisparse_direct_read_partition` | B 的 `--hisparse_direct_read_preregister_bytes` | A 的 read_source |
|---|---|---:|---|
| partition | true | 0 | partition |
| prepared | true | 268435456 起步，按容量调整 | partition |
| snapshot | false | 0 | snapshot |

```bash
export EXPORT_CASE="${EXPORT_CASE:-prepared}" PORTS="${PORTS:-1}"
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
python3 -B -m pytest -q -rs "$RUN_ROOT/ds/tests/python/test_hisparse.py" onload_tests/test_pd.py onload_tests/test_pd_admission.py
python3 -B -m onload_tests.r9_pd_process
python3 -B -m onload_tests.r9_pd_process --base "${DS_JSON:?}" > "$PRIVATE/pd-process.json"
(
  cd "$RUN_ROOT/ds/tests/python"
  python3 -B -m pytest -q -rs test_kv_cache_client.py::TestKVClientMethods::test_hisparse_adopted_handoff_keeps_original_payload \
    test_kv_cache_client.py::TestKVClientMethods::test_hisparse_group_handoff_adopts_original_private_sources
)
```

重复至少 20 次真实竞争，验证 winners=1、conflicts=1、after_finish_bytes=8192 和未泄漏对象/引用。确认 P 已结束交接后 D 能读。该探针用普通主机读验证交接有效，不能证明 GPU 零拷贝。再加取消先赢、丢 gate 回包、丢 adopt 回包、部分子域失败、重复 release、身份不匹配、D 进程中断和保留原公共页的并发请求。确认受限读者不能访问未列角色。失联不算 release，禁止重发新 nonce 强行接管。模拟故障优先在单独实例，避免污染计时用部署。

## 3　每种部署各自验证

先在单口 prepared 做最短完整交接。若上轮 B089 原池尚未验收，先单口 snapshot，再 partition、prepared。再做双口。每次变更参数或设备需排空、重建授权连接、切换新目录。prepared 的 `read_source=partition`，`preregistered` 必须用 B 侧成功记录核实。snapshot 用于复制开销对照。只在必要时做长矩阵，优先完成单口和双口的 prepared。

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
```

A 配置 `CLIENT_DEVICES` 指向私有 JSON 文件，形式 `{"r0":{"device":"现场设备","eid_index":0,"priority":0}}`，双口加 r1，顺序与 B 出口对应。先导出 `A_INFO B_INFO A_ID B_ID` 各自的实际值。B 设置当前 INFO 文件路径。A 在当前目录生成一对客户端配置，每次 name 唯一。仅在已证明真实硬件返回零长度成功且独立核实长度、身份和故障边界后，才在专门试验显式设置 ZERO_CQE=1。

先测试本机双注册主存。GPU 映射优先验证 CUDA 原生 `dmabuf-mmap`，需要驱动支持和实际可映射。若不支持，只在已有合法授权的独占实验环境使用 `dmabuf-single`，其条件是 `/dev/dmabuf_import`、对应 CUDA PCI 设备的 resource1 可映射、无其他持有方、单块完整连续物理窗口。旧模块只允许一块活跃窗口，不能和旧 holder 同时运行。也可显式选择已安装的 `hisparse_onload.bar1_mappers` 本地映射插件。默认 flush；必须有独立的同流可见性测试证据后才允许在实验配置选择 `visibility=stream-sync, validated_stream_sync=true`。不要自动切换或把一次 CQE 当成 GPU 可见性证明。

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
            queue=dict(max_wr_bytes=262144,queue_depth=int(os.getenv("DEPTH",16)),
                       max_dst_sge=int(os.getenv("SGE",1)),post_chain=int(os.getenv("CHAIN",8)),
                       cq_batch=int(os.getenv("CQ",16)),spin_polls=int(os.getenv("SPIN",0)),
                       stripe_threshold_bytes=int(os.getenv("STRIPE",65536)),batch_routing="contiguous",
                       zero_length_read_cqe=os.getenv("ZERO_CQE","0")=="1"))
provider = os.getenv("GPU_MAPPING","dmabuf-mmap")
gpu = dict(provider=provider,bar1_max_bytes=268435456,visibility="flush",
           options={"exclusive":True} if provider=="dmabuf-single" else {})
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

A 在上节同一目录执行。以下预算盘点不连接 DS。每条模型曲线使用实际对象大小分布、层数、rank、N、S、I 和唯一 KV 字节重算。`--scopes` 省略时假设每对象一个私有域。

```bash
cd "$RUN_ROOT/core"
python3 -B -m onload_tests.r9_pd_scale --cpu-matrix > "$PRIVATE/scale-cpu.jsonl"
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

## 4　真实框架入口

用各自匹配的 Python 环境执行。下面的 CPU 测试在干净子 shell 运行，先清除真实设备和发起模式覆盖，结束后恢复正式配置。验证 import 路径落在固定工作树和 B089 SDK，确认原生库和 CUDA 算子与 ABI 匹配。先跑 CPU 再上 CUDA。不要让全局 GPU 映射开关改变交接模式。

```bash
(
 cd "$RUN_ROOT/vllm"
 unset HISPARSE_DS_CONFIG HISPARSE_READ_ISSUER HISPARSE_TEST_DEVICE HISPARSE_READ_POLICY HISPARSE_INTEGRITY_MODE
 export PYTHONPATH="$PWD:$RUN_ROOT/core:$RUN_ROOT/row-native:$PYTHONPATH"
 python3 -B -m pytest -q -rs tests/v1/kv_connector/unit/test_hisparse_external_source.py -k pd_
)
(
 cd "$RUN_ROOT/sglang"
 unset HISPARSE_DS_CONFIG HISPARSE_READ_ISSUER HISPARSE_TEST_DEVICE HISPARSE_READ_POLICY HISPARSE_INTEGRITY_MODE
 export PYTHONPATH="$PWD/python:$RUN_ROOT/core:$RUN_ROOT/row-native:$PYTHONPATH"
 TRITON_INTERPRET=1 python3 -B -m pytest -q -rs test/manual/mem_cache/test_hisparse_datasystem_cpu.py -k pd
)
```

1. vLLM 阅读 `docs/design/hisparse.md` 和 `vllm/v1/hisparse/pd.py`。用单 rank 文本 MLA、eager、联合前缀、`eager_host_mirror`、独立 `HiSparseConnector`、kv_both、显式 host_pool_gib 和 `hisparse_pd_handoff=true`。不开 mapped_history、推测、LoRA、MultiConnector。`hisparse_source_store` 使用现场 DS_JSON 与当前读端配置，明确 staged 或 required。由真实 Request、调度分配、pd_offers、worker mirror、pd_receives、Indexer 和 attention 走完交接。P 给 `max_tokens=1` 和 `{"kv_transfer_params":{"hisparse_pd":{"role":"prefill"}}}`。D 原样传回 P 的 kv_transfer_params、相同 prompt 与 salt。首 token 已发送时追加该 ID，避免重复发出。验证本地不同 block 编号、完整公共前缀、未发布私有整页、部分尾、共享别名、CoW 和释放。统计 moved、copied、sealed，独占源要求相同 ObjectRef。
2. SGLang 阅读 `docs/docs/advanced_features/hisparse_guide.mdx` 和 `hisparse_datasystem_handoff.py`。启用 HiSparse、单 rank CUDA DSA、单步、未池化的 Indexer、关闭 radix cache 和 CUDA Graph，沿用本地 NIXL 或 Mooncake bootstrap。两端 `--hisparse-config` 内的 datasystem 使用相同 compatibility_id、namespace、几何和 `pd_handoff_secret_env` 指向现场安全生成的同一个 32 字节十六进制密钥。按 `pd_handoff_mode=copy/adopt` 分开部署，每轮使用新 room。核对 `req_to_token` 重映射、公共摘要、原尾和 D 新增行同页混合读、入口页归还、断开及清退。adopt 要求 D 私有主 KV 复制为 0，Indexer 与原生入口另计。
3. 两框架分别验证 `1 / 63 / 64 / 65 / 127 / 128 / 214` 及各自原生块边界前后，单步和增长 128 步。加入同 prompt 不同请求、重复前缀、不同采样结果、两 D 同票、取消中断。逐步比较基准 token、logits 容差、有效行与 KV 字节。收到错误票据或残缺页不能让 attention 读到旧槽。分开报告请求拒绝和显式重算。
4. 一张 GPU 放不下双引擎或原模型时，用小模型配置、确定性权重、真实框架调度与小张量、两个独立会话按顺序运行。按框架需要保留 P 进程履行交接，避免提前 shutdown 取消票据。编写最小可复现的现场适配脚本并留补丁。沿真实方法使用 CUDA 和 DS，不能只在 fixture 换标签。分别报告 CPU、独立进程真实 Worker、真实框架小张量、跨机 P/D、完整模型五类证据。没有实模型就不报告实测模型 TTFT 和 TPOT。

## 5　性能实验与优化

首先给出三个独立时间窗口。交付成本测 P 最后一次 mirror 至可见根、D claim、公共 retain、子域领取、授权、Indexer、确认、首个可运行步。稳态测既有历史与追加增长，区分新页授权、满页边界和历史读。退出测 drain、撤权、删除、恢复可用容量及未确认资源。单独记录 P 后台轮询。跨机使用各自主机的单调时钟，跨机差值要先校时并列误差。

- 同轨迹对照 HBM、原生框架 pinned、DS 本地、DS 远端 Worker READ、DS staged Client READ、DS RH2D Client READ。固定同组总量、窗口、层数、行布局、命中和 miss 序列。B WRITE 有可运行历史配置时独列。先按 `r9-v15-field.md` 第 4 节从 `export DS_BASE` 开始加载当前配置和 `fusion_trial`，执行 preflight、tiny、queue 及 prepared 的线性六路短测，按第 6 节做独立配对。不要重新执行旧版本拉取和安装。split/C4 做可比的分段组，不强套线性 pinned。该回放用于验证 v15 优化延续，不能作为 P/D 交付计时。
- 新增交接性能组。原框架不启用交接、SGLang copy/adopt、vLLM 独占/共享、JOIN 0/1。固定历史和增长分别测。用真实框架批次或在功能探针另建计时副本，移除循环内 D2H 断言，保留前后字节等价、哨兵和完成检查。分别报告未修改功能探针与计时副本。每层至少一组把公共、私有、原尾、新尾放在同一目标内，报告逻辑批命中率、各域数、合批前后调用和实际 WR。单行轮询不能代表跨域混合批的收益。
- 小规模筛选时取层数 1/4/实际可行值，批 1/4/16，并发 1/4/可用上限，miss 0/1/4/16/64 与变长，热点窗口、均匀随机、顺序、突发冷页，线性和分平面，公共前缀比例 0/50/100%，各自实际提交粒度。固定总 KV 改私有源数、固定行数改分散程度。按显存、DS 授权数和注册内存真实容量筛选，勿跑全笛卡尔积。比较小并发本机、池化高并发，在相同到达序列和总请求数下报告吞吐、排队、峰值内存和 p99。容量不足如实记录，不能假设 10 GB × 多请求已实测。
- A/B 拆解 SDK、调度、Python、原生 issuer、位置解析、scope guard、行缓存拆组、plan、post、poll、可见性、H2D、attention、增量写回与释放。每口收集唯一源字节、目标字节、实际口字节、WR list 长度、SGE 数、每次 post、CQE、空轮询、重试、CPU cycles 与核占用。追踪和正式计时分开，按进程、阶段、请求别名、步层和批号关联，禁止输出真实票据。
- 诊断副本做 perf stat 和 perf record -g，保留 IPC、分支、cache/TLB miss、调度切换、迁核、页错误、函数和指令热点。可用时用 SPE 找 load/store 长时延、NUMA 和访存分布，用 BPF、perf sched 或独立 ftrace instance 找 futex 等待/唤醒双方、runqueue、off-CPU、系统调用和 IRQ 影响，CUDA event 与 Nsight 对照队列、kernel 和流依赖。只限实验 PID 与时窗。不支持的 PMU 或权限记录实际错误和替代证据。跨阶段重叠按关键路径计，不能直接加各段 p99。
- 按证据选择多个优化方向。准入慢先看按源往返与批上限、重复物理持有和 Indexer 释放时机。稳定慢先看碎片、跨请求合批、缓存开销、原生发起和 Python 等待。设备慢测单/双口、链长、SGE、CQ batch、深度与忙等、NUMA、IRQ 亲和性。写回慢看延迟封页、增量追加、异步退役和层间流水。每轮一个可反证假设、修改一处、加入回归、验证故障和可见性，再做独立 A/A 和 AB/BA。固定计时条件和预热，筛选从秒级小样本起，正式候选至少 5 对独立进程、每个统计分组至少 1000 个样本，另留独立种子集。报告 p50、p95、p99、吞吐、CPU、内存和配对区间。收益在噪声内、错误或明显退化就回滚并保留负结果。直到主要瓶颈都有实验证据，无法继续的组合列出具体限制。
- 禁止以取消数据校验、未等可见性、提前 ACK、只测热命中、漏算退出、降并发、减少有效输出或静默 fallback 换取收益。完整模型 TTFT 从入队到首个真正对用户可见 token，TPOT 用首 token 后的生成间隔，交接空档独列。回放只报对应阶段和模拟时延。

## 6　站内交付

只在现场保留归档。总数最多 50 个普通文本文件，每个最多 5000 行，每行最多 16 KiB。无二进制、压缩包、符号链接、原始 perf.data、SPE trace、密钥、票据、地址、主机名、用户输入、物理地址或原始环境转储。不得外传。原始大文件留在隔离区并按站内规定管理，归档包含脱敏提取方法、稳定运行别名和摘要以便本地复核。

按能力列 PASS、FAIL、BLOCKED、NOT_RUN 及理由。交付最少包含版本和实际加载清单、运行命令与适配、矩阵和失败列表、逐轮汇总及分位原始样本、正常与慢层的关联切片、授权及回收账、逐口与系统分析计数、性能归因、每轮正负结果、源码和测试补丁、保留集复验、待处理资源及下一步。补丁按仓库和依赖排序，在固定提交的干净工作树执行 git apply --check 后重放、重建、复测。提交最终站内摘要时明确哪些结论来自模拟、实机或完整模型，给出证据所在的文件与行号。
