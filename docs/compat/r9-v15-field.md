# 现场 Agent 任务 ｜R9 从 v11 接续至 v15　写回、授权、原池零拷贝和多口 RH2D

> 历史任务书。当前 P/D 分支的现场验收仅使用 B089，请执行 [P/D 任务书](r9-pd-field.md)。下文的分支选择和跨版本步骤不用于本轮。

请接续 R9。已有会话了解两台主机和已授权的实验模块时优先复用。新会话从本文启动即可。若手中只有任务书文件，先执行第 1 节拉取固定版本，所有文档链接在 `$RUN_ROOT/docs/compat/` 下。你负责独立构建、部署、功能验收、诊断、修改代码、配对复测、多轮优化与站内归档。两机独占，除重启宿主机需先确认外，在授权范围内自行处理服务重启、编译、调参和修复，遇到单项失败继续不依赖该项的工作。保护原始工作树、运行记录和既有数据，使用新目录、命名空间和本地分支。

**边界**　仅允许从授权仓库 clone、fetch、pull。现场不得 push、上传、外传或转存文件到环境外，不发送日志或补丁。成果保存在现场，最终给出脱敏文字摘要及站内路径。不关闭鉴权、IOMMU、内核保护，不读写任意物理地址，不把导入能力、EID、地址、真实 ID、令牌、密钥或客户端配置写进可交付文本。不允许未经验证的 GPU 操作降级为主存后继续报 RH2D 成功。

## 接续范围与执行顺序

**现场最后一轮是 v11。v12、v13、v14、v15 都没有现场验收记录。** 用本文的一套 v15 源码重建各组，在同一版本切换策略。不要逐版回退、重打 v11 补丁或串行执行四份旧任务书。历史方法如与本文冲突，以本文的版本、隔离和验收要求为准。

[v11 复核](r9-v11-return.md) 中，旧 B089 Worker 加现场私有授权服务已经验证 A 发起 READ 到 DRAM 和 HBM。`group / queue-native` 五轮吞吐均值分别为 45.15 和 44.97 tok/s，结论仍为 `EXPLORATORY_ONLY / unstable_trials`。另一次 `combined-mapped` 诊断中，稳态批等待写回占 82.85% 和 82.56%。两组负载、计时目的不同。v11 的旧 B WRITE 实测 49,152 B，预期 36,864 B，严格字节验收待复查。保留这些数值作问题索引，所有收益均来自本轮配对实测。

| 执行顺序 | 必做工作 | 结论需要的证据 |
|---|---|---|
| 恢复现场与构建，第 1、2 节 | 保留 v11 工作树、私有适配和配置指纹。B089 全套重建，再按相同步骤验证较新线 | 两端实际加载版本、协议、UB/驱动能力和设备关系。仅有 wheel 或模拟结果单列 |
| 写回与框架，第 2.1、2.2 节 | 先跑 CPU 回归、CUDA 队列，再单独复查 vLLM 和 SGLang。框架修复可与 DS 验证独立推进 | 增量读回、提交计数、零残留、真实 Indexer 与 Graph 的通过范围 |
| Worker 读，第 3 节 | 普通 packed、按需授权和预授权。先无 GPU 探针，再短回放 | 首次、命中、退役后重取，A 本地 RPC 和返回字节 |
| Client 读，第 3、3.1 节 | 同版 `snapshot` 复现 v14 机制，接着 `partition`、`prepared`。逐组先主存后 GPU，先单口再双口 | A 端逐字节结果、B 授权注册和撤销、物理口计数、GPU 可见性。三组必须有独立记录 |
| 持续 decode，第 4 节 | 每组先固定相同写策略，单独测写回优化和释放，再复测读写组合 | 历史前缀与增长对象分表，逐步可见、末尾不足一页、生命周期、稳态及退出分别计时 |
| 迭代与交付，第 5、6 节 | 诊断、反证、修复、故障回归、交错配对、盲测与站内归档 | 原始索引、每轮正负结果、剩余限制、干净重放和保留集结果 |

每条 DS 线至少跑完协议、三组单口和双口固定页、增长回放、写回筛选和最终候选复验。只在一个已跑通的单口组合上先筛选写策略、队列和缓存参数，再把基线与胜者交叉验证。无需在每个端口、注册模式和版本上重复全部调参。缺口按具体组合记为 `FAIL`、`BLOCKED` 或 `NOT_RUN` 并保留原因。无双口时继续单口，GPU 阻塞时继续主存和 Worker，快照失败先定位公共依赖，再独立验证具备条件的原池组。第 4.2 节的私有 WRITE 和旧 B WRITE 属于独立研究对照，不影响启动 DS 主线。遇到未知 DMA 完成只隔离受影响的实例。

## 1　目标与版本

**本轮的核心目标是验证 B 端零拷贝**。同一份代码、同一物理拓扑、同一负载，依次比较快照对照、原池按需注册和原池预注册。用 B 端硬件可导出的 VA、注册权限与 A 端回执证明是否读取原对象，核对命中与撤销，区分首次发布、准入、持续 decode 和退出。每个组合先完成 C4 探针，再跑该组合的持续负载。受阻时保留失败组，继续能跑的实验。严禁为了通过测试而改回整页复制、开放 arena 的写权限或把 GPU 路径改成主存中转。

第 1 节命令完成后先读 [v15 设计](r9-v15-design.md)、[Client 发起与硬件约束](r9-v14-design.md)、[UB 环境](rh2d-environment.md)、[多口配置](r9-native-rails.md)、[可见性与 BAR1](r9-bar1-read.md)、[v13 控制组](r9-v13-design.md)、[v12 写入边界](r9-v12-design.md)。代码从 `hisparse_onload/ds_direct.py`、`client_lanes.py`、`client_gpu.py`、`pull_transport.py` 与 DS 的 `worker_oc_service_read_lease.cpp`、`worker_worker_oc_service_impl.cpp` 开始。只使用本节的新版本。辅助阅读使用固定文档快照，其中旧版 `r9-v15-field.md` 不含本次补充。始终用手上这份接续任务书安排执行。

验证 A 上的 DS Client 在一次批量授权后，能对已授权对象只根据本地版本和行偏移提交 READ，无 A Worker Get、payload 回传、远端取数 RPC 和同步 QueryMeta。先验证主存，再验证 A 主动 READ 到 HBM，最后比较 v13 Worker READ、v15 staged、v15 RH2D。特别区分新增对象准入和历史命中的开销。不要启动旧 B 端 owner 作为 v15 前提。

在 A/B 各自设置已有仓库路径、新 RUN_ROOT、DS_LINE、URMA_INCLUDE_DIR 和 URMA_LIBRARY。首次 DS_LINE=b089；主线版另建目录重部署。没有副本可用 bitianyuan123/onload_tests 和 bitianyuan123/yuanrong-datasystem 拉取。每节沿用同一 Bash，命令失败要定位并恢复。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REPO:?}" "${DS_REPO:?}" "${RUN_ROOT:?}" "${URMA_INCLUDE_DIR:?}" "${URMA_LIBRARY:?}"
[[ "$RUN_ROOT" = /* ]]
mkdir -m 700 "$RUN_ROOT"
export PRIVATE="$RUN_ROOT/private" OUT="$RUN_ROOT/evidence"
mkdir "$PRIVATE" "$OUT"
code=d1c6e9eec671cecf9854c89bc77ce0aa31e9251a
case "${DS_LINE:-b089}" in
  b089) ds=94ff33726ad1e7eaaef57547500a3de5e2f2c886 ;;
  mainline) ds=c03b98cac826162d20f1241783f6d49ddc0b4ada ;;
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
docs_rev=ac975862f9d569f7695ae535cd0a5dd94d14afbc
git -C "$ONLOAD_REPO" merge-base --is-ancestor "$docs_rev" FETCH_HEAD
git -C "$ONLOAD_REPO" archive "$docs_rev" docs/compat | tar -x -C "$RUN_ROOT"
checkout_r9 "$DS_REPO" "codex/hisparse-r9-compat-${DS_LINE:-b089}" "$ds" "$RUN_ROOT/ds"
cd "$RUN_ROOT/core"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

## 2　部署与隔离

选择本轮配置，在 A 和 B 各自运行。下表每行都是一次独立部署。编译产物可以复用，改模式前必须停发、排空、退出，再调整 B 的启动参数并重建连接，清点资源。每个试验用全新命名空间重新写入。不要让旧版对象、上轮预注册、已过期会话或之前装载的动态库参与。先在 `snapshot` 核对客户端准入和读取，随后在 `partition` 核验同址 MR，最后用 `prepared` 量化预注册收益。短诊断全部通过后才交错做正式配对。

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

1. 先盘点软件指纹、磁盘和 inode、memlock、页长、NUMA、PCIe 速率、GPU 拓扑、UB 设备与可达对端。A/B 页长与 SDK ABI 必须一致。先记录 v11 私有适配和环境指纹，停止旧 holder 和 owner，检查未完成 DMA。复用稳定 openEuler、UB、GPU 组合，不替换系统组件。按现场既有 DS 构建方法启用 USE_URMA，重新生成协议并编译部署匹配的 master、Worker、Client DSO、pybind 和 Python SDK。检查动态库 Build ID、进程实际加载路径、`KVClient.supports_direct_reads` 和 `prepare_direct_reads / release_direct_reads`。不能仅替换 Python。
2. 两端启用系统 AK/SK、租户认证、URMA、`--urma_register_whole_arena=true`。试验起点为两端 `--hisparse_worker_read_lease_bytes=536870912 --hisparse_worker_read_lease_entries=8192`，B 同时启用本节 B_FLAGS，A 不需要开启出口。若 CLI 未透传该 flag，核实真正的 Worker 启动命令。启用 `--hisparse_owner_hint_trace=true` 做短诊断，主计时关闭。快照组 B 的 DRAM 必须容纳 DS 对象与额外快照。原池组按真实 SHM 申请量、jemalloc 计费、未释放旧版本和预注册额度规划。预估注册为逐对象页对齐长度之和乘口数，不能只看逻辑总量。按实物余量调整窗口或减小试验规模，缺额必须报失败。
3. 两端 Worker 启动环境分别设置 `DS_HISPARSE_UDMA_RAILS` 为当地已确认可用、按对端可达顺序排列的 `设备名:EID索引` 逗号列表。首口对齐 `DS_UB_DEV_NAME / DS_UB_DEV_EID`。不要把 Worker 的多口环境全局注入 Client。先一个独立物理口，再两个。每次重建双方连接，检查 Worker `Packed UDMA rail` 记录。A 本地 issuer 的 `devices` 必须与 B 出口逐口匹配。先不使用 bonding。检查两个 Worker、无额外 B 侧授权服务、同一受信任网络和设备配额。
4. 单独准备 A 上的 `DS_JSON`。包括现场 `local`、`owner`、认证来源、namespace、window_bytes、durable=false；去掉其他 read_transport、worker_read、rh2d_provider、rh2d_multirail、host_cache、row_cache、packed_intervals 以及固定策略。A_ID、B_ID 取实际 Worker 身份。初始设 `rh2d_mode=staged`。另保留往期完整 B WRITE 配置为 `DS_WRITE_JSON`，仅在后面的对照中使用。生成私有部署清单 `MANIFEST` 和证据密钥文件 `EVIDENCE_KEY`，字段按 `onload_tests/replay_evidence.py`，部署或补丁更新后重新生成，记录所有实际加载组件。清单用 schema=1，按 SOFTWARE_FIELDS 与 DEPLOYMENT_FIELDS 核查实际版本和摘要，证据密钥至少 32 随机字节，同一次比较保持一致。填不全时按 evidence_gaps 降为探索结果。

在 A 构建共享原生库和 CUDA 算子。新建干净 shell 或根据 v11 环境差异清单清理实验开关，保留已核实的部署变量。CPU、GPU 测试分开运行。若已有 vLLM pinned 基准，核实与历史版本一致。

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

开发机 128 步增长回放默认分组有 544 个对象，4 次模拟释放，关闭分组后 260 次。核对本次真实大小、SDK 调用和物理 RPC；模拟器没有计入设备代价。现场 CPU 测试若因默认 Python 不兼容、缺少测试依赖或未编译扩展跳过，修复环境重跑。

### 2.1　补测写回、退役和队列

两条 DS 线各做一遍。以下命令在 A 的对应环境执行，B 也执行匹配 SDK 的 `PrivateAppendTest`。CPU 夹具与真实 DMA 单列。GPU 专项逐个运行，信号测试独立进程，确认 GPU 及驱动支持并设置超时。失败时记录错误，隔离异常上下文，继续安全的事件模式。

```bash
cd "$RUN_ROOT/core"
(cd "$RUN_ROOT/ds" && python3 -B -m pytest -q -rs tests/python/test_hisparse.py -k PrivateAppendTest)
python3 -B -m pytest -q -rs onload_tests/test_{r9_worker_probe,worker_reads}.py
for sym in hso_urma_bind_append_window hso_urma_append_one hso_urma_coherent_cpu_acquire; do
  grep -w "$sym" "$PRIVATE/urma-symbols.txt"
done
python3 -B -m pytest -q -rs onload_tests/test_{append_urma,append_decode,append_policy,r9_append_profile,r9_v11_evidence}.py
HISPARSE_APPEND_NATIVE_SINGLE=1 python3 -B -m pytest -q -rs onload_tests/test_append_urma.py
HISPARSE_APPEND_WORKERS=2 python3 -B -m onload_tests.r9_append_loopback --steps 128 --chunk 33 > "$PRIVATE/append-loop.jsonl"
python3 -B -m pytest -q -rs onload_tests/test_{bound_history,r9_pair_trials,r9_v10_evidence,step_delta,private_retirement,pull_join_groups,read_segments,urma_pull,read_replay,private_read,async_seal,replay_lifecycle,seal_groups,read_extent_index,replay_targets}.py
HISPARSE_REPLAY_BATCH_INDEX=1 HISPARSE_RETIRE_BYTES=16384 HISPARSE_ASYNC_CLOSE_DEPTH=2 \
  python3 -B -m onload_tests.r9_private_loopback --steps 128 --join-read --miss-queue --delta-layers 2 --bound > "$PRIVATE/loop.jsonl"
python3 -B -m onload_tests.r9_write_loopback > "$PRIVATE/write-cpu.jsonl"
```

- `append-loop.jsonl` 共四行。每行 `read_rows=1016`、`verified_bytes=8192`、`attention=1024`、`hardware=false`。private 只含 4 次 reserve 和 4 次 release，owner 再加 16 次 seal。
- `loop.jsonl` 共四行。每行验证 1,024 行、1,024 个 attention 输出和 8,384 B 需求。逐请求和合批的 `pull_calls` 分别为 1,024 和 512，结束 `live_scopes=0`。
- `write-cpu.jsonl` 共八行。每行验证 2,048 行、2,048 个 attention、1,024 个设备计划分组和零残留。group 到 both-batch 的 intent 从 1,024 降至 0，data 从 1,024 降至 256，owner_get 从 260 降至 0，prepare 仍为 256。

```bash
HISPARSE_TEST_DEVICE=cuda python3 -B -m pytest -q -rs onload_tests/test_{read_fusion,joined_staging,mapped_history,native_read_issuer,row_overlap}.py
HISPARSE_TEST_DEVICE=cuda python3 -B -m pytest -q -rs onload_tests/test_indexer_queue.py -k 'not cuda_signal'
HISPARSE_TEST_DEVICE=cuda timeout 180s python3 -B -m pytest -q -rs onload_tests/test_indexer_queue.py -k cuda_signal
```

仅当信号测试确实执行、无跳过且数据一致，才设 `SIGNAL_OK=1`。旧现场 `zero_length_read_cqe`、`overlap_segments` 和 BAR1 映射能力只适用于当时的 provider 与设备，不能全局继承给 DS 或 WRITE。

### 2.2　真实框架与 Graph

A 上使用现场 vLLM 和 SGLang 的源码仓库分别建立新工作树。复用第 1 节 checkout_r9 函数。两个框架分别在匹配的虚拟环境安装并编译对应版本的算子，包含 vLLM 的 HiSparse CUDA resolver、SGLang 的 DSA JIT。若环境间 Python ABI 不同，各自重编共享扩展。设置 VLLM_REPO 和 SGLANG_REPO 为两个仓库绝对路径，首次缺仓库从 bitianyuan123/vllm 与 bitianyuan123/sglang 拉取。先在各自进程检查框架、Torch、插件、DS 和共享算子的真实导入路径。不能复用另一个版本的同名动态库。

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

### 2.3　每个部署组合单独记录

每次变更 `EXPORT_CASE`、`PORTS` 或二进制后，在两端指定**同一个未用过的** `ATTEMPT`，先排空和关闭旧会话，重新执行第 2 节的参数块、更新 B_FLAGS 和设备并重启，随后运行下面的目录块。首次也要执行。每组使用新的 `DS_JSON` 命名空间、`MANIFEST` 和日志窗口，重新核实 `A_INFO`、`B_INFO`、`CLIENT_DEVICES`。构建目录可以复用。`PRIVATE` 中允许保存现场复核所需私有材料，`OUT` 是待筛选证据，最终只归档第 6 节规定的脱敏子集。

```bash
: "${ATTEMPT:?choose a new attempt id}"
[[ "$ATTEMPT" =~ ^[A-Za-z0-9_-]+$ ]]
export CASE_ROOT="$RUN_ROOT/$EXPORT_CASE-p$PORTS-$ATTEMPT"
export PRIVATE="$CASE_ROOT/private" OUT="$CASE_ROOT/evidence"
mkdir -m 700 "$CASE_ROOT"
mkdir -m 700 "$PRIVATE" "$OUT"
unset DS_PULL_HOST DS_PULL_GPU GROUP_RETIRE ZERO_CQE DATASYSTEM_ASYNC_RELEASE_BATCH
unset WRITE_POLICY WORKER_CONTROL PLAN_ONLY HISPARSE_READ_ISSUER HISPARSE_READ_TIMING
```

## 3　固定历史页验收

用 v13 的 `r9_worker_probe` 确认基础 DS 互联，不能把它记为 v15 证据。A_INFO 是 A 端当前 INFO 文件。A 侧配置 `CLIENT_DEVICES` 为私有 JSON 文件路径，结构为 `{"r0":{"device":"实际设备","eid_index":0,"priority":0}}`，第二口加 r1。顺序按键排序。必要时可指定当前口的真实 `eid` 做本地身份检查，值不进入归档。

```bash
: "${DS_JSON:?}" "${A_ID:?}" "${B_ID:?}" "${A_INFO:?}" "${CLIENT_DEVICES:?}"
export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0
unset HISPARSE_WORKER_READ HISPARSE_WORKER_PREPARE HISPARSE_NATIVE_READ
worker_args=(--config "$DS_JSON" --owner-id "$B_ID" --consumer-id "$A_ID" --warmup 4 --iterations 128)
python3 -B -m onload_tests.r9_worker_probe "${worker_args[@]}" --worker-log "$A_INFO" --output "$PRIVATE/v13-demand.json"
python3 -B -m onload_tests.r9_worker_probe "${worker_args[@]}" --preauthorize --worker-log "$A_INFO" --output "$PRIVATE/v13-pre.json"
```

- 两个 36,864 B 的 data3 对象，反序非对齐首批 86 B，稳态每批六个 576 B 区间、3,456 B，再读两整页、退役并重新获取最后一字节。核对 135 个 READ，预授权独立发生。按需首批 acquired=2，预授权先有 worker_prepare 的两键授权，随后首批 acquired=0。两组稳态和整页都应 acquired=0，退役后重取为 1。五次检查 B 独占副本，窗口清零、对象已清理。返回 77 表示缺少能力，返回 1 表示失败。旧配置日志格式不匹配要修正解析并补测试，不能取消证据检查。
- 用同一批次 trace 关联 A 的 `HiSparse packed` 中 cold、hits、owners、query_ns，`HiSparse worker_read` 中 acquired、events、grant_us、alloc_us、elapsed_us，B 的服务入口、pin/release 计数与端口字节。数据面无 B CPU 处理不代表没有 UB 数据。目录与 B 侧缺少计数时先补诊断，再作零 RPC 结论。
- 隔离命名空间验证旧 SDK、新旧 A/B、默认关闭、缺少系统认证、租户不匹配、非远端来源、重叠和越界、混合键部分失败、重复退役、退役回执丢失、两客户端共享同一页、超过额度及有界逐出。客户端失联验证 RefreshMeta 退役。测试连接换代、取消、未知完成和停流，证明旧地址不会被复用。A Worker 自身丢失可能留下 B 孤立固定，记录残留和处置，不将超时当作排空。故障后在独立干净实例继续性能轮。

在每条 DS 线首次部署后，执行一次 [v13 第 4 节](r9-v13-field.md) 的 `compare_worker` 初始化和 `screen` 短测（`aa / demand / prepare`）。复用本轮 `PRIVATE` 和 `DS_JSON`，不要执行旧版 checkout 或改回旧 SDK。长测在第 4 节与 Client 同负载进行。若 Client 映射或授权受阻，仍可独立完成 v13 `origin`。复查普通 packed 的实际传输后端，Worker 预授权命中仍走本机 RPC 和返回缓冲，不能登记为 Client 直读。

**先读第 3.1 节再逐条执行探针**。每条命令用相同标签在 B 开始标记、A 跑一条探针、B 结束并汇总，禁止将多次探针夹在同一标记内。

先测试本机双注册主存。GPU 映射优先验证 CUDA 原生 `dmabuf-mmap`，需要驱动支持和实际可映射。若不支持，只在已有合法授权的独占实验环境使用 `dmabuf-single`，其条件是 `/dev/dmabuf_import`、对应 CUDA PCI 设备的 resource1 可映射、无其他持有方、单块完整连续物理窗口。旧模块只允许一块活跃窗口，不能和旧 holder 同时运行。也可显式选择已安装的 `hisparse_onload.bar1_mappers` 本地映射插件。默认 flush；必须有独立的同流可见性测试证据后才允许在实验配置选择 `visibility=stream-sync, validated_stream_sync=true`。不要自动切换或把一次 CQE 当成 GPU 可见性证明。

```bash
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
            limits=dict(max_bytes=536870912,max_registered_bytes=536870912,max_entries=8192),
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
probe_client() {
  local tag=$1
  shift
  python3 -B -m onload_tests.r9_client_probe --base "$DS_JSON" --rails "$PORTS" --out "$PRIVATE/$tag" \
    --host "$DS_PULL_HOST" "$@" >"$PRIVATE/$tag-result.json"
}
# 在 B 设置第 3.1 节的开始标记，每个探针都要独立标记和核验。
test "$PORTS" = 1
make_direct_config one
probe_client one-host --steps 128
probe_client one-pair --gpu "$DS_PULL_GPU" --steps 128
```

双口从第 2.3 节使用新目录，重新执行本节初始化、Worker 探针及函数定义，跳过单口调用。单口组也要用本组配置完成第 4 节短测，再切换到双口。更改设备、口数、映射或 Worker 后务必重新生成覆盖文件并验证生效值。若现场历史 B089 READ 确有成功完成但长度字段为零，先用真实目标字节、WR 身份、状态及异常注入独立证明，才可显式设 `ZERO_CQE=1`。核对 inferred_cqes / inferred_bytes，不能放宽其他回执。

```bash
# 已将两端切换到 PORTS=2、重新生成 B_FLAGS 并重启后执行。
test "$PORTS" = 2
make_direct_config two
probe_client two-host --steps 128
probe_client two-pair --gpu "$DS_PULL_GPU" --steps 128
probe_client two-linear --gpu "$DS_PULL_GPU" --steps 128 --layout linear --fanout 1
```

每次核对 trace、目的字节摘要、授权轮次、prepare / release、缓存命中、逐口字节、posts、WR、SGE、CQE、inferred 完成以及准入、发布、稳定、清退、销毁的用时。staged 对应唯一源字节，直达 GPU 若一源多目的，对应所选目的字节。固定前缀稳定段内不允许新增 prepare、SDK Get、物化、同步目录查询或 B 端读请求。用同窗口的 A/B Worker 短跟踪与设备计数交叉验证，剔除初始化、预热、证据写出和清理。CPU 模拟及软件口计数均不能证明物理双口。对照 v13 区分其缓存命中后仍有本地 RPC 和 payload 的成本。

故障组用隔离实例和自有合成对象，先跑源码已有负例。验证开关关闭、错误租户/版本/来源、跨界、短批、重复释放、预算不足、部分导入、单口失败、乱序或迟到完成、释放回执丢失、客户端异常退出、Worker 重启。验证无旧数据进入 attention，未授权不能导入，未排空不允许复用，正常路径反复开闭后无增长。设备故障用可控注入，禁止实际越权访问。失联或撤销不明的资源跟踪隔离字节和结局，不通过超时假定释放成功。不能证明旧 DMA 已排空时停用该实例，保留现场。补充发布后原对象被清理再重建的用例，有效旧授权只能读其固定的旧版本，新版本重新授权。

### 3.1　每个探针独立核对 B 端证据

仅用于有 trace 的诊断副本。两个 Worker 的 INFO 已确认正常刷新，B_INFO 只指向 B 当前文件。先在 B 做标记，再在 A 执行一个 probe_client，例如 one-pair。示例两处 `TAG` 均替换为当前探针的实际标签。等待 A 完成排空、释放、清理，B 的 INFO 已刷新，再在 B 做结束标记。不要并行混入其他探针。若日志滚动、后台仍有本次操作或窗口被污染，重做该窗口，不能拼接不同运行。

```bash
# B，探针开始前
export TAG=one-pair
: "${B_INFO:?}"
python3 -B -m onload_tests.r9_export_evidence mark --log "$B_INFO" --out "$PRIVATE/$TAG-before.json"
```

```bash
# A，在相同 TAG 对应的 probe_client 完成后，从输出取四个计数
export TAG=one-pair
python3 -B - "$PRIVATE/$TAG-result.json" "$READ_SOURCE" <<'PY'
import json,sys
rows=json.load(open(sys.argv[1]))
assert rows
ds=[r["authorization"] for r in rows]
for c in ds:
    assert c["pull_ds_granted"] == c["pull_ds_released"] > 0
    assert c["pull_ds_logical_bytes"] == c["pull_ds_snapshot_bytes"] + c["pull_ds_partition_bytes"]
    assert c["pull_ds_partition_grants"] == (c["pull_ds_granted"] if sys.argv[2]=="partition" else 0)
    assert c["pull_ds_snapshot_bytes"] == (0 if sys.argv[2]=="partition" else c["pull_ds_logical_bytes"])
for label, k in zip(("N","L","C","Q"),("granted","logical_bytes","registered_bytes","preregistered")):
    print(label+"="+str(sum(row["pull_ds_"+k] for row in ds)))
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

- `N / L / C / Q` 分别是新授权对象数、逻辑字节、按页逐口注册计费及领取的预注册数。原池两组要求 B 的 copied=0。按需组 prepared=0，registered=N×口数。预注册组先做可控的单次全新小批，容量充足、口数匹配且窗口内这些对象全部被领取时，另加 `--fresh` 在新输出文件中核实写入阶段预注册和准入阶段零新增 MR。普通持续负载有未领取或重复授权时保留真实命中率。快照组 copied=L。模式 5 的 revoked=N。不能将一次注册当成每次读取成本。
- 使用调试断言在 B 进程内比较真实 MR 基址与原对象 payload 首址，比较各口首址、页对齐长度、只读属性和零尾。只归档相等性与长度，不能输出地址。用 perf 栈与计数确认分区授权不经过 Copy/mmap，不要把首次写入和清零算成授权复制。记录 B 所有分配消耗、预注册/按需注册耗时、驻留集峰值、释放后残留，核实 `UMMU free TID failed`、`ungrant segment failed` 与预注册撤销错误计数为零。
- 两个独立 Client 并发读取同一组不可变前缀，一个先释放，另一个持续逐字节核对 128 步。先后清理、同名新版本、不同租户、短发布、同尺寸覆盖、预注册预算耗尽、部分注册失败均要验证。首个授权可领取，后续独立授权在同址有独立可撤销凭据。回收量在最后一个使用者退出后恢复到基线。若硬件不接受同址注册或多端点导入，记录实际 provider 错误和受影响组合，不得共享已公开 token、提前撤权或将一次复制包装为零拷贝。
- 核对 B `--hisparse_direct_read_partition=false` 而 A 严格要求原池的负例。应在导入之前拒绝并撤回授权。再反向测试。原池开关只改变新分配，旧布局必须明确被拒绝。

## 4　持续 decode 与对比

命令默认用已通过校验的上一组配置。A/B 设备数一致，每次换口数需重建连接。按口数分目录重跑，同一目录内标签不重复。每次先看 `read_capacity`，按实际并发存活对象核算 B 原对象和分区对齐或快照、分口注册页、A 主存和 BAR1、JFC/Jetty 及注册段配额，再扩容。保留清理余量。按快照、原池按需、原池预注册分别复现，严禁把快照对照混入原池。使用同一 seed、索引序列、内存布局、写入和校验策略。同一个 `client` 矩阵中的 `packed` 是实验对照位置，`WORKER_CONTROL=prepare` 代表预授权 Worker READ，`demand` 按需 Worker READ，`packed` 是原 packed Get。`pull-host` 与 `pull-gpu` 使用 DS 直接授权。`--five` 增加 HBM、框架 pinned、DS 本地三个对照，因此这里共有六列。生成后的策略和实际运行的路径均需核实。不要重复传 `--join-read`。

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
printf '%s\n' '{"requests":40,"layers":4,"steps":128,"context_rows":512,"cache_warmup_steps":8,"seed":91373}' > "$PRIVATE/holdout.json"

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

先在每个组合跑 `preflight`、`tiny`、`queue` 三项。其余 `demand / packed / prepared / grouped / pipe` 在每条线的首个可用单口组合运行，`prepared` 此处指 Worker 提前授权，与 B 预注册开关相互独立。`queue` 固定 `group / queue-native`，只对齐 v11 的策略名。对比本轮的快照、按需注册与预注册时，读写策略、种子、端口和工作集保持一致。如果原生 pinned 尚不可用，去掉 `--five` 先完成三路远端，不能给缺失的本地列填值。

```bash
PLAN_ONLY=1 fusion_trial preflight client screen "$PRIVATE/sweep.json" native 1 900 --five
fusion_trial tiny client screen "$PRIVATE/tiny.json" native 1 600
fusion_trial queue client screen "$PRIVATE/sweep.json" queue-native 1 900
WORKER_CONTROL=demand fusion_trial demand client screen "$PRIVATE/sweep.json" native 1 900
WORKER_CONTROL=packed fusion_trial packed client screen "$PRIVATE/sweep.json" native 1 900
fusion_trial prepared client screen "$PRIVATE/sweep.json" native 1 900 --five
fusion_trial grouped client screen "$PRIVATE/sweep.json" combined 1 900
WRITE_POLICY=both-pipe fusion_trial pipe client screen "$PRIVATE/sweep.json" combined-worker 1 900
```

退出码 75 先看 `field_budget`。只对明确可续且未开始计时的验证任务恢复，计时中断用新标签重跑。遇到验证失败先复核计数、环境和路径，修复后重测，禁止放宽断言。缺少 GPU 映射时，保留 A READ 到主存的验证和 v13，按下方命令单独跑主存组，单列 GPU 阻断原因。staged 的消费端仍须有 CUDA。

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

### 4.1　验证前置优化对持续写回的影响

v11 主动 READ 的诊断样本中每批等待写回约 46–47 ms。复现实测时先用短测拆因，随后在同版稳定负载上配对。只看历史页的 `prepare=0` 不能说明新增 KV 不付费。每步区分本地意图、D2H、数据提交、版本确认、首次授权、后台封页、等待、异步释放。按真实 RPC、去重行、写回字节、每批请求数、对象寿命核算。检查末尾不足一页、写后立即读、失败不发布、跨请求隔离、取消后排空和资源复原。

在本轮 DS 原生 `DS_PULL_HOST / DS_PULL_GPU` 上跑两个直接 READ 臂。以下短测只在每条线的一个可用单口组合筛选一次。若仅有主存 READ，使用对应策略的 `pull-host` 计划按上方单臂命令逐项跑，保留实际生效配置。`sweep` 按真实 miss 核对是否读到新增行，未命中新增行时补 `tiny` 的 window 回读。单个失败先记录、定位、修复并换标签复验，继续独立项。

```bash
for w in group bound both-bound both-batch both-pipe both-concurrent; do
  WRITE_POLICY="$w" fusion_trial "write-$w" pull screen "$PRIVATE/sweep.json" queue-native 1 900
done
for w in row batch batch-bound both-nx both-layers close page; do
  WRITE_POLICY="$w" fusion_trial "isolate-$w" pull screen "$PRIVATE/sweep.json" queue-native 1 900
done
```

| 单因素 | 需要确认的操作变化 |
|---|---|
| `group → bound → both-bound` | 分开核对新增行和历史写入的 intent 次数、数据量、确认字节与旧对象读取。权限、摘要、可见性仍成立 |
| `group / bound / both-bound` 分别配 `batch / batch-bound / both-batch` | 多键 API、真实发布组数和实际 RPC 分列。各键部分失败时逐项确认，单独核验是否因能力缺失走了单键 |
| `both-bound → both-nx`、`both-batch → both-layers` | 分离并发提交与历史层分组，不把预填充耗时算到稳态 |
| `both-batch → both-pipe → both-concurrent` | 对照四层整组、每两层一组、再改为两个提交线程，记录暴露等待、步末授权批数、跨层重叠与额外对象 |
| `bound → close`、`page` | 前者隔离异步退役，后者单独报告封页可见性，与逐步提交分表 |

再固定同一写入、授权批量和端口，分别测两种不同的合并。在新进程启动前设置 `DATASYSTEM_ASYNC_RELEASE_BATCH`，检查 SDK 加载路径和退出时 `async_release_summary` 的 tasks、keys、rpc_calls、rpc_keys、retained、fallback、错误与积压。只有真正运行释放逻辑的 SDK 才计入结果。另通过 `make_direct_config` 改变 `GROUP_RETIRE`，核对按 session 合并的 mode 5 次数和实际撤销键数。设备排空前不得回收。无 RPC 减少时保留原配置。

```bash
for n in 0 1 4 16; do
  DATASYSTEM_ASYNC_RELEASE_BATCH="$n" WRITE_POLICY=bound fusion_trial "sdk-release-$n" pull screen "$PRIVATE/sweep.json" queue-native 1 900
done
for group in 0 1; do
  (
    export GROUP_RETIRE="$group"
    make_direct_config "retire-$group"
    WRITE_POLICY=bound fusion_trial "grant-release-$group" pull screen "$PRIVATE/sweep.json" queue-native 1 900
  )
done
```

### 4.2　单独验证 v12 请求私有的远端追加写

**此项有独立的写权限和一致性要求。** 在主线筛选完成后使用独立进程、队列、凭据、命名空间和部署清单。保留原有现场适配时，按 [v12 第 3.1 节](r9-v12-field.md) 把 `AppendOwner / AppendProvider` 接到认证过的现场通道；具备授权和源码时自行完成可行适配、回归和补丁留存。核实 `transfer.pull.append_provider`、非持久化、数据回执、独占写窗和真实排空。先单口同槽读写权限、最近行及随机历史回读、越界拒绝、过期、超时隔离、尾段提交，再双口。WRITE 的零长度 CQE 必须独立验证。无法取得写权限、栅栏或适配时，保存 `BLOCKED` 原因和第 2.1 节的模拟结果，继续其他项。不得用 `provider=datasystem` 的 READ 凭据进行 WRITE。

下列命令只在专项门槛通过后运行。`APP_BASE`、`APP_MANIFEST`、`APP_PULL_HOST`、`APP_PULL_GPU` 必须指向本次独立私有部署，两份覆盖配置按 v12 第 4 节设置 `options.private_decode=true`，不要套用旧任务书的版本或全局变量。沿用第 4 节函数，基线与候选用同一私有 provider，不加入 `--five` 或行缓存。使用新的 `APP_ROOT` 绝对路径。

```bash
(
  : "${APP_ROOT:?}" "${APP_BASE:?}" "${APP_MANIFEST:?}" "${APP_PULL_HOST:?}" "${APP_PULL_GPU:?}"
  CASE_WORK="$PRIVATE"
  export CASE_ROOT="$APP_ROOT" PRIVATE="$APP_ROOT/private" DS_BASE="$APP_BASE" MANIFEST="$APP_MANIFEST"
  export DS_PULL_HOST="$APP_PULL_HOST" DS_PULL_GPU="$APP_PULL_GPU"
  mkdir -m 700 "$CASE_ROOT" "$PRIVATE"
  python3 -B - "$DS_PULL_HOST" "$DS_PULL_GPU" <<'PY'
import json, pathlib, sys
for f in sys.argv[1:]:
    tx = json.loads(pathlib.Path(f).read_bytes())["read_transport"]
    if not tx.get("provider") or tx["provider"] == "datasystem" or tx.get("options", {}).get("private_decode") is not True:
        raise ValueError("independent private append transport required")
PY
  export PRIVATE_APPEND_OK=1
  for w in group append-private append-owner; do
    WRITE_POLICY="$w" APP_CHUNK=5 fusion_trial "private-tiny-$w" pull screen "$CASE_WORK/tiny.json" joined 1 600
    WRITE_POLICY="$w" APP_CHUNK=33 fusion_trial "private-sweep-$w" pull screen "$CASE_WORK/sweep.json" queue-native 1 900
  done
)
```

`tiny` 的每个追加臂应有 4 个请求、64 次逐步 WRITE、32 个批、128 条层行、65,536 B。`append-private` 预期 8 次控制交换，`append-owner` 在 chunk=5 时含 16 次 seal，共 24 次交换，每个请求最后一段只有 1 步。检查 verified_bytes、B 本地确认及释放和逐步无额外同步 RPC 的双端证据。分别报告请求私有可见与封段提交的结果。若存在有效收益，再测 `APP_WORKERS=1/2/4`、`APP_DEPTH=1/2`、`APP_SINGLE=0/1`，保持 WRITE 次序和所有失败隔离条件。

## 5　消融实验和诊断

优先级如下。单项快筛后缩小范围，避免盲目做笛卡尔积。诊断、调参和正式数据分目录。各路径先按相同策略比较，再比较各自经过验证的最佳可部署配置。

| 待检验假设 | 固定项与变量 | 支持或否定的证据 |
|---|---|---|
| 省去本地 RPC 能抵消准入开销 | 同一对象数、同一缺行序列，v13 demand / prepare 与 v15，1、8、32、128、512 步，单次访问和重复前缀分别跑 | 画总时间与步数曲线。列出查询、快照复制、注册、导入、发起、退役。用额外准入与退出成本除以每步节省量估算盈亏平衡点，再实跑交点两侧；若每步无节省，直接报告 |
| 读放大和传输固定成本 | linear、split-kv、C4 探针，64 行页与 16 行页，topk、hot_rows、热点分布、实际 miss 和相邻程度 | 分开计算有用行、去重源、物理传输、后台填充、B 快照和 H2D 字节。检查 C4 选一行仅 576+8 B，页长 37,440 B。分别报告数据面与全生命周期放大 |
| 多口与两级聚合有效 | 单口与双独立口，按设备支持依次改 `CHAIN=1/4/8/16/32`、`SGE=1/2/4/6`、`CQ=1/8/16/32`、`DEPTH=8/16/32`、`STRIPE` 与 `SPIN`；每次调用 make_direct_config 新标签 | 记录每口有效字节和实测流量、WR/post、SGE/WR、CQE/poll、空轮询、尾延迟、CPU 核秒和吞吐。单 WR 源连续，非连续区间用 WR list。逐个核验 CQE，不把批量 poll 当成少发 CQE |
| 批量授权及释放回收 | `ADMIT_KEYS=1/32/128/512`、`GROUP_RETIRE=0/1`，固定授权集与持续新增分组 | 统计每次准备条数、跨请求共享、实际 DS RPC、活跃对象和对齐后逐口注册峰值、释放积压与退出残留。清楚区分前缀重用和每步提交新对象。隔离快照会消耗 B DRAM，分别测页长、短对象和 B 容量压力 |
| CPU 提交与隐藏传输成本 | serial → joined → native → worker、queue-native → queue-worker、cache → overlap → native-overlap、combined → combined-worker。queue-signal 仅限专门探针通过后 | 记录 Indexer 输出、GPU 缺行队列、Python 组批、线程唤醒与排队、原生计划、post/poll、GPU 等待。分别看行命中和整批命中、全冷/全热/冷热并行。RH2D 后台补入 DRAM 要计入 UB 争用 |
| 写回是否取代读取成为主瓶颈 | 固定最优读，group → bound → both-bound → both-batch → both-pipe → both-concurrent，另测 page 与 close | 记录写意图、确认、每步每层新增数据、封页、写后读、回收与层间重叠。逐次可见与封页可见分别比较。v12 私有追加仅按 v12 的独立 provider 和写权限测试，v15 的只读授权不支持 WRITE |

```bash
HISPARSE_REPLAY_GC_TRACE=1 HISPARSE_READ_TIMING=1 fusion_trial trace client screen "$PRIVATE/sweep.json" native 1 1200 --diagnostic --system-interval-ms 100
fusion_trial queue-thread client screen "$PRIVATE/sweep.json" queue-worker 1 900
fusion_trial mapped client screen "$PRIVATE/sweep.json" combined-mapped 1 1200 --five
WRITE_POLICY=page fusion_trial sealed client screen "$PRIVATE/sweep.json" native 1 900
WRITE_POLICY=both-concurrent fusion_trial concurrent client screen "$PRIVATE/sweep.json" native 1 900
```

v11 两个方向需要复核。`GRANULE` 只控制行缓存对齐及重叠搬移粒度，写入分组用第 4.1 节的策略改变。对 `GC_POLICY` 先 A/A 后交错做 `HISPARSE_REPLAY_GC_POLICY=0/2`，记录退出阶段是否补回成本。DS 本地映射曾在 tiny、sweep 上出现相反趋势，两种长度都测 `joined / mapped` 配 `--five`，分别计入映射建立、稳态和撤销。只有第 2.1 节流写通过后才测 `queue-signal / signal-worker`。

对 `trace` 的逐步提交做以下拆解。复现 v11 诊断时另用 `group / combined-mapped / --five`，在诊断子进程内加 `HISPARSE_REPLAY_GC_TRACE=1 HISPARSE_READ_TIMING=1`。用新标签替换 `trace`，对比固定历史与增长窗口的授权和回收。私有追加用 `r9_append_profile`，延迟封页不要套逐步提交分析器。

```bash
for arm in packed pull-host pull-gpu; do
  file="$CASE_ROOT/trace/r1-$arm"
  python3 -B -m onload_tests.r9_step_profile --result "$file.json" --trace "$file.jsonl" > "$PRIVATE/trace-$arm-step.json"
  python3 -B -m onload_tests.r9_gc --result "$file.json" --trace "$file.jsonl" --slow-us 1000 > "$PRIVATE/trace-$arm-gc.json"
  if [[ "$arm" == pull-* ]]; then
    python3 -B -m onload_tests.r9_read_profile --result "$file.json" --trace "$file.jsonl" > "$PRIVATE/trace-$arm-read.json"
  fi
done
```

按 [现场采样指南](r9-v8-observe.md) 给每个主要瓶颈保留至少一个慢批窗口和相同 batch、miss 的正常窗口。检验 v11 提出的释放线程阻塞假设时，关联 SDK 调用、队列深度、Worker 回执、futex 双方和关键路径重叠，再通过合批开关及配对复测确认因果。

1. 把每步、每层、每次请求的时钟按进程对齐。A 侧从 Indexer、命中解析、授权检查、批量提交、CQ、可见性、H2D、attention 到 D2H、提交、退役。B 侧拆锁等待、页尾初始化、分配时预注册、准入领取、按需注册、快照、释放和对象生存期。明确端到端墙钟、后台 CPU 和重叠区间，禁止将多线程耗时直接相加。远端时钟未经校准不能相减。慢批保留前后连续样本和同条件中位批。检查所有路径共同的周期性干扰。
2. 仅对诊断副本叠加探针。先独立 `perf stat -I 1000 -p "$PID" -e task-clock,cycles,instructions,context-switches,cpu-migrations,page-faults,cache-references,cache-misses -- sleep 30`，再用 `perf record -F 199 -g -p "$PID" -o "$PRIVATE/sample.data" -- sleep 20`，`perf report --stdio` 与 `perf annotate --stdio` 对照符号和指令。分别采 A 进程/issuer、两端 Worker，缺事件按 `perf list` 替换。ARM SPE 对照 L1D/LLC、TLB、远端 NUMA 与访问延迟，采样敏感地址仅现场归类，不输出原地址。
3. 用 perf sched、BPF 或独立 ftrace instance 限定本实验 PID/TID 和短窗口，聚合 sched_wakeup → sched_switch、off-CPU、futex wait/wake 双方栈、epoll、收发、缺页和 IRQ。记录 CPU/NUMA/PCIe 亲和性、线程迁移、频率、温度及节流。区分阻塞等待 CQ、条件变量、GPU 同步与被抢占。试验同 NUMA 分核、轮询上限、后台线程绑核和队列深度。结束后恢复原配置。工具缺失列出实际错误及替代证据。
4. CUDA 事件和可用的 Nsight Systems 仅作配对诊断，核实 H2D、kernel、流依赖和实际并行。没有合法 flush 或独立可见性证据时禁止 GPU 验收。按第 2.2 节复查框架与 Graph，框架真实接口、回放、微基准分别标注。要报告 TTFT/TPOT 必须跑真实模型服务；合成回放只报对应阶段或模拟步时延。
5. 将同一到达序列和总请求数用于容量对照。固定 A 可用 DRAM、HBM 和 B 预算，逐级增加上下文、请求数、并发与 batch，包含可行的单请求 10 GiB 级工作集。超出硬件余量先规划、下调并记录限制。对比本机小批排队与池化高并发，画总 KV / batch / 实际 miss / 字节对吞吐、排队、活跃步和尾延迟的曲线。本机无法容纳时记录不可行点，禁用虚构时延和 OOM 冒险。

## 6　独立优化、复测与归档

按“建立基线 → 找证据 → 设计反证 → 改一处并加回归 → 故障验证 → 独立配对复测 → 保留或回滚”持续做多轮。优先处理阻断功能和安全的缺陷，再按稳态与全周期的可节省绝对时间排序。不要只调参数或只生成建议。每轮登记代码版本、假设、影响范围、运行标识、原始数据索引和补丁。失败分支保留证据和最小复现，回退本轮改动。新发现的瓶颈独立重复该流程。直到有证据显示继续修改无收益，或存在明确的设备/资源限制。避免更改上游调度与分布式一致性语义。

- 筛选后先同版本 A/A，再基线和候选各至少五对独立进程 AB/BA 交错，保持相同预热、设备、部署、实际对象位置、输入、写可见性和种子。按整轮配对计算差值、比值、置信区间，报告每组样本量、均值、p50/p95/p99、CV、tokens/s、CPU 核秒、峰值内存、退出残留。正式配对要求稳态每轮至少达到 1,000 个独立批次，不能按同批请求数虚增；CV 超过 5% 先排查噪声。尊重 compare 的 exclusions、EXPLORATORY_ONLY 和诊断标记。低样本明确标注。只接受正确、收益超过噪声且内存、CPU、尾延迟没有不可接受退化的改动。
- 先在重复集做线性六路及独立 split 三路对照。原生 vLLM pinned 只支持对齐线性 KV，双平面测试不可加 --five。冻结部署并干净重建后，才执行最后的保留集命令。用实际胜出策略替换示例默认值。保留集不得用于调参。旧 B WRITE 在授权、配置和设备可用时必须复核 64 WR 用例，区分对齐填充和多传的字节，保留严格校验结果。使用独立配置另跑 `DS_BASE="$DS_WRITE_JSON" fusion_trial legacy full origin "$PRIVATE/repeat.json" native 3 10800 --five`，它共八列，包含旧 sender。禁止在 v15 主验证中依赖旧 sender。

`r9_pair_trials` 需要每目录一个 `origin` 正式轮次、两侧各五个独立目录，每轮每臂各类样本至少 1,000 个。按下面的函数交错运行。先执行 A/A，稳定后在重复集逐项确认候选，最后才在独立保留集跑冻结的基线和候选。`BEST_READ` 必须适合对应矩阵，例如 `combined-mapped` 只用于含本地对照的 `--five`。跨 B 启动配置的比较按同样顺序分别停流、排空、重启、核验来源并手动将十个独立目录传给配对工具，禁止仅修改 A 端标签。对策略、设备、版本或运行身份校验失败的组保留拒绝原因，不修改工具硬凑结论。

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
pair_five aa "$PRIVATE/repeat.json" pull group queue-native group queue-native
```

```bash
: "${BEST_WRITE:?}" "${BEST_READ:?}"
pair_five confirm-write "$PRIVATE/repeat.json" pull group queue-native "$BEST_WRITE" queue-native
pair_five confirm-read "$PRIVATE/repeat.json" client "$BEST_WRITE" queue-native "$BEST_WRITE" "$BEST_READ" --five
fusion_trial split-control client split "$PRIVATE/repeat.json" native 3 10800
```

```bash
pair_five holdout "$PRIVATE/holdout.json" client group queue-native "$BEST_WRITE" "$BEST_READ" --five
```

- 在固定提交的新工作树依次 `git apply --check`、重放已接受补丁、干净重建、核对实际加载版本、重跑正确性与保留集。新旧 SDK 混用应明确拒绝或不启用，禁止降级后混入 v15 结果。B089 及主线分别列通过、失败、未测，记录差异。清理本次命名空间，核对 DS 对象、快照、注册、Jetty/JFC、CUDA 映射和进程资源，保留异常隔离清单。
- 交付首表按 `DS 版本 × 能力 × 端口 × 目标` 列出 `PASS / FAIL / BLOCKED / NOT_RUN`，另列性能是否可判定、证据索引及下一步。至少覆盖 v11 未闭环项、v12 逐步提交与私有追加、v13 两种授权、v14 快照、v15 两种原池模式、框架 Graph。对命中读取、增长写回和全生命周期分别给出主要耗时与受益范围。不要把未跑、跳过、回退、单口或模拟结果填入已通过的硬件列。
- **所有资料留在现场**。交付目录最多 50 个纯文本文件，每个至多 5,000 行，每行至多 16 KiB，禁止二进制、编码包装的日志、原始 perf.data、凭据、地址及拓扑标识。用 UTF-8、行数、行长、文件数、符号链接检查和人工脱敏复核。按索引组织复现命令与脱敏环境、每轮配置与计数、延迟分布、连续慢批及代表性原始行、采样权重与截断规则、性能归因、异常与回收、正负结果、逐库可重放补丁和校验摘要。原始完整材料在私有目录按 run id 和相对索引关联。不要截断补丁破坏重放，超限按可独立验证的改动拆分。最终在会话给出简明结论、可信边界、现场路径及剩余问题。
