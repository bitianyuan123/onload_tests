# R9 现场 Agent 完整任务 · 128 步元数据、精准取数、vLLM 换入与 RH2D 性能迭代

> 本文保留此前基线。当前融合分支已接通主动 READ 换入与后台回填，参见[最新设计与验证边界](r9-pull-design.md)和[当前现场执行任务](r9-pull-field.md)。沿用本文工具时使用新任务固定的提交。

你在独占的双机推理测试环境工作。A 是带 GPU 的计算节点，B 是历史 KV 的远端内存池。请独立完成 R9 的部署、正确性验证、物理路径证明、持续 decode 与生命周期性能分析、多轮代码优化、复测和本地归档。收到本任务即开始处理，不要只输出计划。

首先保留 R5 已验证的构建、网络、GPU 注册和运行配置。以本页固定版本和当前机器探测为准。旧版 R4 的直通诊断平均每源对象约 457 B，等待释放、授权及绑定占比较大。旧数据只用于提出实验假设，必须用本轮同等尾页、缓存、布局、目标和完成条件复核。

优先复用 R5 原会话。R5 仍在运行时只读查看进度，先反馈当前时间花在哪里。R5 完成后，首要任务是用原厂 UMDK 在 B089 和当前主线验证 DS 原生 staged 与 R9 required 两条路径的独立物理口分流、WR list 和 SGE 聚合。先比较端口 0、端口 1、双口小批轮转和双口大批分片，核心方向为 B WRITE。所有变更保留旧基线。A 主动 READ 是独立实验，不能用 B 发起的 READ 作为 A 读取 GPU 的证据。

**按问题选择测试。** 本文是一份可按条件执行的任务手册。按“进度检查 → 固定版本 → 最小正确性与物理口取证 → 纯换入短测 → 多步短测 → 诊断并改一个变量 → 独立配对复测 → 保留集与归档”的顺序推进。第 2 节原生多设备和短测优先，第 4 节按需提前接通真实服务，第 5 节优先用第 2 节的 onload_pair_screen 做正确性与纯读初筛，第 5 节的 128 步用于首次访问与稳态对账，不作正式 p99 排名，五路完整回放只对决选配置执行。第 2 节 READ、bonding 和全网格专项仅在有对应假设或需要兼容对照时运行。第 3 节针对元数据和本地冷读，第 6 节根据瓶颈取样，不要求每个开关展开全部组合。安全、正确性和真实物理路径不可跳过。区分每批每层时延、所有层累计、发布写回、构建和进程启动。现场未完成部分标出原因，不虚报验收。

## 本轮优先回答的三个问题

1. **128 步是否还有同步元数据查询。** 给出准入解析次数、每步每层实际目录批次及键数、A Worker Get、A→B 控制 RPC、B 的授权查找、租约与 SDK 调用。给出首步、2–128 步和失效重查的耗时。目录为零但数据请求非零是允许的结果。无事件源应报缺证。
2. **精准读取能否降低关键路径。** 分开报告唯一源、冷源、计划、物化、CPU 重排、成功 WR、物理端口流量、GPU 目标字节。测同一组输入的整批、分批、分批流水、选区缓存与 RH2D。找出在哪种 payload、命中率和并发下受固定成本、DDR、URMA、PCIe 或 GPU 限制。
3. **单独的 DRAM→HBM 能否追平 vLLM。** 以真实原生算子为基线，分离 GPU 已有计划、CPU 计划上传、已锁页 UVA、普通逐段提交、真实 SDK 入参。用配对区间报告差值和不确定性。没有原生扩展时先修好扩展，仍不可用则注明缺口。

**第一份反馈先交短测。** 不要等全矩阵、模型或长时间 profiling。完成最小物理取证后执行第 2 节 16 步配对、第 5 节一次 128 步同轨迹核对、第 3 节按 trace 查目录，并行准备独立 GPU 算子对照。计时期间隔离其他测量。给出各阶段已用时间和剩余阻塞项。随后自行修改代码、补测试、复测与归档，继续推进，不停下来等用户回复。

## 执行授权和 R5 交接

**在本次任务和独占环境内，唯一需要用户事先确认的动作是重启宿主机。** A、B 任一宿主机都适用。确实必须重启时说明受影响主机、原因、已排除的替代方案、保存点与恢复步骤，取得明确同意才重启。等待时继续所有不依赖重启的工作。停启 DataSystem、现场 provider、容器、进程或用户态服务不属于重启宿主机。

- 如果仍在 R5，先继续完成 R5 测试、优化、保留集复验和归档。新会话先只读检查进程、日志进度、工作区和任务归属，原会话在跑就避免重复启动。保存 R5 提交、脏补丁、构建产物摘要、环境、配置、命令、结论、未决项和恢复方法。在确认 R5 已结束并释放设备前，不切换它的分支，不改其配置、进程、服务或环境，不抢占压测资源。期间可准备隔离目录和阅读资料，自动检查完成状态。交接条件满足后立即进入 R9，不再询问。
- 已授权直接使用现有权限（含可用的 root/sudo）、定位现场参数、拉取源码、建工作树、安装依赖、构建和部署、调整本次环境配置、停启服务、配置 NUMA/IRQ 和 CPU 亲和性、采集 perf/SPE/BPF/ftrace、测试性故障注入、源码修复、重放、回滚、清理本次对象和本地归档。做好可恢复备份并记录改动。没有其他人工确认点。不中途询问“是否继续”“是否切换”“是否执行下一轮”。历史手册若提到等待确认，按本次授权执行。工具或平台硬限制如实记录，尝试允许的替代方法。单项受阻标 BLOCKED，继续能完成的组，最后回查。
- 仅使用合成数据。现场允许从指定仓库 clone/fetch/pull，禁止从现场传出任何文件、日志、数据、补丁、密钥或截图，禁止 push、上传、外部共享或开外网服务。只在现场受控目录保存。不要把配置秘密贴入回复。授权不改变数据边界。
- Xid、未知 DMA 完成、部分提交后失联、迟到写等故障先隔离相关连接、源租约、目的 GPU 区间及注册，按现场程序排空并确认，再恢复。不能确认时停止受影响路径，继续不依赖它的测试。不能依靠超时后盲目复用地址来完成验收。

### R5 在跑时只读观察

[时间与历史数据说明](r9-fast-field.md)。原版 R5 五套 origin 若全部执行，校验加三轮就有 52 个进程、266,240 个批层。R4 有一次 staged 批层 p50 为 7.148 ms，而累计写回达 731.90 s。不要把历史数据套作当前 R5 结论。

自动定位已有 onload_tests 仓库并设置 `ONLOAD_REPO`，`R5_JOB_DIR` 指向现有运行目录。以下用隔离的两文件快照，已有同版本工作树可直接执行最后一行。参数是已生成 `plan.json` 的 R5 或 R9 运行目录，不能指向含密钥的站点配置目录。不会导入 SDK、加载 GPU 或停止原任务。

```bash
(
  set -eu
  : "${ONLOAD_REPO:?}" "${R5_JOB_DIR:?}"
  job=$(realpath "$R5_JOB_DIR")
  src=$(realpath "$ONLOAD_REPO")
  remote=${REMOTE:-bty}
  git -C "$src" remote get-url "$remote" >/dev/null 2>&1 || remote=origin
  git -C "$src" fetch --no-tags "$remote" refs/heads/codex/hisparse-r9-compat
  snapshot=$(mktemp -d)
  git -C "$src" archive a882e0c2ff9f5a4680a1d862aaf36721509c4fe3 onload_tests/__init__.py onload_tests/field_budget.py | tar -x -C "$snapshot"
  cd "$snapshot"
  python3 -B -S -m onload_tests.field_budget "$job"
)
```

输出包含已完成进程数、各阶段累计量、每个作业的批层下界和待测数。`committed_over_new_kv` 为已提交对象字节除以新写 KV 字节，末尾未封页时可能小于 1。按同一路径已完成的 `replay.wall_s` 中位数乘待测作业数粗估，`unpriced_jobs` 单列没有历史时长的作业。进行中的进程按整次待测估计，不含启动、卸载与构建；文件缺失或写入中时不计完成。只用于判断还要跑多少，正式验收仍用同版本 compare。若要判断当前作业有无进展，核对现有进程、Worker 计数和日志时间，不能根据没有新结果 JSON 就杀掉进程。

原 R5 会话可在**下一次未启动的探索轮**使用下列等价短任务，保留已完成结果和已约定的正式验收。沿用 R5 的 `PRIVATE`、`run_matched_r5` 与匹配的 B 端策略。不要在 R5 工作树替换文件或热切换驱动。

```bash
printf '%s\n' '{"requests":4,"max_active":4,"batch_size":4,"steps":20,"layers":4,"context_rows":512,"cache_warmup_steps":4,"seed":42601,"decode_writeback":true}' >"$PRIVATE/screen-r5.json"
run_matched_r5 screen-auto "$PRIVATE/p2.json" --case origin --rounds 1 --workload "$PRIVATE/screen-r5.json"
```

上述计划以 R5 `5f597e2` 的生成器核对过。旧版会输出小样本 p99，忽略它，只看 p50、计数和明显退化。保留现有 R5 服务，在双方通过安全排空并完成交接后再投入 R9。

## 一、固定代码和部署

先读 [读路径总览](r9-decode-read.md)、[Worker 路由语义](r9-worker-read.md)、[原生多设备架构与接口](r9-native-rails.md)、[短测](r9-fast-field.md)。按需查看 [B089 移植与独立口](r9-b089-bond.md)、[两级聚合与源码证据](r9-urma-aggregation.md)、[双向操作、元数据与验收边界](r9-direct-read-design.md)、[租约设计与开发机实测](r9-leases.md)、[UB/URMA 和 RH2D 重建](rh2d-environment.md)、[B089](urma-b089.md)、[多口实测](rh2d-multirail-field.md)、[原生多区间](r8-datasystem-native.md)、[精确寻址](r9-exact-reads.md)、[回放](rh2d-residency-field.md)、[归档](field-archive.md)。旧手册只取构建、硬件和工具细节，**提交、范围和授权以本页为准**。不要套用 hisparse-lab 的地址、默认关闭 URMA 的脚本或旧分支版本。

在两机查找既有 clone，缺失时从 `git@github.com:bitianyuan123/onload_tests.git`、`git@github.com:bitianyuan123/yuanrong-datasystem.git`、`git@github.com:bitianyuan123/vllm.git` 拉取。按实际路径设置 `ONLOAD_REPO DS_REPO VLLM_REPO`，都指向仓库根。`RUN_ROOT` 取新的绝对路径，`REMOTE` 默认 bty，clone 默认为 origin 时自行修正。以下命令按阶段执行，失败时保存上下文、诊断并继续，不能因 shell 退出而结束任务。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REPO:?}" "${DS_REPO:?}" "${RUN_ROOT:?}"
mkdir -m 700 "$RUN_ROOT"
export OUT="$RUN_ROOT/evidence"
mkdir "$OUT"
branch=codex/hisparse-r9-compat
h9=a882e0c2ff9f5a4680a1d862aaf36721509c4fe3
v9=dc04679cddbfe6b9966956670a22ed2f51adc46f
flavor=${DS_FLAVOR:-b089}
case "$flavor" in
  b089) d9=c8e485d45282019ddfc5eb6a2ad67db232015e62 ;;
  mainline) d9=390680a4c6d2e4dcce241960dd84578d21b8b90b ;;
  *) exit 2 ;;
esac
r9_checkout() {
  local src=$1 ref=$2 sha=$3 dest=$4 remote=${REMOTE:-bty}
  git -C "$src" remote get-url "$remote" >/dev/null 2>&1 || remote=origin
  git -C "$src" fetch --no-tags "$remote" "refs/heads/$ref"
  git -C "$src" merge-base --is-ancestor "$sha" FETCH_HEAD
  git -C "$src" worktree add --detach "$dest" "$sha"
  test "$(git -C "$dest" rev-parse HEAD)" = "$sha"
}
r9_checkout "$ONLOAD_REPO" "$branch" "$h9" "$RUN_ROOT/onload"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
r9_checkout "$DS_REPO" "$branch-$flavor" "$d9" "$RUN_ROOT/ds"
if [[ -n "${VLLM_REPO:-}" ]]; then
  r9_checkout "$VLLM_REPO" "$branch" "$v9" "$RUN_ROOT/vllm"
fi
cd "$RUN_ROOT/onload"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

本轮 `GetParam` 增加内部字段，两版均需配套重建并核实 SDK、pybind、客户端动态库及 Worker，不能混用旧二进制。先独立运行 DS 的 `tests/python/test_kv_cache_client.py::TestReadIntervalBatches`，再在专用测试实例运行 `TestKVClientMethods::test_hisparse_exact_packed_memory`，核实单段、混合多段、旧接口对照。检查设备探针指向的实际库，不在正在执行的 R5 实例上换库。

代码固定到上述 SHA，随后的文档提交由 `git archive` 单独提取到 `$RUN_ROOT/docs/compat`，避免读到旧 prompt。先复用现场已跑通的 openEuler、UB 驱动、UMDK、CUDA 和 GPU 驱动。B089 为优先验收版本，主线在独立目录用 `DS_FLAVOR=mainline` 重复，禁止混装 SDK、原生绑定、Worker 和 master。用实际进程加载路径和摘要核对版本。保留 R5 原始状态及其最佳配置作为独立参照，R9 同版内部先做开关消融，避免把升级整体收益归给单项优化。

在 A、B 现场建立独立私有配置，按现有服务自动发现变量。`A_ID B_ID` 是实际 Worker ID。`DS_BASE` 使用 local=A、owner=B、durable=false、足够大窗口和独立 namespace，保留 multirail 参数，无 host_cache，不锁定 owner ID、完整性、读策略和 packed 参数，由矩阵按路径注入。`DS_STAGED` 和 `DS_REQUIRED` 为相同拓扑的专用配置，分别固定 staged 与 required。`DS_LOCAL` 为 local=owner=A。`DS_B_LOCAL` 为 local=owner=B。配置中不要遗留错误的 expected_owner_id。`MANIFEST EVIDENCE_KEY` 按 `onload_tests/replay_evidence.py` 的真实部署字段生成，配对组使用同一密钥并留在现场。每组另记 B 服务配置和运行实例的摘要。

```bash
python3 -B - <<'PY'
import hisparse_onload, yr.datasystem.hisparse as sdk
print(hisparse_onload.__file__, sdk.__file__)
for key in ("acquire_scoped_sparse_reads", "shares_read_session", "acquire_cached_read_guard"):
    assert hasattr(sdk.HiSparseStore, key), key
PY
python3 -B -m pytest -q -rs onload_tests/test_r9_*.py \
  onload_tests/test_{hbm_pair_probe,staged_pipeline,owner_gather,owner_metadata,owner_handles,owner_handle_table,owner_read_exports,owner_priming,registered_transport,portable_onload_probe,residency_extensions,residency_matrix,residency_matched}.py
```

先重新构建含 READ、向量提交和原生探针的库。`URMA_INCLUDE_DIR` 与 `URMA_LIBRARY` 指向本次实际使用的配套头文件目录和 liburma 文件。检查依赖解析与动态加载路径，禁止使用测试桩冒充真机。

```bash
test -r "$URMA_INCLUDE_DIR/urma_api.h"
test -r "$URMA_LIBRARY"
cmake -S hisparse_onload/native -B "$RUN_ROOT/urma-native" \
  -DHISPARSE_WITH_URMA=ON -DBUILD_TESTING=OFF \
  -DURMA_INCLUDE_DIR="$URMA_INCLUDE_DIR" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build "$RUN_ROOT/urma-native" --target hisparse_urma_writes -j2
export R9_URMA_LIB="$RUN_ROOT/urma-native/libhisparse_urma_writes.so"
for symbol in post_read_chain post_chain post_vector_chain post_read_vector_chain post_probe poll_many validate_bindings validate_routed_bindings; do
  nm -D --defined-only "$R9_URMA_LIB" | grep -E " hso_urma_${symbol}$"
done
HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE_DIR" python3 -B -m pytest -q -rs \
  onload_tests/test_urma_post_probe.py onload_tests/test_urma_owner.py onload_tests/test_r9_aggregation_sweep.py \
  onload_tests/test_urma_read_queue.py onload_tests/test_urma_pull.py \
  onload_tests/test_owner_read_exports.py onload_tests/test_r9_read_probe.py
```

## 二、先证明传输与对象位置

1. 确认绑定设备、EID、物理口与 bond 的对应关系、A/B NUMA、IRQ、PCIe 实际速率和位宽、GPU 分配类型、URMA 与 CUDA 注册、内存和锁页限额。记录冷读前后 A/B 的对象位置，进程实际加载的 liburma 和设备 provider，Worker 传输日志及端口基线。分别验证本机 DS、B 独有冷源、A Worker 已缓存、进程内租约命中。配置开关、设备枚举和 SDK 物化字节都不能单独证明 URMA。
2. R5 可能只有单对象回调。先复用已验收的 GPU 导出/导入和可见性方案，在单口上核验主存写、GPU 子区间写、稀疏写。再测独立双 UDMA，同口双连接和可用 bond 留作专项。双口可用时按手册设置 `DUAL_CONFIG RAIL_0 RAIL_1 RX_0 RX_1 COUNTER_UNIT_BYTES`。不具备双口时继续已通过的单口组。

```bash
probe=(--config "$DUAL_CONFIG" --out "$OUT/rails" --owner-id "$B_ID" --consumer-id "$A_ID"
       --run-id "$(python3 -c 'import uuid;print(uuid.uuid4().hex)')"
       --rail "$RAIL_0" --rail "$RAIL_1" --traffic-counter "$RX_0" --traffic-counter "$RX_1"
       --counter-unit-bytes "$COUNTER_UNIT_BYTES" --message-bytes 8388608 --total-depth 2)
python3 -B -m onload_tests.rail_probe_campaign plan "${probe[@]}"
python3 -B -m onload_tests.rail_probe_campaign run "${probe[@]}"
```

每个物理口按同一时窗记录 B TX/A RX、成功 WR/SGE、CQE、有效字节、目标不重叠并集和哨兵。required 必须证明目标是实际 GPU 分配、消费流可见，A 无数据面中转、无隐式 H2D、无 staged 回退。校验读回另计。软件同时在途与两口物理同时传输分别举证。原生路径若存在 UB.MEM 变体单列，不把它当作 URMA 必需条件。

3. 在 A 验原生精确区间读。两对象六段应返回 86 B，单键 259 段应返回 259 B 并按上限拆成两次请求。检查 A 未新增整页副本，另跑完整校验和整读正对照。实际值不符先查加载版本、拓扑、旧对象和回退。

```bash
HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 \
python3 -B -m onload_tests.exact_interval_probe --config "$DS_STAGED" \
  --owner-id "$B_ID" --consumer-id "$A_ID" --output "$OUT/exact-native.json"
```

### 原生多设备准入与第一轮

这是本轮的必测项。staged 先用 Worker 基线测量，required 另完成第 4 节所需的 B 服务部署。先确保小规模检查和真实路径准入通过，128 步确认组留给决选。后面的 READ、bonding、队列参数大矩阵和系统剖析是按证据调用的专项，不能挡住主路径首轮结果。

**Worker 原生 staged。** 先用已安装的原厂 UMDK，不部署 bonding 补丁。A、B 分别核对实际物理设备、EID 索引、对端可达性与 NUMA。按相同下标配对，设备名不要求两端相同。两版重新生成 protobuf、构建并安装匹配的 Worker 与 SDK。B089 显式设备 Worker 不单独打开 ubagg，保留默认客户端行为。主线可用 `-DBUILD_WITH_URMA=ON -DDS_URMA_PHYSICAL_ONLY=ON`，检查进程映射和实际依赖。现场使用的启动器若过滤参数或环境变量，修改本轮私有启动配置并记录差异。

以下是每台机器各自的 Worker 启动片段，`PORT0 / PORT1` 填实际的 `设备:EID索引`。先逐个单口，再双口。把已有的 Worker 启动命令及参数放在 `r9_worker` 的参数中，或将等价环境和 flags 注入原服务，去掉重复项。每次先排空、重启对应实例、确认已建连和对象位置。不要把这些环境导出到所有服务。

```bash
r9_worker() (
  set -eu
  : "${DEVICE_LIST:?}" "${STRIPE:?}" "${CHAIN:?}" "${SGE:?}"
  export DS_HISPARSE_UDMA_RAILS="$DEVICE_LIST"
  first=${DEVICE_LIST%%,*}
  export DS_UB_DEV_NAME="${first%:*}" DS_UB_DEV_EID="${first##*:}"
  exec "$@" --urma_register_whole_arena=true --hisparse_packed_stripe_bytes="$STRIPE" \
    --hisparse_packed_sge="$SGE" --hisparse_packed_chain="$CHAIN" --hisparse_packed_merge=2
)
# 单独 0、单独 1、双口轮转、强制分片、默认阈值。每次选一行，A/B 配套切换
# DEVICE_LIST=$PORT0 STRIPE=8192 CHAIN=8 SGE=4 r9_worker "${WORKER_CMD[@]}"
# DEVICE_LIST=$PORT1 STRIPE=8192 CHAIN=8 SGE=4 r9_worker "${WORKER_CMD[@]}"
# DEVICE_LIST=$PORT0,$PORT1 STRIPE=65536 CHAIN=8 SGE=4 r9_worker "${WORKER_CMD[@]}"
# DEVICE_LIST=$PORT0,$PORT1 STRIPE=1 CHAIN=4 SGE=4 r9_worker "${WORKER_CMD[@]}"
# DEVICE_LIST=$PORT0,$PORT1 STRIPE=8192 CHAIN=4 SGE=4 r9_worker "${WORKER_CMD[@]}"
```

- 上面链长用于同一批总深度的初筛，另做等每口链长对照。轮转对照的阈值须大于本次实际最大批量。不要把端口数乘以每口额度后的资源增长归为纯分流收益。核对每口能支持的 SGE、实际 WQE、注册与轮询线程数，记录 CPU、NUMA 和总内存预算。预热后观察 P50、有效字节和两端 CPU，比较每种设备配置的短测。先查哪个批次确实跨口，再看吞吐。
- 诊断时按第 3 节目录探针启用日志，`RAILS=1` 或 `2` 并显式传 `scan --rails "$RAILS"`。探针单批最多 4 × 584 B，默认 8192 只触发小批轮转。必须再测阈值 1，并以更大的 C4 批验证真实条带。核对 `rail_0_bytes,rail_1_bytes,rail_0_posts,rail_1_posts,single_rail_batches,striped_batches,stripe_bytes`，逐口对上 B TX、A RX 和完成。在独立合成窗口测试错配、重复 EID、失效代次、缺次路、部分提交、乱序、断链与超时。已知不能确认完成时隔离，禁止假装单口成功。
- 远端数据每口仅写自己的目标区间。核对首握手默认 arena 已注册、B 固定同一批对象、无额外整页读、无 TCP 数据回退、A 无全量缓存。原生 staged 的 A 端仍有 SDK 和 H2D 成本，独立记录。普通 DS Get、通用设备 pipeline 和 R9 的 RH2D 是不同路径。

**RH2D required。** 先用能工作的单口 B WRITE 复测，再验第二口和双口 GPU，确认两套独立真实 CQ 和授权、同一个 GPU 窗口及各自不重叠的目标字节。按[多口设计](r9-native-rails.md)给 A 的 `rh2d_multirail` 配 `device_gather_limit=32, batch_routing="contiguous", stripe_threshold_bytes=8192, owner_aggregation={"mode":"vector"}`，B 使用同序口和同一聚合签名。单因素比较现有 `register_vector`、只绑定实际源的 `register_routed_vector(views_by_rail, descriptor, *, rails)`、再开启 `OwnerGatherService(...,interleave_chains=True)`。B 服务的阈值由 A 路由体现，不给构造器传阈值。重编带 `hso_urma_validate_routed_bindings` 的原生库。若缺注册回调，沿用现场已验收的导入、池授权、撤权与排空实现，在私有工作树补全并测试。精确核对各口只读 VA、长度、顺序、目标与 Jetty，禁止伪造绑定或共享 CQ。用 `OwnerQueueStats.snapshot()` 确认 `vector_bindings,routed_groups`，检查 pack、vector 与跨口共享源负测。回调确实不可用时保留旧 vector 和可测子集并注明缺项。

**短测执行顺序。** `LABEL` 填本次唯一的安全标签，`RAILS` 填实际口数。部署、正确性和编译单列，不在单次性能预算中。单个变量变化只执行对应探针，缺少站点微基准工厂时继续真实 Worker 和回放。`set -e` 下逐条捕获命令返回码，包括 75/77。独立运行后面片段时先新建 `FAST`、重设 `END`，不要复用旧结果。首次报告一律给用户阶段耗时、已完成和未完成项，随后继续自主工作，不等待答复。

#### 只验证传输与换入

**只想比较 onload 时先执行这一条。** 在两种路径分别通过小规模字节、授权与物理设备准入后，设置本轮唯一的 `LABEL`。A 和 B 都使用 exact + standard，关闭源租约缓存和选区缓存，B 保留对应 v4 聚合配置。窗口及 owner 固定一致，确认 A 走 DS 原生 packed、required 走 owner 直写。使用新的输出目录，若要只看单一路径，直接运行 `portable_onload_probe`，不生成配对结论。

```bash
FAST="$OUT/short-$LABEL"
mkdir -m 700 "$FAST"
END=$(( $(date +%s) + 240 ))
(
  export HISPARSE_INTEGRITY_MODE=1 HISPARSE_READ_POLICY=3 HISPARSE_PACKED_INTERVALS=1
  export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 HISPARSE_DIRECT_DEPTH=1
  unset HISPARSE_STAGED_CACHE_BYTES HISPARSE_STAGED_LEASE_BYTES HISPARSE_STAGED_RANGE_CACHE_BYTES
  unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
  python3 -B -m onload_tests.onload_pair_screen --staged "$DS_STAGED" --required "$DS_REQUIRED" \
    --out "$FAST/gather" --warmup 2 --steps 16 --seed 917 --budget-seconds 45 --deadline-unix "$END"
)
```

每条路径单独启动一次，发布和准入各一次，预热 2 次，再测 16 次混合访问。每次 4 个源对象、两份逻辑引用、3 行/引用、每行 576 B，需 9,216 B 去重源，写 13,824 B 目标。每步校验输出与保护区，末尾验证全命中不提交和清理。`summary.json` 仅在两边均通过且逻辑字节、轨迹、输出摘要一致时生成。`arms.*.all.wall_ns_p50` 从 gather 到 CUDA 同步完成，排除校验读回与发布回收。`call_ns_p50` 到调用返回，`thread_cpu_ns_p50` 只含调用线程。`required_over_staged_p50` 小于 1 表示本组直写更快，另看 hot/cold 子集。hot 和 cold 是轨迹类别，实际命中按计数。此命令没有逐层 attention 和增量写回。两个原始输出仅用于诊断，小样本 p99 不参与排名。改用 `--reverse` 和全新目录复测启动顺序。若只关心读路径，下一步只针对瓶颈执行以下相关组。


1. 对于**原生 DataSystem staged**，用一次进程做 3 组相同 C4 输入的短测，每组只发布一批私有历史，循环 2 次预热、16 次取数。按 acquire/submit 页数测 2/2、28/2、28/28，固定 28 个对象、108 行、63,072 B。每次均复核 value、scale 及保护区。计时包围 scoped gather，排除发布、读回校验和回收。CPU 目标用于先检查 SDK，CUDA 目标包含数据进入 GPU 的路径。在 B 有效地改变独立口和链表策略，A 端复用相同输入；另核对 B 端链路计数。设置 `--config` 和两个不同的 Worker ID，缺少配置的 CPU fixture 不能当作正式路径。

```bash
# 沿用上面创建的 FAST 和 END，独立执行时先新建目录并设置截止时间
python3 -B -m onload_tests.staged_c4_sweep --study screen --device cuda \
  --config "$DS_STAGED" --consumer-id "$A_ID" --owner-id "$B_ID" \
  --rounds 1 --warmup 2 --iterations 16 --seed 917 \
  --budget-seconds 45 --deadline-unix "$END" --output "$FAST/staged.jsonl"
```

2. 对已接通的 **WRITE 传输会话**，先在主存测 4 个组合，确认同批命中和传输凭证，再按 GPU 准入复现。这里只含 4,672 B 的短轨迹，不能代替原生 Worker 或 GPU 换入验收。配置单口时用 `RAILS=1`，双口用 `RAILS=2`，每次固定总深度 8。在站点工厂完成真实端点配置，不能靠填写设备数量证明双口生效。探针接口见下文 WR list 专项。

```bash
python3 -B -m onload_tests.r9_aggregation_sweep plan --target host --routes write \
  --patterns isolated --layouts compact --strategies zero-copy --rails "$RAILS" \
  --total-depth 8 --lists 1 4 --sges 1 4 --cq-batches 16 --depths 8 \
  --warmup 2 --iterations 16 --rounds 1 --output "$FAST/plan.json"
python3 -B -m onload_tests.r9_aggregation_sweep run --factory site_aggregation:make_probe \
  --plan "$FAST/plan.json" --output "$FAST/transfer.jsonl" --budget-seconds 45 --deadline-unix "$END" &&
python3 -B -m onload_tests.r9_aggregation_sweep summary --plan "$FAST/plan.json" \
  --runs "$FAST/transfer.jsonl" --output "$FAST/transfer-summary.jsonl"
```

短测报告仅比较 p50、WR、SGE、CQ、CPU 和字节计数，原始校验回执保留。实际两个 SQ、CQ、物理口与 GPU 可见性必须由独立证据证明。探针回退、额外复制、未命中真实路径等先查原因，禁止凭短测选择 p99 冠军。

#### 小规模多步 decode

先用原生 staged 与 RH2D 的同一轨迹筛选。每次 4 请求同时活动、20 步、4 层、512 行历史、16 行/页、前 4 步预热；跨过第 16 步封页边界并留下 4 行私有尾页。每进程 80 批层，原 origin 为 5,120，计算量按批层计缩至 1/64。历史页只缩至 1/16，另有启动、CUDA 初始化、注册和回收，墙钟未必同比缩短。双路各跑一次校验和一次计时，共 4 个进程、320 批层。均启用增量写回。

```bash
trial="$FAST/pair"
python3 -B -m onload_tests.r9_lease_matrix exact-batch --pair --tail 8388608 --out "$trial"
# 在 B 独立生成并装载一致的 owner.json，核对实际开关后执行
python3 -B -m onload_tests.residency_matched run --case screen --group strategy --rounds 1 \
  --workload "$trial/workload.json" --policies "$trial/policies.json" \
  --config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID" \
  --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY" \
  --out "$FAST/decode" --budget-seconds 120 --deadline-unix "$END" >"$FAST/decode-review.json"
```

- 计时测试期间禁用额外剖析。将 `screen` 的判断限定为 `EXPLORATORY_ONLY`，检查输出、每层 p50、实际 miss、写回次数、CPU 和数据面计数。出现尾延迟迹象就做独立短诊断。需要更多样本时先加至 8 个请求和 36 步，再决定是否升到完整 origin。
- 单项迭代只跑受影响路径。用 `r9_lease_matrix --only staged` 或 `--only required` 替代 `--pair`，对应运行 `residency_matrix run --arms staged` 或 `--arms required`，去掉 `--group strategy`。未变化的 HBM、pinned 和 DS-local 参考值在同一部署和配置内只做一次，可通过原目录的 compare 重读。记录软件、构建、轨迹、硬件、B 服务状态和时间窗口，不跨 trial 混组或复用旧读租约。怀疑系统漂移时插入 A/A。
- `--budget-seconds` 为本命令软预算。`--deadline-unix` 是同一台机器上若干命令共享的绝对截止时间，按启动时的剩余秒数与本地预算取小值，用单调时钟计时。每完成一个任务，stderr 记录耗时。启动下一任务前，若预算已用完或不足以覆盖本进程同类任务的最大已测时长，输出 `DEFERRED_BUDGET` 并退出 75。首个未知代价的任务和正在运行的作业可能超时。不会强杀进程、撤销在途 DMA 或中断 CQ 排空。预算不足时保留结果，先分析耗时最大的环节，缩小下一轮再用新目录执行。未完成的比较须另做完整配对，不能补拼。
- 决选仅对通过安全、正确性及物理路径检查且有明确改进假设的候选执行。相同策略时另跑 `--group path`。恢复完整校验及正式样本，至少 3 轮且每轮至少 1,000 个稳态批间隔、层、ITL。波动或收益边界不清时增加到 5 轮。冻结配置后做独立保留集和五路对照。10 GiB 容量、故障、诊断和读放大专项分开执行，不放进每个旋钮的优化循环。所有未执行项明确标为待测，并按现场约束合并文本归档。

### 可选专项 · A 主动 READ 与 B WRITE

仅在已有 WRITE 对照、具备授权和恢复条件时开展本专项。先查现场 `RH2D-final-delivery-v2-20261217/10_urma` 的架构第 7 节、使用和排障。历史 WRITE 是 B→A GPU，历史反向 rread 是 B 读取 A GPU 到 B 主存。此次要让 **A 的 Jetty 提交 READ，B 的 DRAM 是远端源，A 是本地目的**。先主存，后 GPU。主存成功不能替代 GPU 成功。测试期间使用独占环境，若用户已经在另一进程验证 A READ，先只读检查其进度、证据和设备占用，复用其有效结果，错开对同一资源的压力测试。

**现场需要实现的部分。** 仓库提供提交、完成、租约、规划与验证，`site_read` 和 `site_write` 是现场适配模块名。沿用已有 provider 的设备枚举、认证、区间授权和 PyCapsule 工厂，缺失部分自行在隔离目录实现并留补丁。独立插件目录加入 PYTHONPATH。不要只运行命令等模块出现。

1. B 先用专属、对齐且只读的合成主存分配验证硬件。A 导入真实远端 Jetty 和源段，禁止 self-import。使用匹配的 EID、UASID、独占发送 JFC，先单口单流单 WR 小区间检查状态、长度和目的内容。`binding.source` 为 B 的导入段，`binding.destination` 为 A 的注册段，`hso_urma_slice` 只覆盖本轮精确边界。`lane.max_write_bytes,max_src_sge` 按当前 READ 的最大长度和本地目的 SGE 填写。使用 `hisparse_onload.urma_binding.v1`。导入权限必须只读，不能附加远端 WRITE 或 ATOMIC。硬件或站点无法隔离时记录阻塞，禁止暴露整个 Worker 池。
2. A 先使用普通注册 DRAM。只有主存、完成长度和硬件撤权验证通过后，才让独立进程尝试将 A 本地目的换成受支持的 GPU 分配。检查现场 non-pin 映射与本地 UDMA 目的支持。普通 pin 作用于 BAR1/MMIO 有宿主机故障风险，严禁尝试。沿用现场允许的映射和驱动，不尝试已知挂死的 WRITE_NOTIFY。无法合法注册、数据不可见、只有远端写能力或只支持主存就记录具体阶段、状态与反证，继续 WRITE 及主存组。不要用 A DRAM 后接 H2D 冒充本地 GPU READ。
3. 真正接入 DataSystem 时，在 B 用 `OwnerMetadata.install/describe` 和 `OwnerReadExports.issue(token, ref, handle=..., registered_bytes=...)` 固定不可变源。只读注册器按[设计](r9-direct-read-design.md)提供授权描述符和 `revoke_and_drain`。按真实注册字节收费，保留 SDK 窗口留白。先在 B 读出一次源并注册。将 `generation, handle, source_bytes, descriptor` 通过已有认证会话发给 A。A 本地检查期限、代次和连接，注册、导入、续约及回收单独计时。未接真实 DS 时只报合成链路通过。
4. 下面是 `site_read.py` 的接线代码。将 `site_provider.open_local_read` 对接真实现场插件。其结果 `p` 必须包含下列成员。`p.registration` 含 `bindings, destination_bytes, wait_activity, confirm_drained, release`。`wait_activity` 必须避免丢唤醒，`confirm_drained` 确认完成及本地数据可见，`wait_reusable` 等待旧消费者，成功返回 None。`release` 仅在排空后清理目的注册、解除导入并协调 B 的 `exports.revoke(generation)`，确认硬件不再可访问后才释放源。超时留住两端和目标区域。`reset(byte)` 和 `snapshot()->bytes` 仅用本机同步清空和校验，禁止回源。`control_counts()` 是累计本地观测，缺项省略，禁止硬编码 0。

```python
import os
from types import SimpleNamespace
from hisparse_onload.urma_read_queue import load_read_library
from hisparse_onload.urma_pull import open_read_session
from site_provider import open_local_read

def make_probe(*, target, source, destination_bytes):
    lib = load_read_library(os.environ["R9_URMA_LIB"])
    p = open_local_read(target=target, source=source, destination_bytes=destination_bytes)
    session = open_read_session(
        p.registration, read_library=lib, source_bytes=len(source), rails=p.rails,
        generation=p.generation, is_live=p.is_live, wait_reusable=p.wait_reusable,
        max_wr_bytes=p.max_read_bytes, max_dst_sge=p.read_sge,
        queue_depth=p.queue_depth, post_chain=p.post_chain,
        cq_batch=p.cq_batch, spin_polls=p.spin_polls,
        stripe_threshold_bytes=p.threshold, timeout_s=p.timeout_s)
    return SimpleNamespace(session=session, target=p.target, generation=p.generation,
                           reset=p.reset, snapshot=p.snapshot,
                           control_counts=getattr(p, "control_counts", None))
```

5. 用同一合成页、初始状态和目的布局接 `site_write:make_probe`。接口相同，仅将传输入口换成 `session.write(spans,generation=...)`，在该调用内执行 A 的授权与控制请求、B 侧 WRITE 和 A 可见性确认。返回 `ReadResult(nbytes,wrs,sges,posts,completions,by_rail)`，取自真实回执与计数差值。`posts` 为批量提交调用数，`by_rail` 仅列有数据的连接及有效字节，`completions` 为每 WR 可核验的完成数。先用逐 WR CQE，当前探针不会把缺失或零长度按已发长度补齐。主存 WRITE 有独立回调时也要比较。
6. 两个模块用 `make_probe(target=...,source=...,destination_bytes=...)`，准备一次后复用。先按下列命令逐项跑通，再做矩阵。函数失败时保存阶段、原生错误和排空状态，在另一安全进程继续可用项。`77` 代表能力缺失，`1` 代表失败，`0` 只代表字节、保护区与回执通过。GPU 先验 B WRITE。各轮使用新标签，不覆盖文件。

```bash
r9_direction() {
  local route=$1 target=$2 pattern=$3 layout=$4 label=$5 n=$6 warm=$7
  local file="$OUT/$label-$route-$target-$pattern-$layout.json" rc=0
  python3 -B -m onload_tests.r9_read_probe \
    --factory "site_${route}:make_probe" --route "$route" --target "$target" \
    --pattern "$pattern" --layout "$layout" --iterations "$n" --warmup "$warm" > "$file" || rc=$?
  printf '%s %s\n' "$rc" "$file"
  return "$rc"
}
r9_direction write host clustered guarded check 32 0 || echo "inspect host WRITE status"
r9_direction read host clustered guarded check 32 0 || echo "inspect host READ status"
r9_direction write gpu clustered guarded check 32 0 || echo "inspect GPU WRITE status"
# 确认本地主存 READ、GPU 注册和隔离条件后单独执行
# r9_direction read gpu clustered guarded check 32 0
```

每臂以 `pattern=linear/clustered/isolated` 和 `layout=guarded/compact` 交叉。每批同一 37440 B 合成页中 8 行、16 段、4672 B，有保护的目的窗口为 5696 B。每组按 `r9_direction read host isolated compact round01 1000 100` 格式调用。按后文配对和留出集要求轮换次序，比较首批与稳态。先将双方锁到单连接、8192 B/WR、4 个本地 SGE 或更低的共同上限，再各自优化 SGE、post_chain、CQ 批量、总在途深度、单口多流/双物理口/bond。所有上限都要按设备实际能力收缩。记录各自最佳参数，区分同配置和各自最优。现场允许时再加入大块、跨层多对象和真实 miss 轨迹。

**证明无稳态 B 软件调用。** 配对的 `output_sha256` 必须相同。`owner_rpc,worker_get,query_meta` 取预热结束到正式轮结束的差，缺失为未知。核对 A 的 READ opcode 和 CQE、B 侧控制服务调用、B 源校验、双端端口计数及 GPU 目标和可见性。静默 B 的应用处理线程但保留授权、租约、安全监控和驱动的独立验证可作补充。不能暂停必须参与保活、完成或回收的线程。另以 CUDA 跟踪及映射证据排除隐式主存中转，读回和清零在传输计时外。`physical_path_verified=false` 由探针固定输出，另写硬件证据结论。此项测的是已绑定会话，不能直接替代持续 decode 的层时延。

**故障和后续。** 测错误 generation、回执错位、撤销后读、区间重叠、短完成、单路错误、断连、在途退出和隔离区回收。危险故障先用注入回调和 CPU mock。只在支持设备级撤权的专属测试段进行真实撤权。若 A READ GPU 实证通过，在现场独立 provider 上串接真实缺行计划，按源授权分组、去重扇出、保留同一步补齐和失败屏蔽，作为独立附加臂测整层 p99。若仅主存可用，另测双注册窗口直入加 H2D。仓库的 `required` 仍指 B WRITE，禁止自动降级、替换或混合统计。


### 可选专项 · B089 bonding 兼容对照

只在需要量化旧部署迁移效果或定位拆链时进入本节。先测原版，保留原始基线。远端仓库在 `compat/umdk-b089` 提供可重放的 B089 补丁、校验、故障测试及私有加载脚本。读[源码、实现边界和开发机计数](r9-b089-bond.md)。硬件可用性、单臂测通和配对验收分别判定。不能因为某个硬件模式失败而结束整个任务。

**准备插件。** 优先找本机按发行包完成准备的 B089 源码，设置 `B089_SRC` 指向其根目录，下面应有 `src/urma`。找不到时按 [B089 版本复原](urma-b089.md) 的第一节，以现场可用的 `src-openeuler/umdk@a3326ec4de8fba5abf6a1aff5e03161e5564c54a` 或匹配的 SRPM 恢复 Source0 和全部 198 个补丁。禁止把上游 25.12.0 标签或新 UMDK 直接当作此基线。校验不符时先定位打包差异，独立重建并复核，禁止跳过校验或强打补丁。若受现场取源限制，保留阻塞记录并继续独立设备和原版组。

```bash
cd "$RUN_ROOT/onload"
export KIT="$PWD/compat/umdk-b089" UBWORK="$RUN_ROOT/ubagg"
mkdir -m 700 "$UBWORK"
bash "$KIT/prepare.sh" "$B089_SRC" "$UBWORK/src"
SANITIZE=1 bash "$KIT/verify.sh" "$UBWORK/src"
cmake -S "$UBWORK/src/src" -B "$UBWORK/build" \
  -DBUILD_ALL=disable -DBUILD_URMA=enable -DUB_AGG=enable \
  -DBUILD_UDMA=disable -DBUILD_DEBUG=off
cmake --build "$UBWORK/build" --target urma_ubagg --parallel 2
export CANDIDATE="$UBWORK/build/urma/lib/urma/bond/liburma_ubagg.so.0"
export STOCK=/usr/lib64/urma/liburma_ubagg.so.0
file -L "$STOCK" "$CANDIDATE"
sha256sum "$STOCK" "$CANDIDATE"
for lib in "$STOCK" "$CANDIDATE"; do
  readelf -d "$lib" | grep -E 'SONAME|NEEDED|RUNPATH|RPATH'
done
python3 -B -m pytest -q onload_tests/test_r9_bond_compare.py \
  onload_tests/test_owner_gather.py onload_tests/test_urma_pull.py \
  onload_tests/test_provider_preflight.py onload_tests/test_rail_plan.py
```

只在独立测试进程或容器挂载新插件，不覆盖系统库，不改宿主默认设备。先确认硬件、驱动、插件版本和设备拓扑一致。`prepare.sh` 创建新的源副本并跑 CPU 模拟，`SANITIZE=1` 缺运行库时记录后补齐，单独报告。若发行版实际路径不同，按进程映射调整 `STOCK` 和 `URMA_STOCK_PLUGIN`。有多个不同插件副本或不能使用私有挂载时，改用隔离容器单文件 bind 并纠正加载路径。DS 可按绝对路径打开插件，不能只设置 LD_LIBRARY_PATH。测试进程必须直接由包装器启动，不能向外部 systemd 发启动请求后假定继承同一挂载。退出前验证全部 WR、注册和租约已排空。

```bash
export URMA_STOCK_PLUGIN="$STOCK"
r9_bond_launch() {
  local lib=$1 sub=$2 sge_slots=$3
  shift 3
  URMA_BOND_RW_BATCH="$sub" URMA_BOND_RW_SGE="$sge_slots" \
    bash "$KIT/run-provider.sh" "$lib" "$@"
}
# 验证私有挂载与还原。以下两条的哈希应分别等于候选和原版
r9_bond_launch "$CANDIDATE" 4 0 sha256sum "$STOCK"
sha256sum "$STOCK"
# 把实际服务或独立探针命令作为后续实参。基线也在全新进程中启动
# r9_bond_launch "$STOCK" 0 0 "$SERVICE" "$@"
# r9_bond_launch "$CANDIDATE" 4 2 "$SERVICE" "$@"
```

A、B 分别在需要用虚拟设备的进程加载匹配版本。B WRITE 的发起端在 B，A READ 在 A，DS staged 的远端 packed 发送在 B Worker。执行前检查每个进程的 `/proc/PID/maps`、`/proc/PID/root` 下插件内容哈希、SONAME、实际环境变量和物理端口归属。若看不到插件、加载了两份、走了 standalone、混合 WR、has_drv_ext 或其他非适用 flag，不能认定新路径生效。以实际的调用栈和下层 WR List 长度验证。

**每个目标独立按下面顺序完成。**

1. 在已验收的主存 WRITE、主存 READ、B→A GPU WRITE、条件允许的 A 主动 READ GPU 和真实 staged、required 回放上，分别测试 `bond-stock`、`bond-list`、`rail-1`、`rail-2`。GPU 单口先做字节和可见性检查，再验双口并发写不重叠区域。链路不合法、GPU 无法经虚拟设备注册等情况按具体路径标记 BLOCKED，继续其余路径。bonding 选择真正多设备 balance；active-backup 只做恢复对照，不能充当双口负载均衡。两条独立 rail 分别绑定不同物理 UDMA/EID、独立 SQ/CQ、相同源版本与受限目标，验证映射和端口计数。两条同一虚拟设备上的连接不能当作独立物理口。
2. 用同一提供方、库和序列对照发行版及移植库关闭开关的结果。然后在上面的原生探针固定 `--segments 96 --segment-bytes 584 --sge 1 --depth 32 --chain 32 --cq-batch 16`。先令 `URMA_BOND_RW_SGE=0`，扫新插件的 `URMA_BOND_RW_BATCH=1,2,4,8,16,32`，每组重启发起进程。每轮期望 96 WR、96 CQE、3 次逻辑 post，无重试且链完整时预计下层分别 96、48、24、12、6、3 次。独立核验真实路径，按实际完成判断。再在合适子链下扫 SGE 缓存 0/1/2/4/8/13，测描述符 malloc/free、队列驻留、锁等待和 CPU 开销，区分描述符预留与单个 WR 实际 SGE 数。超过 2 MiB/Jetty 等限制会绕过缓存。改变 WR 数时相应调整 segments，保证能填满预期链。
3. 独立双口先测相同总在途和总 CPU 预算，后测每口固定资源。WRITE 在 `rh2d_multirail` 设置 `batch_routing="contiguous"`，需同时用 v4 的 `owner_aggregation={"mode":"vector"}` 与正数 `device_gather_limit`。READ 给 `open_read_session` 显式传 `batch_routing="contiguous"`。对照 `legacy`。每组分别设置并记录 `stripe_threshold_bytes=1/2048/8192/65536`。读写入口的历史默认阈值不同，不能依赖默认值。小于阈值时同一个请求可能只使用一口，另做多请求和无 ID 整批轮转。务必补 32 对象、每对象一条 C4 行、总 18,688 B、每 WR 8192 B、4 SGE、连续目的、阈值 8192 B 的真实回放。4,672 B 的单页探针不能替代这组测试。
4. 原生 DS packed Get 可直接使用独立多口。测两种 bonding 时必须清空 `DS_HISPARSE_UDMA_RAILS`，用支持虚拟设备的构建和匹配插件。再用显式单口、双口对照。保持同一 Worker 源、控制协议、窗口与 H2D，按等总在途和等每口链长分别测。外部传输微基准单列。
5. 注入部分提交、乱序、旧 ID 迟到、单口无效、单口错误、重发失败和缺失映射。核实仅接受前缀可有完成，单条重发未带上下一条，全部可归属且无重复成功。未知结果保留源和目标、拒绝新请求，按硬件撤权及排空程序恢复，禁止盲重发。真实断链只在独立测试数据口且已排除管理链路后执行。加测缓存超预算、并发压力及回收后复用。使用专用 Jetty、单 CQ 消费者，禁止在共享业务上下文开启实验开关。

**同配置配对和证据汇总。** 在下文原生与 C4 探针接通后执行。`site_aggregation` 从单独的本地配置读取本节额外参数并记录实际值，保持原 `.aggregation` 字典字段不变。每份文件只比较一个共同配置和工作负载。`bond-list` 每个子链和 SGE 缓存配置各生成一份对照，独立口路由和阈值也不混轮。先分别测候选，再在同一留出集复验。四臂轮换顺序，至少 3 轮、决选 5 轮，每轮不少于 1,000 个有效样本，先跑 A/A。

```bash
python3 -B -m onload_tests.r9_bond_compare --template >"$UBWORK/template.json"
# 在现场将采集结果按模板写入每个 case 的 JSONL，文件名包含策略和阈值
r9_bond_report() {
  python3 -B -m onload_tests.r9_bond_compare \
    --runs "$UBWORK/$1.jsonl" --output "$UBWORK/$1.report.json"
}
```

- 用 `from_sweep(recipe,row,arm=...,phase=...,common_sha256=...,build_sha256=...,batch_routing=...,stripe_threshold_bytes=...,bond_batch=...,bond_sge=...,cpu_a_ns=...,cpu_b_ns=...,ports=...,doorbells=...,retries=...)` 对接本轮 C4 sweep 的 plan 和单行 runs。`common_sha256` 覆盖公共代码、工作负载设置、硬件和 CPU 限额，排除实验变量。`build_sha256` 取实际加载的对应 provider。记录同版本换参数的真实值，只有 `bond-list` 的 bond_batch 为 1–32，其他组两个 bond 字段均为 0。`phase=clean` 记录整窗口去预热的 A/B CPU ns 和每批 p99 ns，禁止附带物理打点。`phase=diag` 用同一配置另跑，可缩短样本但组间对齐。`ports.p0,p1` 分别记录实际 B TX、A RX、归属到该链路的净 payload 和发起端 `lower_posts`。字节统一换算，扣除背景，重试、通知分支与链路计数单列。缺数据保留 null，不能从 API 次数倒填。物理证据缺失或重试时下层收益比留空。分析器不会证明物理路径。发生不一致时保留原始记录并补测，不能改变计数凑齐结论。
- 当下层提交减少但 p99 不变时，优先验证直接 WQE、队列等待、跨芯片访问、单链独占一口及 A/B 控制请求。WR 多时先查选路打断连续性，再查 SGE 限额。CPU 热点在描述符分配时调槽缓存，热点在虚拟 CQ 扫描时对比直接口、每物理口实际返回数和亲和性。先保留通过正确性与独立复验的改动，连续迭代到下一个瓶颈。所有新增临时报告在现场合并后再计入统一归档，不上传。

### 数据面占比高时拆开测试 WR list、SGE、在途深度和 CQ 批量

先按[源码和实验设计](r9-urma-aggregation.md)核对现场实际加载的 provider。目标是回答精准读取时哪些组合可以让热批免同步目录查询、免额外 KV 复制，并且降低持续 decode 的 p99。保留未改动的基线，本轮软件路由对照为 `cca19134e5bd293cee86d4fe1bd7dd6e6d3c6a72`，两级聚合引入前的 R9 为 `585cb3df7144db718a90756d7951412e77ef361b`，旧 DS 见 `0d7f0353c8870fad21423f55273389f60b22f1d4` 和 `adc5e55691079823cca0fc8b9b4f92bd64ba5ce4`。在独立工作树构建与比较，避免混用动态库。

**第一组，固定队深的原生探针。** 自行基于已运行的现场注册器编写 `site_post:open_probe`。WRITE 在 B 发起，READ 在 A 发起。接口为 `open_probe(*,route,target,source,destination_bytes,depth,max_sge,max_wr_bytes)`。建立双机、独占 SQ/JFC、同一绑定及 peer，准备完整的 source 和等长目的区，保留两端内存与注册到结束。返回具备 `route,target,binding,reset(byte),confirm_drained(timeout_s=...),snapshot(),release(),quarantine()` 的对象。`binding` 是 `hisparse_onload.urma_binding.v1` capsule。控制回调成功返回 None，snapshot 返回包含保护区的 bytes。quarantine 必须实际阻止两端复用。`--verified-zero-write` 仅用于已有独立证据且站点返回 `verified_zero_write=True` 的 WRITE，READ 禁用。不能在计时段做每 WR 的 Python 回调或隐式控制 RPC。

下列脚本先跑已确认安全的主存 WRITE。每次更换方向、目的、物理链路、软件版本和轮次用唯一标签，输出保存在临时区。需要更小上限时按实测硬件能力缩减，保留 list=1 和 SGE=1。某臂不安全时停在该臂，隔离和排空后再继续其他臂。

```bash
mkdir -p "$RUN_ROOT/agg"
r9_native_grid() {
  local route=$1 target=$2 label=$3 s l rc
  local file="$RUN_ROOT/agg/$label-$route-$target.jsonl"
  test ! -e "$file" || return 2
  for s in 1 2 4; do
    for l in 1 2 4 8; do
      rc=0
      python3 -B -m onload_tests.urma_post_probe \
        --factory site_post:open_probe --library "$R9_URMA_LIB" \
        --route "$route" --target "$target" --segments 96 --segment-bytes 584 \
        --gap-bytes 64 --depth 8 --sge "$s" --chain "$l" --cq-batch 8 \
        --warmup 100 --iterations 1000 >> "$file" || rc=$?
      if ((rc)); then printf 'stop %s %s sge=%s list=%s rc=%s\n' "$route" "$target" "$s" "$l" "$rc"; return "$rc"; fi
    done
  done
}
r9_native_grid write host physical01
# 各方向通过前述安全门槛后，分别在发起机运行
# r9_native_grid read host physical01
# r9_native_grid write gpu physical01
# r9_native_grid read gpu physical01
```

- 先用 96 × 584 B 隔离变量。`sge=1,chain=1→8` 保持 96 WR、96 CQE/轮，API 调用 96→12。`sge=4,chain=8` 应为 24 WR、24 CQE、3 次调用。核对 `totals`、输出摘要、保护字节和真实 DMA 证据。固定 SGE 与总在途时分离 `submit_ns`、`completion_wait_ns`、`total_ns` 及发起端 CPU。单独列 setup、reset、可见性确认和校验。差值只代表提交后仍需等待和处理的时间。
- 逐步扩展 8、64、576、584、1152、4096 B 和大包。地址对齐、跨 cacheline、冷热缓冲分别测。先固定队深 32，扫 list 1/2/4/8/16/32 与 SGE 1/2/4/5/6/9/13，READ 上限 6，WRITE 上限 13，受 SQ 和实际设备进一步限制。单链 `list × SGE ≤ 256`，每 WR 字节不能超过设备上限。为填满长链将 segments 扩至 416 或 768，确认实际 WR/list。再固定 list 和 SGE，分别扫深度 1/2/4/8/16/32/64 和 CQ 1/8/16/32/64。原生探针要求链长不超过深度。微基准使用独占 CPU 忙轮询，另在业务组比较有限 spin 与等待。
- 物理单口、两个独立物理连接、原版与移植版 bonding 分开。原生探针一次只测一条绑定，多连接用下一组和真实回放。对于 B089 多设备 bonding，检查下层 WR 是否被拆成单发。借助 provider 本地计数、可用的 uprobe 或临时编译打点分别统计逻辑 post、下层 post、每次 WR、普通 SQ 门铃、直接 WQE、延迟分支、WQEBB、CQ poll、空 poll、CQE 和重试。内联 MMIO 无符号时在源码分支统计并留补丁，缺证项写 unknown。对诊断轮做 A/A 扰动测量，正式轮关重探针。严禁用逻辑 post 推断物理门铃或 DMA 次数。

**第二组，同一条 C4 回放轨迹。** 实现 `site_aggregation:make_probe(*,target,source,destination_bytes,aggregation)`。沿用两方向的 session、reset、snapshot 等接口，增加 `.aggregation` 返回实际生效的 `route,strategy,post_chain,max_sge,cq_batch,total_depth,rails,max_wr_bytes`。总深度均分到连接，改变连接数时先固定总深度，另设每连接固定深度的扩展实验。配置不支持时拆分 plan，不要静默钳制、退回其他路径或混用结果。

`control_counts()` 在预热后和结束前读取单调累计的 `owner_rpc,worker_get,query_meta,read_wrs,write_wrs,post_calls,sges,cqes,poll_calls,copy_bytes,fallbacks,payload_bytes`，可加 `doorbells,post_cpu_ns,post_ns,cq_wait_ns,copy_ns,wqe_bytes`。这些数来自真实队列、控制入口和复制点，与会话回执独立核对。READ 将 `stats=OwnerQueueStats()` 传给 `open_read_session`，在本地 `session.queue_stats()` 获取未释放的计数。WRITE 用 B 已释放组统计和分批回执。避免为采样新增热路径 RPC。热批要求 `worker_get=query_meta=fallbacks=0`，READ 另要求 `owner_rpc=0`。WRITE 必须按实际情况保留控制成本。缺少证据先补观测，不伪造 0。若冷查无法消除，改用前述单向探针和后续真实负载报告冷路径，单列未满足的条件。

```bash
r9_agg_sweep() {
  local label=$1 target=$2
  shift 2
  local d="$RUN_ROOT/agg/$label-$target"
  mkdir "$d" || return
  python3 -B -m onload_tests.r9_aggregation_sweep plan --target "$target" \
    --iterations 1000 --warmup 100 --rounds 3 --output "$d/plan.json" "$@" || return
  python3 -B -m onload_tests.r9_aggregation_sweep run --plan "$d/plan.json" \
    --factory site_aggregation:make_probe --output "$d/runs.jsonl" || return
  python3 -B -m onload_tests.r9_aggregation_sweep summary --plan "$d/plan.json" \
    --runs "$d/runs.jsonl" --output "$d/summary.jsonl"
}
r9_agg_sweep hot01 host --routes read write --patterns isolated --layouts compact \
  --strategies zero-copy --rails 1 --total-depth 8 --lists 1 4 8 --sges 1 2 4 \
  --cq-batches 1 8 16 --depths 1 4 8
# 接通 B 的 pack 后单独比较
# r9_agg_sweep copy01 host --routes write --patterns clustered --layouts compact guarded \
#   --strategies zero-copy pack --rails 1 --total-depth 32
```

示例 hot01 有 26 个配置、78 次试验，copy01 有 208 个配置、624 次试验。先完成单方向、单配置的现场接线与核查，再做小矩阵排错，最后覆盖 `linear,clustered,isolated × compact,guarded`。只测已满足条件的臂，单方向也可独立跑。两方向通过后用同一计划配对，WRITE 的 pack 与 vector 成对。A READ 暂无通用 pack 后端。只有 16 段的轨迹可能无法真正填满大链，按实际 `wrs_per_post,sges_per_wr,cqes_per_poll,bytes_per_wr` 判断。每个配置应有相同 payload、目的字节和间隙保护，跨方向与原始 C4 正确性一致。`paired` 的比值小于 1 表示当前臂更快，核对控制组编号和每轮原始值。原生与会话探针都返回 `physical_path_verified=false`，须用独立证据判定物理路径，不能修改探针字段替代证明。

## 三、定位 A、B 各自的本地 Get 与冷批开销

`r9_lease_probe` 只测 CPU 侧真实 SDK。务必传 `--config`，否则是 fixture。以下函数分别在 A 对本地与远端 staged、在 B 对 B 本地源执行。输出保存在各机现场私有目录，所有轮次使用新路径。第一轮 width=4，seed=917，24 步。之后扩大为 2/4/8/16/28/32/64，预算为 0、工作集一半、1 倍与 1.5 倍；宽度必须为偶数，预算最多两倍宽度。分别扫首触和二次准入。

```bash
r9_read_panel() {
  local side=$1 cfg=$2 label=$3 pattern split
  for pattern in mixed repeat shift; do
    for split in split grouped; do
      local opts=()
      if [[ $split = split ]]; then opts+=(--separate-scopes); fi
      python3 -B -m onload_tests.r9_lease_probe --config "$cfg" --side "$side" \
        --policy both --cache-pages 0 4 --pattern "$pattern" --steps 24 --seed 917 --width 4 \
        "${opts[@]}" --output "$OUT/$label-$pattern-$split.jsonl"
    done
  done
  python3 -B -m onload_tests.r9_lease_probe --config "$cfg" --side "$side" --policy exact \
    --rows 2 --pattern shift --steps 24 --width 4 --cache-pages 0 4 --output "$OUT/$label-slide.jsonl"
  if [[ $side = staged ]]; then
    python3 -B -m onload_tests.r9_lease_probe --config "$cfg" --side staged --policy exact \
      --rows 2 --range-union --pattern shift --steps 24 --width 4 --cache-pages 4 \
      --output "$OUT/$label-union.jsonl"
  fi
}
# A
r9_read_panel staged "$DS_LOCAL" local
r9_read_panel staged "$DS_STAGED" remote
# B 的独立 shell 中加载同一个函数后执行下一行
# r9_read_panel owner "$DS_B_LOCAL" owner
```

逐组核对 `status=VERIFIED`、同轨迹输入/输出摘要一致、窗口最终为零、私有键全部回收。mixed 对照的开发机参考值为拆分 96、聚合 24、整页租约 12、精准复用 3 次原生 Get。整页 12/24，精准 21/24 整步全热。shift 单行应能展示选区变化时命中下降。两行滑窗只取差集可能降低物化量却不减少冷调用，必须同时报 `partial_hits, fill_bytes, assemble_ns`。若实际偏离，查真实会话共享、窗口、部分读接口、批量上限、版本和对象位置，不为凑数调整计数。owner 探针没有执行设备 DMA。

在 A 本地和 B 本地分别做 B089 `--ipc shared` / `--ipc exclusive` 交错对照，先跑不带采样的重复轮，再单独跟踪等待。核对 Worker 独占连接活动和客户端实际路径。主线若没有该参数，按其真实 IPC 栈观测，绝不能把配置值当作已启用证明。下面每次只附着本次探针。

```bash
r9_wait_trial() {
  local side=$1 cfg=$2 ipc=$3 label=$4 syscall=futex
  local dest="$OUT/$label" pid i rc=0
  [[ $ipc != exclusive ]] || syscall=recvfrom
  mkdir "$dest"
  python3 -B -m onload_tests.r9_lease_probe --config "$cfg" --side "$side" --policy page \
    --width 4 --steps 1152 --pattern repeat --cache-pages 0 --separate-scopes --ipc "$ipc" \
    --diagnose-dir "$dest/trace" --output "$dest/run.jsonl" &
  pid=$!
  for i in $(seq 1 1200); do
    if [[ -f "$dest/trace/ready" ]] || ! kill -0 "$pid" 2>/dev/null; then break; fi
    sleep 0.05
  done
  if [[ -f "$dest/trace/ready" ]] && kill -0 "$pid" 2>/dev/null; then
    python3 -B -m onload_tests.r9_wait capture --pid "$pid" --duration 1.4 \
      --stack-bytes 16384 --syscall "$syscall" --out "$dest/perf" || rc=$?
  else
    rc=77
  fi
  wait "$pid" || return $?
  if (( rc != 0 )); then return "$rc"; fi
  python3 -B -m onload_tests.r9_wait analyze --capture "$dest/perf" \
    --client "$dest/trace/client.jsonl" --out "$dest/review"
}
# A 执行
r9_wait_trial staged "$DS_LOCAL" shared a-shared
r9_wait_trial staged "$DS_LOCAL" exclusive a-exclusive
# B 执行
# r9_wait_trial owner "$DS_B_LOCAL" shared b-shared
# r9_wait_trial owner "$DS_B_LOCAL" exclusive b-exclusive
```

只用时钟、PID/TID、有效调用窗口、符号和配对完整的系统调用作直接归因。分别报告整轮和采样窗口的 >3 ms 样本分母、等待占比、调度和线程 CPU，核查 dropped/lost、边界截断、首次接收与后续读取。futex 位于 RecvConnReply 只证明线程等待回复，继续下钻到客户端发送/收件、Worker 接收排队、共享内存元数据与引用计数、序列化、唤醒和重新调度。需有同一请求标识或可核实时钟关联才分解跨进程时间。采样工具不可用时自行用对应 tracepoint 和用户态打点补证。

### 同输入拆解与反证实验

第 5 节 128 步 staged 和 required 的 `check-*.json` 生成后，使用下面的审计。要求本组准入 1 次、稳态 0 次 manifest 解析、相同输出及回收，用 `--warmup 0 --seed 917` 保留首触。前缀校验与本节四组 C4 Worker 追踪是不同实验。后者使用私有对象，不计前缀准入。所有诊断轮与干净测速分开。第一次可只完成可用路径，一条路径未通时不要丢掉其他结果。

```bash
python3 -B -m onload_tests.r9_decode_read_audit --reports \
  "$OUT/check-staged.json" "$OUT/check-required.json" > "$OUT/admission-128.jsonl"
```

下列命令各自启动一个独立读者，A 的配置须确认写入 B、读取经过 A、无 host_cache、没有冲突的 profile 设置。配置文件中已显式指定的参数可能优先于环境变量。每组使用不同 `LABEL` 目录，关闭诊断之外的详细日志。先固定单口和 Worker 策略，再按需对优胜者复查双口。短测环境使用原始 UMDK。

```bash
r9_read_arms() (
  set -eu
  local dir="$RUN_ROOT/read-$LABEL"
  mkdir -m 700 "$dir"
  export HISPARSE_INTEGRITY_MODE=1 HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0
  export HISPARSE_PACKED_INTERVALS=1 HISPARSE_BATCH_ACQUIRE=1 HISPARSE_SHARE_RANGES=1
  export HISPARSE_PACKED_SINGLETONS=0 HISPARSE_STAGED_PIPELINE=0 HISPARSE_UVA_MIN_SPANS=0
  unset HISPARSE_STAGED_CACHE_BYTES HISPARSE_STAGED_LEASE_BYTES HISPARSE_STAGED_LEASE_RESERVE_BYTES
  unset HISPARSE_STAGED_RANGE_CACHE_BYTES HISPARSE_STAGED_ACQUIRE_PAGES HISPARSE_STAGED_SUBMIT_PAGES
  unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
  local -a probe=(python3 -B -m onload_tests.portable_onload_probe --config "$DS_STAGED"
    --mode staged --device cuda --seed 917 --warmup 0 --steps 128 --page-rows 64 --row-bytes 576
    --objects 4 --pattern mixed)
  local name
  for name in page exact split pipeline cache; do
    (
      export HISPARSE_READ_POLICY=3
      case "$name" in
        page) export HISPARSE_READ_POLICY=0 ;;
        split|pipeline)
          export HISPARSE_STAGED_ACQUIRE_PAGES=4 HISPARSE_STAGED_SUBMIT_PAGES=4
          if [[ $name == pipeline ]]; then export HISPARSE_STAGED_PIPELINE=1; fi ;;
        cache) export HISPARSE_STAGED_RANGE_CACHE_BYTES=4194304 ;;
      esac
      "${probe[@]}" --fanout 2 --ranges 3 > "$dir/$name.json"
    )
  done
  python3 -B -m onload_tests.r9_decode_read_audit --reports \
    "$dir"/{page,exact,split,pipeline,cache}.json > "$dir/result.jsonl"
  for name in 0 1; do
    HISPARSE_PACKED_SINGLETONS="$name" HISPARSE_READ_POLICY=3 \
      "${probe[@]}" --fanout 1 --ranges 1 > "$dir/single-$name.json"
  done
  python3 -B -m onload_tests.r9_decode_read_audit --reports "$dir"/single-{0,1}.json > "$dir/single.jsonl"
  python3 - "$dir" <<'PY'
from pathlib import Path
import json, sys
def counters(name):
    return json.loads((Path(sys.argv[1]) / (name + ".json")).read_text())["evidence"]
assert counters("pipeline")["transfer"]["read_pipeline_submitted"] > 0
assert not counters("single-0")["sdk"].get("read_packed_singleton_calls")
s = counters("single-1")["sdk"]
assert s["read_packed_singleton_calls"] == s["read_native_calls"] > 0
assert s["read_packed_singleton_keys"] == s["read_native_keys"]
PY
)
r9_read_arms
```

- 五组输出摘要与 [CPU 同输入计数](r9-decode-128.jsonl) 核对。每步源 9,216 B，目标 13,824 B。记录每组启动、准入、取数、释放、回收耗时，按首步与后续分开。工具的 `steps.first` 和 `steps.after_first` 分开记录首个测量步与其余步。诊断时可追加 `--step-output 路径`，在计时段外取计数差，回收后输出 JSONL，每步保留轨迹组、wall、call、thread CPU 和 evidence。缓存容量等瞬时值不能累加。干净复测移除此参数。严禁把 `directory_queries=null` 当零。用独立 Worker 观测判断查表与取数关系。
- `single-0/1` 每键仅一行，以旧 ReadIntervals 和新 packed 显式选择配对。确认 A/B 实际进入对应路径、URMA WR 字节和目录变化。开启时必须配套新客户端。若 native 次数与预期不同，先检查 reader 配置、键类型、拆包和回退。此组目标字节与上面五组不同，不混排。
- `split/pipeline` 固定两批。比较 `read_pipeline_submitted, read_pipeline_service_ns, read_pipeline_wait_ns, read_pipeline_window_retries`、主线程和后台线程合计 CPU、排队和驻留峰值。窗口不足、短读和消费失败必须验证。若对分批串行有益但输给全批，保留全批。缓存要另测低于工作集的 1/32、1/8、1/2 预算和冷启动、滑动、突发热点，按冷源差集、重排字节及 TTL 解释收益。
- required 由 A 的 `rh2d_multirail.gather_plan_cache_spans` 和 B 的 `OwnerGatherService(..., gather_plan_cache_spans=...)` 独立设置。以 0/0 对 4096/4096，有收益再分 4096/0 和 0/4096，固定聚合、预借和在途预算。A 诊断用 `profile=true` 和 `rh2d_multirail.time_control_calls=true`。对固定、滑动和随机缺行逐批读 `device_plan_* / owner_plan_* / device_queue_ns / owner_queue_ns / device_rpc_ns / owner_claim_ns / owner_acquire_ns / owner_bind_ns / owner_transfer_ns / visibility_ns`。旧服务缺字段要重建。几何命中时仍检查撤权、换代、源及目标越界，授权不能复用。参见 [B 端读与写规划](r9-owner-read.md)。
- 把真实单口 0、单口 1、双口的 WR payload 和 post 数对齐到该批的 SGE、CQE、poll 数、通知唤醒、空轮询、每口在途峰值和端口计数。以[计量定义](r9-decode-read.md)统一 U 为唯一源，C 为冷源，P 为计划，M 为实际物化，W 为成功 WR payload，D 为目标字节。用按请求或批分类的直方图，不用均值推断聚合。对相同目的拓扑独立扫描 SGE、链长、CQ batch、并发 1/2/4/8/16、总在途；与本 NUMA 的 DDR、对应包长的 URMA 主存写和 GPU 写基线比较。在增吞吐时同时报告排队 p99。缺硬件 doorbell 证据只能称 post 次数。

### GPU 原生算子单独对照

在 A 核实对应 vLLM 编译扩展并按实际 GPU 架构编译共享库。脚本默认 sm_89。使用独立目录，先测一组，随后覆盖 1/4/16/64/128 个有效片段和不同 batch。100 步只做初筛，决选使用至少 1000 个有效样本、多轮交替与留出种子。

```bash
bash onload_tests/compile_cuda.sh shared "$RUN_ROOT/hbm-native"
export HISPARSE_OPS_LIBRARY="$RUN_ROOT/hbm-native/libhisparse_copy.so"
nm -D --defined-only "$HISPARSE_OPS_LIBRARY" | grep hisparse_gather_uva
python3 -B -m onload_tests.hbm_pair_probe --rows 64 --miss 16 --batch 1 \
  --row-bytes 576 --warmup 10 --steps 100 --seed 917 --output "$OUT/hbm-$LABEL.json"
```

核验五臂逐字节与哨兵。`vllm_device` 用原始 GPU 计划，`vllm_upload` 加上传，`uva_preplanned` 使用已有描述符，`torch_copy` 和 `uva` 包含通用地址规划。分别报告 wall、submit、thread CPU、stream 时间。CUDA event 区间可能包含 CPU 供给不足造成的流空闲，另用短 GPU 时间线判定纯 kernel 时间。退出 77 是能力缺失。真实 DS 路径固定 `HISPARSE_PACK_READS=1 HISPARSE_MAP_HOST=0` 比较 `HISPARSE_UVA_MIN_SPANS=0/4`，报告 `read_uva_batches/spans/selected_bytes/fallbacks`。原生 SDK 裸 SHM 无 CUDA 生命周期证明时必须保留原路，单独测已注册缓存命中，不得把回退当加速。若只在端到端慢，优先分析 CPU 导出、Worker、源准备和同步，避免仅优化 kernel。详见[同输入测试边界](r9-hbm-path.md)。


### 目录查询和数据读取分开验收

在 A 配置 staged 远端单 owner，B 源对象仅在 B，A 无全量副本。为隔离诊断轮开启 `--hisparse_owner_hint_trace=true --v=1`，按 `entries/ways=0/0、4096/1、4096/4` 三组对照，分别设置 Worker 的 `--hisparse_owner_hint_entries` 与 `--hisparse_owner_hint_ways`。关闭时只设 entries=0，扫描器记录 ways=0。各组均设 `--hisparse_owner_hint_ttl_ms=10000`。配置是 Worker 启动参数，每组独立启动与确认。`--slots` 只记录原值。确保同一请求可通过合规的现场内部日志访问方式核对 A access、A INFO 和 B INFO。真实离机传输始终禁止。无法合看时在两侧按 trace 分别聚合后在现场核对，明确缺证项。

```bash
# 每次按当前实际 Worker 配置设置 SLOTS。先 run，等日志落盘后 scan
trace_dir="$RUN_ROOT/packed-$LABEL-$SLOTS-$WAYS"
mkdir -m 700 "$trace_dir"
HISPARSE_STAGED_PIPELINE=0 python3 -B -m onload_tests.r9_packed_trace run --steps 128 --config "$DS_STAGED" \
  --output "$trace_dir/trials.json"
python3 -B -m onload_tests.r9_packed_trace scan \
  --trials "$trace_dir/trials.json" --slots "$SLOTS" --ways "$WAYS" --rails "$RAILS" --details "$trace_dir/detail.jsonl" \
  --a-access "$A_ACCESS" --a-info "$A_INFO" --b-info "$B_INFO" \
  --output "$OUT/packed-$LABEL-$SLOTS-$WAYS.jsonl"
```

按 case/step 保存 A 的 `local_ns, hint_ns, query_ns, route_ns, fetch_ns` 及 B 的 `owner_pin_ns, owner_copy_or_plan_ns, owner_post_wait_ns`。B 的微秒转纳秒后精度仍为微秒。分别列 `after_first_query_keys, after_first_query_ns, directory_batches, data_without_directory_batches`，在未跨 TTL 且路由稳定的 shift 轨迹中核实 2–128 步是否不再查目录。出现额外查询时区分新键、到期、冲突、迁移和错误重试。再主动验证跨 TTL、迁移与旧版本拒绝。日志字段重叠不能直接相加。

与[开发机八组结果](r9-metadata-events.jsonl)逐项对照。关注 `query_keys,worker_get,owner_calls,dma_batches,full_hit_batches`。原记录仅 24 步，本机 shift 的目录键次 96→4，取数仍是 24 批。mixed 的 A 选区命中使取数减至 3 批。真实站点单独核对 `dma_batches` 和硬件流量。刷新、缺日志、多 owner、重复行或跨版本格式变化会使严格扫描失败，保留原始证据并在诊断组定位原因，禁止通过修改预期计数制造通过。诊断开关和详细日志在正式计时前关闭。


### staged 精准读取的 B 端聚合

在 B Worker 上验证启动参数已加载。按 `--hisparse_packed_sge=13 --hisparse_packed_chain=20 --hisparse_packed_merge=0` 先测默认值，再设 merge=1 禁止折叠、merge=2 同一对象严格相邻先合并。实际 SGE 上限按设备下调。扫 SGE 1/2/4/5/6/9/13 和 chain 1/2/4/8/16/20/32，先覆盖单因素，保留最优邻域做交叉。单链总输入段数不超过 256。除单行 C4 外，要有同页连续 value、隔行、跨对象和超过一条链的负载。固定冷门键、目录提示、缓存、H2D 算子和目标窗口，双注册和一次复制分开。短链引入的新同步等待单独计时。

在前述 trace 组改用每臂唯一的目录名。B 开 `--v=1`，验证新字段 `gather_spans,post_calls,posted_wrs,posted_sges,posted_bytes,sge_limit,chain_limit,merge`。每次实际 post 的 WR、SGE 和字节需能与 B 端成功批数、A 端区间及页次闭合。该扫描器只适用于上文每键 584 B、两个区间的固定探针。更大负载按实际区间并集单独核算，加入两机时间线。确认 B 发起 DMA、A 端落点和实际 H2D 源，缺少字段或未走 DMA 不得报为成功。正式轮关闭详细日志。

## 四、接通真实 B 端服务并固定 A/B 参数

`r9_lease_matrix` 生成三份 JSON。`policies.json` 由 A 的矩阵消费，`owner.json` 必须由 B 的现场服务读取，`workload.json` 供回放使用。两机可以本地各自生成同名同参文件，核对摘要。脚本不会远程配置 B。下面示例切换策略前必须换新目录。主实验使用增长模式，静态对照去掉 `--tail`。

```bash
profile=exact-batch
trial="$OUT/settings-$profile"
python3 -B -m onload_tests.r9_lease_matrix "$profile" --out "$trial" \
  --budget 8388608 --reserve 1048576 --width 28 --tail 8388608
sha256sum "$trial"/*.json
export R9_OWNER_JSON="$trial/owner.json"
```

1. R5 的 provider 若只接受单页，在隔离工作树自行实现或补齐批量 `gather_device_batch` 的请求/回执转发、授权绑定、源区间注册和确认可见性。入口见 `hisparse_onload/owner_gather.py`、`registered_transport.py`、`owner_metadata.py` 与 `onload_tests/test_owner_gather.py`。A 使用 `rh2d_provider=multirail`，`rh2d_multirail.device_gather_limit=8` 起步，`HISPARSE_DIRECT_DEPTH=1`。每个独占 CQ 集合配置一个长期服务，禁止每批重建 reader、对象表和 LRU。
2. 下列为 B 端接线示例。将函数嵌入现场 provider，传入真实连接、鉴权函数和上限。每次换组先排空，退出旧会话，在干净环境启动新进程。保证无旧 HISPARSE 策略变量覆盖。由 B 的 `open_reader` 创建指向 B 本地 Worker 的 staged 读会话。私有 scope 从同一 reader 派生，保留各自独立的版本和授权；不得只按 key 伪造请求。R5 的历史 grant 不能直接复用。

```python
import json, os
from pathlib import Path
from hisparse_onload.owner_gather import OwnerGatherService
from hisparse_onload.owner_metadata import OwnerMetadata
from hisparse_onload.urma_owner import open_registered_pool_endpoint
from hisparse_onload.sparse_reads import ReadPolicy

def start_owner(open_reader, limits, claim, rails, transport_limits, registration, *,
                aggregation=None, interleave=False):
    p = json.loads(Path(os.environ["R9_OWNER_JSON"]).read_text())
    os.environ.update(p["env"])
    reader = open_reader(integrity_mode=p["integrity_mode"],
                         packed_intervals=p["env"]["HISPARSE_PACKED_INTERVALS"] == "1")
    table = OwnerMetadata()
    endpoint = open_registered_pool_endpoint(limits, resolve_object=table, **registration)
    service = OwnerGatherService(endpoint, rails, claim=claim, read_policy=ReadPolicy.from_env(),
                                 owner_aggregation=aggregation, interleave_chains=interleave,
                                 integrity_mode=p["integrity_mode"], **transport_limits, **p["service"])
    return reader, table, service
```

3. `registration` 传现场 `register_slices`、`write_library`、`post_chain`、`stats`、按需的 `register_vector` 或 `register_routed_vector` 和已确认的完成参数。v4 传 `aggregation={"mode":"vector"}`，按第 2 节单独控制 `interleave`。先保留旧注册器作为对照，使用新注册器后再开交错。`transport_limits` 提供每 WR 字节上限 `max_wr_bytes`、`max_src_sge`、`queue_depth`、`max_source_bytes` 和与 A 一致的 `batch_limit`。保留已验证的 post_chain、零长度 CQE 约定及目标可见性规程。真实注册、claim 和 release 回调由站点绑定实现。B 只在可信准入或 commit 后 `table.install(scope_id, generation, store, refs, is_live=...)` 或 `table.append(token, refs)`。claim 在 B 本地查出对应的 `grant.owner_scopes`，只能包含该次授权的 token。不得相信客户端提交的对象列表或反序列化本机句柄。不存在可信授权材料时，不能用恒真回调绕过。
4. 必须打通删除前回调。替换旧页前先保证新页已提交并被授权，停用旧版本后执行 `table.discard(token, refs, timeout_s=...)`。结束请求先 `table.revoke(token, timeout_s=...)` 再删私有对象。共享页按最后逻辑引用回收。A 端前缀释放、B 端撤权、未决 CQ、未知释放、私有对象删除需各自有证据。每轮记录 `service.lease_stats()`，包括占用、峰值、active_borrows、releasing_bytes、quarantined_bytes。空闲时测 `service.trim_read_leases(0)`。确保所有请求和传输退出后执行 `service.close()`、`table.close()` 和 SDK 释放。停用服务仅靠进程退出不能证明回收正确。
5. A 的 `HISPARSE_REQUIRE_OWNER_METADATA=1` 和 `HISPARSE_REQUIRE_OWNER_LEASES=1` 是证据校验开关，不能启动 B 端缓存。确认两端完整性、read_policy 签名、协议和作用域一致。未启用短句柄时 strict page 可为 v1，exact 或非 strict 使用 v2，显式短句柄使用 v3。若未走批量 owner 服务、只有历史单对象接口、没有完整授权或没有回执计数，记录该组受阻并继续修复；禁止以旧路径冒充新路径。

### 按顺序对比原身份、短句柄、B 预借

在同一配置下运行 `exact-owner → exact-handles → exact-primed`。后两组都在 A 显式传 `RegisteredRailTransport(endpoint, exporter, owner_handles=replica)`，并将 `HISPARSE_REQUIRE_OWNER_HANDLES=1` 用作证据检查。只设置环境变量不会开启 v3。B 的 `owner.json` 顶层 `prime` 是现场编排开关，不传给构造函数。两端建立连接时协商能力，R5 provider 保持独立。按 [WRITE 接线测试](../../onload_tests/test_owner_gather.py) 完成如下流程。

- B 的 `table.install` 返回本地 token。通过认证的准入消息传 `service.describe(token, refs)` 返回的记录，token 不跨网。A 单会话建立 `OwnerHandleTable(max_entries=...)`，用 `scope=replica.install(request_id,generation,records)` 安装，传输时透传相同的非空 request_id。后续新页 commit 后 B 追加，A 用 `replica.update(request_id,scope,revision,add=...,remove=...)` 按序更新，revision 从 1 开始。旧页退役先停分配，回收必须等待在途、解除导出和归还许可。A 结束用 `replica.revoke(request_id,scope)`，重连整体重新安装。
- 仅 `prime=true` 在 B 从历史访问而非未来答案挑选少量完整热对象，按同一 token 每批至多 64 个调用 `service.prime_read_leases(token,refs)`。另做同预算随机选择的负对照。记录准备时间、物化、校验、注册、接纳、跳过和延迟回收。工作集超过窗口、整页优势不足时允许跳过，不得把零接纳当作已预热。
- 逐组报告完整身份和 v3 的实际线上请求及回执字节、编解码 CPU、`owner_handle_{batches,objects,lookup_ns,queue_ns}`、B `owner_check_ns, owner_resolve_ns, owner_native_calls`、全热批比例与 A→B 控制调用数。编号逻辑字节不能当作 RPC 实测字节。标记元数据命中、Worker 免读、B 控制 RPC 消失三个独立结论。注入过期 scope、跨请求错配、编号调换、缺 delta、撤销竞态，不能产生错误 attention 或错误释放。


### 跨对象聚合与零拷贝对照

1. 需要判断跨对象聚合收益时复现 v1–v3 和热租约基线。然后在 A 的 `rh2d_multirail` 打开 `device_gather_limit`，在 A 该字典和 B 的 `OwnerGatherService` 传同值 `owner_aggregation`。先 `{"mode":"vector"}`，再 `{"mode":"pack","pack_bytes":65536}`，最后 `{"mode":"adaptive","pack_bytes":65536,"min_saved_wrs":2}`。保持 grant、读策略、完整性、scope、短句柄、热预算、输入轨迹和设备限额一致。改变 `post_chain` 在 B endpoint 与原生队列同时生效。按输出观察实际 WR 和打包量，不能仅依赖配置名。
2. 新实现优先按第 2 节验证 routed 回调。旧 vector 对照使用 `open_registered_pool_endpoint(...,register_slices=...,register_vector=...,post_chain=...,cq_batch=...,stats=...)`。手工构造 `DataSystemPoolEndpoint` 则需传 `bind_registered_vector` 并提供对应的已绑定队列组。`register_vector(views,descriptor,rails=...)` 复用相同注册下的多块只读源，返回 `OwnerRegistration`。每个 `bindings[rail]` 是按源顺序排列的 capsule 元组，每个源的 size 必须精确，同一 rail 共享 lane、目的切片指针和 local_jetty_id。pack 则绑定单个工作区切片。核验没有暗中 memcpy 或每批重注册，无法做到时报告成本和适用范围，不能冒充 vector 零拷贝。
3. A READ 的多源实验按对象独立授权并固定注册，传 `source_bytes=(n0,n1,...)` 与 `(source_index,src_offset,dst_offset,nbytes)`。每个 WR 只能读一个远端连续段，list 可跨段。现场对所有对象联合校验代次、到期和撤销，逐项撤权并确认排空。覆盖跨源、跨注册相邻、撤销竞态、错误代次、源或目的越界、部分提交、错误或未知 bad_wr、重复/乱序/迟到 CQE、单路失败、GPU 消费尚未完成。检查隔离和资源回收，绝不消费不完整输出。
4. 依次比较 1、4、16、32、64 个对象，连续/带洞热槽，单个对象多段和多对象单行，固定总 payload 后再固定对象数。记录每批 `owner_original_wrs,owner_vector_wrs,posted_wrs,posted_sges,owner_post_calls,owner_chain_calls,owner_assemble_ns,owner_pack_bytes,owner_packed_batches`。`owner_assemble_ns` 已计入 `owner_acquire_ns`。区分 SDK 物化与校验、工作区复制、A 端 H2D、GPU 重排及新增注册。组合与原始 per-object 对照时不能把跨对象减少的注册和等待全部归到 doorbell。已热、冷取、混合轨迹分别报告。
5. 若 list 降低 CPU 但未改善 p99，查看下层是否拆链、是否失去 direct WQE、是否被 CQ/控制等待遮蔽。若 SGE 生效率低，检查远端连续性、rail 分配、WQEBB 跨档及布局。若 pack 有优势，扫描 4/16/64/256 KiB 预算和节省 1/2/4/8 WR 的门槛，记录实际拷贝 CPU 与驻留，用独立种子验证。若目标有洞，先测无复制的热槽重排或消费索引，任何额外 scatter 必须计时。若冷元数据或授权主导，优化本地句柄、预借或增量更新，不通过放宽撤销、扩大整页缓存或减少完成校验规避。将胜出配置带入后续五路径、容量压力、长尾与留出集复测。

## 五、功能、故障与五路径对比

先验证 `exact-batch`，只有需要归因时追加 page、lease 和 combined。在 exact-batch 的 B 服务与 GPU 注册就绪后执行同轨迹校验。使用两个专用配置，避免在无缓存正对照中继承其他策略。环境变量只影响下方子进程。

```bash
(
  export HISPARSE_INTEGRITY_MODE=1 HISPARSE_READ_POLICY=3 HISPARSE_PACKED_INTERVALS=1
  export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 HISPARSE_DIRECT_DEPTH=1
  unset HISPARSE_STAGED_CACHE_BYTES HISPARSE_STAGED_LEASE_BYTES HISPARSE_STAGED_RANGE_CACHE_BYTES
  unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
  for mode in staged required; do
    file="$DS_STAGED"
    if [[ $mode = required ]]; then file="$DS_REQUIRED"; fi
    python3 -B -m onload_tests.portable_onload_probe --config "$file" --mode "$mode" \
      --device cuda --pattern mixed --seed 917 --objects 4 --fanout 2 --ranges 3 \
      --page-rows 64 --row-bytes 576 --warmup 0 --steps 128 --step-output "$RUN_ROOT/$mode-steps.jsonl" > "$OUT/check-$mode.json"
  done
  python3 - "$OUT" <<'PY'
from pathlib import Path
import sys,json
data = [json.loads((Path(sys.argv[1])/("check-"+k+".json")).read_text()) for k in ("staged","required")]
assert len({d["output_sha256"] for d in data}) == 1
for d in data:
    assert d["all_hit_unchanged"] and d["cleanup"] == "purged"
    assert d["unique_source_bytes"] == 128*9216 and d["selected_bytes"] == 128*13824
    print(d["cold_group_bytes"], d["planned_source_bytes"], d["measured_source_bytes"])
PY
)
```

- 用 vLLM R9 的 `tests/v1/kv_connector/unit/test_hisparse_*.py` 与实际 connector 执行前缀共享、授权撤销和新行写回。覆盖 source/indexer 多角色、连续前缀、共享者取消、最后读者、部分失败重试、私有尾页 CoW、异步封页和读取旧版本。用例与入口见 [框架手册](residency-r9-field.md)，仅取测试部分。验证每步先判 HBM 命中，只补缺行，同步完成后消费。无 miss 时无提交。验证 prefill 一次、decode 每步每层仅新增一行，区分逻辑新增量、读基页、整页封存、发布和回收。不能以重复发布历史冒充持续 decode。
- 在独立合成对象上验证异租户、旧代次、错误 offset/长度、短读、分块损坏、配置错配、重复目标、同一源多扇出、冷热顺序颠倒、窗口不足、trim 与撤权并发、单路失败、部分 post、乱序 CQE、超时迟到、释放未知。检查失败没有污染 HBM 可见映射，没有双释放。标准模式的静默数据错误由独立 oracle 发现，strict 的损坏必须在读取阶段被拒绝。结合真实硬件与可控 mock 分开记录。每次压测后检查 SDK 窗口、已退役条目、未完成 seal、连接、注册、读租约和残留键。
- 保存 R5 最佳配置，在新部署复测同语义基线。R9 使用相同轨迹、布局、种子、写回、完整性、散热、绑核和总资源额度。全 HBM、本地框架原生 pinned、DS-local、远端 staged、远端 required 共五条。staged 双注册、混合缓存、bond、模拟 pinned 等单列。实际 vLLM pinned 依赖已编译原生算子和对齐的线性行。缺失时先自行构建，代理成绩不能改名。

| 生成器 profile | 核验目的 |
|---|---|
| `page-split / page-batch` | strict 全页按 scope 拆分或合并。观察 SDK 调用、冷批宽度和实际物化 |
| `page-copy / page-lease / page-second` | 相对 page-batch，A 比副本、整页租约、二次准入。B 在后两组分别使用首触与二次租约 |
| `page-standard / exact-batch` | 完整性一致时改变读取粒度，保持聚合 |
| `exact-split / exact-batch` | 精确模式冷读聚合，预算为零 |
| `exact-selection / exact-union` | A 单选区副本对差集，B 无缓存，区分物化、重组与 H2D |
| `exact-owner / exact-combined` | 前者只在 B 留源租约。后者 staged 用 A 差集，required 用 B 源租约。两路径分别运行 |
| `exact-handles / exact-primed` | required 以 exact-owner 为基线，先压缩身份，再在 B 预算内预借整页，保持相同的精确 WR |
| `exact-strict` | 256 B 验证块对照。检查实际索引、校验覆盖、额外元数据和对齐放大 |

以同一路径跨 profile 的配对结果判断单项收益。`--group strategy` 接受不同策略，不能直接归因传输介质。纯路径对照另用 `residency_matched --group path` 的相同策略，禁用双端缓存与特殊优化，在 B 恢复相同读策略和完整性。只为本轮选中的 profile 重新生成配置并排空切换 B，不能把 A 的 JSON 轮换当成 B 的开关已生效。按 B 导出的运行配置、原生计数和回执验证激活，尤其是读租约开关为零的对照组也要检查。

```bash
r9_five() {
  local settings=$1 case_name=$2 rounds=$3 label=$4
  shift 4
  local args=(--case "$case_name" --five --group strategy --rounds "$rounds"
              --workload "$settings/workload.json" --policies "$settings/policies.json")
  python3 -B -m onload_tests.residency_matched plan "${args[@]}" "$@" > "$OUT/$label-plan.json"
  python3 -B -m onload_tests.residency_matched run "${args[@]}" "$@" \
    --config "$DS_BASE" --consumer-id "$A_ID" --owner-id "$B_ID" \
    --deployment-manifest "$MANIFEST" --evidence-key-file "$EVIDENCE_KEY" \
    --out "$OUT/$label" > "$OUT/$label-review.json"
}
# 以下为决选模板，仅对最终保留方案运行。trial 和 profile 与 B 正在运行的策略一致
r9_five "$trial" smoke 1 "$profile-smoke"
r9_five "$trial" origin 1 "$profile-diag" --diagnostic --system-interval-ms 50
python3 -B -m onload_tests.residency_breakdown --out "$OUT/$profile-diag" > "$OUT/$profile-stages.json"
python3 -B -m onload_tests.replay_diagnose --result "$OUT/$profile-diag/r1-staged.json" \
  --trace "$OUT/$profile-diag/r1-staged.jsonl" --metric itl --limit 10 > "$OUT/$profile-slow.txt"
r9_five "$trial" origin 5 "$profile-clean"
python3 -B -m onload_tests.residency_matched compare --group strategy \
  --out "$OUT/$profile-clean" > "$OUT/$profile-recheck.json"
```

没有 required 或 pinned 时继续用 `onload_tests.residency_matrix plan/run --arms hbm,ds-local,staged` 做子集，按实际可用项增减，使用相同参数并移除 `--five --group strategy`。通过后再补齐正式对比。将诊断、短跑、代理、全热未覆盖冷读、无足够样本和无物理证据的结果单列。`LOGICAL_CHECKS_PASSED` 只能说明逻辑核验，`EXPLORATORY_ONLY` 不能作为正式胜出结论。

## 六、负载、时延和优化闭环

1. **真实访问特征。** 小规模先逐一改变参数，针对交叉点做组合。页 16/64/256 行，连续、padded、head-major、plane-major、split-kv 及独立 C4；FP16/BF16，改变 heads、head_dim、有效载荷和每页选区数。C4 用 `r9_lease_probe` 与 `staged_c4_probe`，后者的 GPU 用法见 [staged 手册](r9-staged-field.md)。多步回放覆盖短长上下文、每层 miss 数、TopK、并发请求、batch、层数、前缀共享率、均匀/热点/滑动/受控访问。固定 HBM 热槽和有效行，分别比低复用、稳定热点、相邻部分重叠和突发换热点。用实际 hit/miss 计数确认命中，不能把零 miss 当成缓存全热。改变 page_rows、层数或并行度时按 `page_bytes × layers × active_requests` 至少预留一轮完整尾页，历史按页对齐。
2. **容量临界点。** 独立限制 A 可用 DRAM，计入进程、Worker、副本、SDK 窗口、锁页、尾页和在途临时区，保留系统空间。先测准入和回收，再逐步扩大至每请求 ≥10 GiB、总 KV 超出 A 预算。先用 `residency_matrix plan --case capacity` 估算，必要时调整形状、请求数和并发。比较同一请求到达流下可驻留的小 batch 本地 pinned 排队执行、DS-local、远端 staged 和 required 更高并发。HBM 或本地装不下时标不可行，另给可比交集。按单请求 KV、总 KV、并行度、工作集/预算、miss 数与 payload 给出 p99、吞吐、排队拐点。禁止用真实 OOM 作为基准。
3. **三种分母。** 分开报告历史构建、一次发布、准入、首步、增量写回、释放与清理的完整生命周期；预热后持续 decode 的每层、每步、请求级 ITL 和有效 tokens/s；纯读阶段的批耗时与 CPU。模型层、attention、流水重叠和写回单列。仅真实模型且有到达、首 token 和逐 token 时间戳时称 TTFT/TPOT。回放给代理值及定义，不能直接从层 p99 相加估算请求 p99。
4. **因果拆解。** 按请求/步/层/批追踪 HBM 判定、规划、查版本、借用、冷读入队/服务、校验、拼装、A→B RPC、授权、绑定、WR/SGE、doorbell、CQE 聚合、可见性、H2D、attention、新行和封页。累计值与关键路径分开，嵌套 RPC 不重复相加。以 `steady_read_staged_cache_{full_hit_batches,batches}` 和 `steady_owner_lease_{full_hit_batches,batches}` 计算 A、B 实际子批全热率。另按同一层所有子批重算整层全热率，缺事件时在现场补打点。报告每批冷键数直方图、零 Get 比例、每冷批实际 Get 次数、合并前后组数、部分命中字节、物化/去重需求、有效 GPU 字节、CPU/行和驻留峰值。B 全热仍付控制 RPC 与设备写，`owner_cached_bytes` 按逻辑页计，`owner_lease_hit_bytes` 是命中视图长度，可因扇出重复累计；物理占用取 B 的 `lease_stats`。结合 B 原生统计判断是否每批都去 Worker。
5. **系统归因。** 双端进程和关键线程分别测 perf stat 的 cycles/instructions、cache miss、context switches、迁核；perf record/report/annotate 定位函数和指令；Arm SPE 聚合访存延迟、数据源、NUMA 和代码归属；BPF/ftrace 采 syscall、sched_wakeup/switch、runqueue、IRQ、futex 与等待。CUDA event 或可用系统时间线区分 CPU 提交、GPU 开始/结束和同步。所有路径的共同周期长尾先与 HBM/no-op、CPU/IRQ 布局、GPU 时钟、后台任务和热降频交叉验证。单独诊断轮记录采样损失和探针扰动；正式轮关闭重探针。
6. **每轮自己优化。** 固定最初基线、当前最佳和独立留出种子。对正式候选先做 A/A，轮换 A/B 与 B/A，样本不足时扩大 requests、steps 和独立批数。短测筛选后的正式候选至少 3 轮，决选 5 轮，每轮稳态层、独立 batch、ITL 各至少 1,000 个有效样本，给逐轮中位数、p95/p99、最大值、配对差、波动和置信区间。检查工具 CV、正确性、物理证据和资源门槛。禁止汇总不同轨迹或把诊断轮混进干净轮。
7. **持续迭代。** 按证据选瓶颈，先写预测与反证条件，再改代码并补回归、故障测试、独立复测。冷调用多就查 scope 共享、窗口拆批与 Worker 排队。物化过高就查区间、校验对齐和选区重用。重组代价高就测试旁路及容量。全热仍慢就看授权、注册、H2D、CQ 等待和提交线程。进一步比较队深、WR/SGE/CQE 聚合、NUMA、唤醒、批量和异步封页。不得削弱授权、校验契约、完成和回收条件换取数字。保留超过噪声且无明显正确性、容量、吞吐、长尾或 CPU 退化的修改，更新当前最佳；否则记录负结果并回滚自己的候选。重新找下一瓶颈，不在首个改进处停止。有效方向穷尽或连续独立复测无法改善时，在干净基线上按顺序重放保留补丁、复测留出集，核验恢复步骤。

## 七、仅在现场归档并汇报

输出结论时先给一张五路径总表，再给三张可核验的表。第一张按首步、后续冷批、全热、过期、迁移拆元数据与控制请求。第二张按布局、miss、口数和路径给 U/C/P/M/W/D、WR/SGE/CQE 与有效带宽。第三张列五种本机算子对照、原生与接入后端到端差异及主要增量来源。每项附版本、轨迹、样本数、物理证据、对照、独立复验、限制及后续动作。附短测耗时分解，注明 R5 在哪一阶段消耗时间。分别指出每条路径保留的开关、适用范围和退化条件。

A、B 和所有实验合并后，**最终交付最多 50 个 UTF-8 纯文本文件，每个最多 5,000 行，每行最多 16 KiB**。中间原始数据只在现场私有临时区。不得归档二进制、perf.data、原始 trace、压缩包、编码二进制、地址、密钥、完整环境、可还原对象、原始业务数据。先用 [field_archive](field-archive.md) 做 plan/build/verify，给本轮探针、补丁和负结果预留文件名额，再核对整个交付目录。不可通过超长行、分目录或多包规避总限制。

保留物理设备基线、补丁摘要，开展 bonding 专项时另留两版插件基线、实际激活证据、两口负载分布、失败隔离和回滚记录。将同类探针汇总为紧凑的 JSONL 或表格，保留每组的 SGE、链长、总深度、CQ 批量、实际 WR/list、SGE/WR、物理下层 post、门铃类型、复制字节、配对收益和反例。READ 和 WRITE 分列发起端、目标、硬件证据、源和目标分布、初始建立和稳态、撤销与异常清理。计入同一份 50 文件限额。至少保留版本与变更摘要、可复现命令、环境和配置差异、覆盖/缺测表、回收证据、物理链路、分组逐轮结果、样本量与分位数、直方图、Top 慢样本及普通随机对照、分段与关键路径、热点函数/指令偏移、SPE 分类、等待和调度栈、丢样与时间关联质量、优化假设/反证/复测、原始输入摘要、干净基线可重放的脱敏文本补丁与撤销顺序。汇报中说明 R5 是否完整保存、两模式和各物理口通过情况、最佳策略的适用区间、内存/回收与性能代价、仍受阻的项及归档核查结果。不要传输任何文件，也不要要求用户手工执行下一轮。
