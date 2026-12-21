# 给现场 Agent 的完整任务　V8 后最后一轮 HiSparse Lab 测试、优化与复验

请优先复用完成 V8 的现场会话。新会话也可以按本文独立执行。V8 已封存，上次的 GPU 通知队列任务未执行，本轮一次覆盖。全程自主完成环境检查、正确性、性能矩阵、诊断、开发、多轮反证、负结果回退和最终留出复测。结束时输出可以支撑阶段性结论的证据。不得把开发机 CPU 结果当成硬件结果。

## 1　目标与边界

两台主机，A 运行 GPU Worker，B 是 DataSystem 固定 owner。长上下文总 KV 超过单机 HBM 甚至 DRAM 时，希望通过有界本地缓存和远端池保留并发能力。这里用固定 Lab HS-083 轨迹回答一个更小的问题。对比 HBM、框架 pinned 原生 COPY、本机 DS 持租、远端 DS arena 及原池单边 READ。重点比较旧 4 B 同步分流、原通知队列、提前发起 READ、原生 C++ 读线程和写回优化。**本轮只测 staged，远端数据经过 A 主存。** 保持原生 vLLM Worker 调用、SM89 FlashInfer、resolver、COPY 和真实选行轨迹。禁止用随机带宽测试代替验收。

仅使用授权隔离环境。只允许经 HTTPS 获取公开源码。**禁止向现场外传输文件、日志、原始采样、补丁、凭据或配置，禁止 push、上传和提 PR。** 原池注册涉及整段权限，仅允许在同信任域的独占 worker 和既有授权范围内验证。没有授权就单列阻塞，继续 local 和 arena。不得降低 mTLS、读权限、完成、释放、校验或超时隔离要求。所有结果和补丁只在现场保留。

优先沿用 V8 已核准且匹配的 kernel、UMDK、驱动、CUDA、Torch、配置和认证。不要 pull 旧工作树、混装两个 DS 客户端、强杀服务、改系统全局配置或重置现场设备。仅使用新的目录、端口、命名空间和本轮自建进程。若设备或权限不足，记为 BLOCKED 或 UNVERIFIED，继续其余独立任务。先在 A、B 各自设置全新私有目录 `PRIVATE` 和本机 Python 绝对路径 `PY`。

```bash
set -euo pipefail
umask 077
test -n "$PRIVATE" && test -x "$PY"
mkdir -p "$PRIVATE"
export GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 DEBUGINFOD_URLS=""
repo=https://github.com/bitianyuan123/onload_tests.git
branch=codex/hisparse-lab-pool-read
base=b9602e791f5eca28beca7d0e2a8910b9cc7cc717
export LAB_ROOT="$PRIVATE/src"
git clone --single-branch --branch "$branch" "$repo" "$PRIVATE/manual"
git -C "$PRIVATE/manual" worktree add --detach "$LAB_ROOT" "$base"
cd "$LAB_ROOT"
test "$(git rev-parse HEAD)" = "$base"
test -z "$(git status --porcelain)"
unset CUDA_LAUNCH_BLOCKING HISPARSE_LAB_GPU_HITS HISPARSE_LAB_KEEP_NEWEST
unset HISPARSE_LAB_GRAPH HISPARSE_LAB_MISS_QUEUE HISPARSE_LAB_GRAPH_BURST
unset HISPARSE_LAB_QUEUE_CPU HISPARSE_LAB_ROW_OVERLAP_MIN HISPARSE_LAB_JOIN_NEWEST
unset HISPARSE_LAB_GC_TRACE HISPARSE_LAB_ROW_FILL HISPARSE_LAB_HYBRID
unset HISPARSE_LAB_WORKER_SLOTS HISPARSE_LAB_FAST_BINDINGS HISPARSE_LAB_WRITE_BASE_BYTES
unset HISPARSE_LAB_QUEUE_EARLY HISPARSE_LAB_QUEUE_NATIVE HISPARSE_LAB_QUEUE_MAX_PARK_NS
unset HISPARSE_LAB_QUEUE_PARK_NS HISPARSE_LAB_QUEUE_SPINS HISPARSE_LAB_QUEUE_TIMEOUT_US
unset HISPARSE_LAB_GC_POLICY HISPARSE_LAB_GPU_BYTES HISPARSE_NATIVE_NX_BATCH
```

从 `$PRIVATE/manual/docs/compat` 读 [V8 复核](lab-v8-review.md)、[本轮设计](lab-v8-next.md)、[GPU 条件图](lab-miss-queue.md)、[本机记录](lab-v8-next-validation.json)、[配对统计](lab-fair-timing.md)。代码工作树固定到上面 SHA。环境恢复只参考 [部署](lab-row-cache-field-v7.md) 第 1–3 节与 [分段原池](lab-v71-field.md) 第 2–3 节。跳过其中历史 clone、基点与矩阵。检查 V8 的版本记录、安装路径、运行库哈希和真实服务进程。

|依赖|HTTPS 与分支|固定版本|
|---|---|---|
|轨迹|https://gitcode.com/weixin_43325008/hisparse-lab.git · feat/hisparse-ds-4090d|45fe4a1ccdae192987f0ef3e867b910e5b80cce5|
|vLLM|https://github.com/bitianyuan123/vllm.git · codex/hisparse-r9-compat|31c9d6cc8950172e767c019109c39cbb39944166|
|DataSystem 主组|https://github.com/bitianyuan123/yuanrong-datasystem.git · codex/hisparse-r9-compat-b089|5c50cdd14138aab4a429ae292067805af2327e1b|
|旧版可选独立复核|同一 DS 仓库 · codex/hisparse-pool-read-b089|a6a85130efbbafa4f3455691986e394bf471041f|

优先保持 V8 结束时两端 R9 B089 部署。先核对真实设备、端口、网卡、NUMA 与路由，mTLS、本机 put/get/delete、远端冷 get、对象删除与内存回收。检查 Worker 清单 `35beec236f7289b5615d09d196b71e2244e396a1`、实际加载的 DS Python、client、worker、UMDK 与动态库路径。没有匹配版本就从指定提交独立构建，任何替代版本单列。记录 GPU 链路代际和宽度、时钟、功耗、温度、系统负载和各口基线。配置 `LAB VLLM DS_BASE A_ID B_ID URMA_INCLUDE URMA_LIBRARY`，A 另配 `DIRECT_A DIRECT_POOL_A RESOLVER_LIB ATTENTION_LIB`，B 配 `DIRECT_B DIRECT_POOL_B`。导出各自变量。按 V8 现场模板创建私有配置，所有地址和密钥只留现场。若 URI、插件、内存注册或设备布局变化，先跑准入探针。

## 2　构建与故障验证

两端都编译，A 用 `WITH_CUDA=ON`，B 用 `OFF`。不要预设 Worker 槽优化运行全套单测，部分故障注入需要原路径。

```bash
unset HISPARSE_LAB_ROW_ENGINE HISPARSE_LAB_ROW_FILL HISPARSE_LAB_ROW_REUSE HISPARSE_LAB_ROW_TEMPLATES HISPARSE_LAB_HYBRID
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" PYTHONDONTWRITEBYTECODE=1 DEBUGINFOD_URLS=""
export OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export HISPARSE_UMDK_INCLUDE_DIR="$URMA_INCLUDE" HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE"
unset HISPARSE_SPARSE_CHUNK_BYTES HISPARSE_CHUNK_INDEX_MAX_BPS HISPARSE_PRIVATE_DATA_RECEIPT
unset HISPARSE_LAB_LEASE_BYTES HISPARSE_LAB_LEASE_RESERVE_BYTES HISPARSE_LAB_RANGE_CACHE_BYTES
unset HISPARSE_LAB_HOIST_SHAPE HISPARSE_LAB_MULTI_OMP HISPARSE_LAB_FUSED_TILES HISPARSE_LAB_LOCAL_BINDINGS HISPARSE_LAB_FUSE_H2D
unset HISPARSE_LAB_PLAN HISPARSE_LAB_SLOW_SCATTER HISPARSE_LAB_REUSE_ATTENTION
unset HISPARSE_LAB_MAPPED_GATHER HISPARSE_STAGED_CACHE_BYTES HISPARSE_READ_PROMOTE_RANGES
export HISPARSE_MAP_HOST=0 HISPARSE_PACK_REUSE_BYTES=0 HISPARSE_PACK_MAX_COPIES=0
bash onload_tests/lab_urma_check.sh
# A 设 WITH_CUDA=ON，B 设 WITH_CUDA=OFF
cmake -S hisparse_onload/native -B "$PRIVATE/build" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_URMA=ON -DHISPARSE_WITH_CUDA="${WITH_CUDA:?}" \
  -DHISPARSE_WITH_LAB_PLAN="$WITH_CUDA" -DPython3_EXECUTABLE="$PY" -DCMAKE_CUDA_ARCHITECTURES=89 \
  -DURMA_INCLUDE_DIR="$URMA_INCLUDE" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build "$PRIVATE/build" --parallel 2
export PYTHONPATH="$PRIVATE/build:$PYTHONPATH"
ctest --test-dir "$PRIVATE/build" --output-on-failure
export URMA_SO="$PRIVATE/build/libhisparse_urma_writes.so"
export HISPARSE_OPS_LIBRARY="$PRIVATE/build/libhisparse_copy.so"
ldd "$URMA_SO"
sha256sum "$URMA_SO" "$HISPARSE_OPS_LIBRARY" "$URMA_LIBRARY"
nm -D "$URMA_SO" | grep ' T hso_lab_'
nm -D "$URMA_SO" | grep ' T hso_lab_issuer_read'
```

A 使用原 Lab 匹配的 resolver 及同目录 build.json、SM89 attention，优先现场已配套的 CUDA 12.8。`CUDA_LAUNCH_BLOCKING` 必须关闭。先在独立测试进程运行下列门禁。

```bash
export LAB VLLM DS_BASE A_ID B_ID RESOLVER_LIB ATTENTION_LIB DIRECT_A DIRECT_POOL_A
export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM"
"$PY" -B - <<'PY'
import ctypes, os, torch, _hisparse_c4_plan as p
assert torch.cuda.get_device_capability()==(8,9) and hasattr(p,"miss_plan")
lib=ctypes.CDLL(os.environ["HISPARSE_OPS_LIBRARY"])
assert lib.hisparse_lab_queue_supported(torch.cuda.current_device())==1
for fn in ("gate_begin","gate_attention","gate_end","gate_launch","gate_close",
           "mailbox","queue","indices","partition_queued","ack","wait","refill","partition_post","queue_finish",
           "issuer_start_backoff","io_create","wait_backoff","credit"):
    assert getattr(lib,"hisparse_lab_"+fn)
print(torch.__version__, torch.version.cuda, p.__file__, lib._name)
PY
"$PY" -B -m pytest -q -rs onload_tests/test_lab_{queue_cuda,graph_gate,gpu_hits,miss_queue,cold_service,issuer,issuer_io,write_base}.py
"$PY" -B -m pytest -q -rs onload_tests/test_lab*.py
```

确认 `CudaQueueTest`、`GateReplay`、`DevicePartitionTest` 真正执行。检查 512 冷行、空计划、全热、碰撞同一槽的混合批、纯冷提前许可、旧 credit、过早 ACK、失败和超时后迟到、错误散射、停止与图取消。用延迟 READ 与延迟 COPY 两个方向反证依赖关系。未得到许可严禁回填，故障时 attention 不可读取错误数据，DMA 未排空必须隔离。先跑原生与单路 READ，再扩大规模。若条件图不支持，保留错误码、设备和发生节点，继续 `native / local-v8 / pool-read-v8 / -gpu-keep` 对照。不得把退化执行填入图的结果。

保留 V8 最优基线及原始配置作为独立对照。确认 A 的 `DIRECT_A` 和 B 的 `DIRECT_B` 对应 arena。以同样的端点策略、WR/SGE、CQ、链长和注册预算，配置 `DIRECT_POOL_A` 与 `DIRECT_POOL_B` 对应 256 KiB 分段原池，协议 4，`compact_io=true`、`pool_isolated=true`、`pool_split_bindings=true`、`pool_chunk_bytes=262144`。A、B 区分不同端口。先做上文分段准入中的单会话 READ probe，核对 49 次传输、旧票据拒绝、无稳态控制 RPC、4 个对象回收与 DRAINED。若出现 QUARANTINED，隔离该通道，不可强拆可能仍在 DMA 的注册内存。

## 3　执行矩阵

在两端定义函数。A 使用 `plan` 打印每个标签的 `owner_sessions_by_config`。B 为每个实际配置在独立终端启动对应的 owner，等 LISTENING 后 A 才可 `run`。例如 `DIRECT_POOL_A=4` 表示 B 执行 `owner_one smoke-p "$DIRECT_POOL_B" 4`。每次按本次 plan 打印的实际数量，arena 和 pool 不可合算。遇到失败不要复用记录目录或有疑问的会话。各试验保持相同设备、配置、请求、链深和频率。`-v8` 在同一新版树复现旧开关组合，对 V8 的历史数字另外核对。

```bash
export HISPARSE_LAB_PLAN=native HISPARSE_LAB_WORKER_SLOTS=1 HISPARSE_LAB_FAST_BINDINGS=1
export HISPARSE_LAB_GPU_BYTES=262144 HISPARSE_LAB_REUSE_ATTENTION=0
export HISPARSE_LAB_QUEUE_SPINS=256 HISPARSE_LAB_QUEUE_PARK_NS=10000 HISPARSE_LAB_QUEUE_TIMEOUT_US=250000
export HISPARSE_LAB_GC_POLICY=normal
owner_one() {
    local tag=$1 cfg=$2 sessions=$3
    "$PY" -B -m onload_tests.lab_direct_owner --config "$DS_BASE" --direct-config "$cfg" \
      --sessions "$sessions" 2>&1 | tee "$PRIVATE/owner-$tag.log"
}
campaign() {
    local action=$1 tag=$2
    shift 2
    local opts=()
    case "$action" in plan) opts=(--dry-run);; run) ;; *) return 2;; esac
    "$PY" -B -m onload_tests.lab_campaign --out "$PRIVATE/$tag" "${opts[@]}" "$@"
}
analyze() {
    local tag=$1 ref=$2
    "$PY" -B -m onload_tests.lab_fair_timing "$PRIVATE/$tag" --baseline "$ref" --out "$PRIVATE/$tag-$ref.json"
    "$PY" -B -m onload_tests.lab_stage_table "$PRIVATE/$tag" --baseline "$ref" --out "$PRIVATE/$tag-$ref.md"
}
matrix() (
    local action=$1 group=$2 tag=${3:-$2}
    local -a args=() opts=(--steps 128 --rounds 8)
    local -a factorial=(local-queue local-early local-issuer local-overlap
                       pool-read-queue pool-read-early pool-read-issuer pool-read-overlap)
    case "$group" in
      local-smoke) args=(hbm native native-graph local-v8 local-gpu-keep local-gpu-graph
                         local-queue local-early local-issuer local-overlap local-overlap-base)
                   opts=(--steps 12 --rounds 1 --diagnose);;
      smoke) args=(native-graph read-issuer read-overlap pool-read-queue pool-read-early pool-read-issuer pool-read-overlap)
             opts=(--steps 12 --rounds 1 --diagnose);;
      main|fence) args=(hbm native pinned native-graph local-v8 local-gpu-keep local-gpu-graph local-queue local-overlap
                        read-overlap pool-read-v8 pool-read-gpu-keep pool-read-gpu-graph pool-read-queue pool-read-overlap)
                  if [[ "$group" == fence ]]; then opts+=(--fence); fi;;
      v8-cache) export HISPARSE_LAB_JOIN_NEWEST=1 HISPARSE_LAB_ROW_FILL=packed
                args=(pool-read-v8 pool-read-d256);;
      cold|mixed|transition|warm|diag|holdout)
           args=("${factorial[@]}")
           case "$group" in
              cold) export HISPARSE_LAB_GPU_BYTES=37440;;
              mixed|diag) export HISPARSE_LAB_GPU_BYTES=74880;;
              transition) export HISPARSE_LAB_GPU_BYTES=112320;;
              warm) export HISPARSE_LAB_GPU_BYTES=262144;;
              holdout) export HISPARSE_LAB_GPU_BYTES=112320
                       args=(native-graph local-v8 local-overlap pool-read-v8 pool-read-queue pool-read-overlap);;
           esac
           if [[ "$group" == diag ]]; then opts=(--steps 128 --rounds 2 --diagnose); fi;;
      write-local|write-pool)
           local k=local
           if [[ "$group" == write-pool ]]; then k=pool-read; fi
           args=("$k-v8" "$k-v8-base" "$k-overlap" "$k-overlap-base" "$k-overlap-receipt"
                 "$k-overlap-base-receipt" "$k-overlap-async" "$k-overlap-async-receipt"
                 "$k-overlap-checkpoints" "$k-overlap-private");;
      hot|long) args=(hbm native native-graph local-queue local-overlap pool-read-queue pool-read-overlap)
                opts=(--sequence second --warmup 32 --iterations 2048 --rounds 8)
                if [[ "$group" == long ]]; then
                    export HISPARSE_LAB_GC_TRACE=1
                    opts=(--sequence second --warmup 64 --iterations 50000 --rounds 1 --diagnose)
                fi;;
      burst) export HISPARSE_LAB_GRAPH_BURST=128
             args=(native-graph local-queue local-overlap pool-read-queue pool-read-overlap)
             opts=(--sequence second --warmup 8 --iterations 64 --rounds 2);;
      *) return 2;;
    esac
    campaign "$action" "$tag" --cases "${args[@]}" "${opts[@]}"
)
```

A 先执行本地与远端 smoke。可在同一个会话中逐组调度，不能只生成计划。特别留意 `lab_campaign` 为每臂生成独立子进程。`-queue` 是 Python 晚通知，`-early` 仅提前，`-issuer` 仅替换为原生线程，`-overlap` 同时启用。保持无插桩数据与 `--diagnose / --fence` 数据分离。

```bash
matrix run local-smoke
analyze local-smoke local-queue
matrix plan smoke
# B 按当前 plan 启动两个 owner 后
matrix run smoke
analyze smoke pool-read-queue
# 后续以 mixed 为例，每个标签都重新执行 plan 和运行
matrix plan mixed
# B 就绪后
matrix run mixed
for ref in local-queue pool-read-queue local-early pool-read-early local-issuer pool-read-issuer; do
    analyze mixed "$ref"
done
```

依次跑 `main fence v8-cache cold mixed transition warm diag write-local write-pool hot burst long`。上例已经完成的组不要重复写同一目录。时间有限时优先保证 main、fence、mixed、两个 write、hot 和最终留出。长测前估算磁盘、内存和锁页额度，分进程运行，保留必要样本。每组都执行 `analyze 标签 基线`。main 和 fence 用 native、native-graph、local-v8、pool-read-v8，v8-cache 用 pool-read-v8，四种线程与时序组合用同一来源的 -queue、-issuer、-early，写组用同一来源的 -v8 与 -overlap，hot 和 burst 用 native-graph。正式的 `holdout` 最后才跑，保持独立时间块并追加实际入选的最优策略。transition 可以筛查退化，另留 149760 B 未调参容量作最终交叉检查。

## 4　统计、反证与入选条件

1. 每次核对输入哈希、同轮输出、C4 value / scale / padding、最新槽、LRU、实际冷行、图和线程开关、队列计数、最终 ACK、窗口归零和两客户端清理。执行 `lab_review` 的完整复核，比较目录需同样本顺序。对 `-overlap` 要求 `native=early=true`、`planner=native_bitmap`、`direct_issuer_batches=通知批数`。热步 `gpu_status_calls=0` 且无通知和 READ，冷批有效数据为 `584*gpu_miss_rows`，`gpu_credit_bytes=4`。若出现 CQ 超时、假成功或错误输出，停该候选的性能评选并保留复现。
2. 用原池实际源区间、B 租约、准备和注册字节、`direct_source_copy_bytes=0`、A 的双注册与 CQE 证明传输。按实际选中行核对 WR、源连续区间、SGE、post、非空与空 poll、峰值在途、WR=CQE、零稳态 READ 控制 RPC。B 侧写和租约准备另算。需要端口计数随本次流量变化并扣除背景才认定物理链路。端口未知不能填成已验证。不得把每次 poll 取多个 CQE 写成一个 CQE 完成多个 WR。
3. 保留首步、预热和活跃步。按整轮交错配对，至少 8 对、每臂至少 1,000 个候选样本才报告正式合并 p99 和 95% 区间。以 `matched_mixed` 判定混合步，要求同一来源每一步的冷热行数完全一致。首步包含在下表，默认去掉首步后减少一个纯冷步。

|预算 B|可用行|纯冷步|混合步|全热步|冷行总数|
|---:|---:|---:|---:|---:|---:|
|37440|64|128|0|0|14101|
|74880|128|2|126|0|7437|
|112320|192|2|94|32|2368|
|262144|448|2|3|123|688|

4. 以 `wall_ns` 和本步 `wall_ns+incremental_write_ns` 为主，同时给出每条序列的 `critical_path_ns` 含最后排空，`sequence_wall_ns`、`process_cpu_ns`、线程核时、内存及回收。区分服务时间与排队时间。`onload_ns` 在融合图中包含整图发射，只有 `--fence` 才能表示 attention 前的完成点。不要混比 10.65 µs 原生发射和 DS 整段耗时。分别报告端到端、前置栅栏、真实 GPU 流时间与诊断性能。记录 p50/p95/p99、样本数、均值、极值、每轮方向与区间。小样本明确标注探索性，不能把各段的 p99 相加。
5. 先看 `-queue → -early` 和 `-issuer → -overlap` 判断提前通知，再看 `-queue → -issuer`、`-early → -overlap` 判断原生线程及计划综合收益。按纯冷、混合、热步分开。`gpu_copy_window_ns` 是允许重叠的窗口，`gpu_exposed_wait_ns` 是释放旧槽后的剩余等待，`gpu_credit_wait_ns` 是 CPU 等待许可。跨时钟只比较配对差值，不直接做减法。拉取短窗 GPU 时间线核验实际 COPY 和 READ 的重叠。
6. 写组用每四步一行、共 32 行。`-base` 应消除 31 次旧尾页回读，保持 32 次同步提交和 1,198,080 B 数据，核对保存镜像的复制与摘要成本。`-receipt` 仅限固定 owner 的非持久私有作用域，检查 96 版 192 个键、两端探测 288 个可能位置，验证相同 op 重试、冲突、丢应答恢复、关闭后拒绝、失效版本和越权负例。先验证 scope 兼容再组合启用。`-async / -checkpoints / -private` 分别 32、8、1 次，检查异常传播、取消、ACK、快照不可变和最终排空。双键协议与确认延后策略单列。配置文件启用 SDK profile，确认 write_profile 含 commits 和 write_base_cache_hits 等该臂预期的非零项。严禁用延迟确认掩盖同步提交开销。
7. 核验 V8 基线漂移。R9 关 CPU 行缓存活跃 onload p99 约 349.10 µs，d256 约 379.73 µs，含写约 11.96 / 12.18 ms。旧结果用于找差异，新结论只用同轮。若 SDK 的 profile 计数不全，先修配置和诊断。尤其记录每步 `direct_update`、基页获取、窗口绑定、write_blocks 提交和等待、准备 intent、NX、读回校验、commit、对象替换、retire 与释放。核对 `async_write` 的线程，禁止把同时段的后台数据确认算作前台 RPC。

## 5　客户端、Worker 与硬件定位

另建诊断窗口。优先补 V8 缺少的 A 客户端采样。以下函数在 A 直接从 perf 启动进程，运行结束后关联主线程、issuer 和单调时钟阶段。每个实际的 remote 命令需要 B 独立启动一次 `owner_one 标签 "$DIRECT_POOL_B" 1`。先跑 local，再跑 remote。`--dry-run` 不消耗会话。SPE 先确认 PMU 存在并绑定在其支持的 CPU。不要开全机采集。

```bash
capture_client() (
    local source=$1 mode=$2 tag=$3
    shift 3
    local -a path=(--arm local-direct --placement local)
    if [[ "$source" == remote ]]; then
        path=(--arm urma-read --placement remote --direct-config "$DIRECT_POOL_A")
    fi
    export HISPARSE_LAB_GPU_HITS=1 HISPARSE_LAB_KEEP_NEWEST=1 HISPARSE_LAB_GRAPH=1
    export HISPARSE_LAB_MISS_QUEUE=1 HISPARSE_LAB_JOIN_NEWEST=0 HISPARSE_LAB_GPU_BYTES=74880
    export HISPARSE_LAB_QUEUE_NATIVE=${NATIVE:-1} HISPARSE_LAB_QUEUE_EARLY=${EARLY:-1}
    "$PY" -B -m onload_tests.lab_client_capture --mode "$mode" --out "$PRIVATE/$tag" "$@" -- \
      --device cuda --worker --sequence decode --steps 128 --direct-policy exact \
      --resolver-lib "$RESOLVER_LIB" --attention-lib "$ATTENTION_LIB" \
      --lab-root "$LAB" --vllm-root "$VLLM" --config "$DS_BASE" --window-bytes 2545920 \
      --consumer-id "$A_ID" --owner-id "$B_ID" --verify-reclaim "${path[@]}"
)
capture_client local stat l-stat --events cycles,instructions,cache-references,cache-misses
capture_client local record l-record --frequency 499
NATIVE=0 EARLY=0 capture_client local record l-python --frequency 499
capture_client remote record r-record --frequency 499
# 现场按权限选择有效的 SPE_PMU
capture_client remote spe r-spe --spe-pmu "$SPE_PMU"
```

* 采样器退出 77 表示不可用或证据不全。查看 `summary.json`、`phases.json`、`replay/steps.jsonl`。每个探针单独运行。检查周期样本数、失样、时钟、调用栈、未解析比例、符号偏移。`issuer_cold_samples` 是发起线程冷服务窗口分母，线程其余轮询单列。若仅数十个样本，追加多轮冷步、提高至 999 Hz 或扩展可重复轨迹，仍不足就报告证据限制。`stat` 默认统计整个客户端生命周期，不冒充 READ 窗口硬件计数。
* 参考 [剖析手册](lab-profile.md) 和 [等待归因](lab-wait-tool.md)。分别在 A 进程、A Worker、B owner、B Worker 的长窗口运行 `"$PY" -B -m onload_tests.lab_profile --pid "$PID" --mode bpf --duration 10 --out "$UNIQUE"`，另开 proc、stat、record、spe 窗口。报告每千步 CPU、IPC、切换、迁移、缺页、NUMA 远访、缓存和 TLB 缺失。用 perf report、annotate、符号加相对指令偏移，SPE 按数据源、读写延迟和地址所属缓冲分类。用 BPF 跟踪 futex、nanosleep、poll、系统调用长尾、阻塞和唤醒者。必要时使用空闲的隔离 tracefs 实例或 trace-cmd，仅过滤目标 TID，区分 sched_wakeup 到运行、IRQ、抢占和实际执行。保留慢步和常规步的相对时间线。禁止覆盖已有 tracing 或放宽系统权限。
* 对 long 重放运行 `"$PY" -B -m onload_tests.lab_gc "$PRIVATE/long/r000/local-overlap" --metric wall --threshold-us 1000 --lag 3840`，再换 onload 和其他臂。分别取 `HISPARSE_LAB_GC_POLICY=normal / collect / freeze`，使用不同标签执行 plan、run 和 analyze。追踪第 0/1/2 代收集、慢步共现、无 GC 慢步、RSS、启动与退出收集、含排空成本及独立无探针对照。不能凭周期或共现断言根因。注意 second 每步复位、验证与日志的额外分配。

## 6　现场独立迭代和最终归档

根据诊断重新排序，至少对读与写两个主要瓶颈分别做多轮优化。每个假设先设计能推翻它的对照，单因素改代码或参数，补单测与故障验证，先短测再正式交错配对。收益可信且正确性、确认时点、内存和 CPU 预算可接受才纳入当前基线。尾延迟恶化即使均值改善也须列出取舍。无收益则回退该轮改动，保留负结果。如果一个方向连续两轮无可信改进，转向下一项。务必完成干净树重放和未参与调参的复验。

* 调度优先比较固定 10 µs 休眠、`HISPARSE_LAB_QUEUE_MAX_PARK_NS=40000 / 160000` 退避以及专用核上 `PARK_NS=MAX_PARK_NS=0` 纯自旋。变量均带 `HISPARSE_LAB_QUEUE_` 前缀。按 `CPU` 设置线程亲和性，用相同主线程与 IRQ 布局比较绑定与未绑定。用 `matrix plan mixed park40`、B 就绪、`matrix run mixed park40`、`analyze park40 pool-read-issuer` 这样的新标签。看空闲核时和热转冷唤醒长尾。
* READ 主导就调节链长、depth、cq_batch、实际 SGE、池分段和 CPU 亲和性，比较计划生成、post、poll、空 CQ、可见性和回填。先验证单路，保持超时、部分提交、乱序、任一路失败与保留区间契约。若 GPU 等待更突出，尝试简化分流、索引和小散射，逐项证明无热槽提前覆盖。热步重点检查条件节点、图发射、跨 PCIe 访问、原生 COPY 和 attention 占比。
* 同步写较慢时，先度量基页回读、确认读回和对象回收分别占比，再做同语义优化，再独立度量私有异步。不要以变更持久性、跨请求共享、摘要校验或恢复点换取同名基线的性能。入选策略必须分别和 V8 开关组合、上一版队列及设备原生对照汇报。
* 在 `$base` 的新干净工作树应用入选的本地文本补丁并独立编译，核对真实加载版本，重跑 main、fence、mixed、write 和 holdout。用 `HISPARSE_LAB_GPU_BYTES=149760 matrix run main fresh-budget` 加一组从未调过的预算，提前用相同环境 plan 并准备 owner。保留各臂所有轮次、失败和不可用原因。每轮写明基点、有效参数、源码差异、实验指标及保留或撤销理由。若源码变化导致哈希门禁失败，保持原始校验并单独记录新的构建和校验依据。

交付仅在现场保存。独立私有原件区与脱敏归档分开。归档最多 **50 个 UTF-8 文本，单文件最多 5,000 行，每行不超过 16 KiB**。禁止二进制、压缩和编码伪装。不得传出文件或向任何远端提交。只留脱敏命令、版本、轮次索引、证据摘要、原件别名与哈希、慢步及匹配常规步样本、阶段分布、关键计数与采样分母、相对时间和符号偏移、全部正负实验、纯文本源码补丁与干净树复验。删除主机名、地址、路径、IP、EID、账号、密钥和 PID/TID。自行检查文件数、逐行长度、编码、脱敏与哈希一致性。最终在现场写阶段报告，按“实测可复现、仅证明功能、未验证、负收益”划分，给出推荐配置、适用缓存与驻留范围、同步与异步两个排行、代价、剩余问题及停止优化的理由。
