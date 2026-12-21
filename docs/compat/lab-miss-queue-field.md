# 现场 Agent 任务　GPU 只在真实缺行时通知 CPU

请在原现场会话继续。若 V8 或之后的配对任务仍在进行，先完成并封存其源码、私有配置、原始日志、未提交补丁与负结果，再在新目录运行本文。新会话也可以直接按本文执行。任务包含实际运行、分析瓶颈、修改实现、负例、复验、回退和归档。不要在旧目录 pull、覆盖库或重启在用的服务。

## 一　任务范围和安全边界

本次验证独立 hisparse-lab 分支的 staged 路径。A 是 GPU 主机，B 是 DS owner。DRAM 命中由原生 COPY 消费，冷批次由 A 的后台线程发起本地持租读或单边 URMA READ，数据到 A 注册主存，GPU 按描述符散射到 HBM。没有 RH2D。检查去掉 4 B 决策等待能否改善完整步骤及含写 p99，同时衡量 CPU 占用、GPU 等待、内存和准备成本。

仅使用授权隔离环境。只允许经 HTTPS 获取公开源码。**禁止向现场外传输文件、日志、原始采样、补丁、凭据或配置，禁止 push、上传和提 PR。** 原池注册涉及整段权限，仅允许在同信任域的独占 worker 和既有授权范围内验证。没有授权就单列阻塞，继续 local 和 arena。不得降低 mTLS、读权限、完成、释放、校验或超时隔离要求。所有结果和补丁只在现场保留。

## 二　固定版本与准备

A、B 分别设新的私有目录 `PRIVATE` 与正确的 Python 绝对路径 `PY`。下文所有标签不可覆盖。先读取新检出中的[设计](lab-miss-queue.md)、[开发机记录](lab-miss-queue-validation.json)、[既有结论](lab-v71-review.md)、[分段协议](lab-pool-v71.md)、[配对统计](lab-fair-timing.md)。旧文只作部署参考，本文版本优先。

```bash
set -euo pipefail
umask 077
test -n "$PRIVATE" && test -x "$PY"
mkdir -p "$PRIVATE"
export GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 DEBUGINFOD_URLS=""
repo=https://github.com/bitianyuan123/onload_tests.git
branch=codex/hisparse-lab-pool-read
base=ae753ae1e0816aaa44934eb47565ab6a5fa4f8ee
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
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export HISPARSE_LAB_PLAN=native HISPARSE_LAB_WORKER_SLOTS=1 HISPARSE_LAB_FAST_BINDINGS=1
export HISPARSE_LAB_GPU_BYTES=262144 HISPARSE_LAB_REUSE_ATTENTION=0
export HISPARSE_LAB_QUEUE_SPINS=256 HISPARSE_LAB_QUEUE_PARK_NS=10000 HISPARSE_LAB_QUEUE_TIMEOUT_US=250000
```

从 `$PRIVATE/manual/docs/compat` 读[部署手册](lab-row-cache-field-v7.md)第 1–3 节和[分段准入](lab-v71-field.md)第 2–3 节。跳过其中旧的 clone、base 和完整测试矩阵。按现场实际 kernel、UMDK、驱动和已有 DS 部署构建，保留原生 resolver、COPY、SM89 FlashInfer。A 设 `WITH_CUDA=ON`，B 为 OFF，使用不同的新构建目录。A 需 SM89 和支持条件图的 CUDA，优先现有匹配 12.8 栈。禁止把 GPU 端忙等核放进同步调试模式，禁用 `CUDA_LAUNCH_BLOCKING` 后再运行。记录并核对以下版本。

|来源|分支或用途|固定 SHA|
|---|---|---|
|https://gitcode.com/weixin_43325008/hisparse-lab.git|feat/hisparse-ds-4090d|45fe4a1ccdae192987f0ef3e867b910e5b80cce5|
|https://github.com/bitianyuan123/vllm.git|codex/hisparse-r9-compat|31c9d6cc8950172e767c019c39cbb39944166|
|https://github.com/bitianyuan123/yuanrong-datasystem.git|codex/hisparse-pool-read-b089|a6a85130efbbafa4f3455691986e394bf471041f|

单独保存实际 Worker 清单版本 `35beec23`、动态链接库和源码 SHA、驱动、Torch、页大小、NUMA、亲和性、频温、CPU/GPU/链路和空载端口计数。先确认 DS 本地 put/get/delete、远端冷 get 和对象回收。不要混用历史库、外部旧 wheel 的 client 或 mock。A 上执行下列检查。

```bash
export LAB VLLM DS_BASE A_ID B_ID RESOLVER_LIB ATTENTION_LIB DIRECT_A
export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM"
"$PY" -B - <<'PY'
import ctypes, os, torch, _hisparse_c4_plan as p
assert torch.cuda.get_device_capability()==(8,9) and hasattr(p,"miss_plan")
lib=ctypes.CDLL(os.environ["HISPARSE_OPS_LIBRARY"])
assert lib.hisparse_lab_queue_supported(torch.cuda.current_device())==1
for fn in ("gate_begin","gate_attention","gate_end","gate_launch","gate_close",
           "mailbox","queue","indices","partition_queued","ack","wait","refill"):
    assert getattr(lib,"hisparse_lab_"+fn)
print(torch.__version__, torch.version.cuda, p.__file__, lib._name)
PY
"$PY" -B -m pytest -q -rs onload_tests/test_lab_{queue_cuda,graph_gate,gpu_hits,miss_queue,cold_service}.py
"$PY" -B -m pytest -q -rs onload_tests/test_lab*.py
```

确认 `CudaQueueTest`、`GateReplay`、`DevicePartitionTest` 真正运行，无跳过。记录 512 冷行、全热、混合、空批、错误请求、旧 ACK、超时与迟到 ACK、散射错误、越界 slot、日志溢出、停止与图取消。若 IF 或映射内存不支持，记录具体 CUDA 错误和节点，继续非图基线，禁止静默降级。先验证每个 GPU 子项，再进入大矩阵。

## 三　运行顺序

保留 V8 最优基线及原始配置作为独立对照。确认 A 的 `DIRECT_A` 和 B 的 `DIRECT_B` 对应 arena。以同样的端点策略、WR/SGE、CQ、链长和注册预算，配置 `DIRECT_POOL_A` 与 `DIRECT_POOL_B` 对应 256 KiB 分段原池，协议 4，`compact_io=true`、`pool_isolated=true`、`pool_split_bindings=true`、`pool_chunk_bytes=262144`。A、B 区分不同端口。先做上文分段准入中的单会话 READ probe，核对 49 次传输、旧票据拒绝、无稳态控制 RPC、4 个对象回收与 DRAINED。若出现 QUARANTINED，隔离该通道，不可强拆可能仍在 DMA 的注册内存。

```bash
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
```

先在 A 跑本地组。图捕获失败先复现最小前段和最小 IF，分别检查原生绑定实际流、捕获对内存分配和运行时 API 的要求、SM89 工作区、query 与热页物理地址。热路径出错时保留失败输出，修复并重跑正确性。所有下面的 run 都要执行，plan 只用于计算会话数。

```bash
export DIRECT_POOL_A
local_cases=(hbm native native-graph local local-gpu-keep local-gpu-graph local-queue)
campaign run local-smoke --cases "${local_cases[@]}" --steps 8 --rounds 1 --diagnose
analyze local-smoke native
campaign run local-main --cases "${local_cases[@]}" --steps 128 --rounds 8
analyze local-main native-graph
analyze local-main local-gpu-graph
HISPARSE_LAB_GRAPH_BURST=128 campaign run local-burst --cases native-graph local-queue \
  --sequence second --warmup 8 --iterations 64 --rounds 2
analyze local-burst native-graph
```

以下每个远端标签按顺序先 plan、再启动 owner、最后 run 和 analyze。按 `owner_sessions_by_config` 为 B 每种配置独立启动正确数量的会话，全部 LISTENING 后才在 A 运行。例子中 smoke 在 B 两个终端执行 `owner_one smoke-a "$DIRECT_B" 1` 和 `owner_one smoke-p "$DIRECT_POOL_B" 2`。只进行专用隔离环境内的协调。若某后端受阻，移除该臂并用新的标签重新 plan。

```bash
full=(hbm native native-graph pinned local local-gpu-keep local-gpu-graph local-queue read read-queue pool-read pool-read-d256 pool-read-gpu-keep pool-read-gpu-graph pool-read-queue)
warm=(native native-graph local-gpu local-gpu-graph local-queue pool-read-gpu pool-read-gpu-graph pool-read-queue)
matrix() {
    local action=$1 tag=$2
    local args=()
    case "$tag" in
      smoke) args=(--cases native-graph local-queue read-queue pool-read-gpu-graph pool-read-queue --steps 8 --rounds 1 --diagnose);;
      main) args=(--cases "${full[@]}" --steps 128 --rounds 8);;
      fence) args=(--cases "${full[@]}" --steps 128 --rounds 8 --fence);;
      diag) args=(--cases native-graph local-gpu-graph local-queue read-queue pool-read-gpu-graph pool-read-queue --steps 128 --rounds 2 --diagnose);;
      hot) args=(--cases "${warm[@]}" --sequence second --warmup 32 --iterations 2048 --rounds 8);;
      burst) args=(--cases native-graph local-queue pool-read-queue --sequence second --warmup 8 --iterations 64 --rounds 2);;
      churn|park|spin|holdout) args=(--cases native-graph local-gpu-graph local-queue pool-read-gpu-graph pool-read-queue --steps 128 --rounds 8);;
      *) return 2;;
    esac
    campaign "$action" "$tag" "${args[@]}"
}
matrix plan smoke
# B 两个 owner 就绪后，在 A 执行下面两行
matrix run smoke
analyze smoke native-graph
```

继续依次执行 main、fence、diag、hot、burst、churn、park、spin、holdout，对每个标签执行 `matrix plan 标签`、按需启动 B、`matrix run 标签`、`analyze 标签 native-graph`。有 `pool-read-gpu-graph` 的组再以它为 baseline 运行一次 analyze。每组计划和执行必须有相同环境，变动使用独立子 shell，下面列出需要调整的组。

|标签|执行前设置|
|---|---|
|burst|`export HISPARSE_LAB_GRAPH_BURST=128`，仅这一组启用|
|churn|`export HISPARSE_LAB_GPU_BYTES=37440`，强制频繁替换。另用独立标签扫 131072、524288 B|
|park|`export HISPARSE_LAB_QUEUE_SPINS=0 HISPARSE_LAB_QUEUE_PARK_NS=50000`|
|spin|仅有专用物理核时 `export HISPARSE_LAB_QUEUE_PARK_NS=0 HISPARSE_LAB_QUEUE_CPU="$ISSUER_CPU"`，确认 cpuset 包含该核，避免与提交、CQ 或 IRQ 抢核。另对默认退避做相同绑核对照|
|holdout|预先留出新运行时段和 131072 B 预算，在完成调优后用干净树分别运行原版和最终候选，标签不同|

## 四　判定和定位

1. 每步对照 HBM，检查选择、热页全部字节、scale、padding、tags、LRU、最新行、输出和回收。128 步 96 版、288 键，剩余 0。验证 `miss_queue.planner=miss_plan`、`cuda_graph.conditional=true`，普通整图 `fused=true`，`gpu-graph` 和 fence 为 false。GPU 设备端记录计数必须等于正常回放加 burst。标准轨迹默认预算 448 行，整段普通命中 13413、冷行 688、5 批、401792 B，最新槽保留 33 行。冷步应为 1/2/3/5/7。去首步后 127 步 4 批 177 行，`gpu_status_calls=0`。second 预热后通知与冷读为零。小预算反例预期 128 批。切勿将预热或首步移去后再与全段计数比较。
2. 用现场可用的 CUDA timeline 核实 `native-graph` 和 queue 确实执行原生 COPY、IF 及 SM89。标准模式仍有步前、步末和计时外正确性检查，设备审计按序列汇总。burst 独立看 `graph_burst`，确认连续 128 次图提交中无主机状态读取、事件等待或流同步，最后一次性校验。burst 包括重置和结果快照，不是生产吞吐。验证静态输入变化、错误屏蔽、迟到数据、异常后不能复用旧目录。独立短窗做内存检查，勿将插桩导致的延迟误当正式数据。
3. 核对 pool 源复制为零，真实 READ 的源区间、注册成本与分段展开。按 `direct_wr_count`、`direct_cqe_count`、有效字节、控制 RPC、owner 计数和实际端口增量交叉核验。证明 A 的 slab 确实双注册。缺物理口独立证据就标未知。对照 arena 和 pool 分开报告准入复制与稳态。不要将本地 lease 说成 URMA。
4. 因果拆解先看同一批次的 `wall_ns`、`with_write_ns`、`critical_path_ns`、主线程 CPU、`miss_queue.thread_ns` 和进程总 CPU。分开报告全热、冷步、追加步和无传输步。融合图时 onload 只反映提交，stream 区间可包含整图，不得解释为纯搬运。fence 是单独诊断。记录 p50/p95/p99、每轮值、整轮配对区间、各组样本量和冷读占比。少于 8 对或 1000 步的尾部只做探索。冷读步少时使用 churn 和多轮采样。不要把 10.6 与 317.2 µs 的旧计时直接相除，也不要外推多层 TTFT/TPOT。
5. 冷步拆成通知至 ACK 的 `gpu_queue_wait_ns`、`gpu_service_ns`、线程核时、`read_direct_plan_ns`、`read_direct_visible_ns`、回填、描述符、GPU scatter 和 attention。前两者为不同计时域的嵌套区间，只作配对定位，禁止直接相加。看每轮轮询次数、休眠、核占用、请求积压与请求前后的长尾。若热步变快而含写 p99 退化，单列 commit、D2H、回收和调度。
6. 独立诊断组使用同一进程单调时钟。对主线程、服务线程和必要的 B 侧分别做 perf stat、perf record、指令偏移、SPE、BPF、ftrace。检查 futex、nanosleep、系统调用、off-CPU、唤醒到运行、调度迁移、IRQ、NUMA、缺页、cache/TLB miss 与访存。采集需符合现场权限，只开短窗，不调整全机安全设置。保留丢样率、重复次数及探针自耗。示例中的三个私有路径和两个 TID 来自同一条 `--diagnose` 队列回放，TID 取 `runtime.main_tid`、`miss_queue.tid`。两线程可重叠，不能给主线程分摊后台 perf 百分比。

```bash
export DEBUGINFOD_URLS=""
perf script --ns -G --show-lost-events -F tid,time,event,ip,sym,symoff,dso -i "$CAPTURE" > "$PRIVATE/samples-$TAG.txt"
perf report --stdio --stats -i "$CAPTURE" > "$PRIVATE/stats-$TAG.txt"
"$PY" -B -m onload_tests.lab_phase_samples --steps "$STEPS" --tid "$MAIN_TID" --issuer-tid "$ISSUER_TID" \
  --samples "$PRIVATE/samples-$TAG.txt" --stats "$PRIVATE/stats-$TAG.txt" --out "$PRIVATE/phases-$TAG.json"
```

检查 issuer 的 cold_read 与 outside_read 样本和主线程分布。未解析、丢样、退出 77、采集时钟不一致或没有后台重叠样本必须说明，降频重采。旧的 `gpu_wait_notice` 仅适用于同步分流。无硬件计数权限时保留缺口。

## 五　独立迭代与归档

以实验结果排序。全热仍慢先检查图捕获、条件节点、额外 kernel、query D2D、固定索引翻译和小包 PCIe 读取。冷读尾部优先检查发起线程是否等待 GIL、唤醒与绑定、provider 可见性、冷计划排序、回填、WR 链和 CQ 轮询。可试原生线程提交、冷热分离的两个工作区、延迟回填或减少重复映射。若提前发布冷请求，必须证明 CPU 回填不会覆盖仍被 COPY 使用的热行。不可用上一轮命中代替真实判定，不得取消 ACK、校验、超时和失败屏蔽。

对每一个主瓶颈独立执行“提出可反证假设 → 最小改动 → 补测试 → 正确性与负例 → 交错无插桩配对 → 保留或回退”。至少覆盖热步与冷步两类，有新证据时继续多轮。记录补丁基点、影响、收益区间、退化和负结果。连续两轮无可信提升可转向下一项。最终从指定 SHA 的干净目录重放接受的补丁，重跑完整主组及独立留出组。不得覆盖其他人的工作。

交付目录仅现场存放，最多 50 个 UTF-8 文本，每个最多 5000 行，每行不超过 16 KiB。禁止二进制、压缩包和编码伪装。perf.data、SPE、trace 等留在独立私有原件区。删去真实地址、IP、账号、路径、PID/TID、EID、凭据、令牌。保留原件别名及 SHA-256、运行命令、参数生效证据、版本、全部轮次和失败、配对分布与置信区间、慢步和正常步的脱敏原始片段、采样规则及分母、采样损失、指标脚本、各轮补丁、干净树复验。最后检查文件数、行数、单行长度和脱敏结果。仅在现场总结已验证范围、收益与代价、未决问题和私有归档位置。
