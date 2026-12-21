# 现场 Agent 任务　V8 封存后的 GPU 命中与原池分段验证

请在 V8 的原现场会话继续，先等 V8 完成并封存版本、工作树差异、配置、输出与负结果。不要在 V8 目录 pull、重编译、替换库、重启服务或复用在途会话。新 Agent 也可按本文从头恢复。本文固定代码优先，旧手册只引用指定章节。目标是完成真实验证、配对分析和按瓶颈多轮改进，不止于运行命令或提出建议。

## 1　目标与证据边界

先读[阶段总结及实现](lab-v71-review.md)、[配对口径](lab-fair-timing.md)、[跨段协议](lab-pool-v71.md)和[本机回归](lab-v71-validation.json)。现场为 staged。数据从 B 只读原池经 URMA READ 到 A 的注册主存，再由 GPU 消费。本轮不做 RH2D，不要以模拟传输替代物理验证。

1. V3 的 10.59 和 317.23 µs 是按不同完成边界得到的 onload p50。V7.1 同基准筛选推算 local − native 约 299 µs，local − pinned 约 49 µs。测出在同样的完成边界下还差多少，GPU 驻留索引能否消除大部分差距，剩余时间花在哪里。
2. 确认 64/256 KiB 分段在本机实际页大小与地址分布下能覆盖跨段对象。把 B 注册时间、资源、A 导入、冷 READ、准入和持续 decode 分开。禁止把 VA 计费量写作物理锁页量。
3. 恢复 V8 已有突破并验证与新代码的组合。用完整的增量写语义、相同的模型输入和逐步输出校验，全面比较 HBM、框架 native pinned、本地 DS、远端 DS，报告收益、退化和不确定项。不要把单层回放写成真实模型 TTFT、TPOT 或 10 GB 请求验收。

**现场数据边界**　仅允许从 HTTPS 读取源码。不得上传、推送、提交 PR、向外传输文件、补丁、日志、凭据或原始数据。仅操作已授权的隔离机器、GPU 与专用同信任域 Worker。原池注册能读到邻接槽，未获整段授权就标 pool 为 BLOCKED，继续本地和 arena。不要放宽证书、只读、访问域、锁页、回收或一致性要求。所有私密原件和性能二进制只留现场受控目录。最后整理的脱敏归档同样只在现场保存。

## 2　独立工作树、构建与准入

在 A、B 各自设置新的 `PRIVATE` 和 `PY`。先确认两个 worker 常规 put、远端冷 get、删除、对象回收正常。已有洁净源码可复用对象库，使用新工作树。记录当前 kernel、UB/UMDK、实际 liburma 和 provider、CTP、页大小、NUMA、CPU 绑定、CUDA/驱动、SM89、Torch、FlashInfer、GPU 频率温度、DS 服务和客户端动态库指纹。实际地址、证书、网络标识只保存在私有原件。

```bash
set -euo pipefail
umask 077
: "${PRIVATE:?}" "${PY:?}"
mkdir -p "$PRIVATE"
export GIT_ALLOW_PROTOCOL=https GIT_TERMINAL_PROMPT=0 DEBUGINFOD_URLS=""
repo=https://github.com/bitianyuan123/onload_tests.git
branch=codex/hisparse-lab-pool-read
base=52b0d2608f3136e8e37b977f4ec5be72479c83c0
export LAB_ROOT="$PRIVATE/src"
git clone --single-branch --branch "$branch" "$repo" "$PRIVATE/manual"
git -C "$PRIVATE/manual" worktree add --detach "$LAB_ROOT" "$base"
cd "$LAB_ROOT"
test "$(git rev-parse HEAD)" = "$base"
test -z "$(git status --porcelain)"
unset HISPARSE_LAB_GPU_HITS HISPARSE_LAB_KEEP_NEWEST HISPARSE_LAB_GPU_BYTES
unset HISPARSE_LAB_JOIN_NEWEST HISPARSE_LAB_WORKER_SLOTS HISPARSE_LAB_FAST_BINDINGS
unset HISPARSE_LAB_GC_TRACE HISPARSE_LAB_ROW_OVERLAP_MIN HISPARSE_LAB_ROW_GRANULE
unset HISPARSE_LAB_ROW_FAST HISPARSE_LAB_ROW_FILL HISPARSE_LAB_HYBRID
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
```

从 `$PRIVATE/manual/docs/compat` 读取[部署手册](lab-row-cache-field-v7.md)第 1–3 节。按其方式重建两端，跳过旧版本 base 赋值和旧的分支比较。A 用 `WITH_CUDA=ON`，B 用 `OFF`。核对 CMake 缓存指向新源码、Python SOABI、新 libhisparse_copy、libhisparse_urma_writes、Lab 两个原生模块和进程实际映射，清除旧路径干扰。版本如下。

|仓库|固定点|
|---|---|
|`https://gitcode.com/weixin_43325008/hisparse-lab.git`，`feat/hisparse-ds-4090d`|`45fe4a1ccdae192987f0ef3e867b910e5b80cce5`|
|`https://github.com/bitianyuan123/vllm.git`，`codex/hisparse-r9-compat`|`31c9d6cc8950172e767c019109c39cbb39944166`|
|`https://github.com/bitianyuan123/yuanrong-datasystem.git`，`codex/hisparse-pool-read-b089`|`a6a85130efbbafa4f3455691986e394bf471041f`|

Lab 的 Worker 清单来自 `35beec23`，外部 vLLM 检出用于加载指定适配代码。必须保留两者的版本与实际 Worker 指纹，确认 `model_loaded=false`、单层、热页 9、`lab_dsv4` 和 `flashinfer_sm89_cuda`。若 GitCode、CUDA、SDK 受阻，记录具体缺项，继续能独立完成的验证，不得把 CPU oracle 或 stub 当作现场成绩。

A 端执行以下命令。B 端只跑部署手册 owner 与协议所需子集。离线单测的 mock 不得进入现场数据面。

```bash
export LAB VLLM DS_BASE A_ID B_ID RESOLVER_LIB ATTENTION_LIB DIRECT_A
export HISPARSE_LAB_ROOT="$LAB" HISPARSE_VLLM_ROOT="$VLLM" HISPARSE_LAB_PLAN=native
export HISPARSE_LAB_REUSE_ATTENTION=0
"$PY" -B -c 'import ctypes,os,torch,_hisparse_c4_plan as p; l=ctypes.CDLL(os.environ["HISPARSE_OPS_LIBRARY"]); assert torch.cuda.get_device_capability()==(8,9) and hasattr(p,"worker_plan"); print(l.hisparse_lab_partition,l.hisparse_lab_mailbox,l.hisparse_lab_refill)'
"$PY" -B -m pytest -q -rs onload_tests/test_lab_gpu_hits.py onload_tests/test_lab_pool*.py
"$PY" -B -m pytest -q -rs onload_tests/test_lab*.py
"$PY" -B -m onload_tests.lab_c4_copy --lab-root "$LAB" --vllm-root "$VLLM" --device cuda \
  --resolver-lib "$RESOLVER_LIB" --iterations 1024 --warmup 32 --output "$PRIVATE/copy.json"
```

`DevicePartitionTest` 必须真的运行。验证 0、1、31、32、33、511、512 行、不足一批的容量、目录替换、无效计数、越界、重复目标。用独立短测做 CUDA 内存检查。若编译或运行故障，复现并定位实际 API、指针范围、设备编号、页偏移、流、事件和依赖版本。禁止绕过断言。

## 3　原池准入

新建独立 mTLS 端点和端口，A/B 的 owner ID、TP、链长、深度、CQ 批量、SGE 数量、绑定缓存、版本与预算两端匹配。两端以 `nm -D "$URMA_SO"` 核对 `hso_lab_transfer_compact_split_timed`。保持 V8 有效配置。按下表在两端私有副本里设置，未提供的字段沿用部署手册。A 的变量须 export。

|A / B|配置|
|---|---|
|DIRECT_A / DIRECT_B|arena，协议 2|
|DIRECT_WHOLE_A / DIRECT_WHOLE_B|pool，`pool_isolated=true`，`pool_chunk_bytes=0`，协议 3，仅限预算允许时|
|DIRECT_256_A / DIRECT_256_B|pool，`pool_isolated=true`，`pool_chunk_bytes=262144`，`pool_split_bindings=true`，`compact_io=true`，协议 4|
|DIRECT_64_A / DIRECT_64_B|同上，`pool_chunk_bytes=65536`，须满足系统页对齐|

在 B 独立 shell 先执行 `owner_one 标签 配置 会话数`，等 LISTENING，再由 A 发起。每个标签只运行一次，重试更换标签和私有命名空间。

```bash
owner_one() {
    local tag=$1 cfg=$2 sessions=$3
    "$PY" -B -m onload_tests.lab_direct_owner --config "$DS_BASE" --direct-config "$cfg" \
      --sessions "$sessions" 2>&1 | tee "$PRIVATE/owner-$tag.log"
}
probe_one() {
    local tag=$1 cfg=$2 mode=$3
    "$PY" -B -m onload_tests.lab_direct_probe --config "$DS_BASE" --direct-config "$cfg" \
      --mode "$mode" --owner-id "$B_ID" --iterations 16 > "$PRIVATE/probe-$tag.json"
}
```

先逐个 probe，每次一会话。arena READ、arena WRITE、v4 256 KiB、v4 64 KiB、可行时整段。例子为 B 执行 `owner_one p256 "$DIRECT_256_B" 1`，A 执行 `probe_one p256 "$DIRECT_256_A" read`。检查 49 次传输、4 对象回收、旧票据拒绝、WR=CQE、48 个稳态批 READ 控制调用为 0、WRITE 为 48。确认 B 源复制为 0、原池导入等于注册、A 为同一 URMA 与 CUDA 注册 slab、实际 CTP 与端口空载/控制/工作增量。没有独立端口证据时物理归因保持未知。每个会话确认 DRAINED。出现 QUARANTINED 立即停止该通道，隔离对端并核实完成，不能强拆仍可能被写的目的地。

v4 先看 `direct_pool_split_pages`，再看 `direct_pool_split_transfers`、`direct_pool_split_ranges`、`direct_pool_native_plans`。页跨段、批次引用跨段页、某一条连续范围必须拆开是三件事。若自然轨迹未覆盖，专用实例里先固定已注册相邻块，再追加真实对象直至页横跨两个 MR，整页和单分段精准读逐字节核对，确认额外范围与 C 侧展开均非零。无天然跨界时保留未覆盖标记。负例覆盖两端版本不一致、预算不足、错误别名、超时冻结、退役旧版、并发守护和关闭释放。不得通过降级、放大注册范围或多读填补。

## 4　同一调度、同一输入、同一计时边界

下面是 A 的运行函数，计划只用于安排 B，执行时必须再次指定相同参数。每个独立标签先 `campaign plan`，读 `owner_sessions_by_config`，按键在 B 的独立 shell 启动对应数量的 owner。再 `campaign run`，最后 `analyze`。有多个 owner 配置时必须全部就绪。纯本机组无需 B 直读服务。现场保留两端日志和每轮输出。B 只能通过已授权的现场方式协调，不得把任何文件传出现场。

```bash
campaign() {
    local action=$1 tag=$2
    shift 2
    local opts=()
    case "$action" in plan) opts=(--dry-run);; run) ;; *) return 2;; esac
    "$PY" -B -m onload_tests.lab_campaign --out "$PRIVATE/$tag" "${opts[@]}" "$@"
}
analyze() {
    local tag=$1 ref=$2
    "$PY" -B -m onload_tests.lab_fair_timing "$PRIVATE/$tag" --baseline "$ref" --out "$PRIVATE/$tag-fair.json"
    "$PY" -B -m onload_tests.lab_stage_table "$PRIVATE/$tag" --baseline "$ref" --out "$PRIVATE/$tag-table.md"
}
export HISPARSE_LAB_WORKER_SLOTS=1 HISPARSE_LAB_FAST_BINDINGS=1
export HISPARSE_LAB_GPU_BYTES=262144
unset HISPARSE_LAB_JOIN_NEWEST HISPARSE_LAB_GPU_HITS HISPARSE_LAB_KEEP_NEWEST
local_cases=(hbm native pinned mapped local local-s256 local-gpu local-gpu-keep)
campaign run local-smoke --cases "${local_cases[@]}" --steps 8 --rounds 1 --diagnose
analyze local-smoke native
campaign run local-main --cases "${local_cases[@]}" --steps 128 --rounds 8
analyze local-main native
campaign run local-fence --cases "${local_cases[@]}" --steps 128 --rounds 8 --fence
analyze local-fence native
```

**V8 桥接。** 原件可用时先用本次 `lab_fair_timing` 只读重算 V8 兼容目录。若校验失败，保留原因并核对 V8 代码与 CLI，禁止改写旧记录。固定 V8 最优代码和生效计数，在独立 worktree 做原样复验。新版本先关 GPU 候选，核对基线是否漂移。若 V8 有未入库补丁，在另外的实验树先单独验证，再测试与新功能组合。不要默认 V8 所有开关均有效。

**主矩阵。** 列出的 plan 全部按上面的流程执行。若 pool 受阻则去掉该臂，以新标签继续其余组。首次烟测确认无误后执行正式组。先保留各臂相同的 newest 规则，再测 keep。`-s256` 和 `-d256` 是本次直接加入 campaign 的固定 256 KiB 对照，分别为 compact 与映射直接落槽。`-gpu` 用有界 FIFO、GPU 分流和原生 copy，`-gpu-keep` 同时保留追加行。三者策略不完全一致，不能把全部差值都归给 GPU 查表。

```bash
export DIRECT_POOL_A="$DIRECT_256_A"
primary=(hbm native pinned local local-gpu local-gpu-keep read pool-read pool-read-d256 pool-read-gpu pool-read-gpu-keep)
campaign plan smoke --cases "${primary[@]}" --steps 8 --rounds 1 --diagnose
campaign plan main --cases "${primary[@]}" --steps 128 --rounds 8
campaign plan fence --cases "${primary[@]}" --steps 128 --rounds 8 --fence
campaign plan diag --cases native pinned local local-gpu pool-read pool-read-d256 pool-read-gpu --steps 128 --rounds 2 --diagnose
campaign plan hot --cases native pinned local local-gpu pool-read pool-read-d256 pool-read-gpu --sequence second --iterations 2048 --warmup 32 --rounds 8
campaign plan cold --cases native pinned local local-gpu pool-read pool-read-gpu --steps 128 --rounds 2
```

例如 main 计划为 8 个 arena 会话和 32 个 256 KiB pool 会话。B 两个终端各执行 `owner_one main-arena "$DIRECT_B" 8` 和 `owner_one main-pool "$DIRECT_256_B" 32`。A 执行 `campaign run main --cases "${primary[@]}" --steps 128 --rounds 8` 和 `analyze main native`。其它含 native 组也以 native 为分析基准。不要在一轮中混入不同的 instrumentation。hot 只是命中上界。cold 从空目录统计各轮首步和读量，另做下一节的低复用压力，不能把 128 步都标成冷读。

**单因素矩阵。** 无整段授权则跳过 pool-chunk，使用独立 v4 两个窗口以及 arena 对照。A 的 `DIRECT_CHUNK_A` 对应 B 的 `DIRECT_256_B`。按配置切换逐组启动，不得把 256 KiB 端点接到整段端点。

```bash
# 仅在整段预算允许时执行下面两行和相应 run
export DIRECT_POOL_A="$DIRECT_WHOLE_A" DIRECT_CHUNK_A="$DIRECT_256_A"
campaign plan segments --cases pool-read --ablate pool-chunk --steps 128 --rounds 8
# 下面各组重新绑定分段端点
export DIRECT_POOL_A="$DIRECT_256_A"
campaign plan source --cases read --ablate source --steps 128 --rounds 8
campaign plan split --cases pool-read --ablate gpu-hits --steps 128 --rounds 8
campaign plan keep --cases pool-read --ablate keep-newest --steps 128 --rounds 8
export HISPARSE_LAB_JOIN_NEWEST=1
campaign plan joined --cases local local-gpu local-gpu-keep pool-read pool-read-gpu pool-read-gpu-keep --steps 128 --rounds 8
unset HISPARSE_LAB_JOIN_NEWEST
export HISPARSE_LAB_GPU_BYTES=65536
campaign plan churn --cases native local local-gpu pool-read pool-read-gpu --steps 128 --rounds 8
export HISPARSE_LAB_GPU_BYTES=524288
campaign plan larger --cases native local local-gpu pool-read pool-read-gpu --steps 128 --rounds 8
export HISPARSE_LAB_GPU_BYTES=262144
```

每条 plan 的 run 必须继承该行环境。ablate 的 analyze 用 control，joined 用 local。另做 64 KiB MR 组，将 `DIRECT_POOL_A` 改为 `DIRECT_64_A`。在相同配置下从 `HISPARSE_LAB_WORKER_SLOTS=0/1` 和绑定缓存 0/8 的交叉对照确认 V8 收益。固定同一端点、逻辑有效字节、选中行、worker、端口、绑核和窗口。远端 staged 最优路径仍须与 V8 最优固定缓存同轮配对。独立变体按[旧现场任务](lab-v3-next-field.md)的行缓存、V8 与 SDK 单因素方法补测，旧代码版本不覆盖本文。必要时为兼容的 V8 候选新增独立臂。

## 5　正确性、统计与瓶颈

- 每步核对 HBM 基准输出、attention 索引、tags、LRU、热区字节、scale、padding、最新槽以及版本回收。另测故障时不进入 attention、在途区间不复用。真实 GPU 不能依赖 CPU oracle 决策。
- 读取 `runtime.flags`、`gpu_directory`、`worker`、`direct_initial/final/after_close` 与逐步计数。普通 GPU 命中加缺行等于 `misses`，缺行的步数等于 `gpu_notice_calls`。每步仍有一次 `gpu_status_calls`。源读取字节应为 `584 × (gpu_miss_rows + newest − gpu_kept_newest)`。普通全命中时仍可能单独取最新行。`-gpu-keep` 预期第 4 至 128 步每 4 步保留一次，32 次 commit 必须保留。控制组和候选均须验证 96 版本、288 键、剩余 0。CPU 参考的 128 步合入最新行后分别为 128、37、5 个读取批次。若硬件不同，先核对选择与生效路径，严禁修改参考答案。容量对照要同时报 slab、目录、状态区、锁页、框架参考张量、HBM 总占用。
- 正式结论采用无采样的 wall、含写 p99、CPU、准入和回收。`--fence` 组以 attention 前完成时间为主。报告 p50/p95/p99、轮内分位数均值、合并分位数和按轮重采样 95% 区间。8 × 127 = 1016 个活跃步，首步在生命周期另列。诊断插桩、固定第二步、真实连续 decode 分表。按同一候选的全命中、零 READ、部分冷缺失、最新行分组匹配对照。`native_gap` 的缩小比例下界大于 0.5 且原始差距可信为正，才称该指标消除了大部分差距。含写 p99 区间过宽时明确未决，不能声称无退化。
- 逐步分解 resolve、CPU 计划导出、GPU 计划提交、状态等待、缺行解包、绑定与元数据、冷 READ、post、poll、CQE、H2D/映射、缓存回填、attention 提交和排空、增量写与版本准备。核对 `--diagnose` 子区间，重叠时间禁止相加。单独用 CUDA events 或可用的 GPU 时间线区分 kernel、排队、等待 CPU 提交，不能把 attention_and_drain 全算成 kernel。
- 独立运行全热与有冷 READ 的长测。固定第二步可增加到 50,000 次；冷读采用小目录、真实多步或独立低复用轨迹。调节 miss 数、工作集/容量比、冷热切换、散布页数、连续度和 WR 数，保持其他因素一致。遇到重复轨迹过拟合，增加独立留出轨迹，明确真实输入与合成变化。不得预先使用未来 TopK。
- 按[系统剖析手册](lab-profile.md)分次采集 A 的基准/候选及必要的 B。附着 Worker 子进程，核对主 TID、PID 命名空间和单调时钟。分别执行 `proc`、`stat`、`record`、`spe`、`bpf`，权限允许时加独立 ftrace 实例。对比慢步和快步的 CPU、NUMA、亲和、syscall、futex 栈、唤醒者与就绪后调度延迟、cache miss、内存来源、函数与符号相对指令偏移。不要修改共用 tracing 状态。例子如下。

```bash
"$PY" -B -m onload_tests.lab_profile --mode record --duration 10 --pid "$PID" --out "$PRIVATE/record-01"
# 选同一个进程的 capture、steps、main_tid 与新输出名
perf script --ns -G --show-lost-events -F tid,time,event,ip,sym,symoff,dso -i "$CAPTURE" > "$PRIVATE/perf-script.txt"
perf report --stdio --stats -i "$CAPTURE" > "$PRIVATE/perf-stats.txt"
"$PY" -B -m onload_tests.lab_phase_samples --steps "$STEPS" --samples "$PRIVATE/perf-script.txt" \
  --stats "$PRIVATE/perf-stats.txt" --tid "$MAIN_TID" --out "$PRIVATE/phases.json"
```

检查丢样、未解析、时钟、进程覆盖、SPE AUX、脚本和解析器退出码。遇到 77、截断或 segfault 保留失败并重新采集短窗和更低频率，未修复的结果只作线索。将 `gpu_lookup_submit`、`gpu_native_submit`、`gpu_wait_notice`、`gpu_miss_export`、`gpu_refill` 与 `c4_plan`、`direct_visible`、`scatter_host` 和步外校验开销分开。不要用全进程 perf 百分比给单步阶段分摊时间。

## 6　自主改进与现场归档

按照当前最优可复现基线，分轮完成定位、提出可证伪假设、最小补丁、正确性与负例、无插桩交错复测、接受或回退。每轮只有一个主要变量。先处理确定有收益空间的项，优先级随数据调整。

1. 全热仍慢时比较 native 纯提交、status 事件等待、分流、CPU 发射、GPU 页映射。尝试合并 kernel 提交、轻量 C++ 绑定或有明确命中证明的免等待特例。不得以“上一轮命中”替代校验，不得取消完成屏障或失败保护。
2. 冷读 p99 变差时检查缺行数量、连续性、FIFO 淘汰、回填与状态写入、跨 MR 扩展、WR/SGE、CQE/doorbell、深度、链长和 poll。对比减少小读与减少读放大。验证同步事件、硬件可见性、乱序、异常和回收后再合并通知。禁止按未证实的顺序省略 CQE。
3. 含写尾部仍大时分离 D2H、RMW、commit、目录、prepare、retire、释放及异步 seal 等待。保留 commit 等价对照，改变封存语义单列。共同长尾用 HBM 与 native 反证，检查调度、GC、频率、GPU 队列和步外校验。
4. 在干净的固定起点重放所有接受补丁，依次复跑主矩阵和独立留出组。收益不可靠、回收失败或关键指标退化时仅回退本人候选，保留负结果。连续两轮没有可信收益可结束该方向，转到下一个显著瓶颈。总结已解决、仍主导、受阻与下一轮所需数据。

**输出约束。** 现场只读原件区保留完整日志和二进制，不传出。独立交付目录最多 50 个 UTF-8 文本文件，每文件最多 5000 行，每行不超过 16 KiB，禁止二进制、压缩包和编码伪装。先脱敏再验收文件、行数和最长行。去掉真实 IP、用户名、绝对私有路径、PID/TID、虚拟地址、EID、证书、密钥与令牌。可用稳定别名、相对时刻、相对指令偏移和 SHA-256。保留非空原件索引、哈希、构建清单、实际命令及生效配置、所有轮次与失败、配对和置信区间、各阶段分布、慢步和匹配正常步的原始脱敏行、系统采样计数与损失、瓶颈证据、接受与拒绝的补丁、干净树复验。主表由 `lab_stage_table` 生成，附同一目录的 `lab_fair_timing` 结果。原始轮次按组压缩为每轮一行统计，时间线按分位和异常窗口分层取样，保留分母、抽样规则及来源。不要将不同估计量混入同一列。最后在现场回复结论、统计不确定性、实际覆盖、阻塞及原件位置，不对外发送任何文件。
