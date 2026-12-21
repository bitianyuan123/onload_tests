# 现场 Agent 接续任务 · R9 双机 A 主动 READ 直达 GPU

请继续原现场会话。**先完整执行已在运行的 r9-seal-field-prompt.md。只有在封页轮完成统计、保留集复验、补丁和证据归档，停止提交并确认相关 DMA、GPU 消费、连接和租约已排空后，才开始本轮。** 不在运行中切分支、换库、重启服务或占用设备。若上一轮某项因硬件缺失被明确标记为阻塞，先归档原因并安全结束其余任务。收到本任务后无需另等开始指令。

你负责在独占双机上完成开发、验证、同条件对比、瓶颈定位、优化和复验。A 挂 GPU，B 提供远端历史 KV。使用合成数据。只在现场批准的受控目录工作。部署、编译、停启本任务服务、隔离故障、临时调优、复测及回滚无需确认，只有重启宿主机需先获得用户同意。禁止从现场外发任何文件、代码、配置、日志或补丁，禁止 push 或上传。只从批准的源拉取代码。不得放宽认证、设备保护或内核安全策略，禁止将 BAR/MMIO 当普通主存 pin。不得覆盖封页轮的工作树和归档，不操作 hisparse-lab。

## 交接与目标

1. 读取上一轮的结论、版本清单、首选写回配置、不可缺少的本地补丁、provider、构建环境、CPU/NUMA/口映射、慢层归因和未解决事项。保留旧环境可回退。沿用上轮验证有效的写回配置，先冻结它，只更换读取路径。若需重放现场补丁，逐个检查新代码是否已包含，保存补丁顺序和差异。上一轮做过的工作无需整套重跑。
2. 阅读[接入与证据边界](r9-bar1-read.md)、[源池与控制协议](r9-pull-control.md)、[原生队列](r9-pull-native.md)和现场交付 v2 的 `10_urma/07_a_side_initiated_read_direct.md`。查找现场 `puncture_run/probes/p2r23` 及 `records/a_side_read_direct_p2r23.md`。仅有文档时按现有持有方接口重建必要适配。上一轮关于 GPU READ 尚未验证的判断已更新为**单口硬件探针验证成功，R9 端到端待验**。按[环境复原](rh2d-environment.md)和[上一轮任务](r9-pull-field.md)恢复现场依赖，当前版本和步骤以本文为准。
3. 先确认 A 主动 READ 的真实落点、正确性和回收，再比较 packed staged、主动 READ staged、B WRITE 直通、A READ 直通。重点量出 A READ 省去的逐批 B 请求、在途深度与重复源流量。最后用固定封页策略测持续 decode。不得用 SDK 计数或单口带宽直接宣称端到端获益。

## 1　创建独立工作树

两端在上一轮已验证的虚拟环境中设置 `ONLOAD_REPO`、全新绝对路径 `RUN_ROOT`、`URMA_INCLUDE_DIR`、`URMA_LIBRARY`，按现场实际调整 remote。以下代码块按顺序在同一 Bash 会话执行。出错要保存脱敏原因、修复和续跑，不要把 shell 退出视为完成。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REPO:?}" "${RUN_ROOT:?}" "${URMA_INCLUDE_DIR:?}" "${URMA_LIBRARY:?}"
[[ "$RUN_ROOT" = /* ]]
mkdir -m 700 "$RUN_ROOT"
export OUT="$RUN_ROOT/evidence"
mkdir "$OUT" "$RUN_ROOT/private"
branch=codex/hisparse-r9-compat
code=cb02e8a351073b4d10142afbb7d4e3a96047ab8c
remote=${REMOTE:-bty}
git -C "$ONLOAD_REPO" remote get-url "$remote" >/dev/null 2>&1 || remote=origin
git -C "$ONLOAD_REPO" fetch --no-tags "$remote" "refs/heads/$branch"
git -C "$ONLOAD_REPO" merge-base --is-ancestor "$code" FETCH_HEAD
git -C "$ONLOAD_REPO" worktree add --detach "$RUN_ROOT/core" "$code"
git -C "$ONLOAD_REPO" archive FETCH_HEAD docs/compat | tar -x -C "$RUN_ROOT"
cd "$RUN_ROOT/core"
test "$(git rev-parse HEAD)" = "$code"
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
python3 -B -c 'import hisparse_onload,yr.datasystem.hisparse as s; print(hisparse_onload.__file__,s.__file__); assert callable(s.ReadLease.shm_region)'
cmake -S hisparse_onload/native -B "$RUN_ROOT/urma-native" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_URMA=ON -DBUILD_TESTING=OFF -DURMA_INCLUDE_DIR="$URMA_INCLUDE_DIR" -DURMA_LIBRARY="$URMA_LIBRARY"
cmake --build "$RUN_ROOT/urma-native" --target hisparse_urma_writes -j2
export R9_URMA_LIB="$RUN_ROOT/urma-native/libhisparse_urma_writes.so"
export HISPARSE_URMA_INCLUDE_DIR="$URMA_INCLUDE_DIR"
for sym in register_read_bar1 register_read_local register_read_pool import_read_pool bind_read_pool post_read_vector_chain poll_many bind_gpu_slot; do
  nm -D --defined-only "$R9_URMA_LIB" | grep -E " hso_urma_${sym}$"
done
```

主线仓库为 https://github.com/bitianyuan123/onload_tests.git 。配套 DataSystem B089 `e4abc8c60d0808ece9b27cb0b581005e8e406cff`，新版 `3cc528f1c426a578e22ccb9f16acde42eea6710b`，vLLM `bc0c5ce6da5296238aff340b3981d209461cc10c`。优先复用封页轮已确认的 B089 二进制和实际生效的私有补丁。必要时按上一轮第 1 节单独恢复 SDK 和 Worker。新版不强行覆盖已配套环境。核对两端实际进程加载的库、Python 模块、Worker 的 URMA 配置和设备，禁止旧 so 遮盖新入口。

A 端继续执行。B 端只需其实际服务依赖。仅把脱敏摘要带入归档。

```bash
cd "$RUN_ROOT/core"
cmake -S hisparse_onload/native -B "$RUN_ROOT/row-native" -DCMAKE_BUILD_TYPE=Release \
  -DHISPARSE_WITH_ROW_ENGINE=ON -DPython3_EXECUTABLE="$(command -v python3)"
cmake --build "$RUN_ROOT/row-native" -j2 --target _hisparse_rows _hisparse_read_plan hisparse_copy test_host_copy
ctest --test-dir "$RUN_ROOT/row-native" --output-on-failure
export PYTHONPATH="$RUN_ROOT/row-native:$PYTHONPATH"
bash onload_tests/compile_cuda.sh shared "$RUN_ROOT/hbm-native"
export HISPARSE_OPS_LIBRARY="$RUN_ROOT/hbm-native/libhisparse_copy.so"
export HISPARSE_READ_PLANNER=native HISPARSE_ROW_ENGINE=native HISPARSE_ROW_NATIVE_UNPACK=1
python3 -B -m pytest -q -rs onload_tests/test_pull_native.py onload_tests/test_pull_transport.py \
  onload_tests/test_read_segments.py onload_tests/test_urma_read_queue.py onload_tests/test_urma_pull.py \
  onload_tests/test_r9_read_probe.py onload_tests/test_r9_pull_compare.py onload_tests/test_portable_onload_probe.py
```

## 2　单口先行，验证本地目的注册

复用 p2r23 已授权的持有方映射。A CPU 用本机 Jetty 投递 URMA_OPC_READ，B 是已固定的远端只读源。A 目的必须是同一个投递 uctx 注册的本地 tseg，用户映射 VA 加窗内偏移。检查映射所有权、页对齐、代次、线性覆盖和消费者屏障。旧 B WRITE 的 self-EID import 不能作为本地 READ 目的。禁止用 CUDA 指针、物理地址、普通主存 pin、任意地址探测或静默降级来凑通过。只在已确认窗口内从小到大测。返回状态 4 时保留证据，先核对本地注册、口与上下文，不能在状态不明时重投、撤映射或复用热槽。

自主补齐现场私有适配，保留脱敏差异。公共仓库不含专用设备映射、鉴权连接和真实 CUDA 可见性屏障。核对以下接口。

- 使用[映射示例](r9-bar1-read.md)提供 `map_bar1(target, *, stream, rails, generation) -> Bar1Window`。只向 binder 交付新租约，`bar1_max_bytes` 至少为每个已授权窗的字节数乘独立注册口数之和，记录实占和预算上限。禁止同时传 `borrow_gpu`。每口独立 Jetty/CQ，`ep.library` 取本次构建的 `R9_URMA_LIB`。按原生手册实现 `is_live / wait_reusable / wait_activity / confirm_drained`，每步确认旧消费者退出和新数据对指定流可见。
- 若普通 torch.empty 不在持有方映射中，现场实现 `site_holder:target(nbytes=...)`，返回上下文管理器，在当前 GPU 上交付精确长度的一维连续 torch.uint8 张量。它要别名到持有方的真实分配。用非零子区间测试并检查窗外哨兵。四条路径共用此工厂，注册租约与分配租约分开，先注销后归还分配。缺少安全映射时记录 BLOCKED，独立执行 staged、B WRITE 和其他可行项。
- B 用可信准入授权和 `OwnerReadPool` 固定真实 B 端 DataSystem SHM，A 用 `ReadPoolImports`。检查 `owner_id`、隔离、认证和真实对象位置，禁止用 A 上已有副本或预先复制到独立缓冲代替正式 DS 组。只在 prepare、增量、撤权、关闭时使用控制通道。对照测试保留 B WRITE 独立服务与原先的 owner 合批。
- 接好 `site_read:make_probe(target=..., source=..., destination_bytes=...)`、`site_write:make_probe`。参阅[探针](../../onload_tests/r9_read_probe.py)及其[集成样例](../../onload_tests/test_pull_native.py)。工厂返回 target、generation、session、reset(byte)、snapshot()、control_counts()。使用多段注册时 `WindowReadSession(session, view, ref, after_close=...)` 把 C4 三元组翻译到已授权源段。保持 view 到 session.close()，成功后关闭绑定、窗口和租约。每步 reset 同步写毒值，snapshot 经 CUDA D2H 回读整段，不计入传输计时。独立验证真实消费核和非默认流。
- 对 GPU READ 另提供无参 `verify_bar1()`。在完成检查后、释放前独立回读，返回字典 `destination="local_non_pin"`、`same_context=True`、`read_cqe_errors=0`、`bar1_snapshot` 为末步 5,696 B 实读 bytes、`source_snapshot` 为 B 端 37,440 B 实读 bytes。不可从期望值生成回执。只在现场私有连接传递验证数据，不写归档。稳态计数 `owner_rpc / worker_get / query_meta` 必须齐全且增量为零，禁止常量桩。验证 RPC 放在计数范围外。

先测一次同窗 H2H 健康基线。先单口 0，再单口 1，再双独立口。切口前完整排空，按唯一标签重新建立连接。初始设置 SGE=1、post_chain=1，队列深度从 1 起，先证逐笔正确，再按能力扩大。

```bash
direction_r9() {
  local tag=$1 method=$2 dst=$3
  shift 3
  python3 -B -m onload_tests.r9_read_probe --factory "site_${method}:make_probe" \
    --target "$dst" --route "$method" --iterations 32 --warmup 0 "$@" > "$OUT/$tag.json"
}
direction_r9 port0-read-host read host
direction_r9 port0-write-gpu write gpu
direction_r9 port0-read-gpu read gpu --verify-bar1 --pattern clustered --layout guarded
direction_r9 port0-read-gap read gpu --verify-bar1 --pattern isolated --layout guarded
direction_r9 port0-read-linear read gpu --verify-bar1 --pattern linear --layout compact
```

退出 77 表示 provider 或证据缺失，1 表示失败。先查清异常并排空，能修复的自行修复复测。失败、未知和跳过不能记成功。核对 A 的 opcode、每口 post/WR/SGE/CQE/字节、B 的源完整性、GPU 数据和保护区、无额外 H2D、无回退。用端口空载差分与进程证据核对每口流量，只有逻辑 rail 计数时保留物理口归因未证实。双口需证明同一足够大的批次两口均实际出流。记录单口与双口固定总在途、每口相同在途两个口径。

## 3　同轨迹四条路径

按[原任务第 3 节](r9-pull-field.md)准备四份独立私有配置，实际 namespace 来自启动进程。保持相同 A、B Worker、源位置、数据形状、完整性策略、CPU 与内存预算。每次进程独立，前台先关闭页池、行池和后台回填。确保没有其他轮的缓存副本和旧环境变量。工厂注册在 `hisparse_onload.pull_transports` 的 `site_pull` 入口，`make_pull(reader=..., owner=..., mode=..., profile=..., namespace=..., options=...)` 返回 PullTransport。库版本以进程实际加载为准。

| 参数 | 独立 JSON 需生效的设置 |
|---|---|
| `DS_STAGED` | packed，staged + packed_intervals，去掉 read_transport 和 WRITE provider |
| `DS_PULL_HOST` | pull-host，staged + `"read_transport":{"provider":"site_pull","foreground":"read"}`，固定双注册 pinned slab |
| `DS_REQUIRED` | write，required + 既有 B multirail WRITE 和 owner 批量，启用有界 device_gather_limit，去掉 read_transport |
| `DS_PULL_GPU` | pull-gpu，required + 上述 READ 插件，staging=None，map_bar1 开启，关闭 demand_prepare，不加载 WRITE provider |

如果使用持有方固定分配，先设 `GPU_TARGET_FACTORY=site_holder:target`。只有现场映射器能覆盖进程实际分配时才可留空。启动下列严格对比前必须通过第 2 节。若缺某一种 staged，可删掉相应臂并注明原因，至少保留一种。缺任一直通方向时不运行严格组，改用原任务中已具备的独立路线，继续修复阻塞。单轮预算为启动下个独立进程前的软截止，75 表示本轮不完整，分析耗时后以新标签补测，不杀在途 DMA。

```bash
cd "$RUN_ROOT/core"
export HISPARSE_INTEGRITY_MODE=1 HISPARSE_READ_POLICY=3 HISPARSE_PACKED_INTERVALS=1
export HISPARSE_SPARSE_CHUNK_BYTES=0 HISPARSE_CHUNK_INDEX_MAX_BPS=0 HISPARSE_DIRECT_DEPTH=1
export HISPARSE_BATCH_ACQUIRE=1 HISPARSE_STAGED_PIPELINE=0 HISPARSE_UVA_MIN_SPANS=0
unset HISPARSE_STAGED_CACHE_BYTES HISPARSE_STAGED_LEASE_BYTES HISPARSE_STAGED_RANGE_CACHE_BYTES
unset HISPARSE_READ_PROMOTE_RANGES HISPARSE_READ_PROMOTE_BUDGET_BYTES HISPARSE_INTEGRITY_SAMPLE_BPS
arms=(--arm packed "$DS_STAGED" --arm pull-host "$DS_PULL_HOST" --arm write "$DS_REQUIRED" --arm pull-gpu "$DS_PULL_GPU")
target=()
if [[ -n "${GPU_TARGET_FACTORY:-}" ]]; then target=(--gpu-target-factory "$GPU_TARGET_FACTORY"); fi
compare_direct() {
  local label=$1
  shift
  python3 -B -m onload_tests.r9_pull_compare --require-rh2d "${arms[@]}" "${target[@]}" \
    --out "$OUT/$label" --budget-seconds "${R9_ROUND_SECONDS:-420}" "$@"
}
c4=(--layout c4 --page-rows 64 --row-bytes 584 --objects 8 --ranges 4 --fanout 1)
compare_direct p0-cold --steps 128 --warmup 0 --pattern mixed --seed 917
compare_direct p0-prepared --steps 128 --warmup 0 --prepare-bar1 --pattern mixed --seed 917 --reverse
compare_direct p0-trace --steps 128 --warmup 0 --prepare-bar1 --diagnostic "${c4[@]}" --pattern spread
compare_direct p0-burst --steps 128 --warmup 0 --prepare-bar1 "${c4[@]}" --pattern burst --reverse
```

每组检查 `summary.json` 和分臂报告。输出 `SOFTWARE_CHECK_ONLY` 仅说明字节、路径、计数与清理通过，物理证据单独保存。首轮用 `pull_bar1_windows / pull_bar1_registered_bytes` 确认运行时为正、关闭后归零。预注册轮 `admission.transfer.pull_bar1_registrations` 应等于预期注册数，计时轮新增为零。比较 `target_ns`、`bar1_prepare_ns`、`admission_ns`、首步和 teardown，预注册耗时已包含在 admission 中。检查 `pull_bind_remaps`、`pull_bind_hits`、实际注册次数、CPU 消耗与内存水位。在不同顺序和子集、同源跨请求、连接换代、目标复用下验证。

默认 mixed 每步 4 个对象、2 个消费者、每消费者 3 行，每行 576 B。每步唯一源为 9,216 B，选中目的为 13,824 B。对比中需分列未选择行、重复源、缓存回填和重试。二者之比不是整页物化放大。C4 8 个对象各选 4 行，目标有效数据 18,688 B，分别核对 value、scale 与 padding。检查所有 arm 输出摘要、保护区、空计划、无回退、清理状态、B 源完整性和 GPU 可见性。不能用 A 本地副本代替远端组。

## 4　找出何时直通有收益

先复现短测并汇报简短状态，再按证据筛选下列实验。不要做无差别全排列。每换一套端口、内存或配置使用新标签和全新命名空间。

- **带宽上限。** 用现场方向探针先复核 64 B、4 KiB、64 KiB、1/2 MiB，d1 时延和多在途带宽分开。4 KiB 先 d16/32/64，能力允许再 d128，1 MiB d4，2 MiB d2。区分 B 端普通页、确认的 hugetlb 2 MiB 和实际 DS SHM，不能由地址对齐推断大页。记录 d1 时延、每秒包数、有效字节/s、实际在途 WR 峰值。p2r23 的 13.6 GB/s、同窗 H2H 44.56 GB/s 是观察基准。单个短批没有足够 WR 时，增大配置深度不会提高实际并发。先单窗再多独立授权窗，严禁越界。
- **提交与通知。** 每个远端连续源可散写多段本地目的。先比较相同字节的目的 SGE 1/2/4，再独立扫 WR list 1/4/8/16、CQ batch 1/8/16/32 和有界 spin。取实际 Jetty、JFC 和设备上限的交集。逐 WR CQE，报告 WR/post、SGE/WR、实际 doorbell、空轮询、通知、CPU 和尾延迟。不能按 post 数猜门铃数。双口先等总信用，再等每口信用。短批按请求分流，长批比较 contiguous 与原策略。后台和前台不得共用 CQ。
- **工作负载。** 线性 576/1,024 B、C4 拆平面、热点和长扫描、burst/spread/phase/onehot、1/4/16 个请求、miss 1/4/16/32、fanout 1/2/4。对同一条轨迹比较拉到本机一次再分发与向多个 GPU 目的重复直读的交点。按上轮第 4.1–4.3 节再测无池、整页和行池，容量 1/32、1/8、1/2，冷读绕过与串并行。缓存组单用 `r9_pull_compare` 的相应 cache/rows arm，去掉 `--require-rh2d`。A READ 直通不会自动留下 DRAM 副本。独立后台 READ 先禁用，再限至同形状前台实测带宽的 1%/5%/10%，看前台 p99、总字节、整批命中及无效回填。
- **持续 decode。** 复用上轮第 5 节保留下来的回放和封页配置。先验证 2 层 × 16 步，随后 16/32 层 × 128 步。先判驻留、只补真实 miss、完成后才让 attention 消费、每层每步只写新增行。历史发布一次，分开报告准入、首步、稳态、跨页、退役和全生命周期。与 HBM、原框架 pinned、DS 本地、两种 staged 和两种直通按同一轨迹比较。若旧五路回放写死 B WRITE，现场加独立 READ 入口并按第 3 节核验实际路线，保留补丁。无法接入时分列单层与多步实测，不把不同工具的 p99 拼成一张排名表。容量实验延续本地 DRAM 受限、每请求 10 GiB 级合成 KV，比较降低并发分波与远端池维持并发。缩放后写明真正驻留量。无真实模型时只报模拟 TPOT、TTFT 及假设。

## 5　分析、改进和保留集

按进程、步、层、批和逻辑 rail 关联。先量不带重型剖析的基线，用相同输入单独跑诊断。分离 resolve/prepare、B 取租约、注册/导入、页表和授权核验、计划与重排、目标等待、post、CQ、CUDA 可见、H2D、封页反压及回收。同步统计 A/B 线程和进程 CPU、每口收发量和 GPU 负载。核对稳态两端 owner_rpc、Worker Get、QueryMeta 真实增量，缺计数即写未证明。发现长尾按同次事件关联，不能相加不同阶段的 p99 或直接相减两机未校准的单调时钟。

用 perf stat/record/report/annotate、ARM SPE、BPF 或 ftrace 分别验证指令、缓存、访存、系统调用、锁等待、唤醒、调度和 IRQ。平台不支持则记录原因和替代证据。先找占比最大或决定 p99 的环节，提出可被反证的预测，单改一项并补回归。验证乱序、单口故障、短完成、超时、旧代次、窗口越界、部分注册失败、撤权和重连。危险异常用软件注入，不能以实际 MMIO pin、释放在途窗口等方式制造事故。任何错误不得将半写数据交给 attention。未知完成必须隔离，确认硬件排空后才能回收。

至少 3 组 A/A 估计噪声，候选决选至少 5 对独立进程，正反顺序交替，每进程预热后至少 1,000 个样本。以下是通过筛选后的示例，使用同一套已核验的分臂配置。一次只跑一组，按队列安全边界调整软预算。

```bash
for pair in 1 2 3 4 5; do
  order=()
  if ((pair % 2 == 0)); then order=(--reverse); fi
  compare_direct "final-$pair" --prepare-bar1 --warmup 32 --steps 1024 \
    --seed "$((1400 + pair))" --pattern mixed "${order[@]}"
done
compare_direct holdout-c4 --prepare-bar1 --warmup 32 --steps 1024 --seed 4807 \
  "${c4[@]}" --pattern phase --reverse
```

报告 `rh2d_comparison.baseline_over_gpu_read`。数值大于 1 表示该基线 p99 高于 A READ。分别看 wall 和调用线程 CPU，并列 B 端 CPU，不能据调用线程单项预测总成本。以独立试次为单位报告成对差、置信区间、样本数和各轮 p50/p95/p99/max。少于 1,000 步、诊断轮只作探索。不能把多轮 p99 均值当成总体 p99。仅保留通过正确性、回收、故障、收益超出 A/A 波动且关键负载无明显回退的修改。保存失败实验和反例，回滚无效项，围绕新瓶颈继续多轮。最后在干净工作树按顺序重放保留补丁，使用未调过的种子、负载和反向次序独立复验。

## 6　现场归档与汇报

归档只留在现场。最终交付目录不超过 50 个文件，每个最多 5,000 行、每行最多 16 KiB，只用可读 UTF-8 文本。禁止二进制、压缩包、Base64、perf.data、原始 trace、认证信息、原始配置、主机标识、物理/虚拟地址、段描述符和令牌。中间数据与交付目录分离。按上轮第 7 节保留可重放命令、版本和补丁顺序、覆盖矩阵、每轮结果、代表性逐步原始样本、丢样与筛选规则、正常及慢样本时间线、端口证据、资源水位、热点、保留与回滚差异和复验清单。检查编码、数量、行长、脱敏和文件摘要。不要向外传输。

现场最终答复分别说明硬件穿刺、SDK 接入、持续 decode、多口、CUDA 消费和回收的证据等级。给出基线与最优组合、适用范围、反例、未完成原因及最小复现步骤。若直通没有胜出，用数据区分控制开销、重复源、BAR1 上限和等待成本。无需询问是否继续。
