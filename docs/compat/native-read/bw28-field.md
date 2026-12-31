# BW28 双站任务　比较同一负载下的 CPU、READ 和对象确认

独立执行本站任务。先阅读[BW25 证据与 BW28 设计](bw28-analysis.md)。只测 B089。光组网做 SDK，电组网做 Runtime。用现场原会话可沿用设备、权限、配置和部署经验。所有代码和结果另建目录，不在运行中的 BW26 上换库。历史阶段没有跑过 BW27 时，按本文引用的具体步骤执行即可。

## 现在给 BW26 的调整

- 两站保留当前配对，先完成当组校验。错行、丢确认、授权未释放、CQ 错误、Worker 不可用或内存超限才中断受影响的用例，保留未决日志并按原版本恢复。禁止强杀仍持有 DMA 窗口的进程来节省时间。
- 光站若尚未采集 A 与异步候选的同形状、同核数、同阶段诊断，先补两边的线程 CPU、调用栈和逐 SQ 日志。没有待发工作的 ring、credits 和 pull 全扫描可以取消。保留已有的无采样、对照、留出结果。缺调用栈的新探针留至 BW28。
- 电站优先保留普通步、首步、64/128 步、最后一批确认、生命周期、真实内存受限实验。先保全一条匹配的 pinned、本地、远端曲线，保留失败和容量限制。不要为已在两轮中无效的候选扩展全矩阵。
- BW26 每次运行保留未经裁剪的原始 perf、tracefs、BPF、SPE、TID 对照、精确起止时间、绑定分布、二进制及其调试符号在原机。可以重分析时不重复运行。BW26 和 BW28 的计分必须分开。

## 共同准备

以下在本站每个参与端执行。设置 SITE、BW26_BASE、REV28，后者取外部任务给出的完整 onload_tests 提交。使用 HTTPS。SITE 是本站类型，不使用另一站的地址和核号。

```bash
set -euo pipefail
umask 077
case "${SITE:?}" in optical) part=sdk;; electric) part=all;; *) exit 2;; esac
export WORK=$(mktemp -d "${BW26_BASE:?}/bw28.XXXXXXXX")
export ONLOAD="$WORK/onload_tests"
git clone --single-branch --branch codex/bw28-cpu-pipeline https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
git -C "$ONLOAD" switch --detach "${REV28:?}"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$REV28"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" DS_B089="$WORK/src/ds-b089" VLLM="$WORK/src/vllm"
mkdir -p "$WORK/src" "$RUN" "$RAW"
bash "$PD/bw28-checkout.sh" "$WORK/src" "$part"
export PYTHONPATH="$PD:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
```

1. 继续 [BW26 共用步骤](bw26-field.md) 第 1 节中从 `ubctl ls` 起的硬件盘点、构建、部署、env26、角色配置与清理。跳过旧版 clone、checkout 与设置旧 SHA 的命令。构建采用 [缓存构建](bw18-build.md)，独立目录，优先复用不变依赖和 ccache，选两个非测量 NUMA，按可用内存控制并发。必须重编含新头的 SDK、pybind、传输库和关联 Worker。核对导入路径、已加载 so 哈希和 ObjectRef 对应的授权，不能将旧 wheel 当作当前代码。现场按当前设备重做 q4c64 的单设备四 SQ 配置，A/B Worker 和 D Client。无额外 owner 进程、无框架模拟传输。
2. 执行 [BW27 现场工具自检与修复](bw27-field.md) 第 2 节及[同步栈自检](../pd-snapshot/bw28-sync.md)。记录工具所在路径、内核匹配、BTF、tracefs、权限、PMU/CPU、符号、样本量、丢失与采集窗口。先让已知调用点通过，再采应用。不要混用各站、不同构建和不同窗口。禁止重启或上传文件。
3. 代码默认关闭候选。不要继承旧的统计、跟踪、预取、线程数覆盖值。清空下列选项，后续有意设置的参数写入试验记录。按 [BW28 通知开关](../pd-snapshot/bw28-notify.md) 核实 reader、提交、轮询、写线程及工具所在的物理核、cluster、NUMA 和内存位置。

```bash
unset HISPARSE_INDEX_BATCH_APPEND HISPARSE_SEAL_NOTIFY HISPARSE_SEAL_PIN_WORKERS HISPARSE_INDEX_GPU_GROUP
unset BW27_SEAL_CPUS BW27_DEFER BW28_IDLE_US BW28_WIDTH BW28_CHUNK BW28_BATCH BW28_CONTEXT
unset DS_NATIVE_READ_LANE_NOTIFY DS_NATIVE_READ_LANE_TICKET DS_NATIVE_READ_TEAM_JOIN DS_URMA_POLL_IDLE_US
unset DS_NATIVE_READ_LANE_STATS DS_NATIVE_READ_PROFILE DS_NATIVE_READ_TRACE DS_NATIVE_READ_QUEUE_STATS DS_URMA_POLL_STATS
```

## 光站　找出并发多用的 CPU

1. 原始配置 128K、B256、每请求 64 行、行宽 656、窗口 4096、128 批。先使用 [BW26 光站](bw26-optical.md) 资源和内存预算。下面的 B 与光站 BW25 的正式 B 一致。若 BW26 选出更好的配置，保留原 A/B 对照，再以胜出项为 N。先做一次预筛，不全量排列。W4 只有四窗，验证补位时把两臂同时改为 2048 或 W2，匹配 CPU 列表。

```bash
export BW20_ARM=index BW23_CONTEXT=131072 BW23_WINDOWS=128 BW23_BATCHES=256
export BW23_CHUNK=4096 BW23_WIDTH=4 BW23_SEED=2027 BW24_HOLDOUT=3037 BW25_RETIRE=3
: "${BW20_MEMORY_MIB:?}" "${CFG5:?}" "${BW24_CPUS:?}" "${D_CPUS:?}"
source "$PD/bw23-env.sh"
source "$PD/bw24-env.sh"
A=compact+wide+scope
B=$A+shared+native+balance+defer
N=$A+shared+native+defer
experiment28() { taskset -c "$D_CPUS" bash "$PD/bw24-campaign.sh" "$@"; }
experiment28 plan "$RUN/ab" "$A" "$B" r1
experiment28 run "$RUN/ab" "$A" "$B" r1
experiment28 audit "$RUN/ab" "$A" "$B" r1
```

2. 诊断必须包含 A 和 B 各自的实际并发与 CPU。不能用 A 的预建输入对照代替 B。用同一负载、同一端口、同核集记录各 SQ 实际 WR、post、活跃时间、空时间界、峰值、CQE 和队列深度。执行下列命令。若 INFO 只在应用日志，按单进程及时间范围重建各目录内 issuer.log。没采到或记录不全时保留失败并补采。软件在途为每次 READ × 活跃 SQ 的界限，不同 READ 可以重叠。要推算全部队列的瞬时在途需同一单调时钟记录每次 post、轮询取回时间、WR 数和 READ 身份，先按 SQ 合并事件再积分，不可相加各自峰值。业务计时不要开 trace。

```bash
taskset -c "$D_CPUS" bash "$PD/bw25-flight.sh" "$RUN/flight" "$A" "$B"
python3 -B "$PD/bw28_flight.py" "$RUN/flight" >"$RUN/flight-summary.json"
```

3. 从 [BW26 系统分析](bw26-topdown.md) 提取 diag_sdk26 函数定义，勿执行旧的固定 case。对 A、B 依次执行下列命令。第一组包括输入构造和核验，第二组以相同配置独立采 SPE。需要时追加预建输入，新的 case 和目录。对 B 做 00、10、01、11 的同步栈采集，先在子 shell 执行 bw24_profile，后设开关，杜绝被重置。每个 case 使用全新编号。按 [同步观测](../pd-snapshot/bw28-sync.md) 判断有效性。

```bash
for arm in A B; do
  (
    id=2801
    if [[ $arm == B ]]; then id=2802; fi
    bw24_profile "$PD" "${!arm}"
    export BW24_LABEL="${!arm}"
    dir="$RUN/sys-$arm"
    diag_sdk26 "$id" "$dir" 0 threads,stat,cpu,cache,sched,ftrace,syscalls,bpf,ummu,syncstack \
      --bpf-seconds 3 --decode-timeout 75 >"$dir.private" || test -s "$dir/compact.json"
    diag_sdk26 "$id" "$dir-spe" 0 spe --seconds .25 --decode-timeout 75 \
      >"$dir-spe.private" || test -s "$dir-spe/compact.json"
    python3 -B "$PD/bw26_topdown.py" --scope sdk --case "$id" \
      --kinds threads,stat,cpu,cache,sched,ftrace,syscalls,bpf,ummu,syncstack,spe \
      --out "$dir.audit.json" "$dir" "$dir-spe" || cat "$dir.audit.json"
  )
done
```

4. 优先按证据选试验。s3 线索是 B 去 balance 得 N。怀疑读线程通知就比较 N 与 N+notify、N 与 N+ticket，再判断是否合并。怀疑每个 rank 等待或多次唤醒，比较 N 与 N+join，确认 TEAM_POOL 中 dedicated 非零。若 JFC 频繁空等，固定两侧 DS_URMA_POLL_SPIN=2 后比较 N 与 N+idle，BW28_IDLE_US 先 64，有效才试 256，补测空闲后的首次 READ 与连续负载。自旋、线程数、CPU 位置各自对照。在 flight 中把 "$B" 换为选定配置，并用 bw28_notify.py 核对开关执行和累计计数。只在验证轮启用 DS_URMA_POLL_STATS=1 等统计。独立测试同 cluster 与同 NUMA 跨 cluster，不增大 CPU 预算。单因素示例和最终复测如下。

```bash
experiment28 run "$RUN/ticket" "$N" "$N+ticket" r1
# 选出值得复验的完整候选后设置 PICK，不沿用预筛输出目录。
for r in r1 r2 r3 hold; do experiment28 run "$RUN/final" "$A" "${PICK:?}" "$r"; done
experiment28 score "$RUN/final" "$A" "$PICK"
```

5. 训练与留出均需读加归还时间比 ≤0.95、p99 比 ≤1.05、CPU ns/行比 ≤1.10。读取 decision.json 的 retain_all，不能只看 status。若无候选过门槛，保留 A，报告性能与 CPU 成本的取舍。用[逻辑缺行回放](bw26-shape.md)补 B64 的 reuse90 和 scatter，必要时 B256。测同负载原生 READ 的包率和各物理口增量，明确实际设备/EID。读清计数器只有一个采集者，空闲前后校正，不能使用光站不同设备多进程之和作为单进程对照。

## 电站　真实 vLLM 单层 128 步

1. 使用 [BW26 电站资源准备](bw26-electric.md)，不要以完整模型或 hisparse-lab 模拟替代。继承本站验证的 HBM、pinned、DS 和私有页预算，足够的未决窗口。先固定变量并核对编号。BW26 已有同轨迹组时只在新构建上做代表点和新干预。可从 B64 开始，B256 只留给显著差异、最后确认和最终验证。

```bash
export BW27_SEED=3037 BW20_ARM=t1
rt28() { bash "$PD/bw27-runtime.sh" "$@"; }
for g in focus pressure equalrows; do rt28 plan "$RUN/plan-$g" "$g" 0 >"$RUN/$g.json"; done
for mode in remote local pinned; do bash "$PD/bw27-equal.sh" "$RUN/equal-$mode" "$mode" fusion; done
rt28 one "$RUN/grow" pressure 11 fusion 0 none
rt28 one "$RUN/w64" pressure 5 fusion 0 windows
rt28 one "$RUN/w256" pressure 11 fusion 0 windows
rt28 controls "$RUN/local-write" pressure 10 fusion
rt28 controls "$RUN/last-write" focus 23 fusion
rt28 one "$RUN/confirm" focus 23 fusion 0 seal
rt28 one "$RUN/idx" focus 15 fusion 0 sdk
```

2. 等行数对照除首步外 B64、128、256 分别取 1024、512、256 行/请求，稳态均为 65,536 行。核对有效行数、触页数和每个请求的 miss 轨迹。对照每请求 1,024 行的增长曲线。按普通 122 步、首步、64/128 步和紧邻步骤、最后确认、准入、对象回收分别作图。controls 的 0 完整、1 把 GPU 等待移到 mirror 前、2 不写新增行、3 将完整私有页限额留在本机到结束再提交。1–3 只作归因，不能作为优化版本。用 0 与 1 的整步及 CPU 差异判断等待是否仅改变位置。用 0 与 3 的最后确认和总时间确认异步处理是否追得上新增页。
3. 独立进程跑单因素配对。首先用远端存在派生行索引的 focus 15 验证普通步更新，再开 GPU 同流等待合并。脚本按输入、实际 miss、代码、CPU 布局、开关生效、已确认提交及资源回收检查。未走目标路径会报错，改选有足够窗口或已建立索引的点，不能作负收益计分。profile=fusion 是固定读配置，不是已确认最优。若 BW26 的候选不同，先明确切换固定配置并对两臂同时生效。不要将开关和 profile 同时改动。

```bash
pair28() { python3 -B "$PD/bw28_pair.py" run "$@"; }
pair28 "$RUN/index" index focus 15
pair28 "$RUN/gpu2" gpu2 pressure 5
HISPARSE_INDEX_BATCH_APPEND=1 rt28 one "$RUN/idx-b" focus 15 fusion 0 sdk
HISPARSE_INDEX_GPU_GROUP=2 rt28 one "$RUN/w64-b" pressure 5 fusion 0 windows
```

4. 有足够连续窗口才测 gpu4、gpu8。实际事件、组等待数、失败数、首个等待前已提交窗口数、reader 并行区间并集、GPU 事件跨度、租约持有峰值和整步都要报。若第一个窗口等待加长、后续 READ 失去可用窗口，缩小组宽或回退。只有确有未决提交和反复扫描才运行 `pair28 "$RUN/writer" writer focus 15`。写线程分配设置 BW27_SEAL_CPUS 为同一组允许核，两臂相同，再 `pair28 "$RUN/pin" pin focus 15`。验证真实 TID、迁移和对象发布吞吐。需要改变 DS 写入并发时单独使用 BW26 的 data / metadata / all 对照，保持持久化、私有可见性、幂等和失败恢复不变。DS 读通知用 BW26_READ 的 +notify、+ticket、+join、+idle，在 fusion 下先单项，再按证据合并。对照检查 LANE_STATS、执行线程和日志，计分时关闭。
5. 执行 `CASE27=2861 bash "$PD/bw27-probes.sh" read "$RUN/read-system" pressure 11 fusion`。若返回非零，先检查 final.json，按 [BW27 第 4 节](bw27-field.md) 修复与补采。结合热点选 exit focus 23、local pressure 10、pinned pressure 9，给不同 CASE27，勿无条件复跑全部探针。先短采校准，必要时抓第 128 步到最后确认的实际窗口。更改后用相同目标补最能反证的探针。不要把 onload 的 CPU 栈登记为最后一次提交的证据。
6. 无采样反向 BAAB 用 `--order BAAB`，留出换 BW27_SEED 并用新目录。最终做同一版本四种驻留、混合占比和 [受限内存](bw26-capacity.md) 的关键点。内存约束必须真实生效，记录总请求、排队、完成率、吞吐、p50/p99、峰值内存、重试与拒绝。比较按本地可容纳的 batch 分波与池化更大 batch 完成相同工作量。先固定可行目标，不做耗时巨大的全排列。

## 两站交付

按业务结果、关键阶段、各线程资源、热点代码、单因素反证、无采样复验顺序组织。每个主要增量都给出输入量、耗时、主线程和全进程 CPU、忙核、每行 cycles / instructions、off-CPU、可运行排队、系统调用返回值、上下文切换、迁移和同阶段的有效分母。perf record、report、annotate 对齐函数、指令、DSO 和构建 ID。核对缓存缺失、dTLB、SPE 的访存延迟与本地性，ftrace 的唤醒到运行，BPF 的锁/通知调用者、真实睡眠、超时与空唤醒。CPU 的 dTLB 与 UMMU 分开，给 PMCG 原始事件、单位、空闲对照和 DMA 方向。核对符号率、丢样率、覆盖比例和采样扰动。若某项工具失败，记录失败阶段、命令、原始错误、修复及重试，执行同等目的的替代采集，保留未确认项。不能用工具已安装或自检成功代替实际样本。

在现场自主完成多轮优化。一次只动一个因素，先提出可观测的预测，再改代码、跑字节正确性及相关故障测试，复测指标、留最小补丁，负结果回退。两对都没改变预测指标就换假设。优先给已见改善的候选留独立复验和收尾时间。两类独立干预都无效且已有归因证据，或只剩硬件限制且有同配置原生对照，可停止迭代。最后至少留三成预算做正式复验、曲线和证据清单。不可比、未采全、未命中开关与负结果分开记录。

保留原始文件在现场，不向外传输、不向任何远端推送、不重启物理机。脱敏归档至多 50 个纯文本文件，每个 ≤5,000 行。不要二进制、地址、IP、用户名、凭据、私有目录、对象键。保留运行命令及版本、匿名 case 和源记录摘要、触发开关、分次数据、核分配、分段曲线 CSV、每个假设的正反证、采样摘要及代表热点、失败清单、补丁与干净重放记录。现场报告明确哪些能定因，哪些只有相关性。
