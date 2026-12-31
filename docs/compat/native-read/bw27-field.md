# BW27 现场任务　把耗时增长定位到可验证的资源和代码

请在本站独立执行以下任务。电站负责真实 vLLM HiSparseRuntime 单层回放和对象提交。光站负责单进程 SDK indexed READ 和 URMA 的供给能力。两站都要完成工具链自检、真实负载采样、单因素干预、无采样复验。先看 [BW27 分析](bw27-diagnosis.md)。允许在现场修改采集脚本、业务代码、线程布局和编译选项，保留可重放的最小修改。现场只测 B089。不要上传、推送或外传文件，不重启物理机，不复用其它站的地址、端口、核号或历史结果。

## 1　接续已有现场

先保存正在执行的试验和原始目录。使用新目录，复用 BW26 的 B089、vLLM 和匹配 ABI 产物，不必重复编译整个 DS。每台参与主机执行下列命令。本站第一台选定 REV27 后传给同站其他终端。SITE 和 BW26_BASE 使用本站值。

```bash
set -euo pipefail
umask 077
case "${SITE:?}" in optical) part=sdk;; electric) part=all;; *) exit 2;; esac
export WORK=$(mktemp -d "${BW26_BASE:?}/bw27.XXXXXXXX")
export ONLOAD="$WORK/onload_tests"
git clone --branch codex/bw27-causal-profiling --single-branch https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export REV27=${REV27:-$(git -C "$ONLOAD" rev-parse HEAD)}
git -C "$ONLOAD" switch --detach "$REV27"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$REV27"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" DS_B089="$WORK/src/ds-b089" VLLM="$WORK/src/vllm"
mkdir -p "$WORK/src" "$RUN" "$RAW"
bash "$PD/bw26-checkout.sh" "$WORK/src" "$part"
export PYTHONPATH="$PD:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
```

沿用 [BW26 共用部署](bw26-field.md) 第 1 节的设备、编译、分角色启动、D 端核查和计时隔离，跳过旧版 clone。电站再用 [GPU 装载检查](bw26-electric.md) 第 1 节。记录加载的 Python 文件、库哈希、构建 ID、是否保留符号。DS B089 固定 32070574a67dc94787818a655c69e808bd58bd93，电站 vLLM 固定 a70aec72494d5f28ee41693ae0b622147fda24bb。只用本站专用信任域已验证的直读配置。核对 D 发起一次会话，A/B 仍是原生 Worker，预绑定后无 READ RPC、无隐藏回退，字节、授权、租约和回收闭合。原有 GPU 端容量验收若仍在运行，保留，不和诊断并跑。

## 2　先证明工具可用，再证明采到实际代码

在与负载相同的软件栈和允许 CPU 集内执行。D_CPUS 覆盖读者、提交、轮询和写入核。TOOL_CPU 是另外一个空闲物理核，PROBE_CPU 用带 SPE 的空闲核，ANCHOR 是固定提交者或轮询者的核。PMUS 为实际的 UMMU PMCG 编号。不要在只允许 TOOL_CPU 的 shell 内生成全机布局。

```bash
: "${TOOL_CPU:?}" "${D_CPUS:?}" "${PROBE_CPU:?}" "${ANCHOR:?}" "${PMUS:?}"
export TOOL_CPU D_CPUS PMUS BW27_SPE=${BW27_SPE:-arm_spe_0}
export BW27_SPE_PERIOD=65536 BW27_PERF_MAX_MIB=256 BW27_SCHED_SOURCE=perf
perf version --build-options >"$RAW/perf.private"
python3 -B "$PD/bw23_system.py" doctor >"$RAW/inventory.private"
python3 -B "$PD/bw27_affinity.py" --cpus "$D_CPUS" --exclude "$TOOL_CPU" \
  --anchor "$ANCHOR" --widths 1,2,4,8 >"$RAW/affinity.private" || cat "$RAW/affinity.private"
for kinds in threads,stat,syscalls,cpu,cache,sched,ftrace,bpf,spe,ummu waitstack; do
  dir="$RAW/pre-${kinds%%,*}"
  python3 -B "$PD/bw27_doctor.py" --out "$dir" --cpu "$PROBE_CPU" --kinds "$kinds" \
    --spe "$BW27_SPE" --pmus "$PMUS" || cat "$dir/doctor.json"
done
```

自检使用可控进程。waitstack 必须看到已知 C 调用者。逐项看 doctor.json 的 stage、actions、commands、timed_out 和原始错误。失败时先修复本站工具，换新目录只重跑失败种类。自检结果不得进入应用性能表。

|失败类型|必须完成的排查与复验|
|---|---|
|perf、BPF、tracefs 无数据|确认与工作进程相同 PID 命名空间、tracepoint format、tracefs 独立实例、BTF 和 bpftrace 编译日志、匹配内核的 perf 版本和事件权限。恢复可用的本地软件包或指向已安装的正确二进制。保留最小复现与返回码。不要清空其他观测者的 trace 缓冲|
|调度字段为零|检查 sched_schedstats 实际状态，必要时在专用窗口暂时启用并还原。用 sched_switch、sched_waking/wakeup、migrate 和线程 schedstat 交叉核验。perf sched 不可用时可用 tracefs，明确与 ftrace 同源。CPU 迁移需记录实际执行核和迁移方向|
|地址有样本却无函数|对照运行时映射和 perf buildid-list，恢复匹配的未剥离 so 或独立 debug 文件。必要时对热点模块单独加 -g -fno-omit-frame-pointer。对照 libpython、libc、DS、provider、CUDA 及匿名映射。保留编译变化，复测其扰动，不用另一个构建的符号解释地址|
|SPE 解码慢或缺少数据来源|确认 arm_spe 设备覆盖 CPU，perf 支持 AUX，检查丢失、data_src、addr、访存层次和指令。只采单个忙线程或 0.12–0.20 s，周期过密乘 4，样本不足则反向调整。单文件解码设总时限，分开保留 record、script、解析错误，不能再无限等待|
|UMMU 全零或计数无效|逐个 PMCG 核对 sysfs 事件和实际 DMA 所在 IODie。用有效 READ 的前空闲、负载、后空闲三段核对。CPU 自检无 DMA 不能证明该 PMCG 失效。原始 hit_rate 按驱动口径解释。不能用 CPU dTLB 或大页申请结果替代设备页表证据|

各项缺测都要给出**原命令、失败阶段、首条错误、独立最小用例、修复、重试、剩余限制**。有工具缺口时继续其余工作，结果标缺测。真实无长等待时保留已覆盖的窗口、进入/返回数、阈值和调度证据，不伪造调用栈。

## 3　电站先分离请求数和字节数

D 终端从本站已通过的部署恢复 CFG5、D_CPUS、BW20_LOCAL_MIB、BW20_REMOTE_MIB、BW20_HOST_MIB、BW20_GPU_MIB，确保子 shell 可见。预留量和实际容量按本站校验。每次运行用新目录。

```bash
export CFG5 D_CPUS BW20_LOCAL_MIB BW20_REMOTE_MIB BW20_HOST_MIB BW20_GPU_MIB
export BW20_RESERVE_MIB=${BW20_RESERVE_MIB:-2048} BW20_ARM=t1 BW27_SEED=3037
export HISPARSE_BW26_VLLM_PINNED=1 BW23_WIDTH=4 BW23_STAGES=4 BW23_CHUNK=4096
for group in pressure focus equalrows; do
  bash "$PD/bw27-runtime.sh" plan "$RUN/$group" "$group" 0 >"$RUN/$group.plan.json"
done
bash "$PD/bw27-equal.sh" "$RUN/same-remote" remote bw23
bash "$PD/bw27-equal.sh" "$RUN/same-local" local bw23
bash "$PD/bw27-equal.sh" "$RUN/same-pinned" pinned bw23
bash "$PD/bw27-runtime.sh" one "$RUN/grow256" pressure 11 bw23 0 none
```

对照 B64 × 1,024、B128 × 512、B256 × 256，首步按全冷另报。随后 127 步均为 65,536 行、41 MiB。只用 122 个普通步作主要比较。B64 scatter 可复用首例，与 B256 scatter 组成等每请求缺行数的另一条曲线。equal-rows 对实际逐请求 miss、远端总字节、配置、预算、设备和构建自动检查。若实际驻留算法改变缺行数，审查原因并重设输入，严禁用期望值代替实测值。固定有效载荷仍改变 top-k 扫描量、写入行数、工作集与触页数。继续用只读、同地址和分段对照区分。

```bash
rt27() { bash "$PD/bw27-runtime.sh" "$@"; }
rt27 one "$RUN/seg64" pressure 5 bw23 0 stages
rt27 one "$RUN/seg256" pressure 11 bw23 0 stages
rt27 one "$RUN/windows64" pressure 5 bw23 0 windows
rt27 one "$RUN/windows256" pressure 11 bw23 0 windows
rt27 controls "$RUN/local-controls" pressure 10 bw23
rt27 controls "$RUN/remote-controls" focus 23 bw23
rt27 one "$RUN/writes" focus 23 bw23 0 seal
for level in install row sdk; do
  rt27 one "$RUN/meta-$level" focus 15 bw23 0 "$level"
done
```

pressure 的 pinned/local/remote 分别为 B64 的 3/4/5、B256 的 9/10/11。focus 的 reuse90 分别为 13/14/15、21/22/23。核对计划。0 正常，1 在新增行之前显式等 GPU，2 跳过新增行，仅作历史读取对照，3 保留完整私有页到最后确认。1/2/3 不能进入正式分数。比较普通步、64/128 步、最后等待、全 128 步加确认、准入、对象回收。页表三个插桩层次互相包含，分开跑，只看真实启用的调用。summary.json 的 curve 可逐步作图。计时开关带来扰动，须另测无插桩。

## 4　电站系统采样和查漏

先做 B256，按相同设置复验 B64 最关键的差异。每次只采指定组，SPE、CPU、cache、futex 和对象确认各有独立窗口。若短负载错过事件，切到更早的步骤。脚本默认只自动补最先缺的三项，余项必须手动补齐。B256 开销高，禁止为一项缺测重跑整个矩阵。

```bash
probe27() {
  local id=$1 target=$2 group=$3 index=$4 dir="$RUN/probe-$1"
  CASE27="$id" bash "$PD/bw27-probes.sh" "$target" "$dir" "$group" "$index" bw23 || {
      test -s "$dir/final.json" && cat "$dir/final.json" || return 2
  }
}
probe27 2711 read pressure 11
probe27 2712 exit focus 23
probe27 2713 local pressure 10
probe27 2714 pinned pressure 9
probe27 2715 read pressure 5
```

read 检查主机 onload；local 检查本地 DS 写入区间；pinned 检查末事件等待；exit 检查最后一批确认和最后一步。三种存储位置都要另外看 GPU 事件及 e2 前置同步引起的耗时迁移。对比不同位置必须使用同一阶段和整步口径，不能直接相减不同目标的样本数。若 B64 的 BPF 装载时间超过有效窗，先在同一负载缩短跟踪时间，或在本站为相同输入重复独立的 128 步采样并逐次对齐，不能将 B256 的样本登记为 B64。命令示例以读取段为例。

```bash
export CASE27=2711
d="$RUN/probe-$CASE27"
rt27 sample "$d/wait-read" pressure 11 bw23 0 none --kinds waitstack --start-step 3 \
  --seconds .2 --bpf-seconds 3 --crop-tail || test -s "$d/wait-read/compact.json"
mapfile -t parts < <(find "$d" -mindepth 1 -maxdepth 1 -type d -exec test -s '{}/compact.json' \; -print | sort)
python3 -B "$PD/bw27_target.py" --case "$CASE27" --target read --out "$d/recheck.json" "${parts[@]}"
python3 -B "$PD/bw26_topdown.py" --scope runtime --case "$CASE27" \
  --kinds threads,stat,cpu,cache,sched,ftrace,syscalls,bpf,waitstack,spe,ummu \
  --out "$d/threads-and-hotspots-supplement.json" "${parts[@]}" || test -s "$d/threads-and-hotspots-supplement.json"
```

脚本自动保存每组 threads-and-hotspots.json。手动补采后按上例替换匹配目标、case、group、index 和仪器，另存带补充样本的报告。exit 使用 seal，其他目标 none。需要同一回放同时验收读取、最后一步和最后确认时，对 pressure 11 在同一 case 下补一次 CPU 采集，从第 120 步左右开始，时长覆盖最后确认，加 --crop-tail，保持 none 和原命令。最后一步索引为 127。若缺真实调用者，检查 waitstack 的调试符号、等待阈值 BW27_WAIT_US、跟踪线程和唤醒者。对照 B Worker、写入线程的相同时间段。CPU 时钟不跨主机相减。调整 BW27_ARM_STEP、BW27_CPU_SEC、BW27_CLOSE_OFFSET 让最后确认被覆盖，检查实际交集。

验收看原始目录的校验、采集状态、目标阶段重叠、样本数量和符号率。目标至少覆盖传感器时间的 10%，perf 类各自整组至少 100 样本，目标段至少 20 个且可解析率至少 70%。SPE 要有访问足迹和数据来源，UMMU 要有空闲对照，waitstack 要有真实等待和可辨识的调用者。target_observed 只表示目标段可见。full_gaps、missing、limited_symbols、capture_failures 和没有足够有效动态范围的对照均须逐项报告。短窗无故障证据时不得据此排除瓶颈。

## 5　光站独立验证 SDK、CPU 与端口

执行 [光站步骤](bw26-optical.md) 的环境准备，先用一组已验证 SDK 形状对齐旧版，再用 [SDK 形状对照](bw26-shape.md) 的逻辑输入。不要加载 SHM，验证 Client 直读和 WR 完成，保持同一 PID、同一会话内的 4 SQ 起点。每腿进程独立。

```bash
unset BW26_SHM_BINDING BW26_SHM_DS BW26_SHAPE_ORDER BW26_SHAPE_READ BW26_SHAPE_REFILL BW26_SHAPE_MIN
export BW27_WORKERS=4 BW24_CPUS
for spec in 'scatter 64' 'reuse50 128' 'reuse75 256'; do
    read -r pattern b <<<"$spec"
    bash "$PD/bw26-shape.sh" logical "$RUN/shape-$b" "$pattern" "$b" 3037
done
```

复核后三组首步以后的每一步都是 16 窗、41 MiB。逻辑轨迹缺少 GPU 实际淘汰，必须独立标注。电站若确认瓶颈与缺行布局相关，按 [实录方式](bw26-shape.md) 在电站本机用 captured 重放，不能从光站复制数据。光站在 scatter 64 固定地址顺序下，一次只改 BW27_WORKERS=2/4/8 与对应长度的 BW24_CPUS。该开关会同时改变读者并发上限，必须记录实际活跃数。把 4 个读者的 CPU 核从同 cluster 切换到同 NUMA 另一 cluster 时，保持其他角色不变。不同核列表不能覆盖同一结果。单窗同步路径用 scatter 4。高深度对照用 BW26_SHAPE_REFILL=1，先确认窗口字节预算能同时容纳全部行。

[SDK 系统采样](bw26-topdown.md) 中的 diag_sdk26 函数和最终审计继续使用，案例号另起 2721。按照 threads/stat/syscalls、CPU、cache、sched/ftrace、BPF、SPE、UMMU 分组使用新目录。SPE 加 --seconds .2 --decode-timeout 75。完整输入与预建输入单独 case。对工作量等价的输入，使用同一设备、同一方向、同一消息大小、相同地址分布和相同队列配置，比较原生 URMA、预建输入与 SDK 全路径。SDK 128K B256×64 行的结果不能直接当成 16K scatter 的对应成本。

必须同时记录每条 SQ 的实际 WR 在途量、post 次数、链长、CQE/WR、首次提交至最后完成、队列为空且仍有待发工作的时间、每线程 CPU、每行 cycles。逐端口读清计数只允许一位采集者，先测空闲底噪；记录实际参与路径、方向、统计口径及有效测量区间。对比原生与 SDK 的 WR/s 平台时排除小包速率限制，不能以平均 GB/s 推断链路空闲。无硬件计数就明确保留该问题。

## 6　依据现象选择干预，并证明收益

两站各自选有直接证据的首要原因，按 [干预表](bw27-diagnosis.md) 自主修改并复测。优先做可推翻猜想的试验。

- 远端 GPU 窗口占用长时，固定 4 窗和相同轨迹，仅改 BW27_DEFER=0/1/2。检查实际推迟次数、首个 event 等待前提交量、事件等待/归还租约各自时间、窗口峰值和正确性。对照 stream、map 时另起一组。若原生 C++ 读者未生效，不能归因于原生线程池。
- 同步热点先查命令、返回值、锁地址归类、调用者、唤醒者和调度。按线程拆分 WAIT 内离开 CPU 和已唤醒未运行。验证通知合并、有限自旋、批回收。若某次 syscall 耗时长，必须记录次数、调用栈和该线程关键路径贡献。用现场 bpftrace 对排名靠前的非 futex 系统调用配对 enter/exit，统计返回值、分布和未配对数。采样器 CPU 放在工作核外。
- 写入重点比较后台每组页数 BW23_GROUP、工作线程 BW23_WRITERS、独立核集合 BW27_SEAL_CPUS、字节预算和任务等待时间。每次只改一项。验证提交失败、结果未知、重试、并发读和对象释放。任何延迟确认都要计入完整服务时间，不能降低可见性要求。
- 对独立热函数保留 per-thread perf record/report、annotate、指令偏移及调用栈。SPE 给出访问层次、访存异常、页和 cache line 分布。核对处理器实际支持的指令和二进制，才做 NEON/SVE2、LSE 或标量版本对照。新代码须有不可用时的回退和等价测试。

无采样 ABBA 先做一组，发现方向后再反向、换独立种子复验。报告每腿原始值、组内比值、波动和失败，不以单次 p99 或单个 perf 热点决定。出现错读、权限错误、漏确认、泄漏、超预算立即停用候选并修复。两次独立对照均无法改变预测的中间指标就换假设。关键指标已改善但总时延不变时记录被哪一段抵消。连续两类独立干预无改善且已解释主要增量，可结束寻优。缺测需单列并给出现场可重放的失败命令，不能宣布已查明根因。

## 7　现场归档

保留原始 perf、BPF、trace、私有配置和诊断目录在原机。汇总目录限 50 个文本文件、每个最多 5,000 行，无二进制、完整地址、真实主机名、IP、私有路径、对象键和凭据。不得上传。至少包括版本与命令、用例与缺测矩阵、普通步和页边界曲线数据、分阶段 CPU、独立线程和系统调用、热点和指令偏移、SPE 和 UMMU、端口与实际在途、对照结果、负例、补丁及复验。保留每项的匿名试验编号、输入摘要、原始记录摘要、样本分母、丢失数、符号率和审计状态。输出两段清晰结论，哪种资源限制了本站的处理速率，以及哪项更改在保持完整语义时实际减少多少整步时间。无法回答的项要给出精确原因和最小补测。
