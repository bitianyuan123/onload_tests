# BW30　光组网与电组网现场执行任务

你负责所在站点的功能测试、性能定位、修改、复验和归档。先读[开发机对照和现场证据](bw30-analysis.md)。完成旧任务当前组并保存后另开工作目录。两站并行，严禁交叉套用拓扑、版本、时间、队列或 CPU 编号。只部署 B089，保留旧构建和原始数据，不重启物理机，不上传文件，不推送现场代码。所有结果、失败记录和可重放补丁只留在现场。

光站负责大批 SDK indexed READ 和真实传输。电站负责 GPU 上的 vLLM HiSparseRuntime、请求交接、写入与有限容量。两站先各自在 Arm 跑小型 SHM 对照，检查开发机观察能否复现。全程使用同一个构建做开关对照。现场只跑实际触发的路径。无法触发时查原因，写清未测，不得算通过。

## 1　准备

为每台机器设置 SITE 和 BW30_BASE，第一台记下 REV30，其他端使用完全相同的 SHA。现场使用 HTTPS。若只能拉取部分仓库，沿用旧目录的对象缓存，新建独立 checkout，核验 SHA，不覆盖旧运行目录。

```bash
set -euo pipefail
umask 077
case "${SITE:?}" in optical) part=sdk;; electric) part=all;; *) exit 2;; esac
export WORK=$(mktemp -d "${BW30_BASE:?}/bw30.XXXXXXXX")
export ONLOAD="$WORK/onload_tests"
git clone --single-branch --branch codex/bw30-local-paths https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export REV30=${REV30:-$(git -C "$ONLOAD" rev-parse HEAD)}
git -C "$ONLOAD" switch --detach "$REV30"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$REV30"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" DS_B089="$WORK/src/ds-b089" VLLM="$WORK/src/vllm"
mkdir -p "$WORK/src" "$RUN" "$RAW" "$WORK/shm"
bash "$PD/bw30-checkout.sh" "$WORK/src" "$part"
export DS="$DS_B089" BIND="$WORK/shm"
export PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
export PYTHONPATH="$PD:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
```

- [版本脚本](../pd-snapshot/bw30-checkout.sh) 固定 DataSystem `codex/bw30-paths-b089@f37e390f789f`、vLLM `codex/bw30-paths-vllm@4edcd6cae2f8`。主线 `codex/bw30-paths-mainline@fd931e8eb05a` 仅开发机验证。现场不运行它。
- 从 [BW26 共同准备](bw26-field.md) 第 1 节 `ubctl ls` 继续。跳过旧 checkout 和旧 SHA。配置 CFG5、各角色环境、独立 A/B Worker、D 上的原生客户端、受信任的 Client READ、Worker 代理和拒绝用例。部署用 [增量构建](bw18-build.md)，两个空闲非计分 NUMA，复用 ccache、未变依赖。重编使用新头文件的库、pybind、Worker，电站重编 vLLM 必需组件和 CUDA 算子。打印进程实际导入路径、Build ID、源码与库哈希，防止误用旧包。禁止新增独立 owner、issuer 服务，禁止用 SHM 模拟代替正式测量。
- 记录内核、CPU 型号、频率策略、cluster、NUMA、设备/EID 和四端口实测流量，分配器和版本、基页、匿名大页、hugetlb、注册与 UMMU 映射粒度。轮询、签发、读取、后台写入、调用线程、观测工具使用可区分的物理核。核对 `/proc/PID/task/TID/status`、实测运行 CPU 和内存位置。不要复制 x86 核号或把本机临时空间上限定为现场值。
- 按 [工具自检](bw27-field.md) 第 2 节和[同步栈验证](../pd-snapshot/bw28-sync.md) 做短阳性对照。修复 perf 工具版本、符号、BTF、tracefs、采集 PID、PMU 实例和权限问题。采不到时报告具体命令、错误、已尝试的修复和替代证据。禁止把缺失值补零。

## 2　两站先做有界 CPU 对照

```bash
cd "$PD"
g++ -std=c++17 -O2 -g0 -fno-omit-frame-pointer -I"$DS/src" -pthread bw30_chain.cpp -o "$WORK/chain"
taskset -c "${SHM_CPU:?}" python3 -B bw30_chain.py "$WORK/chain" --rounds 1 >"$RUN/arm-shm.csv"
python3 -B - "$DS" "$BIND" "${PYBIND_INCLUDE:?}" <<'PY'
from pathlib import Path
from measure_rows_cpu import build
import sys
build(Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), shm=True)
PY
python3 -B bw24_shm_faults.py "$DS" "$BIND"
for mode in 0 1; do
    DS_NATIVE_READ_INSTALL_SLICES="$mode" python3 -B bw30_life_shm.py --ds "$DS" --binding "$BIND" --steps 128 > "$RUN/shm-life-$mode.json"
done
```

SHM_CPU 选一个空闲物理核。若差异集中在 `route`、次缺页或 `bind`，按 [BW30 分析第 5 节](bw30-analysis.md) 单独采 perf、BPF 和 ftrace。若 PMU 复用低于 95%，拆小事件组重试。仅在当前子进程对照现场实际分配器和系统默认，不更改全局配置。小窗与线程交付另按 [BW29](bw29-field.md) 第 2、3 节定位，使用本轮 DS 和 BIND。核对每步数据、实际执行器、未完成任务、释放和索引字节。禁止按 SHM 4 B 标记折算链路带宽。

## 3　光站单独执行

从 [BW26 光站](bw26-optical.md) 继承预算约束和原生 q4c64。以本站复验过的最佳稳定读配置为 A。若没有更强证据，使用下例。确认 128K × 256 × 656 B 的真实 20.5 GiB 历史可驻留，保持 B256 每步 16384 行、4096 行窗、同缺行序列。先做 A 与 `ordinal`，并用相同方式试 `overflow`。只有看到分配、brk、次缺页或 descriptor 分配热点才试 `scratch`。`slices` 只计安装收益，别用它解释持续读。用真正的独立进程，每个名称一个新目录。

```bash
export BW20_ARM=index BW23_CONTEXT=131072 BW23_WINDOWS=128 BW23_BATCHES=256
export BW23_WIDTH=4 BW23_CHUNK=4096 BW23_SEED=2027 BW24_HOLDOUT=3037 BW25_RETIRE=3
: "${BW20_MEMORY_MIB:?}" "${CFG5:?}" "${BW24_CPUS:?}" "${D_CPUS:?}"
A=compact+wide+scope+shared+native+balance+defer
pair30() {
    local variant=$1 round=$2 action
    for action in plan run audit; do
        taskset -c "$D_CPUS" bash "$PD/bw24-campaign.sh" "$action" "$RUN/sdk-$variant" "$A" "$A+$variant" "$round"
    done
}
pair30 ordinal r1
pair30 overflow r1
```

- 读取阶段必须满足 trace 相同、精确字节、WR=completed、无持续 BIND 和 READ RPC、无意外回退、异步任务和租约全部归还。`bw20_linear.audit` 要求打开 slices 时真实批次数等于父对象数。检查 pybind 已加载的物理索引、冲突命中、按线程空向量上限、峰值 RSS、分配器和每窗次缺页。`ordinal`、`overflow`、`scratch` 的环境记录只证明配置，必须另给触发证据。缺计数时给现场诊断构建补计数再复测。
- 先按 [BW28 光站](bw28-field.md) 的 `bw25-flight.sh`、`bw28_flight.py`、`diag_sdk26` 收集一次 A 与最佳 B 的同负载诊断。用每 SQ 的 post/CQE 时间戳积分得到在途量和断供时间，禁止用配置深度或各 SQ 峰值之和代替。比较相同有效行的计划 CPU、签发 CPU、轮询 CPU、真实端口增量和数据完成时间。必要时只改变一个因素，比较单读者与多读者、同 cluster 与跨 cluster、同一和多设备。保留逐 WR 完成和异常语义，不启用未经验证的组尾完成。
- 若慢批集中在 `read_index_async_reap_ns`，按 BW29 在相同请求上对照由原读取线程或调用者归还，固定归还者后再比较即时等待与有界延迟归还。采集 `retire → 原线程被唤醒 → 首次运行 → 解除引用 → Drain 返回` 和在途窗口高水位。`reap` 计时不含外层互斥锁获取，额外量取进入等待和获取锁的时间。失败或资源压力时必须推进回收。
- 仅把有单项证据的组合送入正式轮次。若 `ordinal+overflow` 胜出，先对组合单独跑 `pair30 ordinal+overflow r1`，然后执行以下步骤。另短测 B64 和小窗验证无回退，报告每批 CPU、均值、p99、有效 GB/s、同类裸 URMA 比例及比较条件。

```bash
winner=ordinal+overflow
for r in r2 r3 hold; do pair30 "$winner" "$r"; done
taskset -c "$D_CPUS" bash "$PD/bw24-campaign.sh" score "$RUN/sdk-$winner" "$A" "$A+$winner"
```

## 4　电站单独执行

先按 [BW26 电站](bw26-electric.md) 第 1 节核对真实 GPU、`HiSparseRuntime`、`SourceLayer`、CUDA 内容校验、CoW、未授权拒绝、异步失败、封页可见性与撤销。`hisparse_copy_registered_reuse` 也应存在。以下为单层真实 Runtime 的 128 步可复现合成轨迹，不能解释成模型服务 TTFT 或 TPOT。保持相同的请求数、top-k、miss、内存位置、分配器和窗口。用 `BW23_SOURCE_STAGES=1` 单独做诊断，关闭后另测正式时延。

```bash
export PYTHONPATH="$VLLM:$PYTHONPATH"
source "$PD/bw25-env.sh"
life30() (
    set -eu
    local suffix=$1 profile=$2 group=$3 index=$4
    local out="$RUN/life-$suffix"
    bw25_profile "$PD" "$profile"
    export DS_NATIVE_PD_PROFILE=1 BW23_SOURCE_STAGES=1
    python3 -B "$PD/bw20_runtime.py" one "$group" --only "$index" --out "$out" \
        --config "${CFG5:?}" --local-mib "${BW20_LOCAL_MIB:?}" --remote-mib "${BW20_REMOTE_MIB:?}" \
        --host-mib "${BW20_HOST_MIB:?}" --gpu-mib "${BW20_GPU_MIB:?}" --reserve-mib "${BW20_RESERVE_MIB:-3072}" \
        --export packed --sample 0 --seed 2027
    python3 -B "$PD/bw30_evidence.py" "$out"/*.json > "$out.cost.jsonl"
)
unset DS_NATIVE_PD_PROFILE BW23_SOURCE_STAGES DS_NATIVE_PD_CONFIRM DS_NATIVE_PD_BATCH DS_NATIVE_PD_INDEX DS_NATIVE_PD_BITMAP
life30 remote-base bw23 focus 15
life30 remote-batch slices focus 15
life30 local-base bw23 focus 14
```

1. 先对照三份 `source_cost`。报告历史生成、写 Extent、journal/fsync、发布、领取、角色展开、物理授权、安装、释放、删除各自次数、调用线程 CPU、进程 CPU 和墙钟。`history_put_extent` 内含生成和写入，不能重复加。对耗时最高者在 A/B Worker 分别取同一操作的调用次数和服务时间。确认 BW26 容量实验的 157.84 s 准备、41.43 s 释放中，哪部分来自人为造数，哪部分真实推理仍需承担。必要时加同一已创建历史、重新获取合法新票据的实验，不能重用已领取的票据。
2. 按 [P/D 语义和失败条件](../pd-snapshot/bw30-life.md) 在独立子进程分别尝试 `DS_NATIVE_PD_BATCH=1`、`DS_NATIVE_PD_CONFIRM=1`、`DS_NATIVE_PD_INDEX=1`、`DS_NATIVE_PD_BITMAP=1`，例如 `(export DS_NATIVE_PD_BATCH=1; life30 batch-only bw23 focus 15)`。确认服务端新建回执实际生效。连续区间没有权限热点时只做功能验证。诊断与计分目录分开。对正式准入与释放另做相同输入的 ABBA / BAAB，关闭采样，比较 `admission_ns`、`retire_ns` 和整个请求生命期，独立于 decode 评分。丢回执、重放、双领取、跨请求切片、在途释放和清理失败任一不通过均不得启用。
3. 新行采用 [mirror](../pd-snapshot/bw30-write.md)，本地映射读采用 [alias](../pd-snapshot/bw30-runtime.md)。先测下列对照。`bw25_accept.py` 复核每臂标记、真实单行计划、别名命中、切片批次数和回收。若本地纯直读走 `hisparse_mapped_pairs`，不会触发 `hisparse_copy_registered_reuse`，需选混合分流或实际进入该函数的路径。保留未触发记录。`HISPARSE_ROUTE64=1`、`HISPARSE_READ_VIEWS=0/1` 在相同输入下手工独立配对。`HISPARSE_RESIDENT_VECTOR_MIN` 仅在已启用 mirror 时测试。需要跨层收益时另走真实 Worker 至少两个同组层。

```bash
trial30() { bash "$PD/bw25-runtime.sh" "$@"; }
trial30 plan "$RUN/mirror" boundary 5 mirror r1
trial30 run "$RUN/mirror" boundary 5 mirror r1
trial30 run "$RUN/alias" focus 14 alias r1
trial30 run "$RUN/ordinal" pressure 5 ordinal r1
```

4. 按 [实际缺行轨迹](bw26-shape.md) 重放 pressure 5 与 focus 15。比较 SDK、GPU 上真实 Runtime 及单独 CUDA 工作，带齐每步时间线。光站胜出项在本站单因素重测，尤其保留小窗负例。仅对训练有效的项补 r2、r3、hold 并执行 `python3 -B "$PD/bw25_accept.py" final "$RUN/mirror" boundary 5 mirror`，其余项替换对应目录和形状。最后一次写入完成前不停止计时。观察第 1、63–65、127–128 步及最后确认，检查提交到后台开始、服务、主线程到达、完成通知、页表安装和释放时刻。
5. 只对胜出组合或稳定基线按 [电站最终矩阵](bw26-electric.md) 和[容量限制](bw26-capacity.md) 做一次。至少覆盖四驻留 B1/4/16/64/256、混合 B256 本地 0/25/50/75/100%、两种访问模式及封页，并对 16 GiB 下相同到达序列比较多波 pinned、本地 DS、远端 DS、混合。先短测容量安全，报告 cgroup 内存、hugetlb、SHM、锁页、OOM、换页、峰值和启动成本。分别列准备、纯回放、最终写确认、释放、总完成时间及排队。若没有任何改变，只重复能澄清盲区的代表点，引用旧矩阵时标明旧版本，不能声称新版本全覆盖。

## 5　两站采用同一归因方法

1. 以同一输入同一阶段划窗，给出进程 CPU/墙钟、每线程利用率及关键路径，按行、页、窗、WR、确认组归一。先区分正在执行、已唤醒未运行、锁或条件等待、GPU/设备完成。SDK、CPU、GPU 和网络可能重叠，不能相减当作独占时间。
2. 依次用 [BW26 系统分析](bw26-topdown.md)、[BW29 BPF](../pd-snapshot/bw29-bpf.md)、[ftrace](../pd-snapshot/bw29-sched.md) 做独立采样。perf stat / record / annotate 看每行 cycles、指令、IPC、前后端停顿、分支、缓存、dTLB、分配热点和原子指令。Arm SPE 给出地址所属数组、访问层级和延迟。BPF 分离 futex WAIT、WAKE 返回数和等待地址，关联同地址持锁栈、brk、mmap、缺页和系统调用耗时。ftrace 对齐 wakeup/switch/迁移和慢步。调度问题固定请求后换 cluster，对原子热点先核对 LSE 和共享缓存行，再试按线程归并。仅按平台支持的 PMU 定义解释事件。单条 ldaxr 占比、cache-misses 或 UMMU 命中率都不能单独证明根因。
3. 每个主要瓶颈给一项反证和一组同形状配对。先预估一组运行时间，每站优先处理前两项。连续两次无方向性、已确认未触发且无适用场景、或收益被额外等待抵消就停止该方向。允许就新热点迭代实现、增加测试、保留独立补丁，用干净版本重放。只在正确性、资源有界且独立复验通过时保留。沿用脚本的判据，Runtime 持续读写的训练与留出均值比 ≤0.95、p99 ≤1.05、CPU ≤1.10。生命周期优化单独看相应阶段和全生命周期，并核对持续读写没有退化。没有结论时报告不确定性，勿为正结果反复加轮。
4. 交付按站点独立归档，不超过 50 个文本文件，每个 ≤5000 行，无二进制。保留版本、构建、分配器、拓扑别名、命令、缺测、原始分段数字和样本范围、每轮反例、最终留出与可重放补丁。不要包含地址、凭据、实际 IP、原始请求、perf.data 或密钥。用每轮散点和按 batch 的耗时曲线说明因果证据与剩余不确定性。不得外传。
