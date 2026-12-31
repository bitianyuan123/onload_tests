# BW29　SHM 复现与 Arm 复测任务

先读[本机结果与口径](bw29-analysis.md)。已在执行的 BW26 或 BW28 保留原目录、构建和配对，完成当前组后再开独立目录。新分支默认关闭新候选。现场只测 B089。不覆盖工作树，不重启物理机，不向外上传文件、原始轨迹或代码。光站优先做 SDK，电站只在真实 Runtime 进入对应读路径时短测。

## 源码与本机 SHM

在新目录通过 HTTPS 获取 `https://github.com/bitianyuan123/onload_tests.git` 的 `codex/bw29-shm-diagnostics`。记录完整 SHA，两端对齐。已有仓库可直接取对应工作树。以下命令先安装或沿用已有 Python、NumPy、pybind11 开发头、C++17、perf、bpftrace 及 tracefs 环境。设置 ONLOAD 为该仓库根目录，WORK 为全新工作目录，PYBIND_INCLUDE 指向含 pybind11/ 的目录。电站部署实际 Runtime 时把 checkout 的 sdk 换成 all。

```bash
set -euo pipefail
umask 077
export PD="$ONLOAD/docs/compat/pd-snapshot"
mkdir -p "$WORK/src" "$WORK/shm" "$WORK/local"
bash "$PD/bw29-checkout.sh" "$WORK/src" sdk
export DS="$WORK/src/ds-b089" BIND="$WORK/shm" OUT="$WORK/local"
export PYTHONPATH="$ONLOAD:$PD${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
cd "$PD"
python3 -B - "$DS" "$BIND" "${PYBIND_INCLUDE:?}" <<'PY'
from pathlib import Path
from measure_rows_cpu import build
import sys
build(Path(sys.argv[1]),sys.argv[2],Path(sys.argv[3]),shm=True)
PY
python3 -B bw24_shm_faults.py "$DS" "$BIND"
python3 -B -m unittest test_bw29_bpf test_bw29_cpu test_bw29_sched
```

先记录 `lscpu -e`、/proc/self/status 的 Cpus_allowed_list、每个 CPU 的 node、thread_siblings_list、cluster_cpus_list、共享缓存列表、频率策略和内存节点。CPU_SET 是本轮允许的 CPU 列表，READERS 为其中两个互异的逻辑核编号，以逗号分隔。CALLER 为独立的提交核。TOOL_CPU 单独放采集器。开发机的 1,2,3 仅用于复现，不能直接作为 Arm 配置。

```bash
: "${CPU_SET:?}" "${READERS:?}" "${CALLER:?}" "${TOOL_CPU:?}"
pair29() {
  local name=$1 kind=$2
  shift 2
  nice -n 12 taskset -c "$CPU_SET" python3 -B bw29_pairs.py "$DS" "$BIND" "$OUT/$name.jsonl" \
    --case "$kind" --readers "$READERS" --caller "$CALLER" "$@"
}
pair29 ab notify --seed 3037 --rounds 6 --turns 2048
pair29 cpu cost
pair29 stats stats
pair29 cores placement --rounds 2
pair29 locality reuse --rounds 2
pair29 plan snapshot --rounds 2
pair29 verify optimized --seed 3037 --preset indexed
pair29 release retirement --seed 3037 --preset indexed
```

`cost` 对照 00、11、11 加位图、11 改由调用者释放、11 加只读视图、11 关闭统计。最后一组只作诊断。每个配置启动独立进程，偶数次执行顺序翻转。确认组使用独立种子和 00。按 case、arm、batch、seed 分组，报告各次 p50、p99、mean.process 和 release，保留所有方向。不要混合不同上下文、亲和、warmup、线程数或校验状态。预留内存应覆盖源对象、SHM 副本和短期构建缓冲。没有空间时缩小 batch 并单列。

## 分开采样

以下 perf 阶段独占执行，脚本在 C++ 读取线程启动后按 TID 附着，并等待 perf 的启停确认。关掉任何正在运行的其他采样器。只在可信本地目录解析 perf.data。通用事件不可用或覆盖率低于 95% 时单列并分组重试，不要将缺测记为 0。保持编译、地址种子和校验一致。

```bash
for event in stat0 stat1 cycles cache-misses; do
  for m in 0 1; do
    n=2048
    if [[ $event == cycles || $event == cache-misses ]]; then n=4096; fi
    dir="$OUT/perf-$event-$m"
    nice -n 12 taskset -c "$CPU_SET" python3 -B bw29_cpu.py "$DS" "$BIND" \
      --mode 11 --readers "$READERS" --caller "$CALLER" --observer "$TOOL_CPU" \
      --mask "$m" --probe "$event" --turns "$n" --out "$dir" >"$dir.json"
    python3 -B bw29_perf.py "$dir" >"$dir.summary.json"
  done
done
```

1. `stat0` 先算每线程 task-clock / 回放墙钟、每批指令、cycles、上下文切换、迁核、缺页和通用 cache miss。再以 stat1 看 dTLB 和分支。独立对照 `--period 1` 与默认 128，保持同样总批数。perf 的回放循环含校验、快照和汇总，计分只算 read + release。不要按两种窗口直接相减。对照 `--io` 只用于判断校验影响。
2. `cycles:u` 与 `cache-misses:u` 分开采。保留 `perf buildid-list`、`perf script -F comm,tid,period,ip,sym,dso,dsoff`、反汇编和符号。仅在 build ID 匹配后将 DSO 文件偏移按 ELF 可执行段映射到反汇编。用 period 加权，注明采样偏移误差。按符号分组有内联误差。开发机匹配的是 x86 的 lock 前缀、带内存操作数的 xchg 及该版 libc 的复制区间，严禁复用这些偏移到 Arm。
3. 按 [BPF 地址匹配](../pd-snapshot/bw29-bpf.md) 独立执行 00/10/01/11。现场只执行其中 B089 组，设置 `DS_NATIVE_READ_ASYNC_CPUS="$READERS"`，将示例的 CPU、DS 和扩展目录替换为本站值，记录 B-00、B-10、B-01、B-11 以及 mutex-B-00 和 mutex-B-11，汇总用 `python3 bw29_bpf_report.py "$OUT" "$OUT/summary.csv" --b089-only`。区分返回 0、实际唤醒、EAGAIN、睡眠及调用点。按 [ftrace 对齐](../pd-snapshot/bw29-sched.md) 复测。用目录名 `free-00-1` 等保存多轮结果。合并时每个 case 的 waves.csv 放在归档根目录下同名子目录，索引 CSV 至少含 case、waves、lost、source_csv_sha256。运行 `python3 bw29_tail.py "$ARCHIVE" "$INDEX" --repetitions 1,2,3`。只比较完整的配对，先检查事件丢失和时间戳。Q 与 W 的定义见主文。
4. 回到真实 SDK 时 SHM 专用探针不直接附着生产进程。先跑 [BW27 工具自检](bw27-field.md)，再按 [BW28 同步栈](../pd-snapshot/bw28-sync.md) 和 [BW26 分段采样](bw26-topdown.md) 关联 SDK 单调时钟、任务 ID、在途 WR、CQE、调度与申请/释放。按可用性用 SPE 分离访存地址、数据来源和访存延迟，检查 cache line 热点。核对 Arm 的 LSE 与 LL/SC 代码生成。无可用事件时报告内核、符号、权限或虚拟化限制和替代证据，严禁宣称已经识别缓存行争用。

## 现场短测

只继承 [BW28 任务](bw28-field.md) 中的环境核对、部署、分角色配置、正确性和归档步骤。跳过旧的源码签出和旧版 SHA。编译时复用兼容依赖缓存，记录 Python SDK、扩展、Worker 三者的实际版本。两端恢复相同的 B089 构建。先控制工作集与拓扑，再切算法。每轮只变一个因素。计分时不要加载探针。

### 光站

先固定 16K、B16、每请求缺 64 行、每任务 512 行、两个原生读取线程。D_CPUS 必须允许所有参与核。BW24_CPUS 是读线程 CPU，BW29_SDK_CPU 为提交者核号，避免与读线程、SQ 提交者、CQ 轮询、关键 IRQ、编译及采样争用。只有 native 多任务读可以指定此变量，单任务或直接读要 unset。不要在开线程前就把整个进程绑到一颗核。先选同 cluster 的不同物理核，再比较同 NUMA 跨 cluster，并单独比较跨 NUMA。固定页位置及 first touch。

```bash
: "${CFG5:?}" "${BW20_MEMORY_MIB:?}" "${D_CPUS:?}" "${RUN:?}"
export BW20_ARM=index BW23_CONTEXT=16384 BW23_WINDOWS=128 BW23_BATCHES=16
export BW23_CHUNK=512 BW23_WIDTH=2 BW23_STAGES=2 BW23_SEED=2027 BW24_HOLDOUT=3037
export BW24_CPUS="$READERS" BW29_SDK_CPU="$CALLER"
export DS_NATIVE_READ_COMPACT_PLAN=1 DS_NATIVE_READ_FAST_ROWS=1 DS_NATIVE_READ_DENSE_PLAN=1
export DS_NATIVE_READ_ROW_MASK=1 DS_NATIVE_READ_ROW_SORT=1 DS_NATIVE_READ_RADIX_SORT=1 DS_NATIVE_READ_SPAN_VIEW=1
A=compact+wide+scope+shared+native
compare29() {
  local name=$1 left=$2 right=$3 round=$4
  for action in plan run audit; do
    taskset -c "$D_CPUS" bash "$PD/bw24-campaign.sh" "$action" "$RUN/$name" "$left" "$right" "$round" || return
  done
}
compare29 mask "$A" "$A+mask" r1
compare29 stats "$A" "$A+stats" r1
```

- 用每任务行数、父对象数和每个父对象长度证明路径生效。仅有开关值不足以证明。结合 Worker/Client 的 `URMA_NATIVE_ROW_MASK` 首次日志、相同形状 trace 的 sort/merge 和 perf 调用栈检查。旧版 ROW_MASK 在稠密输入也可能命中。父对象超过 64 或旧版已命中时不能把差额解释成消除了全排序。128K、B256、4096 行每任务沿用原真实压力形状作回退对照，并检查 SDK CPU、校验、物理在途和业务尾延迟。
- 用 `+caller` 单独比较释放线程，保持相同的 BW29_SDK_CPU。检查释放后的下一批、峰值窗口、对象占用和最终等待。不要把延迟转移到最后一次回收。只在 00 仍有可量化的有效唤醒开销时单独比较 `+notify`、`+ticket`。关闭统计、去掉校验、重用同一数据只作诊断。
- 有方向性收益才继续 r2、r3、hold，再运行 `bw24-campaign.sh score`。恢复每轮相同的环境和形状，按原有验收规则判断。两项均通过再测组合。新假设先改一处，完成正确性、失败释放和反向配对后复测。连续两轮效果落入基线波动或出现可复现的反向结果即停止该方向，保留反例。

### 电站

保持原 Runtime 的相同输入、窗口和核配置，先确认 B64/B256 的真实 remote/mixed 请求有足够的异步 indexed READ，并统计有效任务数和每任务物理父对象数。只在符合位图条件的形状验证 `DS_NATIVE_READ_SPARSE_MASK`。profile 开启时独立切 `DS_NATIVE_READ_DIRECT_STATS`；关闭时它不会生效。进入业务进程前清除 BW29_SDK_CPU。Runtime 的 CPU 核通过现有进程角色和线程工具单独控制，不能继承开发机配置。无命中的形状做一次回退正确性检查，停止无效扫描。保留 pinned、本地、远端相同轨迹的 128 步计时，分别记录 CPU 提交、等读取、GPU 消费、租约归还和最后一次写完成。按普通步和封页步分开，不能把 CPU SHM 的数值加到 Runtime 时延中。

两站在本机保留完整计数、栈、SPE、ftrace、原始分段、失败记录及可重放补丁。精简归档最多 50 个文本文件，每个最多 5,000 行。记录配置与源码摘要、时间边界、所有独立结果、CPU 角色、采样损耗、正反证、未测项和回退条件。不得在归档中放入原始二进制、地址、账号、凭据或私有拓扑标识。
