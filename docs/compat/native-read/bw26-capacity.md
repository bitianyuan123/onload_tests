# BW26 电组网 · 真实主机内存限额与队列完成时间

沿用本次冻结的 B089 二进制、SDK、vLLM、CPU 掩码和 Runtime 参数。只在电站运行。D 为推理端进程，A 为本地 DataSystem Worker，B 为远端 Worker。外层监督程序只启动和观察测试进程，不参与读写。控制组限制在分配前生效，不能把已经建好内存池的 Worker 迁入组。

同一时刻到达 256 个请求。每请求 128K 历史、每行 656 B、单层 82 MiB，合计 20.5 GiB。每个请求 128 步，K=1024、reuse90。A 与 D 合计硬上限 16 GiB。pinned 单独用新的同限额组。对照 vLLM 原生精确注册、同一服务中的本地 DS 小批分波、远端 DS 大批和本地请求占 25% 的混合大批。全 HBM 另见常规矩阵。比较单层 KV 路径的服务时间，不能据此报告真实模型 TPOT。

## 1　先找出分配失败的阶段

沿用 D 的无插桩终端。确认 VLLM、ONLOAD、DS_B089、PD、RUN、CFG5、HISPARSE_OPS_LIBRARY 已设置，使用本轮最终参数。先保留 BW25 失败日志。检查 `ulimit -l`、已有 GPU 驻留、控制组父级可用量、组内进程以及 `/proc/swaps`。v1 使用实际 memory 控制器目录，v2 选择已授权 memory 控制器的父目录。若受限，改用该站点授权的父目录，禁止更改系统根组或全局 swap。脚本只接受新建的 bw26-* 组。

```bash
set -euo pipefail
umask 077
: "${PD:?}" "${RUN:?}"
if [[ -z ${CG_PARENT:-} ]]; then
    if [[ -f /sys/fs/cgroup/memory/memory.limit_in_bytes ]]; then
        CG_PARENT=/sys/fs/cgroup/memory
    else
        CG_PARENT=/sys/fs/cgroup
    fi
fi
export CG_PARENT
cap="$PD/bw25_capacity.py"
limit26() { bash "$PD/bw25-limit.sh" "$@"; }
probe26() {
    local allocator=$1 b=$2 pdir grp rc
    pdir=$(mktemp -d "$RUN/preflight-$allocator-$b.XXXXXXXX") || return
    grp="$CG_PARENT/bw26-pre-${BASHPID}-$RANDOM"
    limit26 create "$grp" 16384 || return
    printf '%s\n' "$grp" >"$pdir/cgroup.private"
    rc=0
    python3 -B "$cap" probe --mode pinned --allocator "$allocator" --pinned-batch "$b" \
        --out "$pdir" --cgroup "$grp" >"$pdir/command.private" 2>&1 || rc=$?
    printf 'allocator=%s B=%d rc=%s report=%s\n' "$allocator" "$b" "$rc" "$pdir"
    if [[ -f "$pdir/pinned.failure.jsonl" ]]; then cat "$pdir/pinned.failure.jsonl"; fi
    if [[ -z $(cat "$grp/cgroup.procs") ]]; then rmdir "$grp" || true; fi
    return "$rc"
}
probe26 vllm 16 || echo '先核对失败阶段'
probe26 torch 16 || echo '保留 PyTorch 分配器负例'
```

可在 D 允许的空闲核设置 `BW26_OBSERVER_CPU`。只绑定外层监测线程，要求与 D 的签发、轮询、调用和其他测试核分开。监督进程留在限制外，子进程经 `bw25-limit.sh exec` 进入组后才加载 CUDA 和 vLLM。不要再使用 BW25 的 `limit25 exec ... python ... run`。受限进程被杀时，外层继续写失败证据。

两次 probe 使用相同 KV 形状和第一波输入，分别执行一次 128 步。记录 `*.memory.jsonl` 中的 before_cuda、after_cuda、before_allocate、after_allocate、history_resident、after_step_1、after_release，单位均为字节。查看未完成之前的最后一次记录，找出增长发生在导入、CUDA 初始化、注册、首次触页还是第一步。结合 `*.failure.jsonl` 中的退出码、组内事件变化、峰值、现场同时段内核 OOM 日志与 memlock 限制判断。v1 failcnt 不代表 OOM kill，SIGKILL 单独不能证明超限。THP 的 AnonHugePages 允许非零，显式 HugetlbPages 与 VmSwap 必须为零。v1 还要求 swappiness=0、memsw 同限或系统没有 swap，持续采样总交换量。v2 验证 memory.swap.max=0 与实际占用。

- 两者均失败时，先处理最后一次成功记录之前的公共初始化成本。若是注册限制或配置错误，修正后只复测受影响点。不要继续重复已确定失败的整组测试。
- 原生 B16 成功时，由实测基线占用及每请求增量估算最大波宽。保留 1–2 GiB 余量，优先在 128、96、64、32 中试一个最大可行值，例如 `probe26 vllm 128`。失败再减半。波宽上限 128 是本轮对照约束，不能当作平台容量上限。
- PyTorch B16 通过后，如需准确比较分配器，再按已选原生波宽补一次同形状 probe。探测含额外取样，不能进入主分数。不要反复探测直至触发 OOM。
- 不能获得有效原生 pinned 结果时，仍完成其余三项，保留带原因的失败和缺项。不能用 torch 成功值代填原生对照。

## 2　正式分波和受限 A Worker

在 D 终端把 PIN_BATCH 设为确认过的可用值。主测试中的每种模式只执行一次。每种模式生成独立的波次账，失败时保留原目录。pinned 对照不需要 A，在启动受限 A 之前完成。若该模式失败可继续后续 DS 采集，最终验收会拒绝缺项。

```bash
: "${PIN_BATCH:?设置实测 pinned 波宽}"
export CGP="$CG_PARENT/bw26-pinned-$$-$RANDOM" CG="$CG_PARENT/bw26-ds-$$-$RANDOM"
limit26 create "$CGP" 16384
limit26 create "$CG" 16384
printf '%s\n' "$CG" >"$RUN/worker-group.private"
common=(--allocator vllm --limit-mib 16384 --local-mib 7168 --remote-mib 32768 \
        --pinned-batch "$PIN_BATCH" --local-batch 64 --seed 3037 --out "$RUN/capacity")
python3 -B "$cap" plan "${common[@]}" >"$RUN/capacity-plan.json"
printf '{"control":26,"allocator":"vllm","limit_mib":16384,"local_mib":7168,"remote_mib":32768,"pinned_batch":%d,"local_batch":64,"seed":3037}\n' \
       "$PIN_BATCH" >"$RUN/capacity-config.json"
python3 -B "$cap" run "${common[@]}" --mode pinned --cgroup "$CGP" || echo 'pinned 失败，保留缺项并继续 DS 三组'
```

在 A 终端恢复 A 的角色、同一 RUN 目录、PD 路径及本次前台启动数组 A_CMD。B 继续使用独立的 32768 MiB 池。A 采用新实例和独立目录，明确传入 `--enable_urma=true --urma_register_whole_arena=true --enable_huge_tlb=false --shared_memory_size_mb=7168 --native_read_pool_mb=7168`。两个 7168 值是池参数和保活预算，不应简单相加当作物理常驻占用。命令使用实际 A Worker 前台启动方式，检查其真实进程归属。若工具通过 systemd 在组外重启服务，必须改用可在组内启动并实测通过的方式。

```bash
CG=$(cat "$RUN/worker-group.private")
: "${A_CMD[0]:?先按本站参数准备 Worker 前台启动数组}"
bash "$PD/bw25-limit.sh" exec "$CG" 16384 "${A_CMD[@]}"
```

在 D 终端核对 PID_A、CFG5 与受限实例对应。三种 DS 方式须使用同一个 A，不可在其间换进程或重新分配组。每次检查前一波引用和队列已排空。若某次失败，先核对 A 是否仍存活和可用，保留证据并按故障恢复流程处理。避免损坏的 Worker 污染其他对照。

```bash
grep -Fx "${PID_A:?}" "$CG/cgroup.procs"
for mode in local remote mixed; do
    python3 -B "$cap" run "${common[@]}" --mode "$mode" --worker "$PID_A" \
        --cgroup "$CG" --config "${CFG5:?}"
done
python3 -B "$cap" audit "${common[@]}" >"$RUN/capacity-result.json"
```

## 3　审核与归档

按同批到达、先进先出、波内同时完成解释每个请求。核对每种策略的请求编号、历史、逐步缺行数、内存上限、代码 SHA、线程亲和性和实际分配器。每 100 ms 读取一次组内用量。peak_observed 是该模式的采样峰值下界，group_peak 是内核对整个组自创建以来的峰值，三种 DS 共享一组，不要将后者解读为单模式峰值。输出每波账本 `*.waves.json` 与 `capacity-result.json`。按站内总文件和行数限制合并脱敏汇总，原始逐步文件、私有文件、原始路径与二进制保留在站内。

- 报告每波实际活跃时间、最终排空、含校验回放、准入、引用回收与进程启动退出。给出 queue、service、process_finish 的请求加权 p50/p99，process_total、process_gap、launcher 和 process_steps_per_s。process_total 使用单调时钟，包含每波进程外成本，不能用实例生命周期相加替代。
- 区分首波到最后完成、回放及去除排空的三个口径。比较远端大批与四波本地、原生 pinned、混合 25% 的吞吐和尾延迟。列出每个波次峰值、交换、显式大页、oom_kill 增量和未计费风险。
- 若模型计算缺席，估算在完全串行假设下，N 波计算累计相对单波至少需节约多少时间才能抵消 KV 差额。实测结果不能替代完整服务的 TTFT、TPOT。仅当结果接近且足以改变结论，再做一轮反序复核或不同容量限额。先归档主组，所有加测独立目录。
