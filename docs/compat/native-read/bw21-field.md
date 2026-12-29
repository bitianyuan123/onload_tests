# BW21　现场执行任务

请续用本站会话。先完成并封存正在执行的 BW18.1 或 BW20，不替换其运行库。若 BW20 尚未启动，可直接用本次工具、B089 和原 vLLM 提交完成原矩阵，避免重复编译。不得上传、向站外传文件、推送或重启物理机。只用 HTTPS 拉取。现场只测 B089，不启动独立 owner、issuer 或其他中转服务。

阅读 [BW21 的假设和本地结果](bw21-software.md)、[版本](bw21-verification.md) 和本页后直接实施。下面以任务头指定的 WORK、ONLOAD 为根。所有私有配置只在站内恢复。保持相同的库、NUMA、调度、EID、页型和数据轨迹。旧目录有未提交补丁时保留，另建工作目录。站点之间不相互等待。

## 电组网负责 B089 SDK 与单 Worker 的 vLLM 路径

1. 依照 [BW20 电站第 1 节](bw20-electric.md) 初始化双端，**把其中唯一的 `bw20-checkout.sh` 换成 `bw21-checkout.sh`**。复用 ccache、生成目录和第三方库，选两个非计分 NUMA 做并发编译，停止编译后再计分。必须重编 DS 的 Client、传输模块、依赖它们的 wheel 及 shared CUDA 库，核对 D、A、B 实载版本。vLLM 沿用原提交。核对下列符号后再计分。

```bash
python3 -B - <<'PY'
from hisparse_onload import cpu_plan
lib = cpu_plan.library()
assert lib is not None and hasattr(lib, "hisparse_disjoint_slots")
print(lib._name)
PY
```

2. 运行 BW20 电站第 2 节。SDK 优先完成 probe、scale、fixed、deep、linear 与 holdout，含 1×8192、64×128、80×64 全历史和小工作集。若已完成整套 BW20，可复用其原始记录作历史参照。同机对比两个版本使用独立 D 进程、对应构建产物和同一条轨迹。若需变更服务端，同时更换两端并记录。开启物理索引、行排序、线性布局和模板后，核对实际命中及回退。`base` 对 `full` 是本版本开关消融，不能冒充跨版本。对 `ROW_MASK` 开关做单独对照，位图可能优先于行排序。对固定满 C64 和 64–96 行波动的残链单独看每签发者模板复用、CPU ns/WR、实际 post 和队列空窗。保持逐 WR 完成。诊断开关与干净计分分开。

3. SDK 正确性通过后立即验证真实 `HiSparseRuntime`。复用第 1 节的 D shell、`env20`、`CFG5`、预算和获胜 `BW20_ARM`，先用下面命令逐项做同构建 ABBA。每一例 128 步，完整字节检查。只跑 plan 不计完成。plan/smoke 核对 64、128 步封页。其余三个组覆盖 4 种驻留、B1/4/16/64/256 和 B256 本地请求占比 0/25/50/75/100%。`mixed128` 的 128k 历史按单层容量预算。缺资源时显式记缺测和可运行上限，不能改写原形状。

```bash
set -euo pipefail
run_pair() {
    export BW21_AXIS=$1 BW21_GROUP=$2
    local dir="$RUN/bw21-$1-$2"
    for action in plan run audit; do
        bash "$PD/bw20-campaign.sh" "$action" compare "$dir"
    done
    test -s "$dir/compare.csv"
}
run_pair plan smoke
run_pair plan batch
run_pair plan mixed
run_pair plan mixed128
run_pair slots mixed
run_pair stride mixed
```

| 变量 | A | B | 评估重点 |
|---|---|---|---|
| plan | CPU_PLANS=0 | CPU_PLANS=1 | native_route_batches、路由时间、mapped 目标字节、线性映射批次、每行 CPU |
| slots | PACK_SLOTS=1 | PACK_SLOTS=3 | 同时在用的描述符、分配次数、复用率、锁页峰值、等待与 p99 |
| stride | 65536 | 2097152 | 实际映射、跨块拆分、注册/驱逐、峰值锁页。该参数与系统大页分开 |

`bw21_compare.py` 重算逐步验收，核对二进制来源的 Git 记录、参数、每请求缺行数、逻辑轨迹和四臂时间顺序。脚本不能验证外部库二进制内容，需记录实载路径和哈希。门槛包括确实走映射路径、远端无静默回退、非封页轨迹的映射字节守恒、开启新版时路由与窗口代码真实运行。失败保留 `.private`、`.unchecked`，先排空和核对对象引用，修复后换新目录重跑整组。禁止混用不完整的四臂。

4. 采用有稳定收益的配置跑 BW20 第 3 节完整 Runtime 与独立 holdout。已完成 BW20 的现场，允许只补变化项、最优组合和留出集。保留 `HISPARSE_CPU_PLANS`、`HISPARSE_PACK_SLOTS`、`HISPARSE_DS_MAP_STRIDE_BYTES`、`HISPARSE_VERIFY_MAPPED=1` 的明确值。画出 batch、context、top-k、冷热、缓存容量和本地占比曲线。分别报告命中率、准确字节、驻留分流、SDK 规划、绑定、WR 准备、post、CQ、窗口映射、描述符、CUDA 与回收。GPU 事件和 CPU 墙钟有重叠。单层 Runtime 的吞吐不能标注为完整模型 token/s。

## 光组网负责链路和 ARM 主机开销校准

按 [BW20 光站任务](bw20-optical.md) 继续或复用已验收的同形状结果。只用本轮工具树，不部署主线或额外 DS 进程。优先确认同 PID、每 SQ 在途和实际物理口分布，584/656 B、连续/随机、C32/64/128、固定满链和残链、有限批与持续吞吐。将主动提交和 CQ 轮询核分开，核对页型、NUMA 和两端读清的端口数据。比较时明确给出每次活跃区间。单独在空闲 ARM 核做下面的 CPU 对照，避免和链路测试并行。

```bash
export PD="$ONLOAD/docs/compat/pd-snapshot" PYTHONPATH="$ONLOAD"
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1
export HISPARSE_OPS_LIBRARY="$WORK/libbw21plan.so" HISPARSE_CPU_PLANS=1
g++ -O3 -std=c++17 -shared -fPIC "$ONLOAD/hisparse_onload/native/spans.cpp" -o "$HISPARSE_OPS_LIBRARY"
taskset -c "${CORE:?select an idle physical core}" python3 "$PD/bw21_routes.py" \
  --out "$WORK/routes.csv" --iterations 96
taskset -c "$CORE" python3 "$PD/bw21_perf.py" --out "$WORK/perf.csv"
```

若 PMU 事件缺失或复用比例不合格，保留错误，拆组重跑支持的事件，记录别名及作用域。不要以光站峰值作为电站 SDK 利用率分母。

## 两站的分析、迭代和收尾

按需选最优形状和相邻反例，干净计分后独立诊断。用 perf stat/record/annotate 分析指令、分支、cache、访存与用户态热点，SPE 定位关键加载，BPF 或 ftrace 关联 futex、调度、跨核唤醒、系统调用和慢层。保留相同窗口的 UMMU、VMA、实际 I/O 页表粒度、注册区和端口数据。工具不可用时记录原因和替代证据。禁止把通用 cache 事件替代 UMMU。

每轮选当前最耗时且能被证伪的一个点，写明假设、反例、预期变化和停止条件，允许自主改代码、加测试、回滚。每个候选先验内容、地址边界、异常退出与释放，再做交错配对。若任一臂出现错误、漏读、额外 RPC 或泄漏，停止该候选并恢复。独立重复看改善是否超过基线波动，并检查 p99、CPU 与常驻字节。连续两轮无稳定收益或证实受外部硬件限制后结束当前方向，换下一个高占比项。最后在干净源码重放保留补丁、换种子复验。负结果也归档。

站内归档不超过 50 个文本文件，单文件不超过 5000 行。报告应能逐项复核版本和执行命令、覆盖与缺项、逐臂数据、性能曲线、慢层样本、计数器原文摘录与单位、剖析热点、优化过程、补丁和恢复结果。大型原始 trace 留站内，不打包二进制，不输出节点地址、凭据、私有文件或原始地址表。仅在站内向用户汇报结果。
