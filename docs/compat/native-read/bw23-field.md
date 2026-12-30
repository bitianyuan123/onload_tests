# BW23　接续 BW22 的共同任务

在本站完成一轮完整的开发、实机验证和性能迭代。先通读本站任务、`bw23-design.md` 和 `bw23-system.md`。交付前自行解决可以在本站复现的缺陷，不要每试一个优化就暂停等待指示。正在跑的旧任务只排空和封存。保留原工作树、完整脚本、恢复日志、机器配置和历史结果。新实验另建目录、端口、命名空间。先复现 BW22 的代表点，再在 BW23 同一新二进制上逐项开关和组合。

**边界**　两站只用 DataSystem B089 `codex/bw23-b089@e218488a11df5e2cb63a2d7bdcd9317695be4a4f`。电站增加 vLLM `codex/bw23-vllm@4098aaf596ea75c4e3772731747a81d5ad5e6632`。onload_tests 用任务头给定的 `codex/bw23-campaign` 提交。禁止现场编测 DS 主线。A 本机 Worker、B 远端 Worker、D 在 A 机同一进程调用 Client，所有提交线程留在 D。没有独立 owner、issuer 服务。使用合成内容及专用信任域。只允许从 HTTPS 读仓库，不上传任何文件、代码、日志，不重启物理机。可以管理测试进程、调整绑核、NUMA、THP 和 HugeTLB，恢复原配置。保持已验证的 UB 版本，先排空 DMA 和 CUDA 资源。不要用旧二进制冒充新代码。

**分工**　光站并行负责 B131 实装库上的 B089 SDK、多设备提交、同布局裸读和大工作集。电站负责 B089 SDK、CUDA 和 Runtime，约三分之一时间调优 SDK，再调优 Runtime 并完成矩阵。不互等、不跨站移文件。每站都做首次准入、异常、短筛、独立留出、系统观测和归档。恢复 BW22 的私有部署配置和缓存即可，无需重做早期任务书。

## 双端准备

在每台主机使用任务头给定的 WORK、ONLOAD。不同终端复用本机路径，SITE 由任务头设置。保留已有实例，所有新试次使用独立目录、端口和命名空间。

```bash
set -euo pipefail
umask 077
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" DS_B089="$WORK/src/ds-b089"
mkdir -p "$WORK/src" "$RUN" "$RAW"
if [[ $SITE == electric ]]; then
    bash "$PD/bw23-checkout.sh" "$WORK/src" all
    export VLLM="$WORK/src/vllm"
    export PYTHONPATH="$VLLM${PYTHONPATH:+:$PYTHONPATH}"
else
    bash "$PD/bw23-checkout.sh" "$WORK/src" sdk
fi
export PYTHONPATH="$PD:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
ubctl ls >"$RAW/ubctl.private"
urma_admin show topo >"$RAW/topo.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$RAW/cpus.private"
numactl --hardware >"$RAW/numa.private"
ulimit -l
```

1. 在旧工作目录恢复本站的私有路径配置、依赖和启动方式，复核内核、基页、EID、设备、双端路由、页型、NUMA、可用内存和 memlock。实查优先于历史信息。`CFG_RAW` 是 `bw14-common.md` 格式的本机设备别名文件。`CFG5` 在 D 指向标准 DS 基础配置，按 `field.md` 第 2F.4 节恢复。显式且不同的 `local/owner` 地址，`durable=false`、`integrity_mode=standard`、`native_read_trusted=false`、`window_bytes` 建议至少 16777216。不要设置 RH2D、服务发现、合成 transport 或 GPU 直写。
2. 按 `bw18-build.md` 第 1–4 节的实际命令执行 `bw18_build.py`。两端使用本站实装头文件与 provider。选两个非计分 NUMA，复用匹配的 RocksDB、grpc、protobuf、brpc 和 ccache。先 dry-run，再按内存和链接峰值提高 jobs。首建缺依赖时核实离线包后允许 `--allow-cold`。修改过 DS 后不能复用旧 wheel 作为本轮二进制。核对实际加载的 Worker、wheel、pybind、liburma、provider 路径、哈希和 ldd。计分前停编译。禁用 URMA mock。
3. 按 `field.md` 第 1 节的**部署参数**和 `bw18-application.md` 第 1 节启动隔离 etcd、A/B Worker，忽略旧版仓库拉取与矩阵。A/B 需显式 `--enable_urma=true --urma_register_whole_arena=true --shared_memory_size_mb=32768 --native_read_pool_mb=32768` 或按容量增加。后者是保活配额。先验 Worker 代理及未授权直读拒绝。确认专用信任域后只在 B 打开 `--native_read_trusted_client=true`。先验各物理路径的内容与保护区。切换端点、页型或队列时排空并重建受影响进程。
4. 每个角色启动前在独立 shell 生成环境。选择一个已验证设备的路径别名 ONE，ROLE 取 A、B、D。D 的 POLLS20 与 ISSUES20 各为四个互斥的逻辑 CPU 编号，A/B 的 POLLS20 各一个。预留调用、规划、服务核，不要把整个 D 绑到单核。D 的 `BW5_TRUSTED=1` 仅在专属 B 直读获准后设置。

```bash
export CFG_RAW ONE ROLE POLLS20
env23() {
    local options=(--poll-cpus "${POLLS20:?}") file
    if [[ $ROLE == D ]]; then
        options+=(--issue-cpus "${ISSUES20:?}" --fast-rows --row-sort --row-mask --bound-plan
                  --auto-fused --chain-routes --lazy-wake --wr-template --cqe-runs)
    fi
    file=$(mktemp "$WORK/role.XXXXXXXX")
    python3 -B "$PD/bw14_ladder.py" env "${ONE:?}" q4c64 client "${ROLE:?}" "${options[@]}" "$@" >"$file" || return 1
    source "$file" || return 1
    export DS_NATIVE_READ_WINDOW_KEYS=32768
    unset DS_NATIVE_READ_ORDER_BITS DS_NATIVE_READ_CHAIN_CQE
}
env23
```

## 阶段一　两站各自完成 DS SDK indexed READ

仅在 D 设置下列变量。预算根据实际可用量填写，不能通过虚报值绕过准入。`BW20_MEMORY_MIB` 是 SDK 预检预算。每组独立目录，同组 run 后 audit。失败时保留原始错误和恢复文件，调整代码、编译、设置、试验顺序后换新目录。运行中断不得把旧结果和新结果拼成一组。`plan` 不计入覆盖。

```bash
export CFG5 BW5_TRUSTED=1 BW20_MEMORY_MIB=65536 BW20_ARM=full BW20_EXPORT=packed
campaign() { bash "$PD/bw20-campaign.sh" "$@"; }
measure() {
    local stage=$1 dir=$2
    campaign plan "$stage" "$dir" && campaign run "$stage" "$dir" && campaign audit "$stage" "$dir"
}

source "$PD/bw23-env.sh"
pair23() (
    set -euo pipefail
    local group=$1 a=$2 b=$3 dir=$4
    for op in plan run audit; do
        bash "$PD/bw23-campaign.sh" "$op" "$group" "$a" "$b" "$dir"
    done
)
```

`CFG5` 必须是本站可用的基础 JSON，`owner != local`、`native_read_trusted=false`、`integrity_mode=standard`、`durable=false`，工具按测试路径在进程内开启信任。D 预留至少 64 MiB window_bytes，BW23 同时在途接收不能超过实际配额。B256 每层满页突发 10.25 MiB，封页默认至多占写入窗口四分之一，尚需计算并存的 slab、DS SHM、索引、CUDA 映射和固定内存限额。P/D 预绑定按 64 页一个 Extent。保持单臂脚本的环境隔离。`env23` 重置 DS 开关，务必先调用它再选候选。

## 两站共跑的 SDK 与组合实验

1. 基线。保留原始 BW22 同站脚本复现结果。电站必须查清旧 A/B 的 ICE 修复、实载库与依赖差异。新编译如需移植补丁，单独保存、A/B 同源、复编、留哈希。旧站失败点先修，不能混用 Worker。检查 prebind、错版本、权限拒绝、越界、会话关闭、并发 DROP、部分发布、保护区和超时后资源隔离。生成单轨 q4c64 的双端基准。光站在本步插入本站匹配条件的校准。
2. 训练。`bw20-campaign.sh probe` 做 584 B C4 的 48 例，`BW20_ARM` 表示原 SDK 方案。电站起点 t1，光站 index。复核 full、t2、t8，切换前按真实配置重测。下列脚本针对单段 656 B，比较每臂的真实窗口、快路、CPU 和吞吐。`base` 只关闭 BW23 新开关。`slots` 缓存父身份，`snapshot` 加窄快照，`fused` 合并原生计划和读，`parallel` 再加跨窗并行。`BW23_DISABLE=fused` 可保留窄快照并单独测流水。`candidate` 是待证组合。禁用项接受逗号列表，详见 `bw23-env.sh`。不能按命名判定优胜。

```bash
measure probe "$RUN/probe"
if [[ $SITE == electric ]]; then export BW20_ARM=t1; else export BW20_ARM=index; fi
export BW23_CHUNK=4096 BW23_BATCHES="16 64 128 256"
pair23 sdk base slots     "$RUN/slots"
pair23 sdk slots snapshot "$RUN/pairs"
pair23 sdk snapshot fused "$RUN/fuse"
pair23 sdk fused parallel "$RUN/two"
BW23_DISABLE=fused pair23 sdk snapshot parallel "$RUN/two-split"
BW23_CONTEXT=131072 BW23_BATCHES="64 256" pair23 sdk base parallel "$RUN/deep"
```

3. 对 `BW23_CHUNK=2048/4096/8192`、`BW23_WIDTH=2/4`、`BW23_STAGES=2/4` 先筛大批，也做小批退化检查。读者数不超过 stages，申请四个读者时同时给出至少四个 stage。可扩至 8，必须保留至少一组按相同总核/信用的对照。Runtime 的 `BW23_READERS=0` 关闭跨窗调度，`BW23_MIN_WINDOWS` 为触发窗口数。SDK 打印 `WAVE`，Runtime 打印 readers、stages 和真实生效次数。进程 CPU、单线程 CPU、嵌套计划累积时间、波次墙钟分列。`max_overlap` 表示调用重叠，`peak_active_reads` 是会话峰值，`overlap_unproven=1` 必须查清。即便两项均大于 1，也要用 WR 实际水位、各 SQ/JFC 利用和端口同窗计数判断设备重叠。
4. 在同一 D 会话比较 1、2、4 组常驻提交线程。例如另起干净 D shell，`ISSUES20` 改为 8 个互斥空闲逻辑 CPU 的逗号列表，执行 `env23 --pipeline-teams 2`，保留四个独立 poll 核和调用核。A/B 不传此选项。测 `URMA_NATIVE_READ_TEAM_POOL` 的 dedicated、busy、ineligible，核对每组提交进度、TBB 回退、绑核、实际多 SQ 和 WR/post、CQE/poll。没命中就定位，不把建立线程算作收益。多组会竞争原 SQ，瓶颈移动时同步调 Jetty、信用和轮询核。不得以多个 PID 相加冒充一个 Client。
5. 诊断。按 `bw23-system.md` 执行十类观测。先保存一组小窗和大窗的纯净基线，再运行分段和每项独立采样。SDK 侧分别记录 admit、build、plan、reserve、父槽、direct lookup/alloc/execute、WR、poll、wait、release 与回收。将每段 ns/行、ns/父、ns/WR、进程 CPU/行与字节和活跃时长关联。正式轮关闭 `DS_NATIVE_READ_{PROFILE,TRACE,PLAN_TRACE,SCOPE,QUEUE_STATS}`、`DS_URMA_POLL_STATS`、`HISPARSE_{PROFILE,BW23_PROFILE,BW23_DIAGNOSTIC,GC_TRACE}`，清掉 `BW23_WINDOW_DIR/BW23_RECORD_PAIRS/BW23_DIAG_SECONDS`。`BW23_UNSCORED=1` 只供诊断。原始结果含恢复凭据时不得进入交付。
6. 冻结。先在干净单轨 D shell 保持旧 BW22 的 concurrency=1、无 BW23 扩展，执行下方 `measure sdk`，补齐旧证据和旧臂。然后切回获胜的线程组、路由和队列，按 `bw23_profile` 重新选择 BW23 组合，用不同目录单独做新版留出。两个阶段的数据不得互换。新版按实测选择 `BEST_READ` 和必要的禁用列表。不能把单窗旧版统计器用于多窗结果。

```bash
export BW20_ARM="${SDK_WINNER:?choose a measured non-base arm}"
measure sdk "$RUN/sdk-ref"
# 在已恢复最佳路由的 D shell 中执行下列命令
export BW23_BATCHES="1 4 16 64 128 256"
BW23_SEED=3037 pair23 sdk base "${BEST_READ:?}" "$RUN/sdk-final"
BW23_SEED=3037 BW23_CONTEXT=131072 BW23_BATCHES="64 256" pair23 sdk base "$BEST_READ" "$RUN/deep-final"
```

旧脚本要求被比较的 SDK_WINNER 取非 base 的 ARMS 名，即使 base 获胜也须保留最强挑战者，后续 Runtime 可显式换回 base。旧口径 584 B 共 132 例，含 probe 48、scale/fixed/deep 68、holdout 16。656 B 六个 batch × 两 seed × 四臂共 48 例。新版 `review-audit/{trials.csv,abba.csv,phases.jsonl}` 另存。必须交回各臂和相同轨迹证据，不接受只有 A1/B1 的结论。离线 plan 不能冲抵实测。

## 自主迭代与停止

先跑本站训练集并独立调优 SDK，电站完成 SDK 留出后再迭代 Runtime。每阶段至少验证三类不同原因，通常 3–6 轮。按可消除的墙钟和 CPU 成本排序。每轮提出可以被反例推翻的假设，做局部修复、最小新测试、故障回归和独立配对。对胜出组合逐项关闭，确认贡献和交互。两项无收益也要归档。任何错误数据、跨授权、重复发布、泄漏或不确定 DMA 即停止该臂、保留证据并排空或隔离。其他独立试验继续。

至少三组独立 ABBA，交替反向 BAAB（交换两个 profile，分析时统一方向）。使用整轮为单位的区间和各轮比值，禁止对 128 个相关步伪造独立置信度。建议保留门槛为主要指标改善至少 5%，关键 p99 回退不超过 5%，CPU/行回退不超过 10%。另报 peak memory、drain、retire 和全生命周期。未达标的优化只能保留为可选场景。连续两类新假设均无可信增益且已查明主要瓶颈，或改变受限资源确实移动饱和点，停止当前阶段，进入下一阶段。最终版必须在干净提交上重放补丁，独立留出集只验收，若据此继续调参则重新生成独立留出。

## 站内交付

合计最多 50 个纯文本文件，单文件不超过 5000 行。保留完整原始数据在受控站内。交付目录不得含二进制、npz、perf.data、密钥、恢复日志、实际地址或任何外部上传。只在允许的现场终端汇报。按以下内容组织。

* 入口说明、脱敏版本和实际加载摘要、完整命令及臂的环境差异、拓扑和预算、用例清单、失败与缺测、正确性和回收。分开展示已通过、未通过、受限、未运行。
* 584/656 原始聚合表及每个 A1/B1/B2/A2 的 trace 摘要、run ID、有效时长和 CPU、字节、队列和配置。保留关键场景逐步时钟、父数、WR 和传输证据。电站另交 final、paired、attribution、pool、诊断步骤及绘图脚本。用紧凑 CSV 或按试次分行 JSON，禁止仅给截图或单个最优值。
* 系统观测按工具给出本地原始文件摘要和有权展示的文本摘录、命令、事件定义、有效采样时间、TID 别名、时钟范围、样本总量和截断规则，保留 CPU/访存/指令热点、尾部时间线、失败错误和反例。未被证据覆盖的解释标记为假设。
* 每项修改保留父提交、原因、改动、测试结果、回滚点和可重放文本补丁。不要生成二进制 diff。按完整试次拆分较长表，最后检查目录计数、行数、文本编码及敏感字段，禁止站外传输。
