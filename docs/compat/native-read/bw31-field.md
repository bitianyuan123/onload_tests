# BW31 现场任务　接续已完成的 BW26

你是本站的执行、分析与开发负责人。独立完成部署、正确性验证、性能对照、系统采样、修改源码、复测、筛选、冻结版本、最终矩阵和总结。执行本站章节及全部共同要求。另一站独立工作，不等待另一站反馈。沿用本站 BW26 的服务启动经验、设备别名、源码缓存和失败记录，保留原目录。BW27–30 是开发期间准备的工具和候选，已合在本版，不按旧任务书逐轮重跑。

**光站 optical** 负责单进程裸读、SDK 和 Worker 分解、签发与完成、实际在途、单设备至多设备扩展、P/D 控制面。**电站 electric** 负责 GPU 主机上的真实 vLLM HiSparseRuntime、实际缺行、DS SDK、页写入与回收、四驻留及受限内存。电站先做本机 SDK 冒烟，不能用光站的绝对耗时估算电站网络。不要交换站内数据。

第一目标是解释相同有效字节和相同硬件下时间消耗在哪里、哪种干预能同时改善均值和长尾。光站原生四窗训练耗时比 0.722，但 CPU 比 1.533。电站 stream 留出均值比 0.712，p99 比 1.099。B256 远端普通 scatter 从 BW25 56.38 增至 BW26 75.75 ms。本地 DS 与 pinned 的 B256 reuse90 步均差约 74% 来自最后等待写入确认。容量实验远端 212.4 秒中，准备和释放约 199.3 秒。把这些当作待复核的观测。**如果不能复现，先记录变化，按本版测到的瓶颈转向**。不得根据希望的结论删改数据。

## 1　共同准备

站内只经 HTTPS 拉取。禁止把文件、日志、代码、结果传出或向任何远端提交，不重启物理机。仅在本站独立目录、专用服务和信任域操作。开发时可新建本地分支和独立补丁，保留可回退的原始版本。不要为消除诊断空缺修改全局驱动或降级校验。每端设置 SITE 和有空间的 BW31_BASE。首端记录 REV31，其他端固定同一值。

```bash
set -euo pipefail
umask 077
case "${SITE:?}" in optical) part=sdk;; electric) part=all;; *) exit 2;; esac
export WORK=$(mktemp -d "${BW31_BASE:?}/bw31.XXXXXXXX")
export ONLOAD="$WORK/onload_tests"
git clone --single-branch --depth 1 --branch codex/bw31-local-to-field https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export REV31=${REV31:-$(git -C "$ONLOAD" rev-parse HEAD)}
if ! git -C "$ONLOAD" cat-file -e "$REV31^{commit}"; then git -C "$ONLOAD" fetch --depth 1 origin "$REV31"; fi
git -C "$ONLOAD" switch --detach "$REV31"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$REV31"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" DS_B089="$WORK/src/ds-b089" VLLM="$WORK/src/vllm"
mkdir -p "$WORK/src" "$RUN" "$RAW" "$WORK/shm"
bash "$PD/bw31-checkout.sh" "$WORK/src" "$part"
export DS="$DS_B089" BIND="$WORK/shm"
export PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1 OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
export PYTHONPATH="$PD:$ONLOAD${PYTHONPATH:+:$PYTHONPATH}"
cat "$GUIDE/bw31-analysis.md" "$PD/bw31-observe.md"
```

1. 本次仅 DS B089 `13c8ec6493bada8e170f3a50ad01662b90119d0d`。电站 vLLM `5584c3eb1ede320762b300bef3517a6ae24d83e2`。主线不部署。仓库内相对路径均以 `$GUIDE` 或 `$PD` 为准。读 `$GUIDE/bw26-field.md` 第 1 节，从 `ubctl ls` 继续，跳过所有旧 checkout、旧版本号。按 `bw18-build.md` 增量构建。根据实际可用内存和核数选择两个非测量 NUMA，复用可兼容的 RocksDB、grpc、protobuf、brpc、ccache 和已编译依赖。重建修改的 proto、Client、Worker、pybind，检查对象时间、编译标志、Build ID、进程实际加载路径及哈希。先预检，必要时仅清理不兼容的构建缓存。计分时停止编译。
2. 复查拓扑、EID、CPU/cluster/NUMA、频率和降频、分配器、页大小、注册、内存位置、memlock、可用端口。按 `bw14-common.md` 和 `field.md` 2F.4 恢复本站 CFG_RAW、CFG5。D 是推理或 SDK 客户端，A/B 是本地与远端 DS Worker。沿用隔离 etcd，整池注册，64 MiB 窗口，非持久私有对象，standard 校验。先走 Worker 代理，验证未授权的直读被拒，只在专用信任域启用 Client 直读。无独立 owner/issuer 服务。预绑定后检查无意外 BIND、refresh、READ RPC、对象取回或非 URMA 回退。单独记录建立授权和写入 RPC。
3. A、B、D 分别执行 `bw26-field.md` 的 env26 和 D 核查。确认 q4c64、四 SQ、四 JFC。D 线程按角色分配不重叠的物理核，cpuset 包含全部工作核。核实实际 TID、运行 CPU、迁移、内存节点。生成计分环境后清掉旧开关，控制命令如下。每臂用全新子进程，A/B 服务变参时先等所有操作完成，重建同配置。不要并行执行两个计分任务。

```bash
export DS_NATIVE_READ_SERIAL_MAX_PIECES=0
test "$DS_NATIVE_READ_SQ_PIPELINE" = 1
test "$DS_NATIVE_READ_JETTIES" = 4
test "$DS_NATIVE_READ_JFC_SHARDS" = 4
unset DS_NATIVE_READ_CALLER_SQS DS_NATIVE_READ_FLIGHT_EDGES BW31_FLIGHT_EDGES
unset DS_NATIVE_PD_EXTENTS DS_NATIVE_PD_HASH_WORKERS DS_NATIVE_PD_BATCH DS_NATIVE_PD_CONFIRM
unset DS_NATIVE_PD_BITMAP DS_NATIVE_PD_INDEX DS_NATIVE_PD_PROFILE BW23_SOURCE_STAGES
unset HISPARSE_WRITE_PROFILE HISPARSE_READ_PROFILE HISPARSE_READ_TIMELINE HISPARSE_SEAL_TIMING
unset DS_NATIVE_SEAL_PAIRS DS_NATIVE_SEAL_PROFILE HISPARSE_DS_MAP_RUNS BW23_RECORD_PAIRS
export BW23_WIDTH=4 BW23_STAGES=4 BW23_CHUNK=4096 BW25_RETIRE=3
: "${D_CPUS:?}" "${TOOL_CPU:?}" "${BW24_CPUS:?}" "${CFG5:?}"
(cd "$PD" && python3 -B -m unittest test_bw31_controls test_bw31_steps test_bw31_observe bw31_issue_test)
```

4. 两站先做 `$PD/bw31-observe.md` 工具自检。按 `$GUIDE/bw30-field.md` 第 2 节用本版源码编译 SHM 绑定，核对 128 步读、故障与回收。光站按 `$PD/bw31-issue.md` 末段构建 SHM 对照，电站按 `$PD/bw31-seal-shm.md`、`bw31-runtime.md` 运行映射和写入对照。使用本站挑选的物理核替换示例核号，全程使用新目录。遇到 SHM 独有的依赖问题，与真实试验分开处理，不要卡住另一项工作。禁止把 SHM 吞吐换成链路结论。

## 2　如何用时间和算力

- 建立 progress 表，列任务、假设、形状、版本、实际开关、对应证据、运行时间、结果与下一步。每完成一组更新估算。首轮测一例真实成本，再安排队列。合并同轨迹、同版本、同条件的采集需求，保留独立复测。测试、构建、诊断、分析各自计时。至少留三成时间给最终矩阵、复验和报告。
- 硬性项目是正确性、历史基线、同形状反证、慢段实测、系统采样、两个首要瓶颈的优化尝试、冻结后验证和本站交付。训练时从小于 B256 的最低能触发形状开始，下一档才测 B256。只在高并发出现的退化直接测 B256。每轮先做一次 ABBA，只有改变了预期中间量或有合理解释的结果才扩样。长时间准备、回收与计分分开显示，不反复为无收益候选跑完整矩阵。
- 方向明确就继续改源码、补测试、定位下一个限制并重复，允许多轮超过三个候选。连续两次证伪、证据表明未触发且不存在适用负载、或收益被其他阶段抵消时停止该方向，转下一项。两轮没有新的可操作瓶颈且关键对照均有结论，或资源不足且已给出具体证据，才进入最终冻结。任何安全、校验、资源或可见性错误先修复，原出错轮次保留。不得以超时、负结果或工具失败为由跳过全部后续工作。

## 3　仅光站　从裸读定位到单 Client 的完整 READ

### 3.1　先校准同设备的分母

按 `$GUIDE/bw15-field.md` 第 1 节的构建部分和第 2 节定义 limit15、preview15、run15。使用本版源码、本站已核对路径、独立新编号和已安装系统 provider。先两端计划一致，检查能力，再 B 等待、A 发起。第一组命令如下。

```bash
id=${FIRST31:?}
raw31=("$ONE" "$id" --schedule ring --engine system --notify plain --mode checked --queues 4 --threads 4 --chain 64 --size 656 --rows 16384 --steps 8)
preview15 "${raw31[@]}"
# 只在两端 plan 和资源核对完成后按 B、A 顺序执行
run15 "${raw31[@]}"
```

- 先查实单路径的实际 SQ、JFC、链长、额度、队列深度与端口，再换新编号改为 batch 和 stream。校验后延长至至少 1 秒稳定负载，独立重复三次。给出单批完成和连续发流的两个上限。工作集至少分热地址和尽量接近 SDK 的随机地址两档，核对实际触达页数、源/目的跨度、注册粒度、NUMA、WR/post、有效字节、链路方向、在途预算及 CQE 数。对齐不了的参数单列，禁止计算严格利用率。预构造 WQE、584 B、跨进程峰值或不同端口之和均不作同形状分母。
- 在同一 656 B、同核预算、一个进程下先比 1/4 SQ、每链 16/64/128、在途预算减半/当前/加倍，按真实能力限幅。先固定其余值筛两端点，有拐点再补中间值。裸路径有扩展才做单进程双设备与所有可证实的独立路径。用端口空闲/负载/空闲增量验证物理流量，注意 ubctl 读清语义，每个计数器只有一个采集者。跨设备时核对注册、EID、每轨分片、单批汇合及最慢轨。单设备 inline 路径不用于多设备验收。

### 3.2　SDK 逐层加入开销

按 `$GUIDE/bw26-optical.md` 和 `$PD/bw31-issue.md` 核对变量。先固定 128K、B256×64 缺行、4 窗、单设备。只在容量已核实且 20.5 GiB 历史有空间时采用。先做 A/B 和 B/inline4。B/inline1 用来区分共享同一 SQ 的成本，inline2 用来验证分组与在途量的权衡。

```bash
export BW20_ARM=index BW23_CONTEXT=131072 BW23_WINDOWS=128 BW23_BATCHES=256
export BW23_SEED=2027 BW24_HOLDOUT=3037
: "${BW20_MEMORY_MIB:?}"
A=compact+wide+scope
B=$A+shared+native+balance+defer+tail
sdk31() {
    local name=$1 ref=$2 candidate=$3 round=$4 action
    for action in plan run audit; do
        taskset -c "$D_CPUS" bash "$PD/bw24-campaign.sh" "$action" "$RUN/$name" "$ref" "$candidate" "$round" || return
    done
}
sdk31 historical "$A" "$B" r1
sdk31 caller4 "$B" "$B+inline4" r1
sdk31 caller1 "$B" "$B+inline1" r1
```

1. 检查每腿 4 热身、128 计分、每批 10,747,904 B、2,097,152 WR/腿、32,768 post/腿、completed=WR。对每窗核实 `caller_sq_batches`、`caller_sq_lanes`、`caller_sq_shared`、`caller_sq_fallbacks`、线程组命中/忙和额度。inline 只改变提交者与 SQ 组，四窗各有读者，保留对象 pin、部分提交、失败恢复和等待策略。短窗回退是重要结果。刻意触发部分提交、信用不足、超时和恢复，在途目标不可提前复用。
2. 在独立观测进程执行 `bw31-issue.md` 的三臂 `BW31_FLIGHT_EDGES=1` 和 `bw31_issue.py`。无赢家时 WIN 用已确认激活的 inline 诊断臂。按物理 (rail,jetty) 合并每条链的 post 起止和观察到完成的时刻，核对总数、区间并集、在途上下界、整体空段、批间隙与共享冲突。日志轮转完整，开关只用于诊断。给出每个 SQ 的实际工作量与上下界。无法从软件观测精确确定硬件完成时刻时保留范围。
3. 逐层对齐裸读 → 预建输入的 SDK 诊断 → 正常索引取数及归还 → 含输入生成/校验的完整循环。分别报计划、查表、授权、提交、等待、归还的线程 CPU/墙钟，单位为 ns/行、µs/窗及 ms/批。使用 `bw26-topdown.md` 的 diag_sdk26，分别 io=0/1。诊断中 numpy 构造及核对单独计，不能当作线上必要开销。读加归还 GB/s 和总循环 GB/s 分列。
4. 按 `bw26-shape.md` 做 B4 scatter、B64 reuse90、B64 scatter，保留窗口数、真实执行器和未激活项。再保持 16,384 行，4096/W4 和 2048/W4、4096/W2 单因素对照，证明后续补位是否改善。按实际在途和任务交接选择 `+refill`、`+ring+credits+pull`、`+caller`、`+ordinal`、`+overflow`、`+scratch` 或软件修改。inline 与 ring/pull 互斥。改变 W 时重配读者核列表。只有当实际轨迹、额度和热点支持时才加试更多线程、缓存行、页与队列参数。
5. 把最有价值的一项直接和 A 比。B 只是机制参照。以下 WIN 是包含前缀的完整配置，例如 `$B+inline4`，独立使用新目录。失败的 r1 不必浪费其余三轮。若有正结果，再以 4109 独立确认，按原始四腿复算。运行 `python3 -B "$PD/bw31_parents.py" "$DS"` 验证 ARM 上的内存替身，再用真实 SDK 分组实验和本任务第 5 节分别确认准备与回收时间。

```bash
: "${WIN:?}"
sdk31 confirm "$A" "$WIN" r1
# 审阅 r1 后执行
for r in r2 r3 hold; do sdk31 confirm "$A" "$WIN" "$r"; done
taskset -c "$D_CPUS" bash "$PD/bw24-campaign.sh" score "$RUN/confirm" "$A" "$WIN"
( export BW23_SEED=4109; sdk31 extra "$A" "$WIN" r1 )
```

## 4　仅电站　真实 Runtime、GPU、新行和容量

按 `$GUIDE/bw26-electric.md` 第 1 节执行装载、构建与冒烟。只用本版。检查实际导入的 `HiSparseRuntime`、`SourceLayer`、`yr.datasystem`、vLLM _C、原生 pinned、CUDA 映射和 `hisparse_copy_registered_reuse` 等符号。保留首次真实调用栈、GPU 型号、驱动、PCIe 协商宽度和速度、GPU 时钟及功耗限制。若加载了旧 wheel、模拟库或走回退，先修复。实际 Runtime 使用合成 top-k，禁止以整模型服务指标命名。补做 vLLM `test_hisparse_pd.py`、`test_hisparse_bw31_index.py` 及新分组启用时的跨进程领取、撤销、截断尾页、Indexer、CoW。真实请求交接与测试程序生成历史分开标明。

### 4.1　先判断工作量、GPU 等待和版本回退

保持 16K、线性 656 B、top-k 1024、W4、4096 行/窗、128 步。实际每步的 top-k、miss、远端行数、读字节和窗口数都要保存。按 `$GUIDE/bw26-shape.md` 捕获 focus 15 和 pressure 5 两个真实缺行轨迹，检查逐请求序列、重放 SDK 和完整 Runtime。先验证 B1、B4 远端不会错误启用并发分片。

```bash
export BW20_ARM=t1 BW27_SEED=3037 BW20_RESERVE_MIB=${BW20_RESERVE_MIB:-3072}
export HISPARSE_BW26_VLLM_PINNED=1 BW25_PIPE_DEPTH=4 BW25_WRITERS=2 BW25_WRITE_CHUNK=1
export PYTHONPATH="$VLLM:$PD:$ONLOAD:$PYTHONPATH"
source "$PD/bw25-env.sh"
app=(--config "$CFG5" --local-mib "${BW20_LOCAL_MIB:?}" --remote-mib "${BW20_REMOTE_MIB:?}"
     --host-mib "${BW20_HOST_MIB:?}" --gpu-mib "${BW20_GPU_MIB:?}" --reserve-mib "$BW20_RESERVE_MIB"
     --export packed --sample 0)
rt31() { bash "$PD/bw27-runtime.sh" "$@"; }
for g in smoke batch mixed pressure boundary focus equalrows working context fixedhot locality cache mixed128; do
    python3 -B "$PD/bw20_runtime.py" plan "$g" --out "$RUN/plans" "${app[@]}" --seed 3037 >"$RUN/plan-$g.json"
done
for m in remote local pinned; do bash "$PD/bw27-equal.sh" "$RUN/equal-$m" "$m" bw23; done
rt31 one "$RUN/grow256" pressure 11 bw23 0 none
rt31 controls "$RUN/local-controls" pressure 10 bw23
rt31 controls "$RUN/remote-controls" pressure 5 bw23
rt31 one "$RUN/window64" pressure 5 bw23 0 windows
rt31 one "$RUN/write64" pressure 5 bw23 0 writes
rt31 one "$RUN/window256" pressure 11 bw23 0 windows
rt31 one "$RUN/write-local" pressure 10 bw23 0 writes
rt31 one "$RUN/write-remote" focus 23 bw23 0 writes
```

- 比较固定每请求缺行数和固定总行数两组。equalrows 的 B64×1024、B128×512、B256×256 从第二步起应为每步 65,536 行、41 MiB，先验证后使用。若固定总量仍变慢，拆每请求页表、路由、top-k 扫描、写新行和触达地址数。若仅总量增长时变慢，检查每行与每窗 CPU、同时活跃 READ、SQ 空段、驱动和 GPU 等待。两者都变慢就分解斜率。排除冷步和页边界的普通步为 122 个，原始 128 步及最后等待另外列。
- 复核 BW25、BW26 和本版控制组的远端 B64/B256 scatter。优先复用本站留存并能证实哈希的旧构建，按旧、新、新、旧在同一设备与核表交错。不要混用不兼容协议。确认回退后在兼容范围内一次只替换一项，如适配层、行计划或 SDK。同版本重跑也有相近差异时先查频率、调度、驱动、温度、NUMA 和服务状态。无法重建旧版时保留历史观察，不能声称已定位版本回退。
- `controls` 只诊断。模式 0 正常，1 在镜像前显式等 CUDA e2，2 省去新增行，3 只在私有范围暂缓提交至可见性边界。核对实际执行语义及开关。并列主机 prepare/onload/write/finish、pre_mirror_wait、GPU e1→e2 和 e2→e3、线程 CPU 与整步墙钟。写入时间下降但显式等待等量上升，说明等待位置移动。GPU 事件间隔含队列空闲，要判设备繁忙需同流 kernel/复制时间线。禁止用模式 2/3 交付生产收益。
- 取零基 0、56–88、120–127 步及最后写确认。检查第 63/127 步满页、第 64 步新页分配、后台写入提交/开始/完成、调用线程首次必须等待、安装 Page 和释放。按 `bw31-runtime.md` 比较 plan、submit、wait、wait_event、scatter。对每组查 begin→hashed→encoded→intents→data/pairs→verified→done。区分任务排队、服务、重试、调用线程等待和安装。若长尾与上一批提交重叠，用只改变线程位置、关闭并发或限制积压的实验检验，不能只看相关性。

### 4.2　单因素筛选、原生优化与独立复验

```bash
pair31() {
    local g=$1 i=$2 variant=$3 r=$4 a
    for a in plan run audit; do
        taskset -c "$D_CPUS" bash "$PD/bw25-runtime.sh" "$a" "$RUN/$g-$i-$variant" "$g" "$i" "$variant" "$r" || return
    done
}
pair31 pressure 5 runs r1
pair31 pressure 5 inline4 r1
pair31 boundary 5 pairs r1
pair31 boundary 6 pairs r1
rt31 one "$RUN/paired-writes" pressure 5 pairs 0 writes
```

1. `runs` 只切换注册块区间索引，比较 bw23。核对每窗真实跨块、CUDA 地址是否连续、复用次数、分段数、注册次数、锁与 descriptor 组装。未命中先查单块、别名不连续、频繁逐出或没走紧凑窗口。保持同一注册粒度比较，另测单块 `map`。如映射和提交仍占主导，尝试把同一计划下的多窗描述符分段合并、减少 GIL 下的容器构造，确保事件和持有期不变。
2. `inline4` 对照 stream，下一步按光站原理比较 inline1/2。确认读者实际入场，核查特定短窗是否回到原路径，不可混称全部用到新策略。stream 对照 bw23 的 p99 问题需独立复验。若同时发起导致后续页写竞争，在相同总核预算内固定签发、轮询和写线程位置，再降低 lookahead 或将新提交限制在未完成窗口数以内。
3. `pairs` 对照 write，双方相同写线程数、chunk、阶段 all，关闭 data-only receipt。核对两次封页共 2×batch 个唯一数据键及确认，异常重试单列。对时间占比最高的 Worker 操作加服务端独立打点。若主要是实际存储调用，转到对象建立、确认与远端处理，停止反复调唤醒。若线程排队占优，单独比较写线程 1/2/4、同簇/跨簇、任务粒度和完成后回收。只对有热点证据的形状补测 `mirror`、`alias`、`slices`、`ordinal`、`overflow`、`scratch`、`receipt`、`purge`。混合路径优先 boundary 7。不会触发的项留计数和原因。
4. 首轮生效且有潜力的项目再做 r2、r3、hold。候选仅相对 write 或 stream 胜出还不够，需在相同预算下直接和 bw23 做独立比较。新增组合应扩展 profile 和验收用例，保留每项生效计数与不允许的组合。cutoff 不从留出集训练。示例针对已跑 r1 的 runs。

```bash
for r in r2 r3 hold; do pair31 pressure 5 runs "$r"; done
p="$RUN/pressure-5-runs"
python3 -B "$PD/bw25_accept.py" final "$p" pressure 5 runs >"$p/summary.json"
python3 -B "$PD/bw31_steps.py" "$p" "$RUN/steps-runs" --pair pressure 5 runs hold
```

### 4.3　冻结后的全景曲线与硬容量

一次只跑一个计分进程。无通过候选时用 bw23，候选只对特定形状生效时须记录条件，不能逐点择优拼曲线。确认同一 trace、实际物理路径、CPU 预算和编译版本。先按第 5 节完成生命周期筛选。最终运行以下命令。

```bash
export RT_PROFILE=${RT_PROFILE:-bw23}
(
    bw25_profile "$PD" "$RT_PROFILE"
    for g in smoke batch mixed pressure boundary; do
        taskset -c "$D_CPUS" python3 -B "$PD/bw20_runtime.py" run "$g" --out "$RUN/final/$g" "${app[@]}" --seed 3037
    done
)
python3 -B "$PD/bw25_accept.py" matrix "$RUN/final" smoke batch mixed pressure boundary >"$RUN/matrix.json"
python3 -B "$PD/bw31_steps.py" "$RUN/final" "$RUN/all-steps"
```

- 核对 54 例、6,912 步。按 B1/4/16/64/256、四驻留、B256 本地请求占比 0/25/50/75/100% 绘制曲线，同时列真实本地命中与远端字节。表中 `order` 是 matrix 的零基顺序，`sha` 关联原记录。保存全部每步数值，末行单列 final_wait_ns。程序若报 inactive，数据只供诊断，查清预期门控和真正回退，保留失败行。门控合理时增加预先定义的分层验收规则与负例，不能简单删检查。
- 这次必须补三类反证。先读 plan 和每例内存下限。context 至少 B64、K1024 的 16K/128K 四驻留，fixedhot 至少 128K、B64、固定 4096 热槽下 K512/1024/4096 的本地与远端，cache 至少远端 0/16/64 页。用 `one GROUP --only ID` 和相同 app 参数执行。按现象扩展 working 至 256K、locality 的顺序/随机/热集、pool 的本地/远端预算、mixed128 或 576 B 线性行。不得把不同布局当作等价 C4。超容量点报告必需字节、实际余量和可行相邻点，不能缩尺寸保留原标签。
- 按 `$GUIDE/bw26-capacity.md` 做真实 16 GiB 硬限，脚本使用其规定的 cgroup 名。A 与 D 在分配前入组，B 单列。验证 v1/v2、内存峰值、锁页、SHM、hugetlb、换页、OOM、无漏计。256 请求同时到达，128K、656 B，pinned 两波、本地 DS 四波、远端一波、本地 25% 混合一波为先前可行值，先重新探测可容纳批次。比较排队、启动、历史生成、交接、总回放、尾页确认、回收和最后请求完成。若成本仍主要在一次性准备，追加常驻进程、已存在历史、合法新票据的对照，报告历史建立成本由谁承担以及摊销次数。禁止跳过计费或不等最终完成来制造优势。


## 5　两站共同拆分历史准备和释放

沿用 `$PD/bw30-life.md`，按本站角色取样。光站在 `sdk31` 的新子 shell 控制 DS_NATIVE_PD_EXTENTS 和 DS_NATIVE_PD_HASH_WORKERS，先确认 `bw20_linear.check_producer` 接受实际分组数与字节。以 index、同一轨迹和配额分别测准备/撤销以及持续读。电站使用以下诊断，组名 focus 的 14 和 15 分别为 B64 本地和远端。注意每次使用新票据和新目录。

```bash
life31() (
    local idx=$1 width=$2 hashes=$3 out="$RUN/life-$1-$2-$3"
    bw25_profile "$PD" bw23
    export DS_NATIVE_PD_PROFILE=1 BW23_SOURCE_STAGES=1
    export DS_NATIVE_PD_EXTENTS="$width" DS_NATIVE_PD_HASH_WORKERS="$hashes"
    taskset -c "$D_CPUS" python3 -B "$PD/bw20_runtime.py" one focus --only "$idx" \
        --out "$out" "${app[@]}" --seed 2027
    python3 -B "$PD/bw30_evidence.py" "$out"/*.json >"$out.cost.jsonl"
)
for idx in 14 15; do
    life31 "$idx" 0 0
    life31 "$idx" 1 0
    life31 "$idx" 4 0
done
# 仅在 hash 有可测开销且单组多于一个父对象时
life31 15 4 2
```

把测试数据生成和实际持久化语义分开。按每请求、每父对象、每 GiB 统计 `generate_history`、`put_extent(s)`、编码、摘要、意图、数据、确认、journal/fsync、根发布、领取、展开、授权、安装、引用减少和删除的调用量、字节、线程及进程 CPU、墙钟、最慢对象、并发高水位。`history_put_extent` 包含造数与写入。每批入口数、对象数、网络调用数分列。使用 A/B Worker 同一请求关联号配合服务端时间，跨机时钟未校准不能相减。

- 先比较单对象借用和旧路径，再增至 4 个。窗口不足用实际分组数。需要时单独启用 PD_BATCH、PD_CONFIRM、PD_INDEX、PD_BITMAP，均使用 `DS_NATIVE_` 前缀。延长历史时重核 64 MiB 窗口、峰值 RSS、授权数、并发度和未提交字节。按比例测试 2/4 摘要线程，CPU 与内存代价同时计入。快路径未命中先查 compact、standard、不可变创建确认、私有非持久条件和 Extent 页数。
- 至少覆盖部分创建、重复相同操作、同键冲突、丢确认、两次领取、越界切片、CoW、私有尾行读己之写、回收时仍有 READ 和异常退出。确认未发布数据对其他请求不可见，异常不提前释放，重试不会创建第二份有效页。确认页表与授权增量一致、已关闭引用可回收。仅在新数据和确认都成功后允许对外发布。
- 若主要花在逐请求同步提交，尝试在有界内存内同时处理多个相互独立的父对象或请求。若主要花在删除，分组释放并区分调用人等待和资源真正可再次分配。后台处理也要验证连续多轮内存没有单调增长、压力下能完成、异常可恢复。计分用独立进程关闭所有分段采样，配对比较准入、回收、总生命周期以及持续读写。禁止把一次性开销移出计分范围后称为优化。

## 6　Top-down 系统定位和现场迭代

按 `$PD/bw31-observe.md` 执行，结合 `$GUIDE/bw26-topdown.md`、`bw27-field.md` 第 2、4、5 节和 `$PD/bw28-sync.md`、`bw29-bpf.md`、`bw29-sched.md`。工具自检成功后仍要验证实际应用的阶段、样本与解析率。计分必须与采样分开。采样工具独立绑核。电站参考调用如下，每个编号保留独立配置，不能把不同组拼成同一次采样。

```bash
probe31() (
    export CASE27="$1"
    bash "$PD/bw27-probes.sh" "$2" "$RUN/obs-$1" "$3" "$4" "$5"
)
probe31 3151 read pressure 11 bw23
probe31 3152 exit focus 23 bw23
probe31 3153 local pressure 10 bw23
probe31 3154 pinned pressure 9 bw23
```

每次独立检查返回码和 initial、final、threads-and-hotspots。失败先处置、保留原因，并继续其余独立任务。有效候选增加一份同形状诊断。光站按第 3 节分别定位 A、B 及首选候选。主要结论至少保留一组正向干预和能反驳该解释的对照。

1. 先画生命周期、步骤及各窗口耗时曲线。明确 CPU 活跃、可运行未调度、睡眠、设备等待和并行重叠。再看 PID/TID 核时、利用率、切换/迁移、频率、NUMA 与窗口占用。task-clock 是核时。多线程累计耗时不能与墙钟相加。保留 role/TID 别名与实测 CPU 映射。
2. perf stat 按每行、窗、WR、页、请求归一 cycles、instructions、IPC、分支预测、cache MPKI、dTLB、前后端停顿和缺页。按本站 ARM PMU 实际支持拆组，running 比例不足 95% 时重采小组。perf record/report/annotate 给出热点函数与指令、占总样本及函数内各自分母。保留匹配 build ID 的调试符号。低解析率依照 bw31_offsets.py 检查模块相对偏移，不能算解析成功。
3. BPF 用同一内核时间边界核对 raw syscall 与 futex 操作入口、结束、未完成、超时、EAGAIN、WAKE 返回零、等待地址别名和调用栈。区分锁竞争、无效通知、轮询和真正阻塞。ftrace 或 sched 跟踪各类线程 switch、wakeup、迁移和长离核区间。不能只采调用线程。按同簇、跨簇、同 NUMA、跨 NUMA 单独干预，确认角色、频率和内存归属。若热点为原子指令，核对生成代码、可用 LSE、共享缓存行和引用计数。优先减少共享写，试每线程累计和批量归还，保留同步与对象生命周期。
4. Arm SPE 单采 user memory，核实 AUX 完整性、事件类型、采样权重、访存层级、页表、热点数组和步号。按同一访存事件去重。若遇 AUX 丢失，降低频率、分拆阶段、延长有效覆盖、匹配 perf 与内核。CPU TLB、HugeTLB、真实 UMMU 页表三者独立验证。按实际 PMCG 的 `tbu_tlb_cache_hit_rate` 采空闲/负载/空闲，含 running、端口和方向。设备读零未能解释时保持 gap。改变大页前先有工作集或页表证据，分开改变源和目的，验证实际映射粒度及 NUMA，恢复试验设置。
5. 电站按单调时钟对应每个 TID、step、窗口、页组和 CUDA 流。最后一步是零基 127，start-step 参数从 1 开始。必须检查 `resolved_counts["127"]` 与 `drain_seal`，仅仅定时窗口重叠不算命中。依照 `tail_retry` 调整起点，把长等待和最后一步分开采。短阶段未满 100 条样本或符号覆盖低于 70% 时先修采集，补同负载证据。单独写出工具失败、权限、版本、症状、已尝试修复、替代证据和剩余不确定性。不得只写“工具不支持”。
6. 按阶段选择下一步。实际 SQ 空而调用线程忙就检查页表查询、描述符与交接。SQ 满而完成慢就查 JFC、额度和单轨偏斜。窗口被 GPU 持有就查 H2D、事件同步和可用槽数。确认最慢就看服务端分配/写入/确认及重试。允许重新设计轻量路径并在本机实现，优先复用已有资源、缓存不可变索引、分块流水、按需唤醒、资源有界的异步处理。借鉴 KVAF 的 Pull、在途和双缓冲时，给出本机真实负载及与原实现的差异。禁止直接以另一设备的 AIV 带宽代替上限，禁止未经保序和失败验证的尾 CQE、跳过授权或提前回收。

## 7　如何决定保留和如何交付

- 默认阈值为训练和独立留出同时满足均值比 ≤0.95、p99 比 ≤1.05、CPU 比 ≤1.10。SDK 用读并归还、批 p99、进程 CPU/行。Runtime 用含最终确认的步均、活动 p99、含最后等待的进程 CPU。另查完整回放、最后一步加最终确认、生命周期、有效字节和峰值。先按相邻两对取比值再取中位，保留每腿原数和极端差异。未牺牲正确性、内存或稳定性才保留。生命周期候选独立评价自己的阶段与全生命周期，并保证持续读写不退化。
- r1/r2/r3 为 2027 的 ABBA/BAAB/ABBA。冻结后 3037 独立留出，赢家再做 4109。不得按留出调参。以干净 checkout 重放本站最终补丁和通过用例。首轮未触发、回退、同一输入不一致、诊断混进计分、证据缺失均不能标成通过。对正负结果都记录原假设、预期改变的中间量、实际数据、替代解释、补丁、是否保留和停止原因。检查 `bw24_accept.py`、`bw25_accept.py`、`bw27_target.py` 的实际输出。`target_observed` 和完整系统审计通过分开写。旧 bw26_closeout 只适合同名历史目录，不能给新矩阵代签。
- 站内最终目录仅放脱敏文本，最多 50 文件，每个最多 5000 行，禁止二进制、base64、原始 IP、凭据、绝对地址、请求内容及私有配置。原始 perf.data、追踪和符号仅留本站私有目录。摘要按版本和构建、拓扑、执行命令、覆盖与裁剪、逐腿表、曲线数据、逐步表、系统原始计数、热点和反证、故障、结论、补丁及重放步骤分组。大表按完整试次拆分。原始样本精简时保留分母、未解析/丢失/未完成、阶段、事件、首尾、慢点和等间距样本。提供 SHA-256 清单及文件行数核查。严禁上传、外传或推送。
- 完成时用中文回答哪些能力已实测、哪些被证伪、哪些未定。分别给出局部加速、端到端收益、额外核时和内存、为何选择最终配置。光站说明最接近 SDK 的裸读对照是否成立，电站重新回答三条性能预期和内存受限下的选择。若只能证明瓶颈位于某个阶段，写出还缺的最小证据。不要为了给出正结论把训练、不同设备或不同版本拼接起来。
