# 电组网 BW20　单个 Worker 的 SDK 与 vLLM 连续 decode

你负责一次完整的现场研发任务。优先续用 BW18.1 电站会话。先封存原报告、失败记录、缺测、构建缓存和未提交修改，禁止替换运行中的库。完成下列阶段，无需每项请示。你可以在隔离工作树自主定位、改代码、补测试、回滚和复验。先跑通 SDK，再尽快切到真实 vLLM HiSparseRuntime。无需等待光组网。现场只运行 B089。

## 现场边界和目标

- 不向站外传文件，不上传、推送、建立隧道或重启物理机。沿用已验证的 UB 栈、权限和私有配置。改动资源配置前记录原值，结束恢复。新目录、独立端口、独立命名空间、每臂新 Client，保留现场反例。不要把地址、EID、密钥、授权、私有日志或恢复凭据写入交付。
- A 有 GPU 和本地 DS Worker，B 持远端池，D 是 A 上的推理进程。不能增加独立 owner/issuer 服务。测试入口是 onload_tests。无需下载或启动 hisparse-lab。先读本目录 `bw20-design.md`、`bw20-index.md`、`bw20-verification.md`。按 `bw18-build.md` 第 3 节复用构建，按 `bw18-pool.md`、`bw18-application.md` 第 1 节复用部署及身份规则。旧文档里的 checkout、SHA、矩阵均由本文件替换。
- 沿用 BW18.1 实测站点配置。新会话先从本地旧运行目录、启动脚本、private 配置、构建缓存恢复变量。使用 `bw19-field.md` 双端准备的清点命令和 `bw14-common.md` 的路径格式。核对两机内核、基页、UB 栈、provider、DS ABI、GPU、CPU 亲和性、NUMA、路径别名。双端执行 `ubctl ls`、`urma_admin show topo`、`lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE` 和 `numactl --hardware`。绝不套用光站地址。所有 shell 都用 Bash、`umask 077`。私有文件权限 0600。

## 1. 在两端准备同版本

使用任务头锁定的工具 SHA。分别应用以下环境。WORK、ONLOAD 来自任务头。已在精确版本时不要重复 clone。

```bash
set -euo pipefail
umask 077
export SITE=electric WORK ONLOAD
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export RUN="$WORK/run" RAW="$WORK/raw" DS_B089="$WORK/src/ds-b089"
export VLLM="$WORK/src/vllm"
mkdir -p "$RUN" "$RAW" "$WORK/src"
bash "$PD/bw20-checkout.sh" "$WORK/src"
export PYTHONPATH="$PD:$ONLOAD:$VLLM${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
git -C "$ONLOAD" rev-parse HEAD
```

只在需要构建的节点构建。保持已有工作目录前缀和私有 ccache，复用已校验的第三方依赖与生成器，选两个空闲 NUMA，排除计分核，先 dry-run，按 CPU、内存、链接峰值和缓存命中调 jobs。计分前停编译。所有节点核对 worker、wheel、lib、实载路径和哈希。A 上使用与本次 vLLM 源兼容的 torch 和已构建 `_C`。对照基线该提交只改 Python 和测试，可复用同 ABI 的现有扩展，若缺失则按此版本 vLLM 的构建说明补编。不要用 CPU shim 顶替。

```bash
# 仅 A，4090D 使用 sm_89
bash "$ONLOAD/onload_tests/compile_cuda.sh" shared "$RAW/cuda"
export HISPARSE_OPS_LIBRARY="$RAW/cuda/libhisparse_copy.so"
python3 -B - <<'PY'
import inspect, torch, vllm._C, yr.datasystem.hisparse
from vllm.v1.hisparse.runtime import HiSparseRuntime
assert torch.cuda.is_available()
print(torch.cuda.get_device_name(), vllm._C.__file__, inspect.getfile(HiSparseRuntime), yr.datasystem.hisparse.__file__)
PY
```

在 A/B/D 各自的独立 shell 设 `CFG_RAW` 指向本站双端路径私有配置，D 另设 `CFG5` 指向标准的未授权基础配置。`owner != local`，非持久，`integrity_mode=standard`，`native_read_trusted=false`，`window_bytes` 建议 16 MiB 以上。不能把受信授权写进基础配置。先用 BW18 的 Worker 代理 smoke 和未授权拒绝测试，验证隔离之后在专用 B 上按部署规程启用受信 Client。先做每路 checked 校验，任选一条已确认的单设备路径 ONE，预留四个 poll 核、四个提交核，另留调用、规划和服务核。按角色设置 `POLLS20`，D 是 4 个逗号分隔核号，A/B 各 1 个。`ISSUES20` 只有 D 需要。角色变量由当前机器填写。以下命令在启动对应进程前执行。

```bash
export CFG_RAW ONE ROLE POLLS20
env20() {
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
env20
```

A/B 使用该环境启动隔离池。先固定 B 源池显式 2 MiB HugeTLB 与本地 NUMA，A 沿用同站最佳可复验配置。不可用时保留申请、VMA、注册与落点证据，重新建立两臂共同基线。按实际资源设置下列预算。预算是上界检查，脚本不会替你增大 DS 池。混合大例的全本地或全远端单层历史约 20.02 GiB，另留活跃尾页、对象头、暂存、注册、控制面及 CUDA 工作区。B 端 10 GiB 深历史测试也需足够容量。检查 `memlock`、SHM、Client 注册池和 pinned 峰值。所有 budget 均为 MiB。

```bash
# 仅 D，已完成信任域检查后
export CFG5 BW5_TRUSTED=1
export BW20_MEMORY_MIB=65536 BW20_LOCAL_MIB=32768 BW20_REMOTE_MIB=32768
export BW20_GPU_MIB=18000 BW20_HOST_MIB=49152 BW20_RESERVE_MIB=3072
export BW20_ARM=full BW20_EXPORT=packed
campaign20() { bash "$PD/bw20-campaign.sh" "$@"; }
campaign20 plan all "$RUN/preview"
campaign20 run probe "$RUN/probe"
campaign20 audit probe "$RUN/probe"
```

`plan` 检查 SDK 计划并生成 Runtime 的内存下界，不能证明真实池或 GPU 资源足够。某项失败先记录定位、处理恢复日志，保持原目录，独立任务换目录继续。`.private` 只留站内，按原 SDK 恢复规程排空/隔离、撤销本次授权和清理本次对象，不能通过删除日志掩盖泄漏。`.unchecked` 必须复核。恢复后整对重测。

在 A 设备环境补跑 `bw20-verification.md` 的 vLLM 扩展测试和 `HISPARSE_TEST_REQUIRE_MAPPED=1 python3 -B -m unittest onload_tests.test_native_reads`。单列开发机缺少设备而未通过的 11 个用例。

## 2. SDK 定位和快速收敛

1. probe 先做 small 和 fixed4 的 ABBA，再做 medium、fixed16、wide、deep64 的 10 种策略。看每个 `sdk-*/score.csv` 和对应日志。baseline 已含此前 SQ 流水、注册和 WR 模板。`index`、`pins`、`groups`、`fold`、`burst` 分别隔离新能力，`t1/t2/full/t8` 测规划线程。新能力默认关闭，必须有实际生效证据。584 B 虽然行内连续，SDK 传入两个源段，单段 LINEAR_PLAN 不生效。656 B 才单独验证它。
2. 用 `bw18-application.md` 第 2 节的双端裸读准备，在相同单设备、EID、JFS/JFC、C64/W1024、CPU、页型和行序下跑 `bw14_ladder.py raw "$ONE" q4c64 fixed16 251001 --jfc "$JFC20" --windows 64 --run`。JFC20 用运行时真实深度。双端各自设 `SIDE PORT PRIORITY PROBE RAW CFG_RAW`，B 先监听。每次换试次。D 运行 `python3 -B "$PD/bw14_ladder.py" run "$ONE" q4c64 fixed16 --stage plan-abba --windows 64 --template-mib 512 --memory-mib "$BW20_MEMORY_MIB" --out "$RUN/ladder.json"`。用 `bw14_ladder.py compare` 加 `--raw-a --raw-b --issuer-log` 校验实际行序、队列、plan/prepare 及原始日志。补 small、large、fixed64。若任一顺序标签或资源不匹配，只并列报告。不要把光站最高值作为分母。
3. 单独诊断时用新 D shell，`env20 --diag` 后显式导出待测策略。`bw20_sdk.py` 计分会禁止诊断混入。用下列例子，另测 base 和深历史，保留含 glog 的实际签发日志。`--diag` 会改变调度，只可分析机制。

```bash
export DS_NATIVE_READ_PHYSICAL_INDEX=1 DS_NATIVE_READ_LINEAR_PLAN=1 DS_NATIVE_READ_PLAN_THREADS=4
export DS_NATIVE_READ_BATCH_PIN=1 DS_NATIVE_READ_BATCH_PIN_MIN=256
export DS_NATIVE_READ_GROUP_BLOCK=1 DS_NATIVE_READ_CQ_FOLD=1 DS_NATIVE_READ_REAP_BURST=4
diag=$(mktemp -d "$RUN/diag.XXXXXXXX")
python3 -B "$PD/bw12_ds.py" run wide --windows 128 --cycle 64 --template-mib 512 \
    --memory-mib "$BW20_MEMORY_MIB" --out "$diag/d.json" >"$diag/out" 2>"$diag/err"
# ISSUER_LOG 取这个 D 进程从启动到关闭的完整日志
python3 -B "$PD/bw14_scope.py" "$diag/d.json" --issuer-log "${ISSUER_LOG:?}" --require-settle >"$diag/scope.json"
python3 -B "$PD/bw13_completion.py" "$diag/d.json" "$ISSUER_LOG" --shards 4 --pinned --counters >"$diag/cq.json"
```

核对 `physical_index_batches/hits/keys/fallbacks`、快照/锁等待、并行规划分片与真正同时运行的线程。少于 2048 个不同逻辑页不会并行，2048 页最多 2 片，多核用 wide、fixed128/256。核对 `URMA_NATIVE_READ_BATCH_PIN` 抽样 active、sources、pieces，`URMA_NATIVE_READ_GROUPS` 的 group_block、cq_fold，事件模式 3，`0 < completion_groups <= posts`。每轨每 JFC 取累计计数差值，观察 fold_cqes、fold_locks、fold_publishes、run_cqes、poll_errors、burst_reaps。若没有交错、并行或额外回收，明确记录未触发。CQ_FOLD 不减少硬件 CQE。

4. 在干净的无诊断 D shell 运行下列定版。优先保留对长历史和实际负载有益、无明显回退的组合。可选 `full/index/pins/groups/fold/burst/t1/t2/t8`。如有更优子集，在新工作树为 ARMS 增项并保留补丁。若全部退化，仍给出最佳候选对 base 的负结果，并在 Runtime 单独跑 base。probe、sdk、runtime 各自固定版本和参数。

```bash
campaign20 run sdk "$RUN/sdk"
campaign20 audit sdk "$RUN/sdk"
campaign20 run smoke "$RUN/runtime"
campaign20 audit smoke "$RUN/runtime"
```

SDK 覆盖固定 8192 总行、每请求 64 行、浅/深历史及相同访问范围、留出 512 窗。B256 的 584 B 单次上限分组是每请求 32 行。另有 656 B、B1/4/16/64/128/256、每请求 64 行的 4 臂 ABBA，B256 是 2 个 8192 行窗口。合计含 probe 有 132 个双段试次、24 个单段点。额外用 `bw20_linear.py run --config "$CFG5" --out "$RUN/linear128" --memory-mib "$BW20_MEMORY_MIB" --context 131072 --batch 64 256 --windows 128 --chunk 8192` 对照长历史，同参数换 audit。直接运行需显式设置该臂环境，campaign 子进程的策略不会回写父 shell。

5. **单进程多设备必须独立验真**。在单设备完成后另开会话，角色分别用 `bw12_ds.py env`，A/B/D 同拓扑。不沿用 BW14_MATCH、BW18_ISSUER。先隔离每条路径，再在同一 D 发起批。单路和双路各固定总预算一次，再做每轨等预算。按实装设备任选已证实两条独立轨，确认单轨与多轨每 SQ 可达的深度。

```bash
unset BW14_MATCH BW18_ISSUER
multi=(--config "$CFG_RAW" --paths "${TWO:?}" --role "$ROLE" --mode client --policy pinned
       --queues 2 --threads 4 --chain 64 --budget 1024 --depth 16 --limit 256 --jfs 4096
       --jfc-shards 2 --poll-batch 64 --poll-spin 2 --poll-cpus "${POLL_MULTI:?}")
if [[ $ROLE == D ]]; then
    multi+=(--issue-cpus "$ISSUES20" --fast-rows --row-sort --row-mask --bound-plan --auto-fused
            --chain-routes --lazy-wake --wr-template --cqe-runs)
fi
python3 -B "$PD/bw12_ds.py" env "${multi[@]}" >"$WORK/multi-$ROLE.private"
source "$WORK/multi-$ROLE.private"
export DS_NATIVE_READ_WINDOW_KEYS=32768
```

POLL_MULTI 按轨排序，D 四核、A/B 两核。验证 `wide/fixed128/capacity80`、656 B B64/256 和 Runtime B64/256 的相同轨迹。每上下文有效字节、在途重叠、双端端口增量必须一致。不能由 EID 数推导端口数。小批不能平摊到所有轨，保留单设备基线。多轨验收和迭代可在 Runtime 主矩阵后完成，避免占用 GPU 的关键时间。

## 3. 真实 vLLM 单层路径

SDK 通过正确性后即开始。smoke 包括 HBM、框架 pinned、本地 DS 原池、远端 DS、50% 混合，B4 K512 连续 128 步，读到历史和新行。确认加载本版 vLLM、CUDA 扩展和 DS 库，核对 `read_rpc_calls=0`、实际发起 READ、映射租约数、所有行内容、步 64/128 前后的封页与排空。不能以 mock、预制 miss 或 lab 服务替代。失败时继续其他可独立复现的组，明确列出缺项。

```bash
campaign20 run runtime "$RUN/runtime"
campaign20 audit runtime "$RUN/runtime"
```

同目录会复用通过的 smoke。冻结配置后重测必须用新目录。独立补测用 `bw20_runtime.py plan|one|run|audit GROUP`，用 `one --only N` 指向 plan 里的 id。继承 campaign 的全部开关和参数。不要只运行 plan。完整基准 186 个用例，每个 128 步，全部字节校验。必须产出每组 CSV 与 batch、mixed、mixed128、holdout 的离线曲线。正反序配对必须使用相同策略。若原地中断导致交错，保留证据并在新目录完整复验受影响的配对。

| 执行组 | 必须回答 |
|---|---|
| batch 和反序，独立 3037 留出 | B1/4/16/64/256，16K K1024 四驻留。pinned 与 local 达到等效的批和条件。remote 改变斜率的首个批 |
| context、locality | 16K/128K，K512/1024/4096，B4、64。另测顺序、离散、固定、50/95% 重用、冷热、封页、不同 HBM 热槽。只按实际 miss 解释命中 |
| mixed、mixed128 和反序 | B256，按等长请求将 0/25/50/75/100% 历史放到本地 DS。分别画吞吐、p50/p99、每步读取字节、实际本地 miss 占比。校验端点和中间点 |
| cache、tune | 远端固定预热每请求 0/16/64 页。对比导出 auto/packed/uva、本地复制重叠开关、commit_and_bind 开关，记录回退原因 |

区分分配预算和实际工作集。报告 CUDA allocated、设备空闲、主机 RSS/锁页、映射和缓存字节、两端 DS 池峰值与注册数。补两档实际 DS 池限额并复测相同能容纳的工作集，不要仅改脚本 budget。容量不足单列，不能缩小工作集冒充同组。除准入、首次触碰与最终释放外，分列稳态、封页、排空、最慢十步，计算请求步/s、p50/p95/p99、进程 CPU/步、CPU ns/miss、READ bytes/步。验证时间不参加活跃时延。单层 KV 回放不宣称模型 TTFT/TPOT。

## 4. 独立优化、停止和交付

- 先按 `bw18-cpu.md` 和 `bw18-application.md` 第 4 节做无探针与诊断配对。用 IDs 关联 admission、索引查找/快照、地址规划与租约、pin、WR 构造、首次/末次 post、CQE、等待、释放、gather、写回、排空。同步时钟内拆解，跨机时钟不直接相减。报告 critical path、覆盖重叠和计时残差。
- 最佳配置及一个退化点分别采 D 调用核、规划核、提交核、poll 核、A/B Worker。`perf stat` 看 cycles、instructions、task-clock、context-switches、cpu-migrations、page-faults、cache-misses、可用 L1D/LLC/dTLB。`perf record/report/annotate` 保留函数和指令热点。独立用 SPE 做访存延迟和数据源，BPF/ftrace 看 sched_switch/wakeup、off-CPU、futex、系统调用、IRQ 和迁移，检查锁和 cacheline。CUDA events 与可用的 Nsight 时间线分离 CPU 等待、GPU 间隙和真实拷贝。未开放的事件记录失败和替代测量。
- 核对页型时按 `bw18-mapping.md` 区分 VMA、UDMA 注册和设备叶粒度。对齐双端空载和实载窗口，采 `perf stat -a -e ummu_pmcg_0/tbu_tlb_cache_hit_rate/,ummu_pmcg_1/tbu_tlb_cache_hit_rate/`。端口包数只由一个采集者读清。读清和覆盖冲突不得报 0 命中。高 miss 时试分片就地 NUMA、父对象聚类与不同页型。高 CPU 时试规划线程池阈值、查表顺序、按 SQ 配额补发、缩短唤醒、批次重用。高 p99 时查释放/封页背压、GC 和抢占。Runtime 先试 `BW20_CHUNK=2048/4096/8192`、`BW20_STAGES=1/2`、`BW20_STRIPE=0/16/32/64`、`BW20_TAIL_BATCH=0/1`、`BW20_SEAL=0/32` 的单因素反证。现场可继续做 C++、SDK、vLLM 整合优化，必须保留回退开关。
- SDK 与 Runtime 分别给最多 6 轮。每轮一个可证伪假设，可并行做独立开发，计分串行。先完成 correctness，再做同轨 ABBA，至少 3 组独立配对，最终不参与调参的种子复验。建议以 p50 或吞吐改善 ≥5%、p99 无 >5% 退化、CPU/有效行无 >10% 恶化为保留门槛。跨组符号不一致时增样，报告每对和区间。每阶段连续两轮无可信收益且主要瓶颈有反证，或已做 6 轮，冻结最优配置进入下一阶段。SDK 最多占预计可用时间的 1/3，至少留一半给 Runtime 和一段完整收尾。出现字节、越界、过期授权、取消/晚到、回收异常时立即停止该候选，回退已知安全版继续其他测试。
- 故障点包括撤销后再读、提交中断、单路失败、一条链部分失败、迟到 CQE、冲突目标、窗口回收、同页 CoW、尾页在读时封页和会话异常退出。用一次性 session，验证读者拒绝陈旧数据、租约排空、不遗留对象。不能在计分任务注入故障。
- 最终从干净检出重放保留补丁并复验。交付版本、可重建命令、自动检查输出、矩阵及缺测、曲线、原始计数精选、剖析证据、负结果、实验决策和补丁。单站最多 50 个脱敏文本文件，每文件最多 5000 行，禁止二进制、私有地址、凭据和恢复记录。原始文件留站内，只在当地对照摘要。报告列全每个组预期/完成/失败、版本与轨迹哈希、CPU/设备拓扑别名、计时范围、独立留出及剩余不确定性。不能以生成计划、单轮成功或覆盖脚本通过代替验收。
