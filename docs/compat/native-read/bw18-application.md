# BW18 电组网 B089 应用测试与阶段总结

先完成[构建与缓存复核](bw18-build.md)，按[应用自动验收](bw18-app-check.md)建立 `LEDGER18`。下文介绍单项负载与计量，执行时以清单覆盖数为准。另用[三进程 CPU](bw18-cpu.md)和[持续 decode、适配器与故障](bw18-flow.md)的命令登记证据。每类完成后复算缺口。

电站在 BW17 补测封存后执行。光站负责裸 READ 与映射验证，不部署 DataSystem。两站只交换脱敏的试验条件和结论。电站内所有对照使用本站的硬件、UMDK、同版 B089 和同一批输入。[上轮复核](bw18-audit.md)中 Client deep 的 1951 µs 是两个 indexed 段 p50 的均值。另一次诊断的 2243.6 µs 是调用均值。两者均未与当时的裸传输逐窗配对。本轮要重测差额，并验证能带回持续 decode 的部分。

## 1. 隔离部署、身份与基线

1. 按 [BW18 池配置](bw18-pool.md)使用 [bw18-checkout.sh](../pd-snapshot/bw18-checkout.sh) 的版本，已有同 SHA 工作树直接复用。只构建 B089。沿用本轮独立的 `WORK`、`RUN`、`PD`、`LAB`、`CFG_RAW`、`CFG5` 和 Python 环境。`PD` 指向本版 `docs/compat/pd-snapshot`。记录 A/B 二进制、D 实际加载的 wheel 和共享库摘要。复用已核实 ABI 的依赖缓存，编译与正式测量错开。每次运行使用新编号、新输出目录。
2. A 是接收侧本机 Worker，B 是远端源 Worker，D 为 A 机上的 SDK 调用进程。`worker` 由 A 签发，`client` 由 D 签发。`CFG5` 是私有基础 JSON，含独立 namespace、禁用 durable、不同的 owner/local、`integrity_mode=standard`、`native_read_trusted=false`。窗口至少容纳 64 个原生页与最大单批结果中的较大者。不要把配置、授权或进程环境打包。预先设置 `PYTHONPATH` 包含本版 onload_tests、`$LAB/scripts` 和匹配的 SDK。
3. 先测代理。专属 B 先验证未授权直读被拒绝，再在测试信任域启用 `--native_read_trusted_client=true`。通过后仅在 client 的 D 设 `BW5_TRUSTED=1`。核对错代、撤销、延迟完成、部分提交、会话异常退出、租约释放后重用。任何错行、越权、泄漏、无效完成或未排空的超时都要隔离会话，保留现场并修复后复验。
4. 每个角色在独立的新 shell 生成启动环境。`POLL18` 是逗号分隔的逻辑核号，签发端每 SQ 一个，其余角色一个。多提交线程时 `ISSUE18` 逐线程指定，和轮询核分开，另留调用核。按实际设备 NUMA、允许核集和物理核选择。初始化前按池文档为相应角色设置 `DS_URMA_WORKER_NUMA_NODE` 或 `DS_URMA_CLIENT_NUMA_NODE`，验证落点、池大小、页型与实际映射。切换节点、页型或队列需要排空并重建对应进程。

```bash
set -euo pipefail
umask 077
export CFG_RAW CFG5
ladder18() { python3 -B "$PD/bw14_ladder.py" "$@"; }
LINK=${LINK:-u0}
GEOM=${GEOM:-deep}
MODE=${MODE:-worker}
ISSUER=A
if [[ $MODE == client ]]; then ISSUER=D; fi
opts=(--poll-cpus "${POLL18:?}")
if [[ ${ROLE:?} == "$ISSUER" && $GEOM =~ ^(p1t|q2|q4|q4d384|q8)$ ]]; then
  opts+=(--issue-cpus "${ISSUE18:?}")
fi
if [[ ${DIAG18:-0} == 1 ]]; then opts+=(--diag); fi
# 单因素候选在生成环境前追加，例如 opts+=(--fast-rows)
role_file=$(mktemp "$WORK/role18.XXXXXXXX")
ladder18 env "$LINK" "$GEOM" "$MODE" "$ROLE" "${opts[@]}" >"$role_file"
source "$role_file"
unset DS_NATIVE_READ_ORDER_BITS DS_NATIVE_READ_CHAIN_CQE
if [[ $ROLE == "$ISSUER" && -n ${BITS18:-} ]]; then
  [[ $BITS18 =~ ^[0-7]$ ]]
  export DS_NATIVE_READ_ORDERED=1 DS_NATIVE_READ_ORDER_BITS="$BITS18"
fi
```

`ROLE` 取 A、B、D。按池文档启动 A/B，再执行 D。签发端核对 `URMA_NATIVE_READ_JFS`、`URMA_POLL_CONFIG` 的实际优先级、JFS/JFC 深度、shard、CPU、`ordered/order_bits` 与进程身份。若日志只有请求参数而无硬件回读，分别记录。先用 `deep` 复现 1 SQ、1 提交线程、128 WR/post、总信用 2048，再测 `long` 的 512。补上 BW15 缺失的 `p1t`（4 SQ、2 线程、2048），再选 `q4/q4d384/q8`（4/4/1024、4/4/1536、8/4/2048），每 SQ 独立 JFC。失败保留原记录，拒绝静默降低核数或深度。

## 2. 单路同序，分离传输、签发和规划

固定 `large` 为 1×8192 行，每行 584 B，共 4,784,128 B。另测 `SHAPE18=small` 的 4×64（149,504 B），建议先用 deep、long 或 q2，避免 256 行无法覆盖所有 SQ。固定输入设 `ROTATE18=0`。变化输入两端设 `ROTATE18=1 STAGE18=indexed N18=64`。先用 `indexed`、64 窗验收，再用 `plan-abba`、1024 窗计分。后者在同一会话中运行 prepared、indexed、indexed、prepared，各段独立预热。prepared 预建固定计划，仍含每批提交、完成和窗口操作。indexed 每批根据行表生成计划。二者都不是纯 URMA 时间。诊断时只单独运行 indexed 或 prepared。

```bash
# D 端
stage=${STAGE18:-indexed}
N=${N18:-64}
dst=$(mktemp -d "$RUN/sdk18.XXXXXXXX")
RESULT="$dst/d.json"
SHAPE18=${SHAPE18:-large}
spec=("$LINK" "$GEOM" "$SHAPE18" --windows "$N" --stage "$stage")
if [[ ${ROTATE18:-0} == 1 ]]; then spec+=(--rotating); fi
ladder18 plan "${spec[@]}" >"$dst/plan.json"
ladder18 run "${spec[@]}" --out "$RESULT" >"$dst/out.private" 2>"$dst/err.private"
if [[ ${DIAG18:-0} == 0 ]]; then ladder18 compare "$RESULT" >"$dst/stages.json"; fi
```

裸测从同一组签发日志读取实际 `JFC18` 和 `PRIORITY`。沿用本轮系统库探针 `PROBE`、`PORT`、`RAW`、`SIDE`。两端先审计划，再按 B、A 顺序运行，避免和 SDK 压测重叠。令 `N18` 等于 SDK 每段窗数。先另用新编号测 `--stock` 作为原始队列对照，下面的默认匹配队列才参加跨层比较。

```bash
# A、B 各自执行，使用与 D 相同的 LINK、GEOM
id=${TRIAL18:?}
raw=("$LINK" "$GEOM" "${SHAPE18:-large}" "$id" --jfc "${JFC18:?}" --windows "${N18:-64}")
if [[ ${ROTATE18:-0} == 1 ]]; then raw+=(--rotating); fi
ladder18 raw "${raw[@]}" >"$RUN/$id.$SIDE.plan"
python3 -B "$PD/bw10_caps.py" "$RUN/$id.$SIDE.plan" "$CFG_RAW"
ladder18 raw "${raw[@]}" --run >"$RUN/$id.$SIDE.out"
```

```bash
# 回到 D。只读取两端可在现场合验的目录，ISSUER_LOG 只含一份完整的签发进程日志
id=${TRIAL18:?}
ladder18 compare "$RESULT" --raw-a "${RAW_A:?}/t$id-A" --raw-b "${RAW_B:?}/t$id-B" \
  --issuer-log "${ISSUER_LOG:?}" >"$dst/matched.json"
```

- 按 `bw14_ladder.py::check_pair` 验证两端逻辑偏移顺序、每批实际 WR/post/SQ、有效字节、优先级、队列和无采样。匹配失败要解释原因并修正。裸测固定 first-touch，DS 使用自己的池和完成调度。即使校验成功，也要单列两侧工作集、触页、映射粒度、NUMA、轮询线程及核数差异。两次运行没有共用一条因果时间轴。
- 给出匹配裸读、prepared、indexed 的均值和分位数。用同批形状的调用均值之差估计各层增量，附 prepared 一次性建表成本和摊销轮数。代理与直读差额包括 IPC、分配、映射和返回。避免把整个差额标成 RPC 或 Python。外层按裸、DS、DS、裸反向再跑，分别保留固定计划和 `raw/plan/run` 都加 `--rotating` 的 64 个变化窗。变化窗只测 indexed。
- **保序单列。** 默认环境 `ORDERED=0`，不能传 `ORDER_BITS`。在独立、非 bond、纯 READ 组仅给签发端设 `BITS18=0..7`，以本轮裸测有效组优先。`SetReadOrder` 的位 1 控制 comp_order，位 2 控制 place_order（末项 strong），位 4 控制有前驱的链末 fence。比较关闭、开启且 0、1、2、4、7 和其余组合，检查日志与实际逐项完成。所有组每 WR 仍要求 CQE。`--cqe-runs` 优化软件分发，不减少硬件 CQE。默认跨层校验会拒绝保序组，候选只做同版 SDK 内 A/B，并单列对应裸测配置与差异。

`bw14_ladder.py compare` 的 `call_to_raw_active_fraction` 按每段 SDK 有效 GB/s 除以单路同序裸测活跃 GB/s。保留四段顺序和分子分母，超过 1 时先审查计时区间、内存落点和工作集。`indexed_minus_prepared_d_cpu_us` 是两组成对 D 进程 CPU 差。`d_process.dispatch_to_join` 在调度前后读取 process_time_ns，含并行线程的 CPU。`envelope_cores` 使用同一调度区间，`series_cpu_ns` 另含测试程序。`cpu_ns_per_useful_584B` 按去重后有效字节归一。`raw_issuer_cpu_ns_per_wr` 仅为裸测签发线程。A Worker 和 B 的 CPU 需单独测，直接比较两种 CPU 字段没有意义。对外给出完整窗口的真分位数和对应最慢窗，禁止求多组 p99 的平均充当总体 p99。

## 3. 变化缺行、并发与写回

**行索引。** `bw14_ladder.py` 没有 `--stage native`。嵌套的 `read_index_native_ns` 已包含签发与等待。独立对照使用 `row_decode.py`。`native_rows` 每步先 `select_native_rows`，再在 Python 组装页引用并调用 `acquire_native_rows`。`indexed` 在准入安装索引，每步 `acquire_indexed_rows`。下面直接使用 Python 入口，避免旧 shell 封装将链宽和流水限制在 32 和 4。每臂另起 D，轨迹为 1×1、4×1、4×8、4×64、1×32、4×16 循环。先 8 再 512 轮。比较 AB 和 BA 的输入、结果摘要、有效字节、实际 WR 及索引安装和释放成本。

```bash
trusted=()
if [[ $MODE == client ]]; then [[ ${BW5_TRUSTED:-0} == 1 ]]; trusted=(--trusted-client); fi
export HISPARSE_ROWS_LAYOUT=interleaved HISPARSE_ROWS_TABLE=local HISPARSE_ROWS_PATTERN=scatter
rdir=$(mktemp -d "$RUN/rows18.XXXXXXXX")
for order in ab ba; do
  dir="$rdir/$order"
  mkdir "$dir"
  arms=(native_rows indexed)
  if [[ $order == ba ]]; then arms=(indexed native_rows); fi
  for arm in "${arms[@]}"; do
    python3 -B "$PD/row_decode.py" run --arm "$arm" --mode "$MODE" "${trusted[@]}" \
      --config "$CFG5" --cycles "${CYCLES18:-8}" --output "$dir/$arm.json"
  done
  python3 -B "$PD/row_decode.py" compare "$dir" --pair indexed >"$dir/pair.json"
done
```

复跑 `HISPARSE_ROWS_LAYOUT=c4` 与 `HISPARSE_ROWS_PATTERN=mixed/hot`，每轮只变一项。报告 `wall_ns`、`wall_plus_release_ns`、进程 CPU 和按形状配对差。indexed 的 `plan_ns=0` 源于该计时边界在 SDK 外，需结合第 4 节内层打点。该对照的 4×64 为 149,504 B，不能用 8192 行计时相减。形状小于总信用时要记录实际激活的 SQ 和峰值。

**同一 D 的单批多请求。** 在 D 执行。`bw12_ds.py` 强制一次调用、一个 Python 提交者。多路或多线程并发来自原生实现。`capacity80` 使用 80 请求、每请求 4096 页、每页 64×584 B，共约 11.41 GiB 历史数据，每批仅读取 80×64 行。第 1 节生成环境后，容量组须在各进程启动前设 `export DS_NATIVE_READ_WINDOW_KEYS=32768`，默认 4096 不够容纳 5120 个父对象键。`MEM18` 为两端已核实的总预算 MiB，plan 给出的只是下界，另留 Worker、预填、映射和并发驻留余量。先检查 B 侧池能否同时容纳全部对象。

```bash
case18=$(mktemp -d "$RUN/batch18.XXXXXXXX")
for shape in small medium batch capacity80; do
  args=("$shape" --pattern "${PATTERN18:-scatter}" --cycle 64 --windows "${WIN18:-128}"
        --seed "${SEED18:-2026}" --stage indexed --memory-mib "${MEM18:?}")
  python3 -B "$PD/bw12_ds.py" plan "${args[@]}" >"$case18/$shape.plan"
  python3 -B "$PD/bw12_ds.py" run "${args[@]}" --out "$case18/$shape.json"
done
```

另测 1024 窗、`random/mixed/hot`。64 个模板循环要标注复用，统计真正触及的行、页和 B 端源跨度。对 64×64 或 80×64 用 [多路会话配置](bw13-session.md) 的 `bw12_ds.py env` 替换单路环境生成，使用本版进程和池，清除 `BW14_MATCH BW18_ISSUER`。比较 R1、同设备双 EID 和跨设备 R2，再按可用拓扑扩展。做固定总核数与总信用、固定每路资源两组。固定总行数，报告每路 WR、字节、实际重叠区间和每核吞吐。仅在多线程大批诊断中加 `--prove` 验激活，保留自然未激活的小批。

**P/D 与持续写回。** 下例 P 和 D 在 A 机、KV 在 B，两个并发请求各自拥有 D 进程。它验证 SDK 快照、预绑、读、封页、回收和多进程竞争。每进程各跑一批，不能代替上面的单 Worker 多请求。多进程分别检查核绑定与共享核争用。

```bash
edir=$(mktemp -d "$RUN/extent18.XXXXXXXX")
python3 -B "$PD/extent_decode.py" --config "$CFG5" --mode "$MODE" "${trusted[@]}" \
  --parallel-publish --extent-pages 64 --index-format hsp4 --mib 64 --max-live-mib 140 \
  --concurrency 2 --pattern mixed --policy all --steps 128 --output "$edir/mixed.json"
```

预留后另用 `--pattern cold --mib 640 --max-live-mib 1300` 换新目录复验每步新父对象，单请求 10 GiB 用 `--mib 10240` 并按并发数重新计算上限，`--concurrency 1/2/4` 逐级准入。client 单独比较 `--commit-bind`。区分准入、旧页读取、63/64/65 和 127/128 步封页、首次依赖、最后等待、撤销和回收。检查旧页 Client 无新增读 RPC、BIND、refresh，代理每次成功批读一次本机 RPC。缺字段标未知。新页授权单列，验证提交成功前不可读，旧代在最后一次读完成前不得回收。

**框架适配器。** 有 GPU 时分别激活本版 vLLM、SGLang 环境，设置 `FRAMEWORK` 和 `HS_NATIVE_ONLOAD_ROOT / HS_NATIVE_SDK_ROOT / HS_NATIVE_FRAMEWORK_ROOT` 为真实安装根。按下面入口逐项验收。先用单队列或确保 A、D 两侧均按各自的签发角色配置，矩阵会轮换模式，不要把只配了一个签发端的结果用作跨模式计分。轮询核不可重叠。

```bash
export HISPARSE_PROFILE=1 HISPARSE_READ_POLICY=exact HISPARSE_SCOPED_READS=1
export HISPARSE_NATIVE_ROWS=required HISPARSE_NATIVE_INDEX=required HISPARSE_NATIVE_ROWS_MIN=1
out18=$(mktemp -d "$RUN/adapters18.XXXXXXXX")
for phase in probe smoke paired rollover; do
  python3 -B "$PD/../native-read/run_matrix.py" "$phase" --lab "$LAB" --config "$CFG5" \
    --framework "${FRAMEWORK:?}" --native-only --requests 4 --capture-steps --writeback append \
    --output "$out18/$phase" "${trusted[@]}"
done
```

`paired` 为三轮 128 步、预热 8 步，`rollover` 为 260 步严格验数。另跑 `paired --writeback frozen` 单独隔离读侧。检查实际导入路径、索引命中、每层实际 SDK 调用和真缺行、同一步可见性、GPU 内容。按条件另加同轨全 HBM、原生 pinned 和本地 DS 对照。`off` 仅表示关闭原生 READ。框架适配器回放、SDK 合成负载、裸传输、真实模型请求各列一栏，未跑模型就不报告 TTFT/TPOT。

## 4. 定位剩余开销

重启专用三端，`DIAG18=1`。单独运行 `indexed` 和 `prepared`。每次收集一份从启动到完成的签发日志，不得混入其他请求。`J18` 是本次签发端每设备的实际 JFC 数。单队列不传 `--pinned`。计数累积够长再单独追加 `--counters`，不能用进程累计值代替测量窗增量。

```bash
python3 -B "$PD/bw14_scope.py" "$RESULT" --issuer-log "${ISSUER_LOG:?}" --require-settle >"$dst/timing.json"
extra=()
if [[ $GEOM =~ ^(p1t|q2|q4|q4d384|q8)$ ]]; then extra+=(--pinned); fi
python3 -B "$PD/bw13_completion.py" "$RESULT" "$ISSUER_LOG" --shards "${J18:?}" \
  "${extra[@]}" >"$dst/completion.json"
```

由 `additive` 还原调用墙钟。`nested_do_not_sum` 用来解释其中一段，`thread_totals_us_per_call_not_wall` 为线程成本。对最慢五窗和同配置中位窗，用 batch 关联 SDK 与签发端，逐段选反证实验。

| 观测 | 优先对照 | 必须保留 |
|---|---|---|
| SDK 计划、预留或租约占比大 | 单独加 `--fast-rows` 或 `--row-sort`，对比随机、热点与重复行 | copy、select、snapshot、锁等待、排序、去重、区间合并、回退次数 |
| 提交跨度长 | `--wr-template`、128 对 32 WR、增减信用与提交核、同节点和跨节点 | 第一条 post 前时间、provider 时间并集、post 间隙、实际在途、信用等待、每 SQ 断供 |
| 末批等待、通知或回收高 | `--chain-routes`、`--wait-spin-us 8`、`--lazy-wake`、`--cqe-runs` 逐项测试 | CQE/WR、poll 批量、空轮询、事件索引、notify 到线程恢复、回收时间、额外占用核数 |
| 转换、访存或 CPU 抖动 | B 源池、A 目标池、签发线程分开移动，固定行序和 WR | 两端实际页型、NUMA、域映射、PMCG、CPU refill、迁移和队列空闲的同窗变化 |

按 [DS 双端采集](bw14-memory.md) 的 `capture --kind ds` 先启动 B 采样，再在 A 运行相同 `bw12_ds.py run large --stage indexed --cycle 1 --windows 1024`。使用本轮新编号和私有 inventory，两端显式追加 `--vm-ms 200 --ummu-events tbu_tlb_cache_hit_rate,tbu_ptw_latency`。按 [观测规程](bw17-observe.md) 轮换 UMMU 命中、走查和请求事件，双端采样文件仅在现场合验。使用 `bw17_diagnose.py A.cap B.cap`，实测时钟偏差有上界才加 `--skew-ms`。跨机时钟未知或有效采样窗不足就分别报告。同配置再做无采样 A/A，量化探针扰动。

```bash
# 在签发端独立复放。以下命令分轮运行，CPUS18 包含固定的调用、签发和 poll 核
perf stat -C "${CPUS18:?}" -I 200 -e cycles,instructions,cache-misses,context-switches,cpu-migrations \
  -o "$dst/perf-stat.private" -- sleep "${SEC18:?}"
perf record -C "$CPUS18" -e cycles:u -F 499 -g -o "$dst/cpu.data" -- sleep "$SEC18"
perf report -i "$dst/cpu.data" --stdio --sort comm,dso,symbol >"$dst/cpu.private"
perf annotate -i "$dst/cpu.data" --stdio --symbol "${HOT_SYMBOL18:?}" >"$dst/insn.private"
```

选择覆盖到实际测量窗的时间段，区分进程和线程。单独采 SPE，先用 `perf list` 确认实际事件，按访存延迟、数据来源、指令和页跨度归类。用 BPF 统计目标 TID 的 futex、调度唤醒至上核、切出原因和耗时直方图。用独立 ftrace instance 对慢窗交叉核对 sched_wakeup/sched_switch、IRQ 与 softirq，关闭后恢复现场。不支持的事件保留失败摘要和可替代观测。SPE 和 CPU dTLB 不能代替 UMMU 证据。

## 5. 判定、留出与归档

1. 分别为 4×64、8192、容量组选择一个候选。单次只改一个因素，先正确性和失败回收，再做至少三组独立 ABBA。每个区组交替重建 D，配置影响 Worker 时两臂都重启。不要把单会话内的 4 段或 1024 个相关窗当成独立进程样本。初筛保留全部失败，按区组给出成对差、中位数、范围、慢窗比例和 A/A 漂移。
2. 冻结参数后，用未参与调优的随机种子（如 `--pattern random --seed 2027`）、另一个设备、变化批量与封页边界复验。收益须超出同配置 A/A 波动，且逐项检查 p99、CPU、内存、其他形状和代理路径。仅对某一负载有效则保留显式开关。回归时回滚该项并留下反例。仍有可分辨的主要瓶颈时继续下一轮，至少覆盖规划、传输、完成三个方向。相邻两档资源继续增加且无稳定改善、两轮独立反证也无净收益时，可结束该方向，说明未排除因素。无对应测试不可宣布达到硬件上限。
3. 总结每组行数、有效/实际 B、WR、post、CQE、信用、活动 SQ、核数，给出逐调用 p50/p99、有效 B 除以调用时间总和及整段墙钟两种 GB/s、全任务 CPU ns/有效行、调用外校验和释放、写回和回收长尾。低于 100 窗注明最近秩 p99 等于最大值。禁止相加各阶段 p99 或多条流的独立峰值。
4. 提交给现场归档的材料包括版本、配置摘要、试次和顺序、覆盖与缺失原因、双端验数、慢窗与正常窗的关联样本、各轮改动前后和独立留出结论。保留可在干净基线重放的最小文本补丁。所有原始产物只留现场，不上传、不推送、不重启物理机。整站交付合计不超过 50 个脱敏文本文件，单文件不超过 5000 行，不含二进制、地址、密钥、真实命令行和完整环境。

## 6. 阶段结论的计算要求

- `bw14_scope.py` 的 `ranked_calls.p50/p95/p99` 返回对应排名的**具体一窗**，带 `window_zero_based`、D CPU、签发批号、互斥墙钟和重叠项。`worst_calls` 另留最慢五窗。将三个排名窗和最慢窗与相邻样本、慢线程、队列、调度及 PMCG 关联。慢窗的阶段差只在同一配置的同一套记录内计算。
- 三个牵涉 CPU 的比值分开。D 调用 CPU 除以调度包络得到平均占核，D+A+B 活跃核秒除以唯一有效行数得到端到端每行成本，每窗 CPU 总量不能从空 poll 占比估算。D 的直读包含本进程并行线程，代理的 D CPU 不含 A 端。常驻忙轮询应同时给出总量与空闲底噪。
- 先报同形状未调优基线和单项收益，然后报最优组合相对原基线的直接复测，不能相乘单项百分比。若某配置增加启动时间但减少稳定步耗时，计算 `ceil(额外启动微秒 / 每步节省微秒)`，分母非正时没有回本步数。准入、持续 decode、封页及尾部回收分别核算，不能重复摊入每步。
- 给出三类结论，分别为匹配基准下的 CPU 与带宽比例、真实容量下的代价、真实框架可用性。完整模型 TTFT/TPOT 只在有真实调度、模型算子与端到端请求时填。表中缺测统一写原因，不能以空值代替零 RPC。
