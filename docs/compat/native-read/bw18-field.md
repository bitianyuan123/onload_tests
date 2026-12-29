# BW18　双端执行、验收和提交材料

先完成本站 BW17 补测。不要停掉补测、切换正在使用的仓库或覆盖旧证据。光、电站并行，各站内部按编号串行测试。A 发起单边 READ，B 持有源。所有编号都是本站示例，冲突时整组平移。使用 [光站任务](bw18-optical.md) 或 [电站任务](bw18-electric.md) 的完整表。端口、进程模型、页型要按实际配置填写。先完成下述强制实验，再自选扩展。每个未完成项在本站有明确责任人和失败记录，只有目录、预览或摘要都不能验收。

## 1　补测交接与部署

先生成 `continuity.tsv`，逐项填 BW17 补测和 BW18 的对应关系。列出基线提交、试次、页型、MR 长度、PMCG、CPU/NUMA、时长、现有原始证据、本次保留或重跑原因。不能把 BW17 旧版探针的 ANY 结果算进 BW18。优先回放本站上一轮表现最好和最慢的各一条未改参数的原始命令，随后单独改变步数、注册长度、bind 和 THP 策略。新旧工作集不同时只并列。

以本站专用目录和站点提示给出的 `ONLOAD_REV` 开始，两个端点都执行。站点签发端与源端用相同 SESSION、控制端口和 priority。Git 只读 HTTPS，现场禁止向外上传文件或推送。若执行入口已经拉取同一 SHA，复用该目录，勿重复克隆。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REV:?}" "${SITE:?electric or optical}" "${SIDE:?A or B}" "${SESSION:?}" "${PRIORITY:?}" "${PORT:?}"
export SITE SIDE SESSION PORT PRIORITY
export WORK="${WORK:-$(mktemp -d "$PWD/bw18.XXXXXXXX")}"
export ONLOAD="$WORK/onload_tests" RUN="$WORK/run" RAW="$WORK/raw"
mkdir -p "$RUN" "$RAW" "$RUN/checks"
if [[ ! -e $ONLOAD/.git ]]; then
  git clone --single-branch --branch codex/bw18-ummu-read https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
  git -C "$ONLOAD" switch --detach "$ONLOAD_REV"
fi
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$ONLOAD_REV"
test -z "$(git -C "$ONLOAD" status --porcelain)"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export PYTHONPATH="$ONLOAD" PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
uname -r
getconf PAGESIZE
ubctl ls >"$WORK/ports.private"
urma_admin show topo >"$WORK/topology.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$WORK/cpus.private"
numactl --hardware >"$WORK/nodes.private"
python3 -B "$PD/bw8_ports.py" scan --side "$SIDE" --session "$SESSION" >"$RUN/inventory-$SIDE.json"
export URMA_INSTALLED_INCLUDE="${URMA_INSTALLED_INCLUDE:-/usr/include/ub/umdk/urma}"
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$RAW/bin" >"$RAW/build.private" 2>&1
grep -Fx 'BW15_PARSE_OK threads=4 cases=128' "$RAW/build.private"
export PROBE="$RAW/bin/urma_sparse_probe" CFG_RAW="$WORK/paths.private.json"
ldd "$RAW/bin/bw14_multi.so"
sha256sum "$PROBE" "$RAW/bin/bw14_multi.so"
```

按 [BW14 路径格式](bw14-common.md) 从本站配置重建 `CFG_RAW`，权限 0600。每个别名要有 `paths` 中的设备与 EID、`path_nodes`、`path_cpus` 至少八个不同物理核。不同别名 CPU 互不重叠。A 端有 peer。保留 `cpus` 供旧工具匹配。重查本次 EID 与控制器、chip/die、物理端口、节点的对应关系。进程、上下文、设备、物理口分别计数。检查 memlock、cgroup、物理内存、驱动、版本、实际优先级和动态库。勿从另一站复制配置。选出单端点 `ONE`，跨设备 `CROSS`，光侧另有同设备双 EID `SAME` 和四流 `FOUR`。先在每条路径用以下短测验数。

```bash
export ONE CROSS
args=("$ONE" "${CHECK_ID:?}" --schedule ring --mode checked --notify plain --size 584 --steps 8)
python3 -B "$PD/bw15_limit.py" "${args[@]}" >"$RUN/$CHECK_ID.$SIDE.plan"
python3 -B "$PD/bw10_caps.py" "$RUN/$CHECK_ID.$SIDE.plan" "$CFG_RAW"
# 两端均通过预检后 B 先监听，A 随后执行
python3 -B "$PD/bw15_limit.py" "${args[@]}" --run >"$RUN/$CHECK_ID.$SIDE.out"
```

对每个新几何做不计分的短重放，核对双端最终数据、保护区、WR 和 CQE、错误状态、回绕和超时。固定页计划用 stream，checked 另测。非成功、部分提交、重复、乱序、迟到、撤权和销毁按可安全注入的范围验证。记录 CPU mock 与硬件覆盖边界。任何验数或回收问题先隔离失败资源，其他独立实验继续。

## 2　页型、映射、PMCG 和 NUMA 必须先做

1. 双端运行 `bw17_vm.py inventory`，核实基页、电侧应为 4 KiB、光侧应为 64 KiB。若实机不同先更正本站任务与矩阵并测试，记录补丁。检查节点池、总池、已保留、空闲、surplus、buddyinfo、cgroup、THP/shmem、NUMA 策略和 pin。**两站均须执行普通页、2 MiB、本站大页**。电侧目标 1 GiB，光侧目标 512 MiB。同一个 1 GiB MR 内分别为 1 页或 2 页。某档不支持时保留 sysfs 与调用失败，能支持的全部继续，不允许报告全测通过。
2. 每端选择设备本地节点，单上下文每端预留 1024 MiB。多路按节点累加。对指定页型执行以下命令。必要时先释放前轮空闲池和可重建占用，确认占用与目标节点有关。已获独占环境资源调整授权，包括必要时停止占用目标资源的其他测试进程。先保存进程归属、恢复方式与服务状态，优先正常停止，仅针对确认的占用者。排除管理通路、存储、网络、系统关键服务、不可恢复任务和正在补测的进程。碎片必要时在计时外做一次节点压实与重试。禁止批量杀进程、物理机重启或为获得页数强换内核。内核未暴露相应页型、未启用运行时大页分配或尝试后仍失败时保留证据和资源变化，不把其它页型改名。
3. `map` 的三个编号分别为双端基页、双端 2 MiB、双端本站大页。**每个编号分别新建目录、启停一次映射探针**。按[映射说明](bw18-mapping.md)对本次实际内核做 BTF、注册和 token 核对。A 本地目的，B 远端源。`BYTES=1073741824`。可用唯一 MR 短窗，先等 SEG_READY。按第 3 节执行这一编号，确认目标注册后 SIGINT 正常结束，核查丢事件。只把 report.py 成功解析的 JSON 放入 `$RAW/t${id}-$SIDE.map.json`。该文件对应同次启动、同侧地址对齐与实际长度。另保存启动和进程关联证据。映射跟踪不得混入性能试次。共享上下文只认共享进程表与 token 证据，不填独立叶子。部分证据保留原样。
4. `pages` 和 `pmu` 共享访问几何。基准固定 THP off，依次变 B 大页、B 2 MiB、A 大页、双大页。pages 为四组 ABBA，pmu 为五种独立采集。PMCG 必须双端校准。检查 `/sys/bus/event_source/devices/ummu_pmcg_*/events`，逐实例核对 `tbu_tlb_cache_hit_rate=0x20` 和 `tbu_ptw_latency=0x6c`。用一条长单路流确认哪些实例响应该源与目的，记录所有相关 ID。空闲前后各 1 秒，200 ms 取样，有效窗口完全落在双端共同区间，至少 3 窗。同步收集 VM、CPU 和 cache-misses。用时间同步状态或多次四时间戳往返夹出时钟误差上界，填写 `SKEW_MS`，不得猜零。零命中数字含歧义，不补成 100% miss。事件不可并测时按相同配置分轮采集并说明，原自动检查会保持部分完成。按 [BW17 可维](bw17-observe.md) 增测 PLB 和 PPTW，区分数据翻译、权限和 CPU dTLB。
5. `numa` 是三组独立 ABBA。以同样 MR 和核集合做 `CFG_SOURCE_FAR`，只改 B 的 `path_nodes`。`CFG_DEST_FAR` 只改 A 的 `path_nodes`。`CFG_ISSUER_FAR` 只改 A 的 `path_cpus` 到远节点，绑内存不变。未改的一端把对应变量设为本端 CFG_RAW。全都 export。用 lscpu 和实际线程运行核确认远近。NUMA 节点编号差值不能代替距离。

```bash
vm18() { python3 -B "$PD/bw17_vm.py" "$@"; }
vm18 inventory >"$RUN/before.$SIDE.private"
node=${NODE18:?}
page=${PAGE18:?}
change="$RUN/huge.$SIDE.$node.$page.${RESERVE_ID:?}.json"
reserve=(reserve --node "$node" --page-mib "$page" --free-mib "${FREE18:-1024}")
vm18 "${reserve[@]}"
vm18 "${reserve[@]}" --apply "$change"
# 只在受测池退出、无占用且确认需要恢复这个变更时执行
# vm18 restore "$change"
```

## 3　可执行矩阵和缺测检查

每行计划提供 `phase paths first [--size N] [--pick P --seed S]`。不要让生成工具仅打印计划后就结束。每次两端按同一编号执行，先预览、核对 shape、物理设备资源和实参，再 B 监听、A 运行。执行工具会自动选择不同侧的参数。特别是 split-A 只能通过 `--run` 执行，不可从计划复制单侧 argv 到对端。站内可用已有的双端调度器。任何失败保留日志和原编号，重测整组使用新起号。脚本不会修改页池、自动跨机器或推送。

```bash
export PMCG18 CPUS18 CFG_SOURCE_FAR CFG_DEST_FAR CFG_ISSUER_FAR
field18() { python3 -B "$PD/bw18_field.py" "$SITE" "$@"; }
# PMCG18 如 0,1。CPUS18 为专属物理核的逻辑编号列表，例如 32,34。都用现场值
block=(pages "$ONE" "${FIRST18:?}")
field18 "${block[@]}" >"$RUN/$FIRST18.plan.jsonl"
field18 "${block[@]}" --preview >"$RUN/$FIRST18.$SIDE.preview"
# 按计划内全部 trial 逐个执行。这里仅展示一个编号的启动
id=$FIRST18
field18 "${block[@]}" --trial "$id" --run >"$RUN/$id.$SIDE.out" 2>"$RUN/$id.$SIDE.err"
```

拿到本站双端原始目录后执行以下命令。只在站内受控目录合验，保留原文件，不传出现场。`RAW_A` 包含 `t…-A` 等目录，`RAW_B` 含 `t…-B`。只有 pmu、drift-pmu、reach 要求实测 `--skew-ms`，其他阶段可以省略。`*.cap` 由 PMCG 包装器写入对应 RAW。测试端命令不得删掉采集后偷偷改为无采样。

```bash
audit18() {
  local first=$3
  local extra=()
  case "$1" in pmu|drift-pmu|reach) extra=(--skew-ms "${SKEW_MS:?}") ;; esac
  field18 "$@" --a-root "${RAW_A:?}" --b-root "${RAW_B:?}" "${extra[@]}" --audit >"$RUN/checks/$first.json"
}
audit18 "${block[@]}"
python3 -B "$PD/bw18_close.py" "$SITE" "$RUN"/checks/*.json --raw-only >"$RUN/raw-coverage.json"
```

`--audit` 重新读取双端原始日志，校验计划、数据、CPU、页驻留、进程模型和采样关联。`complete` 仅指该组证据完整。`bw18_close.py` 返回 2 时读缺口列表。重测通过后把被替代的失败报告移到 `rejected` 目录并写替代关系，保留原件。上例 `--raw-only` 是中间检查，只核对裸读、留出和实际 SQ。光站以此范围结算。电站必须继续完成[应用验收](bw18-app-check.md)，收尾使用 `bw18_close.py electric ... --application "$LEDGER18"`。缺少账本就保留所有应用缺口。`local_plateau` 才判断已测资源上的收敛，物理端口、硬件上限、模型性能及完整故障恢复还须单独验证。

### 从站点清单读取参数

站点任务生成 `schedule.jsonl`，冻结入选编号后另生成 `frozen.jsonl`。下例根据起号取完整参数。`ONE/CROSS/SAME/FOUR` 按任务书设置。队列形状 p0..p7 依次为 `(J,T,W)=(2,2,512),(2,2,1024),(2,2,2048),(2,2,4096),(4,2,2048),(4,4,2048),(8,4,2048),(8,4,4096)`，p8/p9 是逐项保序 `(8,4,1024/2048)`。P584、P656 填选中的数字 0..9。未选择时不会擅自替你指定留出配置。

```bash
load18() {
  local params
  params=$(python3 -B -c 'import json,sys
r,=[d for d in map(json.loads,open(sys.argv[1])) if d["first"]==int(sys.argv[2])]
if not r["argv"]: raise SystemExit("freeze the candidate first")
print(" ".join(r["argv"]))' "$1" "$2") || return 1
  read -r -a block <<<"$params"
}
load18 "$RUN/schedule.jsonl" "$FIRST18"
field18 "${block[@]}" --preview >"$RUN/$FIRST18.$SIDE.preview"
# 只生成 trial 列表。按上节逐对调度 B 和 A。另一个端点失败时不得独自跳到下一条
field18 "${block[@]}" | python3 -B -c 'import sys,json
for x in map(json.loads,sys.stdin): print(x["trial"], x["arm"], x["workers"])'
```

## 4　共用分段分析与优化

- 每个站用同拓扑的系统 `urma_perftest` 做 584/656 B 连续地址和 4 KiB、64 KiB、大块顺向 READ 校准。按现场版本帮助确认选项、实际大小和迭代数，记原始单位。大块实测优先当作载荷分母。基准另在同一组路径分别跑单流、同设备多 EID、跨设备、硬件支持的 bonding 及全部可用流。不能把多 PID 之和、双向之和、写入吞吐或理论端口数作为单进程读实测。
- 双端 `ubctl` 校准端口语义。每个试次一个读者，在闲时、单流、反向和满载核对读清/累计、计数宽度和采集耗时。参考 [BW17 的端口包装](bw17-field.md)，将工作命令换为本轮 `field18 ... --trial N --run` 展开后的 python 命令，使用新的诊断编号。记录每个 chip、die、port 与两个方向的包、flit、时间差，确认每秒速率和是否四口共同活动。读清只在独占许可下进行。不要根据总包数推断流量均衡。
- `supply` 开启 SQ 时间积分，分别返回基准、增信用、增核的实际未回收数、配置占比、断供时间和组尾偏差。`drift-pmu` 添加进度采样。每次只启一类工具。分别用 `profile_rows.sh` 的 threads、stat、cpu、cache、spe、wait、futex、sched，加 perf report/annotate、BPF、ftrace，针对真实 native PID/TID。核对 syscall/futex 调用栈与唤醒者，切出 runnable→running、离核运行、抢占、迁核、IRQ、缺页、指令和函数热点、访存来源与行数、IPC、cache MPKI。SPE、CPU dTLB 与 UMMU 分列。停用工具后复测。同编号对齐同机时间源，跨机用误差上界。
- 按数据选择至少三轮假设验证。每轮一项主要改动，给出预期、反例、控制变量、A/A、至少两组无插桩 ABBA、CPU、p99、异常回收和结论。可以独立改代码并复测。证据弱或回退时撤回改动。选优后在新工作树只重放采纳补丁，校验 `git apply --check`，用新种子、另一设备和新进程复验。达到[收敛判据](bw18-design.md)即停止扩大同类扫描，转做反证和应用验证。未达成要列驱动、库、硬件、调度、内存中还不能区分的因素。

## 5　交付前检查

先报完成度，再报数字。覆盖表逐行给出计划编号、实际编号、配置摘要、站点、版本、命令、通过项、失败原因、重试和可支撑的结论。汇总必须包含原始试次数、失败、慢例、未满足门槛的记录及其影响。分开写实测、推断、不可判定项。撤除探针与专用服务，按逆序恢复 THP/大页/进程策略，核对 `vm18 inventory` 和变更前后的差异。

归档仅留本站。最多 50 个纯文本文件，每个最多 5000 行，禁止上传、推送、二进制、编码后的二进制或整份 perf.data。建议按测试清单、对照结果、映射、PMCG、端口、时序、CPU/SPE、异常与补丁分类，每类一至数份 TSV/JSONL。保留 SHA、配置、试次、窗口序号、单位、采样时长、可复算分子分母、命令、结构化原始片段、正常/最慢五窗和前后相邻窗、未采纳迭代与可重放文本补丁。大数组按工况分文件，勿把二进制或全量日志塞进一行。原始长日志和 perf 数据保留现场受控目录，汇总不含机器地址、EID、凭据、用户或进程私有数据。
