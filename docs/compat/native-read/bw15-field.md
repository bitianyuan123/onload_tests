# BW15 双端测试与判定规程

**BW15 解析修复版。** 电侧若旧版两端已通过 checked、`SPARSE_CONFIG` 的 CTP、priority、JFR 和方向均正确，保持旧 SHA 跑完。仅在新开或受阻时使用本版。旧测和修复版分开归档。光侧 B131 两端从新目录重建，封存失败样本和尝试过的过滤补丁，不沿用该补丁。重新从 `checked` 起步。保持 `--priority`、`-R` 和 A 端 `-S` 原样。本修复只调整启动解析和构建自测，不改 WQE、热点循环或计时。

`perftest_parameters.c` 的 B131 前端先用 `getopt_long("+hV")` 在 `read_bw` 停下，再设 `optind=2` 解析业务选项。原 `bw14_multi.c` 在 `optind=0` 后用空选项调用 `getopt`，提前将 glibc 的扫描规则初始化为可重排。B131 第一轮随即把业务选项当全局选项，甚至把 `argv[1]` 换成 `-d`。B089 先取命令再解析，未复现此问题。修复后由真实前端初始化扫描规则，保留进程内互斥。构建时直接链接现场 `perftest_parameters.c` 与 `ub_util.c`，4 线程交替验证双方、优先级 0/6 和非默认 JFR。该自测无需设备，不能代替两端验数。

使用当前环境的 BW12 会话。**BW12 完成、原始文件和补丁封存后再启动。先交付裸读上限证据，再恢复软件层。** BW15 已包含 BW14，不再切换到 BW14 的旧提交。禁止并行挤占原测试资源。按本机实际设备、软件及站点核验身份，不用另一站点的 IP、优先级或设备编号。

## 1. 在两端各自建目录

先复现 BW12 冻结的最优命令并核对其口径。在无其他业务使用的测试目录执行下列命令，使用同一完整 SHA。未提供 ONLOAD_REV 时，先由一端解析并固定，再让另一端核对。每套环境内 A 发起 READ，B 提供合成源数据。要求双方均已同意相同编号、方向、配置、控制端口和工作量。

```bash
set -euo pipefail
umask 077
export WORK="$(mktemp -d "$PWD/bw15.XXXXXXXX")"
export ONLOAD="$WORK/onload_tests" RUN="$WORK/run" RAW="$WORK/raw"
mkdir -m 700 "$RUN" "$RAW"
git clone --single-branch --branch codex/bw15-parser-fix https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export ONLOAD_REV="${ONLOAD_REV:-$(git -C "$ONLOAD" rev-parse HEAD)}"
git -C "$ONLOAD" switch --detach "$ONLOAD_REV"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$ONLOAD_REV"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export PYTHONPATH="$ONLOAD" PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
uname -r
rpm -qa | grep -E '^(umdk-urma|libummu|ubctl)' || true
```

读 [SQ 全环预填与边界](bw15-sq.md)、[BW15 设计](bw15-design.md)、[KVAF](bw15-kvaf.md)、[UMDK](bw15-umdk.md)、[完成顺序](bw13-ordering.md)。恢复本站核实过的 SIDE、SESSION、PORT、PRIORITY、UMDK_PROBE_SRC。核对库与头文件、内核模块、固件、CPU 亲和性和 memlock。根据[端口计数](bw11-counters.md)确认双方控制器和物理口，使用独立编号的单设备单 EID 发流校准。读清寄存器只在有授权的独占窗口内使用。带宽按 A 收与 B 发分别核实，不能把两端流量相加。

```bash
python3 -B "$PD/bw8_ports.py" scan --side "${SIDE:?}" --session "${SESSION:?}" >"$RUN/inventory-$SIDE.json"
ubctl ls >"$WORK/ubctl.private"
urma_admin show topo >"$WORK/topo.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$WORK/cpus.private"
export URMA_INSTALLED_INCLUDE="${URMA_INSTALLED_INCLUDE:-/usr/include/ub/umdk/urma}"
test -f "$URMA_INSTALLED_INCLUDE/urma_api.h"
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$RAW/bin" >"$RAW/build.private" 2>&1
grep -Fx 'BW15_PARSE_OK threads=4 cases=128' "$RAW/build.private"
export PROBE="$RAW/bin/urma_sparse_probe" CFG_RAW="$WORK/paths.private.json"
ldd "$RAW/bin/bw14_multi.so"
sha256sum "$PROBE" "$RAW/bin/bw14_multi.so"
```

双端各自重建权限 0600 的 CFG_RAW。格式参考 [BW14 的建立本站路径](bw14-common.md)，只复用配置格式，不重复克隆或执行旧轮次。`peer` 为 A 访问 B 的控制地址，`paths` 把别名映射到本端设备与 EID 索引，`path_cpus` 每条路径给足不重叠的物理核，`path_nodes` 给出实际节点。A/B 使用一一对应的别名。确认 SIDE、PORT、PRIORITY 已导出，核对现场版本允许的 CTP 优先级。下面的 u0 仅作示例。

## 2. 从正确性到低软件开销

```bash
export SIDE PORT PRIORITY
limit15() { python3 -B "$PD/bw15_limit.py" "$@"; }
preview15() {
    local id="$2"
    limit15 "$@" --describe
    limit15 "$@" >"$RUN/$id.$SIDE.plan"
    python3 -B "$PD/bw10_caps.py" "$RUN/$id.$SIDE.plan" "$CFG_RAW"
}
run15() { limit15 "$@" --run >"$RUN/$2.$SIDE.out"; }
id=${FIRST15:?}
args=(u0 "$id" --schedule ring --notify plain --mode checked --size 584 --steps 8)
preview15 "${args[@]}"
# 两端预览摘要相同并通过资源核对后，先启动 B，再启动 A
run15 "${args[@]}"
```

每个实跑用全新编号。双方核对试次、配置摘要、CPU/节点、注册总量及 JFS/JFC/JFR/SGE，未读出的能力单列。只在实测可用资源内发流，不能默认 64K WR。每条路径和新增工作集先逐批验数，再以系统 provider、独占单路径 SQ、逐项通知跑短流。长流预热、末态及污染复验必须通过。按[私库规程](bw8-provider.md)核验源码、RPM、ABI、动态库、哈希和加载路径，只在 A 的隔离目录构建和配置 `bw8_provider`。不要安装到系统、修改生产库或让 DS 加载。仅有展开树时依照规程省略归档参数。若缺条件，保留失败证据并继续系统库实验，不得把未跑的预编码写成已排除。

先验证每 SQ 单写、每 JFC 单消费者，排除并发清理与混用。逐项正确后再测私库逐项、预编码逐项。运行 [BW13 的故障检查](bw13-ordering.md)，确认半链、早错、尾项未发出、错序、迟到完成、超时、污染后复验与排空策略。若真机故障注入不可用，报告 mock 覆盖与未验项。组尾限只读、独占、单源单目的、同 SQ 保序与尾屏障成立的合成实验。异常即隔离资源和样本。不得取消屏障、错误校验或跳过 drain。组尾不替代 DS 的逐项状态。

## 2.1 固定地址与独占 SQ 的新对照

本版更改私有 ABI。两端重建探针，A 端用与系统 RPM 对应的源码重新构建私库。即使 BW12 或旧 BW15 的库通过旧检查，也不要复用。以下命令仅在 A 执行。新目录首次构建后，把输出的绝对路径填入 A 的 `CFG_RAW` 顶层 `bw8_provider` 字段，B 不填写。每个私库试次启动前再做一次完整 check。

```bash
export OUT15="$WORK/provider15"
python3 -B "$PD/bw8_provider.py" build --source "$UMDK_PROBE_SRC" --out "$OUT15"
python3 -B "$PD/bw8_provider.py" check --out "$OUT15"
printf '%s\n' "$OUT15"
```

在同一工作集依次通过系统库逐项、私库逐项、`encoded each` 和 `encoded tail`。然后按以下顺序预览并在两端逐例执行。每次使用同一条路径、种子、核、内存、JFC、检查点和门铃宽度。先让 B 监听，再启动 A。固定源和目的区，不允许 bonding、变更地址、共享 JFC、多个提交者并写同一 SQ 或跳过尾项强序和 fence。

```bash
id=$((FIRST15+20))
base15=(--schedule ring --notify tail --rows 8192 --queues 4 --threads 2 --depth 4096
        --chain 128 --group-wr 256 --jfs 8192 --jfc 16384 --slots 65536 --size 584 --steps 128)
for engine in encoded resident static; do
    id=$((id+1))
    args=(u0 "$id" --engine "$engine" "${base15[@]}")
    preview15 "${args[@]}"
    # 两端通过后用同一参数调用 run15，逐例确认再换下一项
done
```

`resident` 在提交时只改 owner 所在首字与每组尾项 WRID，`static` 连 WRID 也固定。先确认 `plan_period_per_sq=8192`，再核实实际 `R=wqe_stats.ring_slots/4`。要求每个上下文 R 是计划周期 P 的整数倍、实际预填数等于环槽总数。四条 SQ 的运行期 `owner_stores=wrs`，`wrid_stores` 分别为 `wrs/256` 和 0。若 R=16384，以上筛选命令的 A 端 `postflight_steps=4`、四 SQ 合计 `wraps=272`，包括预热和计时外复验。核对 CQE、分组推算量、门铃、末态和污染两圈复验。出错立即隔离该试次，保留错误及配置，不能继续在原 SQ 上发流。全环不适配时记录真实 R、P、资源与拒绝原因，调整后重跑三个对照。只有按实际执行的数据才能判断效果。

## 3. 筛选最高行率

用 [bw15_sweep.py](../pd-snapshot/bw15_sweep.py) 生成参数，**不自动发流**。两端生成同一组，按行读取 `argv` 传入 `preview15` 和 `run15`。脚本的 `kvaf` 只接受单上下文。每次换阶段、尺寸、路径或引擎至少预留 100 个新编号。`--steps 128` 只用于筛选。双方先共同选定一个编号，再各自运行该行，不能让一端提前进入下一例。

```bash
first=$((FIRST15+100))
python3 -B "$PD/bw15_sweep.py" u0 "$first" reuse --size 584 --steps 128 >"$RUN/$first.jsonl"
trial=$first
mapfile -t params < <(python3 - "$RUN/$first.jsonl" "$trial" <<'PY'
import json,sys
item, = [r for r in map(json.loads,open(sys.argv[1])) if r['trial']==int(sys.argv[2])]
print(*item["argv"],sep="\n")
PY
)
test "${#params[@]}" -gt 2
preview15 "${params[@]}"
# 仅当已通过上述私库与组尾检查，且两端预览均通过时执行
run15 "${params[@]}"
```

| 阶段 | 主要对照和读数 |
|---|---|
| `reuse` | 固定每上下文 8192 行，省略 `--engine`。共 24 项，编号偏移 0–7 为 encoded/resident，8–15 为 resident/static，16–23 为 encoded/static。每段为两次 ABBA，按执行顺序分别分析 |
| `kvaf` | 656 B 先复核 2048/4096/8192 行，2×2、4×1、4×2、单线程 Pull。再换 584 B。逐批排空与跨批发流分别记录。固定地址时用预编码逐项及组尾比较，按[几何推导](bw15-design.md)核对计数 |
| `schedule` | 双组、Pull 连续发流。系统库另做独立 JFC 与按签发线程共享 JFC，预编码保持独立 JFC。取同一调度同一组长比较通知 |
| `pressure` | 固定总在途改 SQ、固定每 SQ 512 项加线程和 SQ、固定 J4 扫 256/512/1024/2048/4096 WR 每 SQ。`budget_control` 配 `budget`，两者每上下文 16384 行。不能用行数不同的 `control` 代替。每 SQ 的 W 和实际峰值必须同时报告 |
| `submit` | 在同一批宽下，链长 16/32/64/128/256，检查点 128/256/512/1024，合并 1/2/4/8 链，poll 1/8/32/64。`--notify each` 和 `tail` 保持相同顺序边界，额外用 ring `plain` 去掉检查点。每次只动一项 |
| `resources` | JFS 1024/2048/4096/8192，JFC 8192/16384/32768，JFR 64/256/1024，申请 SGE 容量 1/2/6/13，实际仍为 1。lock_free 仅在独占前提验证后测试。若能力或分配不符则标不可用 |

其他阶段将上例中的 `reuse` 改为阶段名并附 `--engine resident` 或 `--engine static`，再用 `--engine encoded` 同形状复核。预填模式只生成尾通知组合。筛选脚本按保守估计的环长过滤部分配置，最终由 provider 检查实物。每个阶段最优附近继续加密，至少验证前后各一点。对组合候选逐项撤回。工作集、页型、路径和核数按本站分工补足。`--stats` 只用于独立诊断轮。固定工作集的峰值和轮换工作集分别交付。原生 `urma_perftest` 同方向大块 READ 给链路参照，连续缓冲小块与随机离散源分列。CTP/RTP 及 bonding 对照用 `bw9_matrix.py` 的普通系统路径按 [BW12 指南](bw12-raw.md) 检查，逐项完成，不在专用模板上强行启用。

## 4. 复验与结束条件

确认大块与离散读取的物理路径及计数窗口，先跑 A/A 测漂移。候选按两组独立 ABBA 交替，保留全部失败、反例和可复现参数。两端使用一致时长和条数，按初筛速率增加 steps，持续窗口至少 1 秒，最终候选争取 3 秒以上，共同活动至少 80%。适当扩大全局行数，注意 `每上下文行数 × burst × steps ≤ 2^30`。逐批单列至少 1024 个计时批次，持续流没有逐批 p99。运行级重复给范围、各组比值和中位数。不要用单个最快样本定上限。

在两端均可合规访问的现场路径中按真实执行顺序复算。不同机的绝对单调时间不能直接相减。缺双端合验条件时将结果降级。示例只用于同检查点、逐项与尾通知的 ABBA。

```bash
read -r -a trials <<<"${IDS15:?}"
roots=(--a-root "${RAW_A:?}" --b-root "${RAW_B:?}")
python3 -B "$PD/bw9_evidence.py" "${roots[@]}" --out "$RUN/verified-${trials[0]}.jsonl" \
  --trials "${trials[@]}" --min-ms 1000 --min-share .8 --require-sustained
python3 -B "$PD/bw7_abba.py" "${roots[@]}" --trials "${trials[@]}" \
  --min-ms 1000 --min-share .8 --factor notification
```

正式的 `reuse` 复验重新分配连续 24 个编号。先按短测估计步数，重新生成长窗组，例如 `--steps 8192` 或 `16384`。全组固定步数，令 `FIRST_REUSE15` 等于长窗组第一个试次编号。两端复核时间与覆盖后分段执行下列分析。只对已经按顺序完成的试次使用连续编号，重试插入时据实列出 ID。不要把三种处理一起传给单因素分析。

```bash
test "${FIRST_REUSE15:?}" -gt 0
for delta in 0 8 16; do
    start=$((FIRST_REUSE15+delta))
    mapfile -t ids < <(seq "$start" "$((start+7))")
    python3 -B "$PD/bw7_abba.py" --a-root "${RAW_A:?}" --b-root "${RAW_B:?}" \
      --trials "${ids[@]}" --min-ms 1000 --min-share .8 --factor sq_reuse >"$RUN/sq-$start.json"
done
```

`encoded → resident` 同时减少 WQE 复制和非尾 WRID 存储，`resident → static` 单独衡量尾 WRID。按每组 B/A 的方向报告行率、CPU、测量漂移与离群原因。若后者在噪声内，优先保留动态尾标签。控制字仍触碰每条缓存行，禁止将 18 倍逻辑写入缩减当作带宽预测。

按变量选 `sq_reuse / notification / shared_jfc / private_provider / wqe_replay / post_width / db_group / jfr / jfs_sge / jfs / jfc / depth / issuers / jettys / issuer_processes`。`post_width` 仅比较同一检查点、逐项通知的不同链长。多因素、短批、诊断轮不强行通过这套单因素检查。每次列出总字节、共同墙钟、GB/s、M 行/s、有效 WR/提交、实际 CQE 和推断数、门铃证据、空 poll、CPU ns/WR、每 SQ 未回收量和断供。用双端端口与 UMMU 证据区别链路、内存、设备和主机供给。没有硬件计数或仍能随压力增长，明确写“可复现最高值，上限未确定”。**不得用 DS 端到端测试替代这一环节。**

若同一站点已形成有独立证据的稳定平台，再按 `static tail → resident tail → encoded tail → encoded each → private each → system each → 真实地址生成` 恢复软件开销。另测不同顺序和工作集。未满足时先做三轮以上裸读优化或反证，报告剩余阻塞项。诊断轮按 [BW14 NUMA 与 UMMU](bw14-memory.md) 及 [系统剖析](field.md) 分开采集 CPU、perf、SPE、调度与受限范围的 BPF/ftrace。只分析本任务进程，注明采样扰动，关闭后独立复测。每轮给出假设、反证办法、改动、正确性、配对结果与保留/回滚理由。最终在干净工作树重放补丁并用未调参的种子复验。

**只在现场归档。** 禁止对外传输文件、提交日志或推送代码。总计不超过 50 个纯文本文件，每文件不超过 5000 行。保留复现命令、版本、脱敏拓扑、试次索引、原始分子分母、逐项反例、分段统计、系统与设备计数、热点摘录、覆盖缺口和可重放补丁。不含二进制、perf.data、原始 trace、业务数据、真实地址或凭据。现场总结先报告最可靠的持续行率及证据等级，再报告上限未定原因、下一项反证和软件层是否允许开始。
