# BW12 现场执行协议

你负责获准使用的两台主机。建议使用本环境仍在执行 BW10 的原会话。新会话也可按此文从零执行。先让 BW10 独立跑完、清理自有实例、核对有效结果和原始记录，禁止改动在跑的服务、代码和结果目录。把 BW10 的提交、临时修改、输入、拓扑、构建身份、最佳可复现点和失败项留在现场。确认哪些附加实验实际做过。每个候选在 BW12 新检出上先复现未改调度的对照。必要的现场适配只在新工作树逐个检查和重放，区分适配成本、性能补丁及本轮改动。

任务优先级是预绑定的本机 DS Client 直接单边 READ。先验证裸 URMA，再拆 SDK、代理及框架。B 承载预注册合成 KV，A 读取到已注册目的窗口。一次 batch 只调一次 SDK，确认每步没有为读取重新绑定、刷新元数据或发起远端 RPC。预绑定、续约、写回、回收及异常恢复另计。Worker 代理作为第二条 READ 路径。WRITE 仅在 READ 组完成后作为自选对照，禁止自动回退和把 WRITE 纳入 READ 排名。仅测试 DataSystem B089。UMDK 发行号独立核对。结合后文的电或光任务执行，遇到单项阻塞隔离失败并继续其余部分。

## 接续和分工

阅读 [BW9 实测复核](bw11-results.md)、[BW12 设计](bw12-design.md)、[950DT 复核](bw12-kvaf.md)、[原生 READ 对照](bw12-raw.md)、[单会话验证](bw12-session.md)、[设备计数操作](bw11-counters.md)。电侧主测受控工作集、NUMA 与真实框架，光侧主测高并发与多流转单会话。两侧均做 B089。BW12 包含 BW11 的探针和分析工具，直接从 BW10 接续，已完成的有效对照按需复用。按实际版本、拓扑和权限执行，文件名不能证明机器身份。收到结论前保留 BW10。第一张表逐项列 BW10 已通过、失败、未执行、需桥接到 BW12 的指标。老版本不支持地址轮换的新参数协商，必须两端一同切换。解决 BW10 可复现的正确性问题优先于提速。保留 BW10 最优 READ 和未优化基线，不把多轮更改合并成一次对比。

## 工作树和版本

两端只用专用目录、批准的账号、端口、CPU、设备、合成数据和服务实例。使用 HTTPS。禁止修改全局驱动、路由、系统库、页池、时钟、他人进程或全局追踪设置。优先复用本次 BW10 已核准的环境信息，重新核对实际加载库、二进制、内核、网卡固件、绑核、NUMA、内存和 memlock 上限。不能沿用未记录的共享 venv、旧二进制或 RocksDB 目录。先在一端锁定 ONLOAD_REV，另一端使用相同完整 SHA。随消息提供的固定 SHA 优先。

```bash
set -euo pipefail
umask 077
export WORK="$(mktemp -d "$PWD/bw12.XXXXXXXX")"
export ONLOAD="$WORK/onload_tests" RUN="$WORK/run" RAW="$WORK/raw"
mkdir -m 700 "$RUN" "$RAW"
git clone --single-branch --branch codex/bw12-read https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export ONLOAD_REV="${ONLOAD_REV:-$(git -C "$ONLOAD" rev-parse HEAD)}"
git -C "$ONLOAD" switch --detach "$ONLOAD_REV"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$ONLOAD_REV"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$ONLOAD"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
uname -r
python3 --version
rpm -qa | grep -E '^(umdk-urma|libummu|ubctl)' || true
```

在需要部署的机器取固定配套代码，先按[构建手册](bw12-build.md)复用依赖。预留两个获准且不用于性能测试的 NUMA 节点编译，核数按 cpuset、quota 和内存预算调整。缺可独占节点时错时构建，实际采样前停止编译并检查干扰。两端禁止互换不兼容的 UMDK 产物。只使用本机配套头文件和运行库。现场仅部署 DS B089，不测试主线兼容分支。

```bash
export DS_B089="$WORK/ds-b089" VLLM="$WORK/vllm" SGLANG="$WORK/sglang" LAB="$WORK/hisparse-lab"
bash "$PD/bw12-checkout.sh" "$WORK"
```

如次要仓库暂时无法访问，先完成裸 READ 和已就绪的 DS 项，保留固定提交约束。再读 `$GUIDE/bw10-design.md`、`bw11-design.md`、`bw11-results.md` 和 `bw8-ports.md`。`field.md` 只按下述章节作操作手册，旧优先级、分支、编号和命令不覆盖本轮。独占保序组尾只用于通过能力与隔离检查的裸 CTP READ。禁止在 DS、bond、共享 JFC 或出现异常的 SQ 上启用。每条 SQ 保留逐 WR 对照，先确认前序错误、部分 post、超时、错序、窗口毒化检查能发现错误。对不能在真机安全制造的故障，用 mock 和专用会话验证并标注边界。

## 双端运行

A 与 B 分别设置 `SIDE=A` 或 `B`。使用同一非敏感 SESSION 别名。按 `field.md` 2I.1、2G.1 设置与现场匹配的 UMDK_PROBE_SRC、开发头和构建环境。头文件位置按实机修正。B089、B131 前端不得混用。

```bash
export SIDE SESSION
python3 -B "$PD/bw8_ports.py" scan --side "${SIDE:?}" --session "${SESSION:?}" >"$RUN/inventory-$SIDE.json"
ubctl ls >"$WORK/ubctl.private"
urma_admin show topo >"$WORK/topo.private"
export URMA_INSTALLED_INCLUDE="${URMA_INSTALLED_INCLUDE:-/usr/include/ub/umdk/urma}"
test -f "$URMA_INSTALLED_INCLUDE/urma_api.h"
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$RAW/bin" >"$RAW/build.private" 2>&1
export PROBE="$RAW/bin/urma_sparse_probe" PT="$(command -v urma_perftest || true)"
ldd "$PROBE"
export CFG_RAW="$WORK/paths.private.json"
bw9() { bash "$PD/bw9_run.sh" "$@"; }
bw10() { python3 -B "$PD/bw10_cases.py" "$@"; }
bw11() { python3 -B "$PD/bw11_cases.py" "$@"; }
bw11 list u0
bw11 list u0,u1
```

复查 BW10 后在每端建立权限 0600 的本地配置 CFG_RAW，无历史时参照 `bw9-common.md` 的双端配置。`paths` 是本端设备及 EID 索引，`peer` 是该机主动发起时的对侧控制地址，`path_cpus` 为每个别名配置足够的允许物理核，`path_nodes` 标明实测目标节点。例如下列结构，按实际核和设备替换。

```json
{"peer":"LOCAL_REPLACE","paths":{"u0":["udma0",0],"u1":["udma1",0],"bond":["bonding_dev_0",0]},
 "cpus":[0,1,2,3],"path_cpus":{"u0":[0,1,2,3,4,5,6,7],"u1":[8,9,10,11,12,13,14,15],"bond":[0,1,2,3]},
 "path_nodes":{"u0":0,"u1":1,"bond":0}}
```

设置并 export `PORT PRIORITY`，端口从获准的连续空闲范围分配，优先级经双端握手核实。生产路径优先级与 URMA 数值 priority 相互独立。检查 A RX/B TX、拓扑、成员、负载、链路错误、设备可用额度。先按 `bw9 plan 新编号 u0 check --queues 1 --threads 1 --depth 512` 逐窗验数，再跑当前设备的 BW10 最优有效点及指定 BW9 锚点。计划通过后改 plan 为 run。BW9 的 kvaf 档只改变计数与通知，要用 BW10 的 aiv、pull 档才能复现组序。

每个试验先在两端生成计划并核对 `shape_sha256`、设备能力、总预算和内存。如下定义帮助函数，分别使用本任务的编号。两端参数完全相同，检查计划再各跑一次已确认的命令。READ 先启动 B，WRITE 先 A，监听就绪后再启动主动方，每次都等双端退出。每次重测用全新编号，严禁在一端提前跑完所有编号。

```bash
preview11() {
    local paths=$1 name=$2 id=$3
    shift 3
    bw11 plan "$paths" "$name" "$id" "$@" > "$RUN/$id.plan"
    python3 -B "$PD/bw10_caps.py" "$RUN/$id.plan" "$CFG_RAW" > "$RUN/$id.caps"
    cat "$RUN/$id.caps"
}
```

`unknown` 表示 sysfs 未提供的项。交叉核对 `urma_query_device`、建队列回读、`SPARSE_CONFIG`、SGE 上限、JFS/JFC、注册量及实际 Jetty 数。超过上限先记录，再成对降低 `--jfs`、`--jfc` 或规模，不能静默改值。一个大 SGE 列表可能占多个 WQEBB。64K 深度与可一次 post 的链长分开。异常或内容不一致时隔离整案，确认排空才释放。普通 checked 验变化数据，实验调度只允许回放，额外做预热、最终内容和重新污染后的重放。真机错误时禁止继续使用同一窗口。

## 共同试验

每台机器的实测别名与下表不同则替换。A 与 B 逐一配对，不抢占服务。以每个环境自己的试次递增分配，先完成专用场景，再扩展次要对照。每次只在一个地方改一个因子。

| 内容 | 检查 |
|---|---|
| BW10 → BW12 | 固定 BW10 原参数在新二进制上重跑两次，记录实际库、CPU、哈希和漂移。还原 BS、每流行数、burst、steps、优先级、调度和源槽数。比较新旧分支时各自内部配对，跨版本结果不能伪造同二进制 ABBA |
| 共同工作点 | 单设备、跨设备各做 `anchor-8192`、`long-8192`，再跑 `wide-656-batch` 和 `compact-1968-batch`、`wide-1968-batch`，独立单批 1024 窗。按实际 CPU 数，先复验 `dispatch-584-t1` 与 `dispatch-584-t2`，各双 SQ |
| 变更地址 | `fixed-s584`、`repeat-s584`、`rotate-s584`。后两者相同地址表开销，分别重复首组和轮换不重叠源。确认 B 的 `footprint.unique_rows/unique_bytes/span_bytes/os_pages/kernel_pages/line64_count` 和对齐，A 的 `bank_validation_steps` 等于 bank 数。用 `batch-repeat-656` 和 `batch-rotate-656` 看逐批 p99 |
| 调度和通知 | BW10 已过安全验证时分别比较 `rotate-base-each` 与 `rotate-aiv-each`、`rotate-pull-control-each` 与 `rotate-pull-each`。同一调度再将 each 改 tail。这里 Pull 固定 2 线程、4 SQ、32 项链、每 SQ 16 链，专为隔离调度做的对照。BW10 的 `pull-pull-each-584` 才是原始 CPU Pull 参数。地址轮换禁止预编码 WQE。组尾损失逐项状态，不推进 DS |
| 计数器 | 单独的诊断编号。按 `bw11-counters.md` 在实际测量前做空闲、单向、重复读和双端交叉校准，避免其他任务同时访问读清计数器。PMCG 与逐口可拆开运行。未给出可验证的读清语义、时钟界或端口映射时只保留原值，不算占比。对照名称和样本覆盖时刻入表 |

## 复算、性能剖析与迭代

双方原件仅在现场获准可合读的路径核验，RAW_A 与 RAW_B 分别指含 t编号-A 和 t编号-B 的目录。不能合读时分端保留并明确缺失，不准用外传绕过。以实际编号设置数组 `ids=(...)`、`paired=(...)`，诊断与短测去掉 `--require-sustained`，各自使用新文件名。

```bash
python3 -B "$PD/bw9_evidence.py" --a-root "$RAW_A" --b-root "$RAW_B" \
  --trials "${ids[@]}" --require-sustained --out "$RUN/rate.jsonl"
python3 -B "$PD/bw7_abba.py" --a-root "$RAW_A" --b-root "$RAW_B" \
  --trials "${paired[@]}" --factor notification --min-ms 1000
```

- 正式成绩用同一签发主机最早开始到最后结束的单调时钟外包跨度。分开报告有效载荷、实际传输、有效 GB/s、M 行/s、M WR/s、post、实际 CQE、推断 WR、CPU ns/行、每 SQ 工作、交叠与占用。禁止各流独立速率相加、跨机减时钟、把 post 当真实 DB 或把 H2H 当 H2D。多流不同步时不报全批 p99。持续吞吐正式点要求至少 1 s、有效工作和相关重叠各 ≥80%，不足时延长 stream 到 `--steps 8192/16384/32768/65536` 中合适的一档，不改 burst、行数或地址集合，每进程 rows×burst×steps 必须 ≤2³⁰，batch ≤4096 步，仍不足单列短测。Pull 每波主动排空，标 `ordered_group_replay`，另报跨批进度，不能说是持续满队列。
- 每案先短测，步数至少为 bank 数，普通用 32 步，大工作集用 64 步。候选开 `--stats` 计算软件实际平均在途、填充率、断供占比、最长空档、首发和组内完成偏差，再开独立 `--trace` 查 stamp、post、poll、reap、等待、慢 SQ。两次均与无插桩对照，量化观测代价。组尾模式不能推导单 WR 的真实完成时间。独立 batch 用至少 1024 窗看 p50/p95/p99/max 和最慢窗前后数据，stream 只看吞吐。小样本标注样本数。
- 做 A/A，再按 ABBA、ABBA 独立配对。每次只改一项，记录每个块的比值和离散程度。`--factor` 可用 source_stride、repeat_bank、source_offset、refill_posts、schedule、notification、jettys、issuers、post_width、depth、jfs、jfc、group、pack_rows 等。只对满足复算脚本的组做严格归因。保持拓扑、输入、注册范围、二进制、绑核、工作集、计时一致。用 `--seed 2027` 和高低两档负载做独立保留集。先确认收益超过 A/A 漂移且可重复，再核实 CPU 和关键 p99 无实质退化。
- 分别使用 `--perf stat`、`--perf record`、`--perf cache`、`--perf spe`。provider 性能计数仅普通非独占路径。按 `field.md` 2G.4 和 6 对本任务进程执行 `bash "$PD/profile_rows.sh" "$PID" 5 "$MODE" "$WORK"`，MODE 依次取 threads、stat、cpu、cache、wait、futex、sched、spe。对签发和轮询线程执行 `python3 -B "$PD/bw9_sched.py" "$PID" "$TID" --seconds 3`。在授权范围内以 perf/BPF/ftrace 区分系统调用、futex 调用栈、唤醒到运行、抢占、迁核、IRQ 干扰和忙轮询。用 perf report、annotate、build-id 和热指令验证 cycles、IPC、cache/TLB miss、NUMA、访存足迹和 SPE 延迟。记录丢样与复用比例。缺 UDMA 计数时，CPU dTLB 不能证明 UDMA miss。
- 独立完成至少三轮有数据支持的改进。每轮找当前最大限制，提出能推翻假设的实验，在专用工作树改一处、补回归、测错序和异常、无采样配对复测、保留或回滚，再找下一瓶颈。保留失败和无收益项。允许本地开发、编译、测试私有实验库。对最优组合逐项撤销确认贡献，最后在干净副本顺序重放补丁和复验保留集。资源或权限缺失时记录操作、返回码、未测项及影响，不能据此断定硬件上限。

## 单会话测量与框架验证

按本站分工和下文的单会话手册执行。先用本版单路径建立基线，再打开多路径。固定一个 D 进程、一个 Client、一份已预绑定会话、同一层的单批调用。裸 URMA 多进程曲线只作资源对照。至少各保留一个大批和一个真实小批的 SDK 结果。使用新进程重载所有只在启动时读取的环境变量。未检测到有效多路时逐段查握手、导入、硬件限额、实际切分、线程回退和测量脚本。不能以多次 SDK 调用替换单批。

## 必须交付的判断

1. 分开报告已验证的持续吞吐、短时峰值、单批时延、固定地址与轮换地址、真实 DS 和框架边界。分母统一为十进制 GB/s。原厂显示值用 `MiB/s × 2^20 / 1e9` 和 `Mpps × bytes / 1000` 交叉检验。
2. 归档有效、失败、未测与退化原因。给出影响最大的三个因素、剩余无法区分的机制，以及足以推翻每个解释的实验。若仅是平台期，给条件范围与重复次数，禁止声称找到了硬件峰值。优先给出无 RPC READ 的可部署配置。只有完成主任务后才补 WRITE 对照，已做过无需重复。绝不自动回退。
3. 每个结论附环境、两端代码及构建标识、编号、配置摘要、字节与墙钟分子分母、CQE/WR、各 SQ 分布、误差和不利结果。百微秒延迟样本不能以持续门槛丢弃。关键 1024 个批窗尽量保留完整脱敏时序，按试次分组输出，避免缺数用摘要冒充。单次统计和持续发流分表。

## 归档与保密

禁止向环境外传文件、上传日志、提交或推送代码到远端。仅在现场自有目录留存证据。最终交付每环境不超过 50 个纯文本文件，单文件最多 5000 行，不含二进制、压缩包、perf.data、IP、EID、地址、服务配置、凭据、ticket、真实数据和他人进程信息。原件单独留在现场。交付包含复现命令、版本哈希、资源及拓扑、含失败的矩阵、计数分子分母、典型与最慢窗邻域、分段分布、前几名函数/指令和采样条件、假设与反证、可重放的相对路径脱敏补丁和应用顺序。汇总前检查文件数、行数和敏感内容。会话中仅返回脱敏关键表、证据编号、现场本地路径和未决问题。
