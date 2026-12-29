# BW14 双端执行、性能归因与迭代规则

本轮直接接续 BW12，包含 BW13 的完成队列改造。不要求先跑另一整轮 BW13。先读本站分工和[分段定义](bw14-design.md)，再查[历史数据](bw13-results.md)、[保序边界](bw13-ordering.md)及[双端计数](bw14-memory.md)。首选沿用本站 BW12 会话和已核验的现场信息。新会话从当地归档、进程和构建清单恢复。BW12 结束并冻结前不得修改它的代码、缓存、服务、日志、计数或运行资源。

## 接续和版本

先列出本站 BW10、BW12 的版本、已测/失败/未测、加载的 provider、参数和最优候选。电侧曾误用光侧 BW9 指令，按机器、内核、实际库、设备、拓扑和 SHA 归属记录。不要按文件名称认定站点。封存 BW12 补丁、失败样本及最优命令，检查本分支是否已包含同一修复。必要补丁在新工作树逐项复核、记录和重放。先按原二进制复现，再在新二进制相同配置上复现。跨版本差值仅作连续性参考。

两端在允许执行二进制和加载共享库的专用目录运行，使用 HTTPS。若提示中已固定 ONLOAD_REV，则两端使用相同完整提交。若没有，先由一端锁定提交再传给另一端。已完成启动段时跳过重复克隆。

```bash
set -euo pipefail
umask 077
export WORK="$(mktemp -d "$PWD/bw14.XXXXXXXX")"
export ONLOAD="$WORK/onload_tests" RUN="$WORK/run" RAW="$WORK/raw"
mkdir -m 700 "$RUN" "$RAW"
git clone --single-branch --branch codex/bw14-read-cost https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
export ONLOAD_REV="${ONLOAD_REV:-$(git -C "$ONLOAD" rev-parse HEAD)}"
git -C "$ONLOAD" switch --detach "$ONLOAD_REV"
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$ONLOAD_REV"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export PYTHONNOUSERSITE=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH="$ONLOAD"
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
uname -r
python3 --version
rpm -qa | grep -E '^(umdk-urma|libummu|ubctl)' || true
```

电侧需要取 B089 和框架。`bw14-checkout.sh` 固定 DS `b47eaebfc8070533ecce1df4c79bca1600f755e7`、vLLM、SGLang 与实验框架。光侧只取 onload_tests 和现场配套的 UMDK。两侧均不测 DS 主线。不要通过旧手册切换分支或部署历史 wheel。若次要仓库不可达则继续已具备条件的工作。

```bash
export DS_B089="$WORK/ds-b089" VLLM="$WORK/vllm" SGLANG="$WORK/sglang" LAB="$WORK/hisparse-lab"
bash "$PD/bw14-checkout.sh" "$WORK"
```

按[构建复用](bw12-build.md)选择与压测核分离的两个允许 NUMA，核对 cpuset、内存、quota、编译器和依赖指纹。可复用匹配的 RocksDB、gRPC、protobuf、brpc 及 ccache。不要在旧 build 树里重新配置。无独占资源时错时构建。正式测量前停止本任务构建并核查背景负载。

## 建立本站路径

A 是发起 READ 的主机，B 是合成数据源。电侧 D 在 A 机调用 SDK，Client 模式签发者为 D，Worker 模式为 A Worker。用 BW12 记录确定本端 SIDE、双方相同 SESSION 别名、空闲连续控制端口 PORT、实际 PRIORITY 及 UMDK_PROBE_SRC。无记录时先读 [field.md](field.md) 2I.1、2G.1 与 [双端配置](bw9-common.md)。所有以前任务的路径号和 priority 只作线索。

```bash
export SIDE SESSION PORT PRIORITY UMDK_PROBE_SRC
python3 -B "$PD/bw8_ports.py" scan --side "${SIDE:?}" --session "${SESSION:?}" >"$RUN/inventory-$SIDE.json"
ubctl ls >"$WORK/ubctl.private"
urma_admin show topo >"$WORK/topo.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$WORK/cpus.private"
export URMA_INSTALLED_INCLUDE="${URMA_INSTALLED_INCLUDE:-/usr/include/ub/umdk/urma}"
test -f "$URMA_INSTALLED_INCLUDE/urma_api.h"
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$RAW/bin" >"$RAW/build.private" 2>&1
export PROBE="$RAW/bin/urma_sparse_probe" CFG_RAW="$WORK/paths.private.json"
ldd "$PROBE"
ldd "$RAW/bin/bw14_multi.so"
sha256sum "$PROBE" "$RAW/bin/bw14_multi.so"
```

双端分别重建 CFG_RAW，权限 0600。A/B 同名别名是一对已验证的路径。下例仅描述格式，必须替换为实际设备名、EID 索引、地址、CPU 和节点。每条路径至少准备与签发线程数相同的不同物理核。不要在公共文档填写真实地址。

```json
{"peer":"LOCAL_REPLACE","paths":{"u0":["udma0",0],"u2":["udma2",0]},
 "cpus":[0,1,2,3],"path_cpus":{"u0":[0,1,2,3],"u2":[8,9,10,11]},"path_nodes":{"u0":0,"u2":1}}
```

每次先预览、核对双端逻辑配置、设备能力、预算、CPU、内存和 memlock。READ 先启动 B 再 A，等两端退出后才进入下一个点。每次复测用唯一新编号。进程分组可在 A/B 不同。以实际打印的试次和配置摘要核对，禁止一端单独循环。先用 `check` 确认双端逐窗字节。stock 固定流校验预热、最终结果和污染后复验，不能说逐批校验。失败不能算进均值。每个候选先跑短样本，进正式复验前拉长时长。

```bash
floor14() { python3 -B "$PD/bw14_floor.py" "$@"; }
ladder14() { python3 -B "$PD/bw14_ladder.py" "$@"; }
id=${FIRST14:?}
floor14 u0 check "$id" >"$RUN/$id.$SIDE.plan"
python3 -B "$PD/bw10_caps.py" "$RUN/$id.$SIDE.plan" "$CFG_RAW"
# 计划通过后按 B、A 顺序
floor14 u0 check "$id" --run >"$RUN/$id.$SIDE.out"
```

现场内使用获准的双端目录合验，设 RAW_A、RAW_B 为分别包含 t编号-A、t编号-B 的父目录。无合规的联合访问路径则在当地分别摘要，明确哪些合验未完成。以下示例中 IDS14 是实际按 ABBA 顺序发生的八个独立编号，仅在进程对照中使用 `issuer_processes`。

```bash
read -r -a trials <<<"${IDS14:?}"
roots14=(--a-root "${RAW_A:?}" --b-root "${RAW_B:?}")
python3 -B "$PD/bw9_evidence.py" "${roots14[@]}" --out "$RUN/stream.jsonl" \
  --trials "${trials[@]}" --min-ms 1000 --min-share .8 --require-sustained
python3 -B "$PD/bw7_abba.py" "${roots14[@]}" --trials "${trials[@]}" \
  --min-ms 1000 --min-share .8 --factor issuer_processes >"$RUN/processes.json"
```

## 探测上限、优化、复验

1. 先做 A/A。固定数据、轨迹、两端内存、提交和轮询核、频率策略、优先级、路径、方向、软件栈及热机规则。记录共同墙钟、有效/传输 GB/s、M 行和 WR/s、post、门铃、实际 CQE、每次 poll 的 CQE、空/满查、CPU ns/WR、在途均值/峰值、SQ 断供和负载分布。连续流每次至少 1 秒、共同活动比例至少 80%，产出结论优先 3 秒以上。已校验的逐批和连续流分别列。p99 留意样本数，64 窗的 p99 是最大值。核心对照至少 1024 个独立计时批次。对运行级差值按独立重复报告范围，不能把同场的相邻批次当成多次独立实验。
2. 每条候选至少两组 ABBA。先单因素，再组合，最后逐项撤回。对照反序、真实变化输入和未用于调参的工作集。附同路径原生大块单向 READ 对照和逐物理口 A 收/B 发证据。用[端口计数](bw11-counters.md)核对每端每口，区分逻辑流、设备、EID、bond 成员和物理端口。读清寄存器只能在独占、获授权且语义确认的计数窗口使用。无逐口计数时降低证据等级，不从 link up 推导吞吐。
3. 正式计分关采样。分开的诊断轮按 [NUMA、UMMU 手册](bw14-memory.md)测前后空闲和双端活动，先换 B 源内存再换 A 目的内存，固定 CPU，再单独改核。用实际 VMA 页型、内存位置和注册跨度验证。UMMU 命中比按每个 PMCG 保留原始读数、持续时间和复用比例，勿相加或做差。没有可用 PMU 则保留失败原因。CPU dTLB、cache miss、SPE 不能补作设备 TLB 证据。
4. 按 [field.md](field.md) 第 6 节分轮运行 `bash "$PD/profile_rows.sh" "$PID" 5 "$MODE" "$WORK"`，MODE 可取 threads、stat、cpu、cache、wait、futex、sched、spe。另用 `python3 -B "$PD/bw9_sched.py" "$PID" "$TID" --seconds 3`。只针对本任务进程。分离签发、poll、等待者。记录 IPC、cache MPKI、分支、访存延迟、页故障、迁核、上下文切换、唤醒到运行和 IRQ。对可疑慢窗用 perf report/annotate 或 SPE 定到函数和指令，允许时用限定范围的 BPF/ftrace 查系统调用、futex 等待对象、唤醒者及调度。记录 build-id、时间范围、丢样和采样扰动。禁止改全局跟踪设置。
5. 独立完成至少三轮有证据的优化或反证。每轮写出可推翻的假设，改一个参数或一处代码，补正确性/异常测试，重建受影响对象，关闭采样配对重测，记录保留或回滚理由。可修改本次专用副本。不得更改授权、可见性、错误检查或把验数与重试移出契约来提速。收益要超过 A/A 漂移，且 CPU、尾延迟和小批无明显倒退。失败项目继续保留证据。最后从干净基线重放补丁并复验。单个权限、设备或依赖缺失时继续不依赖它的试验。
6. 只有在加核、增 SQ、加深预算、移除编码、减少 CQE、调整位置均不能提高同一曲线，且实测供给充分、链路/内存/设备有独立饱和证据时，才可给出限定条件下的上限归因。缺任何关键观测，报告最高可复现值、未排除原因和下一项能反证的试验。

## 现场交付

仅现场留存，禁止外传文件、上传日志或补丁、推送仓库、替换系统库、修改生产实例。归档最多 50 个文本文件，每文件最多 5000 行。无二进制、perf.data、原始 trace、地址、拓扑标识、账号、密钥或业务数据。测试只用合成载荷。不要把原件编码成文本规避限制。

归档包含版本和补丁清单、环境别名与实测能力、可复现命令、矩阵覆盖表、每次配对原始统计、逐批样本和最慢窗上下文、硬件计数的精简原值、各线程热点、瓶颈证据、反例、不确定性和干净重放结果。关联键为试次、变体、提交、输入摘要和时间窗。保留全体试次的样本总数、字节、时长、分位数、缺失和失败清单。大表按固定步长保留代表点及最慢点前后窗，写明采样方法和本机原件摘要。独立记录补丁基线和应用顺序，检查可应用性、文本类型、行数和脱敏。最后在现场会话报告结论、可信范围及未测项。
