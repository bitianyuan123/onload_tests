# BW19 双端执行与分析规程

延续 BW18.1 会话。先完成、归档并保留 BW18.1 的 `bw18_close.py` 输出，电侧另保留 `bw18_app.py` 的清单、缺测、原始报告和构建缓存。逐项记录已测、失败、未测原因、BW19 是否补测。未完成时不改运行树、不替换库、不清理采集目录。BW19 使用新工作目录、新 session 和不重叠的试次。**光站执行 [光站任务](bw19-optical.md)，电站执行 [电站任务](bw19-electric.md)**。旧编号不参加新版本配对。

## 双端准备

保留当前权限边界。不上传、推送或向站外传输文件，不重启物理机。仅站内按既有访问控制合验。优先复用现场已验证的 UB 栈与工具链。资源调整要保留原值，结束恢复并对照。避免覆盖运行中任务和其他用户数据。CPU 绑物理核，按实际设备、CPU、内存节点记录。计分期间停止编译和额外诊断。不可把现场私有地址或凭据写入材料。

以下在两端分别执行。站点任务提供 `SITE`，使用已固定的 `ONLOAD_REV`。从仓库直接阅读时，在 A 执行 `git rev-parse HEAD` 锁定本版工具完整 SHA，同站 B 使用相同 SHA。已有对应检出时直接设置 `ONLOAD`。沿用旧会话的已验证变量值，重建全新目录。核对两端站点、优先级、对端别名、基页和设备状态。

```bash
set -euo pipefail
umask 077
: "${ONLOAD_REV:?}" "${SITE:?}" "${SIDE:?A or B}" "${SESSION:?}" "${PORT:?}" "${PRIORITY:?}"
export SITE SIDE SESSION PORT PRIORITY
export WORK="${WORK19:-$(mktemp -d "$PWD/bw19.XXXXXXXX")}"
export ONLOAD="${TOOLS19:-$WORK/onload_tests}" RUN="$WORK/run" RAW="$WORK/raw"
mkdir -p "$RUN/checks" "$RAW"
if [[ ! -e $ONLOAD/.git ]]; then
  git clone --single-branch --branch codex/bw19-locality-read \
    https://github.com/bitianyuan123/onload_tests.git "$ONLOAD"
  git -C "$ONLOAD" switch --detach "$ONLOAD_REV"
fi
test "$(git -C "$ONLOAD" rev-parse HEAD)" = "$ONLOAD_REV"
test -z "$(git -C "$ONLOAD" status --porcelain)"
export PD="$ONLOAD/docs/compat/pd-snapshot" GUIDE="$ONLOAD/docs/compat/native-read"
export PYTHONPATH="$ONLOAD" PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1
export PROBE="$RAW/bin/urma_sparse_probe" CFG_RAW="$WORK/paths.private.json"
uname -r
getconf PAGESIZE
ubctl ls >"$WORK/ports.private"
urma_admin show topo >"$WORK/topology.private"
lscpu -e=CPU,CORE,SOCKET,NODE,ONLINE >"$WORK/cpus.private"
numactl --hardware >"$WORK/numa.private"
python3 -B "$PD/bw8_ports.py" scan --side "$SIDE" --session "$SESSION" >"$RUN/inventory-$SIDE.json"
export URMA_INSTALLED_INCLUDE="${URMA_INSTALLED_INCLUDE:-/usr/include/ub/umdk/urma}"
bash "$PD/build_urma_tail_probe.sh" "${UMDK_PROBE_SRC:?}" "$RAW/bin" >"$RAW/build.private" 2>&1
grep -Fx 'BW15_PARSE_OK threads=4 cases=128' "$RAW/build.private"
sha256sum "$PROBE" "$RAW/bin/bw14_multi.so"
ldd "$RAW/bin/bw14_multi.so"
```

按 [BW14 连接配置](bw14-common.md) 设置 `CFG_RAW`，文件模式 0600。只使用本站的 paths、peer、path_nodes 和 path_cpus，每路径分配 4 个互不重叠的物理核。保持相同前缀，2 核组使用前两个。先按 [BW18 双端规程](bw18-field.md) 第 1 节的 checked 短测逐别名验数，不要执行旧版 checkout。新几何先做小规模回绕、异常与保护区校验。所有热运行保持原厂 provider，固定 1 GiB MR、绑核、绑内存。不能用匿名 THP 代替显式 HugeTLB。内存、NUMA、主机 VMA 和设备叶项分开记录。

## 双端跑一组

两端使用站点任务中的相同 `group` 数组，每一项都要顺序完成。一个进程可有多个 URMA 上下文。确认 CPU/EID/本机端口和对端映射。`--preview` 只预检。采用本站已验证的双端调度脚本，对每个试次 B 先监听、A 再运行，等待双端退出后进入下一项。示例函数返回值非零必须保留原因，继续执行独立组。局部重测用新起号，整组重新配对。

```bash
rail19() { python3 -B "$PD/bw19_rail.py" "$SITE" "$@"; }
plan19() {
  local first=$2
  rail19 "$@" >"$RUN/$first.plan.jsonl" || return 1
  rail19 "$@" --preview >"$RUN/$first.$SIDE.preview" || return 1
  python3 -B -c 'import json,sys
for r in map(json.loads,open(sys.argv[1])): print(r["trial"], r["arm"], r["shape_sha256"])' "$RUN/$first.plan.jsonl"
}
run19() {
  local id=$1
  shift
  rail19 "$@" --trial "$id" --run >"$RUN/$id.$SIDE.out" 2>"$RUN/$id.$SIDE.err"
}
audit19() {
  local first=$2
  rail19 "$@" --audit --a-root "${RAW_A:?}" --b-root "${RAW_B:?}" >"$RUN/checks/$first.json"
}
# group 取自本站任务表，第二个参数为起号
plan19 "${group[@]}"
# 每个 id 均在两端执行这一条，id 由上面的列表取出
run19 "${id:?}" "${group[@]}"
# 全组完成后只有站内合验节点执行，RAW_A/B 为两端原始目录的站内视图
audit19 "${group[@]}"
```

`scan` 每个点 ABBA，`observe` 同几何 A/B，开队列统计，只做解释。`holdout` 用两个新种子分别 AB 和 BA。计分每上下文 4096 行 × 2 × 131072 步，固定重复计划。计分看共同墙钟、有效行、CPU ns/WR、每流完成时间、每 WR 轮询次数、空轮询率和活跃重叠。持续条件为无插桩、至少 3 s、占空与各层重叠达到 0.8，通过原 `bw6_evidence.coverage`。两对都超过 5% 才标一致收益，另查重复性和 CPU 代价。报告 `series.sq` 的平均未回收 WR、预算填充、断供时间占比及最长断供。它包含已完成但尚未被 CPU 回收的 WR，不等价设备内部占用。

```bash
python3 -B "$PD/bw19_close.py" "$SITE" "$RUN"/checks/*.json >"$RUN/coverage.json"
```

`checks` 只放本站指定的最终组，每组一份 JSON。旧版、调试、未入选及失败报告留在旁目录，保留原因。空清单运行 `python3 -B "$PD/bw19_close.py" "$SITE"` 可查看所有必测项。退出 2 时逐条处理 missing、rejected、insufficient_sustain，修复后再核验。覆盖完整和稳定带宽是两个判断。慢次、反例必须保留。禁止用换编号筛选快次。该脚本核对派生报告的内部关系，无法证明报告来源，交付前要对原始目录重跑各项审计，核验输入摘要、设备和编译来源。不得把脚本通过写成硬件极限或模型通过。

## 系统分析与自主改进

1. 从 BW18.1 的缺项、BW19 稳定快慢各一组出发。冻结基线、运行顺序和独立留出。计分、队列统计、PMCG、perf 与系统追踪分进程重放。步号、单调时间、角色、CPU、SQ、JFC、NUMA 和同窗端口计数要能关联。跨机记录时钟误差。用 ID 代替地址。
2. 按 [BW18 分析命令](bw18-application.md) 第 5 节和[双端采样](bw18-field.md) 操作。先 `perf stat` 看 cycles、instructions、cache-misses、分支、cs、migration、faults；再用 `perf record/report/annotate` 定位 issuer、provider、poll 与数据结构热点。在独立诊断中对照 SPE 的访问延迟、数据源和 LLC miss，核实本地/远端 NUMA；用 BPF 或 ftrace 的 sched_switch、sched_wakeup、futex、IRQ/softirq 区分运行队列等待、阻塞、抢占和用户态轮询。没有某事件时记录实际拒绝信息和替代测量。不能把 CPU dTLB 当成 UMMU TLB。
3. B、A 两端分别重做有有效窗的 PMCG 和页面证据。沿用 `bw18_field.py` 的 pmu、reach 或 `bw14_memory.py`，确认本机计数器归属、空闲基线、传输窗口、首尾裁剪、样本数、0 和 multiplex。0x20 报有效命中率，0x6c 保留原始单位。`ubctl` 可能读清，指定唯一采集者，做空闲、每路隔离、同窗多路和结束对照。包计数没有字节口径时只用于归因。
4. 完成至少三轮有反证的实验。按实测最大成本选项，每轮改变一个因素，列出预测、可推翻条件、实际代码差异、正确性和故障测试、独立 ABBA、留出结果。发现可修正瓶颈时在站内独立工作树修改源码、增测并复测。不能只列建议。收益不稳定、尾延迟或 CPU 明显恶化就回滚，保留证据。若一个方向无改善，换另一个有证据的方向。最终从干净 SHA 重放保留补丁，重测组合对初始基线。
5. 交付仅在本站整理，最多 50 个脱敏纯文本文件，每份最多 5000 行。包含版本、命令、环境变更及恢复、覆盖报告、逐试次紧凑 CSV、原始摘要 SHA、快慢代表窗、反例、按阶段和每条 SQ 的统计、PMCG 采样、perf/SPE/BPF/ftrace 精简文本、补丁及验证。保留原始二进制和私有配置在原现场目录，不加入交付。禁止导出、上传和重启。在会话内汇报结论、证据等级、遗漏和下一步。
